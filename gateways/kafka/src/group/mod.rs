// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! In-memory coordinator for Kafka's classic consumer group protocol.
//!
//! [`GroupCoordinator`] owns every group this gateway instance coordinates and is the only
//! module that awaits: `FindCoordinator`/`JoinGroup`/`Heartbeat`/`LeaveGroup`/`SyncGroup`/
//! `DescribeGroups`/`ListGroups`/`OffsetCommit`/`DeleteGroups`/`OffsetDelete` handlers translate
//! wire messages into the request types here, and `state` holds the synchronous state machine
//! those requests drive.
//!
//! Membership is process memory. With several gateways, a [`GroupHome`] decides which gateway
//! coordinates each group, and keeps the state of each completed generation in the coordinator
//! log, so another gateway can take a group over with its members. See
//! `docs/CONSUMER_GROUPS.md`.

mod offset_work;
mod state;

pub use offset_work::{RunningCommit, RunningDeletion};
pub use state::{MAX_CLIENT_ID_BYTES, MAX_GROUP_ID_BYTES, is_valid_group_id};

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use kafka_protocol::messages::{
    HeartbeatRequest, JoinGroupRequest, LeaveGroupRequest, OffsetCommitRequest, SyncGroupRequest,
};
use kafka_protocol::protocol::StrBytes;
use tokio::sync::{Mutex, MutexGuard, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::group::offset_work::OffsetWork;
use crate::group::state::{Groups, JoinStep, Replacement, Step, SyncStep, Waiting};
use crate::observability::GroupCensus;
use crate::protocol::api::{
    ERROR_COORDINATOR_LOAD_IN_PROGRESS, ERROR_NONE, ERROR_NOT_COORDINATOR,
    ERROR_REBALANCE_IN_PROGRESS, ERROR_UNKNOWN_MEMBER_ID,
};
use crate::protocol::dedup::dedup_first_seen;

/// `DescribeGroups` / `ListGroups` state string for a group with no joined members.
pub const GROUP_STATE_EMPTY: &str = "Empty";
/// `DescribeGroups` / `ListGroups` state string for a group preparing a rebalance.
pub const GROUP_STATE_PREPARING_REBALANCE: &str = "PreparingRebalance";
/// `DescribeGroups` / `ListGroups` state string for a group waiting on `SyncGroup`.
pub const GROUP_STATE_COMPLETING_REBALANCE: &str = "CompletingRebalance";
/// `DescribeGroups` / `ListGroups` state string for a group whose assignment is in effect.
pub const GROUP_STATE_STABLE: &str = "Stable";

/// Kafka's `ConsumerProtocol.PROTOCOL_TYPE`, the protocol type of a consumer group.
pub const CONSUMER_PROTOCOL_TYPE: &str = "consumer";

/// Protocol type of a group that only holds offsets in Iggy.
///
/// Kafka keeps `consumer` for a group whose consumers left, and Iggy stores no protocol type to say
/// otherwise. Kafka's admin client takes a group as a consumer group with `consumer` or an empty
/// type.
pub const OFFSETS_ONLY_PROTOCOL_TYPE: &str = CONSUMER_PROTOCOL_TYPE;

/// v6 `error_message` when one `DescribeGroups` group does not fit the response budget.
///
/// `UNKNOWN_SERVER_ERROR` is not retried by `kafka-consumer-groups.sh`, so the tool prints this
/// for the groups that did not fit and still shows the ones that did. A retriable code would
/// send the same describe-all request back until the client timed out.
pub const DESCRIBE_RESPONSE_TOO_LARGE: &str = "Group description exceeds the response size limit.";

/// Kafka's own `group.min.session.timeout.ms` default.
const DEFAULT_MIN_SESSION_TIMEOUT: Duration = Duration::from_secs(6);
/// Kafka's own `group.max.session.timeout.ms` default.
const DEFAULT_MAX_SESSION_TIMEOUT: Duration = Duration::from_mins(30);

/// Kafka does not cap `rebalance.timeout.ms`, so this is a gateway resource bound rather than a
/// protocol rule. It matches `DEFAULT_MAX_SESSION_TIMEOUT` because a barrier deadline is what
/// bounds a park, and a larger value here would lengthen how long one request holds a connection
/// and its `max_connections` permit. A client asking for more is clamped, never refused.
const DEFAULT_MAX_REBALANCE_TIMEOUT: Duration = Duration::from_mins(30);
/// Kafka's own `group.initial.rebalance.delay.ms` default.
const DEFAULT_INITIAL_REBALANCE_DELAY: Duration = Duration::from_secs(3);
/// Below the 30 s after which the Java admin client gives up on a request (`request.timeout.ms`).
const DEFAULT_DELETION_HOLD: Duration = Duration::from_secs(25);

/// How long ago the home may have confirmed a group for a heartbeat that does not make it ask
/// again. A home that reads its log without trouble confirms its groups at least every second.
const HEARTBEAT_CONFIRMED: Duration = Duration::from_secs(2);

/// How long a heartbeat waits for the home to confirm the group. Short, because a member whose
/// group moved needs the rest of its session to find the new coordinator.
const HEARTBEAT_CONFIRM_WAIT: Duration = Duration::from_millis(500);

/// Bounds on the state an unauthenticated client can make this gateway retain.
///
/// Only `max_members_per_group` has a Kafka analogue (`group.max.size`, unlimited by default).
/// The rest exist because group state outlives the connection that created it - a member stays
/// until its session expires, up to `max_session_timeout` - so nothing in the frame-level bounds
/// guard bounds the total.
///
/// Worst-case retained opaque bytes is `max_total_members * 2 * max_member_blob_bytes` (one
/// subscription plus one assignment per member): about 1.2 GiB at the defaults below. The
/// coordinator log keeps a second copy of each stored generation, so with it the worst case
/// doubles. The caps apply as a member joins or syncs, so groups that a gateway restores from the
/// log can exceed them.
///
/// The gateway binary sets each cap from the variable of the same name: `IGGY_KAFKA_MAX_GROUPS`
/// sets `max_groups`, and so on. `GatewayConfig::check_limits` refuses a cap of 0, and a
/// `max_members_per_group` above the most array elements one request carries, since the
/// `SyncGroup` of a leader holds one assignment per member.
#[derive(Debug, Clone)]
pub struct GroupCoordinatorConfig {
    /// The shortest session timeout that a `JoinGroup` may ask for. A shorter one gets
    /// `INVALID_SESSION_TIMEOUT` (26).
    pub min_session_timeout: Duration,
    /// The longest session timeout that a `JoinGroup` may ask for. A longer one gets
    /// `INVALID_SESSION_TIMEOUT` (26).
    pub max_session_timeout: Duration,
    /// Ceiling on what a member's `rebalance_timeout` may contribute to a barrier deadline.
    ///
    /// A client derives this from `max.poll.interval.ms`, which no broker range-checks, so it is
    /// clamped rather than rejected: a value above the ceiling is honoured up to it instead of
    /// failing the join. Without a bound it would be the only limit on how long a parked waiter
    /// holds its connection, since a parked member's session is refreshed rather than expiring.
    pub max_rebalance_timeout: Duration,
    /// How long a brand-new group waits for more members before completing its first join.
    pub initial_rebalance_delay: Duration,
    /// Cap on the groups kept at once. A `JoinGroup` that would create one more, once expired groups
    /// are reclaimed, gets `COORDINATOR_NOT_AVAILABLE` (15).
    pub max_groups: usize,
    /// Cap on the members and pending members of one group, Kafka's `group.max.size`. A `JoinGroup`
    /// past it gets `GROUP_MAX_SIZE_REACHED` (81).
    pub max_members_per_group: usize,
    /// Cap across every group, checked before a new member id is handed out.
    pub max_total_members: usize,
    /// Cap on the opaque bytes retained per member: one `JoinGroup`'s `protocols[].metadata` and
    /// protocol names, its `protocol_type` and instance id, and the size of one `SyncGroup`
    /// assignment blob.
    pub max_member_blob_bytes: usize,
    /// Cap on the roster one group's leader is sent in its `JoinGroup` response: every member's
    /// id, instance id and subscription metadata. `max_members_per_group * max_member_blob_bytes`
    /// is 64 MiB at the defaults, so without this a full group builds a response far larger than
    /// the default 8 MiB `max_frame_size` the gateway itself accepts.
    pub max_group_roster_bytes: usize,
    /// How long a `DeleteGroups` or `OffsetDelete` may run on a connection where no member
    /// heartbeats, as an admin client's. Such a request can list every topic, which takes longer
    /// than an offset call may hold a member's connection.
    pub deletion_hold: Duration,
}

impl Default for GroupCoordinatorConfig {
    fn default() -> Self {
        Self {
            min_session_timeout: DEFAULT_MIN_SESSION_TIMEOUT,
            max_session_timeout: DEFAULT_MAX_SESSION_TIMEOUT,
            max_rebalance_timeout: DEFAULT_MAX_REBALANCE_TIMEOUT,
            initial_rebalance_delay: DEFAULT_INITIAL_REBALANCE_DELAY,
            max_groups: 1_000,
            max_members_per_group: 1_000,
            max_total_members: 10_000,
            max_member_blob_bytes: 64 * 1024,
            max_group_roster_bytes: 4 * 1024 * 1024,
            deletion_hold: DEFAULT_DELETION_HOLD,
        }
    }
}

/// A group as the coordinator log keeps it: the state of a generation that completed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupSnapshot {
    pub(crate) generation_id: i32,
    pub(crate) protocol_type: String,
    pub(crate) protocol_name: Option<String>,
    pub(crate) leader: Option<String>,
    pub(crate) members: Vec<MemberSnapshot>,
}

/// One member of a [`GroupSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberSnapshot {
    pub(crate) member_id: String,
    pub(crate) group_instance_id: Option<String>,
    /// The `client_id` and `client_host` of the member's last join, as `DescribeGroups` reports
    /// them.
    pub client_id: String,
    pub(crate) client_host: String,
    pub(crate) session_timeout_ms: u32,
    pub(crate) rebalance_timeout_ms: u32,
    /// The member's subscription for the selected protocol.
    pub metadata: Bytes,
    pub(crate) assignment: Bytes,
}

/// Where the groups live when several gateways share them.
#[async_trait]
pub trait GroupHome: Send + Sync {
    /// `Ok` when this gateway coordinates `group_id` now. Else the Kafka code that sends the
    /// client to look again: `NOT_COORDINATOR`, or `COORDINATOR_LOAD_IN_PROGRESS` while this
    /// gateway loads the group.
    ///
    /// # Errors
    ///
    /// The Kafka code above.
    fn serves(&self, group_id: &str) -> Result<(), i16>;

    /// Whether this gateway made sure within `limit` that no other gateway took `group_id` over.
    /// [`Self::serves`] can still answer `Ok` after another one did, until this gateway learns of
    /// it.
    fn confirmed_within(&self, _group_id: &str, _limit: Duration) -> bool {
        true
    }

    /// Makes sure, by `deadline`, that no other gateway took `group_id` over before `since`.
    ///
    /// # Errors
    ///
    /// The Kafka code that sends the client to look again: when another gateway did, and when
    /// nothing shows by `deadline` that none did.
    async fn confirm(
        &self,
        _group_id: &str,
        _since: Instant,
        _deadline: Instant,
    ) -> Result<(), i16> {
        Ok(())
    }

    /// Keeps the state of a completed generation, before any member learns its assignment, and
    /// that of a static member's takeover, before the member learns its new id.
    ///
    /// # Errors
    ///
    /// The Kafka code that refuses the store, which the leader or the member gets.
    async fn store(&self, group_id: &str, snapshot: GroupSnapshot) -> Result<(), i16>;
}

/// The home of the groups on a gateway that coordinates none. Without the coordinator log, the
/// listed gateway with the lowest node id coordinates every group, and only that one knows their
/// members.
#[derive(Debug, Clone, Copy)]
pub struct AnotherGateway;

#[async_trait]
impl GroupHome for AnotherGateway {
    fn serves(&self, _group_id: &str) -> Result<(), i16> {
        Err(ERROR_NOT_COORDINATOR)
    }

    async fn store(&self, _group_id: &str, _snapshot: GroupSnapshot) -> Result<(), i16> {
        Err(ERROR_NOT_COORDINATOR)
    }
}

/// One `JoinGroup` request, normalized across wire versions.
#[derive(Debug, Clone)]
pub struct JoinRequest {
    pub(crate) group_id: StrBytes,
    pub(crate) session_timeout: Duration,
    pub(crate) rebalance_timeout: Duration,
    pub(crate) member_id: StrBytes,
    pub(crate) group_instance_id: Option<StrBytes>,
    /// The `client_id` of the connection's request headers, and its peer address in Kafka's
    /// `client_host` form. Empty when the request did not come through a connection.
    pub client_id: StrBytes,
    pub(crate) client_host: StrBytes,
    pub(crate) protocol_type: StrBytes,
    /// `(name, metadata)` in request order; the order is this member's preference vote.
    pub protocols: Vec<(StrBytes, Bytes)>,
    /// KIP-394: from v4 a member must claim an id the coordinator handed it first.
    pub require_known_member_id: bool,
    /// v9+: a static leader replaced while `Stable` is told to skip the assignment it already
    /// ran, instead of being named a follower.
    pub supports_skip_assignment: bool,
}

/// Every field is copied out of the frame rather than cloned: a clone is a refcounted view that
/// keeps the whole decoded frame, `reason` included, alive for as long as the join parks.
impl From<(i16, &JoinGroupRequest)> for JoinRequest {
    fn from((api_version, request): (i16, &JoinGroupRequest)) -> Self {
        let session_timeout = millis_to_duration(request.session_timeout_ms);
        Self {
            group_id: owned_str(&request.group_id.0),
            session_timeout,
            // v0 has no rebalance timeout and decodes to -1. A non-positive value from any other
            // version is treated the same way rather than admitting a zero-length rebalance
            // window, which would expire the moment it was set.
            rebalance_timeout: if request.rebalance_timeout_ms > 0 {
                millis_to_duration(request.rebalance_timeout_ms)
            } else {
                session_timeout
            },
            member_id: owned_str(&request.member_id),
            group_instance_id: request.group_instance_id.as_ref().map(owned_str),
            client_id: StrBytes::new(),
            client_host: StrBytes::new(),
            protocol_type: owned_str(&request.protocol_type),
            protocols: request
                .protocols
                .iter()
                .map(|protocol| {
                    (
                        owned_str(&protocol.name),
                        Bytes::copy_from_slice(&protocol.metadata),
                    )
                })
                .collect(),
            require_known_member_id: api_version >= 4,
            supports_skip_assignment: api_version >= 9,
        }
    }
}

/// One `SyncGroup` request, normalized across wire versions.
#[derive(Debug, Clone)]
pub struct SyncRequest {
    /// The group the member syncs with.
    pub group_id: StrBytes,
    /// The generation that the member's `JoinGroup` answer gave.
    pub generation_id: i32,
    /// The member id that the coordinator gave the member.
    pub member_id: StrBytes,
    /// Present from v3; validated against the instance's current holder.
    pub group_instance_id: Option<StrBytes>,
    /// Present from v5 only; validated against the group when set.
    pub protocol_type: Option<StrBytes>,
    /// Present from v5 only: the assignor the member expects, validated against the group when set.
    pub protocol_name: Option<StrBytes>,
    /// The leader's assignment of each member, by member id. Empty from a follower.
    pub assignments: Vec<(StrBytes, Bytes)>,
}

/// Copied out of the frame for the same reason as [`JoinRequest`]: a sync can park.
impl From<&SyncGroupRequest> for SyncRequest {
    fn from(request: &SyncGroupRequest) -> Self {
        Self {
            group_id: owned_str(&request.group_id.0),
            generation_id: request.generation_id,
            member_id: owned_str(&request.member_id),
            group_instance_id: request.group_instance_id.as_ref().map(owned_str),
            protocol_type: request.protocol_type.as_ref().map(owned_str),
            protocol_name: request.protocol_name.as_ref().map(owned_str),
            assignments: request
                .assignments
                .iter()
                .map(|assignment| {
                    (
                        owned_str(&assignment.member_id),
                        Bytes::copy_from_slice(&assignment.assignment),
                    )
                })
                .collect(),
        }
    }
}

/// One member as the group leader sees it in its `JoinGroup` response.
#[derive(Debug, Clone)]
pub struct JoinedMember {
    pub(crate) member_id: StrBytes,
    pub(crate) group_instance_id: Option<StrBytes>,
    pub(crate) metadata: Bytes,
}

/// Everything a `JoinGroup` response carries, before the handler shapes it for a wire version.
#[derive(Debug, Clone)]
pub struct JoinResult {
    pub(crate) error: i16,
    pub(crate) generation_id: i32,
    pub(crate) protocol_type: Option<StrBytes>,
    pub(crate) protocol_name: Option<StrBytes>,
    pub(crate) leader: StrBytes,
    /// The id the member must use next. Set on `MEMBER_ID_REQUIRED` too.
    pub member_id: StrBytes,
    /// Non-empty only for the leader.
    pub members: Vec<JoinedMember>,
    /// v9+: the leader keeps the assignment already in effect. Set only for a static leader
    /// replaced while the group is `Stable`.
    pub skip_assignment: bool,
}

impl JoinResult {
    #[must_use]
    pub(crate) const fn error(error: i16, member_id: StrBytes) -> Self {
        Self {
            error,
            generation_id: -1,
            protocol_type: None,
            protocol_name: None,
            leader: StrBytes::new(),
            member_id,
            members: Vec::new(),
            skip_assignment: false,
        }
    }
}

/// Everything a `SyncGroup` response carries.
#[derive(Debug, Clone)]
pub struct SyncResult {
    /// The Kafka error code of the answer, 0 on success.
    pub error: i16,
    pub(crate) protocol_type: Option<StrBytes>,
    pub(crate) protocol_name: Option<StrBytes>,
    pub(crate) assignment: Bytes,
}

impl SyncResult {
    #[must_use]
    pub(crate) const fn error(error: i16) -> Self {
        Self {
            error,
            protocol_type: None,
            protocol_name: None,
            assignment: Bytes::new(),
        }
    }
}

/// What `SyncGroup` answers where the other requests of a member answer `error`.
///
/// That is `REBALANCE_IN_PROGRESS` for `COORDINATOR_LOAD_IN_PROGRESS`, as in Kafka. The rebalance
/// is lost while a group loads, so the member must join again. The Java consumer does that on the
/// first code, and throws on the second in `SyncGroup`.
pub(crate) const fn sync_error(error: i16) -> i16 {
    if error == ERROR_COORDINATOR_LOAD_IN_PROGRESS {
        ERROR_REBALANCE_IN_PROGRESS
    } else {
        error
    }
}

/// One `LeaveGroup` request, normalized across wire versions.
#[derive(Debug, Clone)]
pub struct LeaveRequest {
    pub(crate) group_id: StrBytes,
    /// Request order, which is also the order the v3+ response answers in.
    pub members: Vec<LeavingMember>,
}

/// One identity a `LeaveGroup` asks to remove.
#[derive(Debug, Clone)]
pub struct LeavingMember {
    /// Empty when a v3+ request leaves by `group_instance_id` alone.
    pub member_id: StrBytes,
    pub(crate) group_instance_id: Option<StrBytes>,
}

impl From<(i16, &LeaveGroupRequest)> for LeaveRequest {
    fn from((api_version, request): (i16, &LeaveGroupRequest)) -> Self {
        let members = if api_version >= 3 {
            request
                .members
                .iter()
                .map(|member| LeavingMember {
                    member_id: member.member_id.clone(),
                    group_instance_id: member.group_instance_id.clone(),
                })
                .collect()
        } else {
            vec![LeavingMember {
                member_id: request.member_id.clone(),
                group_instance_id: None,
            }]
        };
        Self {
            group_id: request.group_id.0.clone(),
            members,
        }
    }
}

/// Everything a `LeaveGroup` response carries, before the handler shapes it for a wire version.
#[derive(Debug, Clone)]
pub struct LeaveResult {
    /// A whole-request failure. When set, `members` is empty.
    pub error: i16,
    /// One entry per request identity, in request order, echoing exactly what was sent.
    pub members: Vec<LeftMember>,
}

impl LeaveResult {
    #[must_use]
    pub(crate) const fn error(error: i16) -> Self {
        Self {
            error,
            members: Vec::new(),
        }
    }

    /// The single code a v0-v2 response carries: the request's own error, else the first
    /// member's, as Kafka's `LeaveGroupResponse.getError` folds them.
    #[must_use]
    pub fn top_level_error(&self) -> i16 {
        if self.error != ERROR_NONE {
            return self.error;
        }
        self.members
            .iter()
            .map(|member| member.error)
            .find(|error| *error != ERROR_NONE)
            .unwrap_or(ERROR_NONE)
    }
}

/// One member as `DescribeGroups` reports it.
#[derive(Debug, Clone)]
pub struct MemberDescription {
    pub(crate) member_id: StrBytes,
    pub(crate) group_instance_id: Option<StrBytes>,
    pub(crate) client_id: StrBytes,
    pub(crate) client_host: StrBytes,
    /// Subscription metadata for the group's selected protocol. Empty until a protocol is chosen.
    pub metadata: Bytes,
    pub(crate) assignment: Bytes,
}

/// One group as `ListGroups` reports it. Member blobs stay on the coordinator.
#[derive(Debug, Clone)]
pub struct GroupListing {
    pub(crate) group_id: StrBytes,
    pub(crate) protocol_type: StrBytes,
    pub(crate) state: &'static str,
}

impl GroupListing {
    /// A group with no members here that holds offsets in Iggy. Kafka keeps a group whose
    /// consumers left, and lists it as `Empty`.
    #[must_use]
    pub const fn offsets_only(group_id: StrBytes) -> Self {
        Self {
            group_id,
            protocol_type: StrBytes::from_static_str(OFFSETS_ONLY_PROTOCOL_TYPE),
            state: GROUP_STATE_EMPTY,
        }
    }
}

/// One group the coordinator currently holds, as `DescribeGroups` reports it.
#[derive(Debug, Clone)]
pub struct GroupDescription {
    pub(crate) group_id: StrBytes,
    /// `ERROR_NONE`, or `ERROR_UNKNOWN_SERVER_ERROR` when this group does not fit the response.
    /// A non-zero code is encoded as an empty group: the other fields are not put on the wire.
    pub error: i16,
    /// One of the `GROUP_STATE_*` strings.
    pub state: &'static str,
    pub(crate) protocol_type: StrBytes,
    /// Selected protocol name. `None` until the group is `Stable`, and `None` when the group is
    /// described without member metadata.
    pub protocol_name: Option<StrBytes>,
    pub(crate) members: Vec<MemberDescription>,
}

impl GroupDescription {
    /// [`GroupListing::offsets_only`] as `DescribeGroups` reports it: `Empty`, with no protocol
    /// and no members.
    #[must_use]
    pub const fn offsets_only(group_id: StrBytes) -> Self {
        Self {
            group_id,
            error: ERROR_NONE,
            state: GROUP_STATE_EMPTY,
            protocol_type: StrBytes::from_static_str(OFFSETS_ONLY_PROTOCOL_TYPE),
            protocol_name: None,
            members: Vec::new(),
        }
    }
}

/// What `DeleteGroups` found for one group on this coordinator, by Kafka's
/// `ClassicGroup.validateDeleteGroup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupRemoval {
    /// Not on this coordinator.
    Absent,
    /// Has joined members. Kafka refuses with `NON_EMPTY_GROUP`.
    Live,
    /// Has no joined members, only ids that wait to join. It goes once its offsets do
    /// ([`GroupCoordinator::remove_empty`]).
    Empty,
}

/// What `OffsetDelete` may do with the offsets of one group on this coordinator, by Kafka's
/// `ClassicGroup.validateOffsetDelete`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OffsetDeletion {
    /// Not on this coordinator.
    Absent,
    /// Has members of a protocol other than `consumer`. Kafka refuses with `NON_EMPTY_GROUP`.
    Refused,
    /// On this coordinator. The offsets of a topic that a member subscribes to stay.
    Allowed(Subscribed),
}

/// The topics that the members of a group subscribe to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subscribed {
    /// Empty for a group with no joined members.
    Topics(HashSet<String>),
    /// Every topic. A member's subscription does not decode, or the group has not chosen a
    /// protocol yet. Kafka's `ClassicGroup.isSubscribedToTopic` does the same.
    All,
}

impl Subscribed {
    #[must_use]
    pub(crate) fn contains(&self, topic: &str) -> bool {
        match self {
            Self::Topics(topics) => topics.contains(topic),
            Self::All => true,
        }
    }
}

/// The answer for one `LeavingMember`.
#[derive(Debug, Clone)]
pub struct LeftMember {
    pub(crate) member_id: StrBytes,
    pub(crate) group_instance_id: Option<StrBytes>,
    pub(crate) error: i16,
}

impl From<(&LeavingMember, i16)> for LeftMember {
    fn from((identity, error): (&LeavingMember, i16)) -> Self {
        Self {
            member_id: identity.member_id.clone(),
            group_instance_id: identity.group_instance_id.clone(),
            error,
        }
    }
}

/// Who an `OffsetCommit` says it is.
#[derive(Debug, Clone)]
pub struct CommitRequest {
    pub(crate) group_id: StrBytes,
    /// Negative for a commit made outside the group protocol, as admin tools send.
    pub generation_id: i32,
    pub(crate) member_id: StrBytes,
    pub(crate) group_instance_id: Option<StrBytes>,
}

impl From<&OffsetCommitRequest> for CommitRequest {
    fn from(request: &OffsetCommitRequest) -> Self {
        Self {
            group_id: request.group_id.0.clone(),
            generation_id: request.generation_id_or_member_epoch,
            member_id: request.member_id.clone(),
            group_instance_id: request.group_instance_id.clone(),
        }
    }
}

/// One member of one group. Holds copies, so it pins no frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMember {
    pub(crate) group_id: StrBytes,
    pub(crate) member_id: StrBytes,
}

impl From<&HeartbeatRequest> for GroupMember {
    fn from(request: &HeartbeatRequest) -> Self {
        Self {
            group_id: owned_str(&request.group_id.0),
            member_id: owned_str(&request.member_id),
        }
    }
}

/// Every consumer group this gateway instance coordinates.
///
/// A request that touches a group first expires whatever is overdue in it, and a parked
/// `JoinGroup`/`SyncGroup` waiter sleeps until that group's next deadline, so the coroutine waiting
/// on a barrier is also the timer that fires it. No timer task runs here. The coordinator log calls
/// [`Self::sweep`] every few seconds, which also expires the groups that no request names.
///
/// A clone shares the groups, so the coordinator log can restore, sweep and evict them.
#[derive(Clone)]
pub struct GroupCoordinator {
    config: GroupCoordinatorConfig,
    groups: Arc<Mutex<Groups>>,
    /// Set once when several gateways share the groups. See [`Self::set_home`].
    home: Arc<OnceLock<Arc<dyn GroupHome>>>,
    /// The commits and the offset deletions that run for each group. Changed under `groups`, so
    /// a check of a group and its deletion's start are one step.
    offset_work: Arc<OffsetWork>,
    /// Resolves parked waiters on shutdown drain instead of holding it open for a full rebalance
    /// timeout.
    shutdown: CancellationToken,
}

impl GroupCoordinator {
    /// A coordinator with no groups, which serves every group alone until [`Self::set_home`]. When
    /// `shutdown` is cancelled, parked waiters get their answer instead of waiting for a rebalance.
    #[must_use]
    pub fn new(config: GroupCoordinatorConfig, shutdown: CancellationToken) -> Self {
        Self {
            config,
            groups: Arc::new(Mutex::new(HashMap::new())),
            home: Arc::new(OnceLock::new()),
            offset_work: Arc::new(OffsetWork::new()),
            shutdown,
        }
    }

    /// Shares the groups with other gateways through `home`. Without it, this gateway
    /// coordinates every group and keeps them in memory alone. Set once: a later call changes
    /// nothing.
    pub fn set_home(&self, home: Arc<dyn GroupHome>) {
        // Set once: a home set before stays, and the one passed here is dropped.
        let _: Option<()> = self.home.set(home).ok();
    }

    /// `Ok` when this gateway coordinates `group_id` now.
    ///
    /// # Errors
    ///
    /// `NOT_COORDINATOR` or `COORDINATOR_LOAD_IN_PROGRESS` from the [`GroupHome`].
    pub fn serves(&self, group_id: &str) -> Result<(), i16> {
        self.home.get().map_or(Ok(()), |home| home.serves(group_id))
    }

    /// As [`GroupHome::confirmed_within`]. A gateway without a home shares its groups with none.
    fn confirmed_within(&self, group_id: &str, limit: Duration) -> bool {
        self.home
            .get()
            .is_none_or(|home| home.confirmed_within(group_id, limit))
    }

    /// Makes sure within `wait` that no other gateway coordinates `group_id` now.
    ///
    /// # Errors
    ///
    /// As [`GroupHome::confirm`].
    async fn confirm(&self, group_id: &str, wait: Duration) -> Result<(), i16> {
        let Some(home) = self.home.get() else {
            return Ok(());
        };
        let now = Instant::now();
        home.confirm(group_id, now, now + wait).await
    }

    /// The locked groups, when this gateway coordinates `group_id`.
    ///
    /// Asks under the lock, because a home stops serving a group before it takes the lock to evict
    /// it, and serves a group only once it is restored. An answer from before the lock can be old
    /// by the time the group is looked up, and its members would then be unknown here.
    ///
    /// # Errors
    ///
    /// As [`Self::serves`].
    async fn served_groups(&self, group_id: &str) -> Result<MutexGuard<'_, Groups>, i16> {
        let groups = self.groups.lock().await;
        self.serves(group_id)?;
        Ok(groups)
    }

    /// Restores the groups a coordinator log kept. A group already here keeps its own state.
    pub async fn restore(&self, snapshots: &[(String, GroupSnapshot)]) {
        let mut groups = self.groups.lock().await;
        state::restore_groups(&mut groups, &self.config, snapshots, Instant::now());
    }

    /// Drops every group that `leaves` names. Their parked members get `NOT_COORDINATOR` and
    /// look for the new coordinator. Returns how many groups went.
    pub async fn evict(&self, leaves: impl Fn(&str) -> bool) -> usize {
        let mut groups = self.groups.lock().await;
        state::evict(&mut groups, leaves)
    }

    /// Expires what is overdue in every group and drops the ones that emptied.
    pub async fn sweep(&self) {
        let mut groups = self.groups.lock().await;
        state::sweep(&mut groups, Instant::now());
    }

    /// The longest session a member may ask for. Each live member sends a request that often.
    #[must_use]
    pub const fn longest_session(&self) -> Duration {
        self.config.max_session_timeout
    }

    /// The ids among `group_ids` that name no group here now.
    pub async fn absent(&self, group_ids: Vec<String>) -> Vec<String> {
        let groups = self.groups.lock().await;
        group_ids
            .into_iter()
            .filter(|group_id| !groups.contains_key(group_id.as_bytes()))
            .collect()
    }

    /// Calls `queue` with the ids among `group_ids` that name no group here now. A group forms
    /// under the same lock, so what `queue` queues comes before everything that a group formed
    /// later queues here. Never parks, and `queue` must not wait.
    pub async fn queue_absent<T>(
        &self,
        group_ids: &[String],
        queue: impl FnOnce(Vec<String>) -> T,
    ) -> T {
        let groups = self.groups.lock().await;
        let absent = group_ids
            .iter()
            .filter(|group_id| !groups.contains_key(group_id.as_bytes()))
            .cloned()
            .collect();
        let queued = queue(absent);
        drop(groups);
        queued
    }

    /// Joins `request`'s member, parking until the group's join barrier completes.
    ///
    /// While a deletion of the group's offsets runs, answers `COORDINATOR_LOAD_IN_PROGRESS`,
    /// which clients retry. A member that joined then could subscribe to a topic whose offsets
    /// the deletion removes, and commit offsets that it wipes. A member that joins again with the
    /// subscription it has cannot, and a rebalance that is open would remove it at the deadline.
    pub async fn join(&self, request: &JoinRequest) -> JoinResult {
        let mut parked: Option<(StrBytes, Waiting)> = None;
        loop {
            let outcome = {
                let mut groups = match self.served_groups(&request.group_id).await {
                    Ok(groups) => groups,
                    Err(error) => {
                        let member_id = parked
                            .map_or_else(|| request.member_id.clone(), |(member_id, _)| member_id);
                        return JoinResult::error(error, member_id);
                    }
                };
                let now = Instant::now();
                let refused = parked.is_none()
                    && self.offset_work.deleting(&request.group_id)
                    && !state::joins_during_deletion(&mut groups, request, now);
                let step = match parked.as_ref() {
                    None if refused => Step::Respond(JoinResult::error(
                        ERROR_COORDINATOR_LOAD_IN_PROGRESS,
                        request.member_id.clone(),
                    )),
                    None => {
                        let store_first = self.home.get().is_some();
                        match state::join_or_store_step(
                            &mut groups,
                            &self.config,
                            request,
                            now,
                            store_first,
                        ) {
                            JoinStep::Step(step) => step,
                            JoinStep::Store(snapshot, replacement) => {
                                drop(groups);
                                return self
                                    .store_then_replace(&request.group_id, snapshot, replacement)
                                    .await;
                            }
                        }
                    }
                    Some((member_id, _)) => state::join_resume_step(
                        &mut groups,
                        &request.group_id,
                        member_id,
                        request.group_instance_id.as_ref(),
                        now,
                    ),
                };
                let outcome = park_outcome(&groups, &request.group_id, step, |member_id| {
                    JoinResult::error(ERROR_UNKNOWN_MEMBER_ID, member_id)
                });
                drop(groups);
                outcome
            };
            let (member_id, waiting, wake_at, receiver) = match outcome {
                Parked::Done(result) => return result,
                Parked::Wait(member_id, waiting, wake_at, receiver) => {
                    (member_id, waiting, wake_at, receiver)
                }
            };
            if !self.wait_until(receiver, wake_at).await {
                return JoinResult::error(ERROR_NOT_COORDINATOR, member_id);
            }
            parked = Some((member_id, waiting));
        }
    }

    /// Delivers `request`'s member its assignment, parking a follower until the leader syncs.
    ///
    /// Answers `REBALANCE_IN_PROGRESS` where the other calls answer `COORDINATOR_LOAD_IN_PROGRESS`.
    pub async fn sync(&self, request: SyncRequest) -> SyncResult {
        let mut answer = self.answer_sync(request).await;
        answer.error = sync_error(answer.error);
        answer
    }

    async fn answer_sync(&self, mut request: SyncRequest) -> SyncResult {
        let mut parked: Option<Waiting> = None;
        loop {
            let outcome = {
                let mut groups = match self.served_groups(&request.group_id).await {
                    Ok(groups) => groups,
                    Err(error) => return SyncResult::error(error),
                };
                let now = Instant::now();
                let step = if parked.is_some() {
                    state::sync_resume_step(
                        &mut groups,
                        &request.group_id,
                        &request.member_id,
                        request.group_instance_id.as_ref(),
                        request.generation_id,
                        now,
                    )
                } else {
                    let store_first = self.home.get().is_some();
                    match state::sync_or_store_step(
                        &mut groups,
                        &self.config,
                        &request,
                        now,
                        store_first,
                    ) {
                        SyncStep::Step(step) => step,
                        SyncStep::Store(snapshot, waiting) => {
                            drop(groups);
                            let answer = self.store_then_sync(&request, snapshot).await;
                            drop(waiting);
                            return answer;
                        }
                    }
                };
                let outcome = park_outcome(&groups, &request.group_id, step, |_| {
                    SyncResult::error(ERROR_UNKNOWN_MEMBER_ID)
                });
                drop(groups);
                outcome
            };
            let (waiting, wake_at, receiver) = match outcome {
                Parked::Done(result) => return result,
                Parked::Wait(_, waiting, wake_at, receiver) => (waiting, wake_at, receiver),
            };
            // `sync_resume_step` never reads them, so a parked member holds none of its blobs.
            request.assignments = Vec::new();
            if !self.wait_until(receiver, wake_at).await {
                return SyncResult::error(ERROR_NOT_COORDINATOR);
            }
            parked = Some(waiting);
        }
    }

    /// Stores the generation the leader's `request` completes, then answers the leader. The
    /// followers parked on the group get their assignments once it turns `Stable`.
    async fn store_then_sync(&self, request: &SyncRequest, snapshot: GroupSnapshot) -> SyncResult {
        let stored = match self.home.get() {
            Some(home) => home.store(&request.group_id, snapshot).await,
            None => Ok(()),
        };
        let mut groups = self.groups.lock().await;
        // A release drops the group after this gateway stops serving it. The leader then looks
        // for the new coordinator, which restores a stored generation, and keeps its member id.
        let gone = self
            .serves(&request.group_id)
            .err()
            .unwrap_or(ERROR_UNKNOWN_MEMBER_ID);
        state::finish_store(&mut groups, request, stored, gone, Instant::now())
    }

    /// Stores the group that a static member's takeover left, then answers the member.
    async fn store_then_replace(
        &self,
        group_id: &StrBytes,
        snapshot: GroupSnapshot,
        replacement: Replacement,
    ) -> JoinResult {
        let stored = match self.home.get() {
            Some(home) => home.store(group_id, snapshot).await,
            None => Ok(()),
        };
        let mut groups = self.groups.lock().await;
        // As in `store_then_sync`: the member then looks for the new coordinator.
        let gone = self
            .serves(group_id)
            .err()
            .unwrap_or(ERROR_UNKNOWN_MEMBER_ID);
        state::finish_replacement(
            &mut groups,
            group_id,
            replacement,
            stored,
            gone,
            Instant::now(),
        )
    }

    /// Refreshes a member's session and reports whether it must rejoin. Never parks, but waits up
    /// to half a second for a home that is behind to confirm the group.
    ///
    /// Without that, answers `NOT_COORDINATOR` once the last confirmation is older than half the
    /// member's session, or half its rebalance timeout when that is shorter. A gateway that took
    /// the group over keeps the member for as long as the whole one, so the member has the other
    /// half to find it. Not sooner, because some clients rebalance on that code, and Iggy can stop
    /// answering for a moment while no gateway took the group. So the session goes on here.
    pub async fn heartbeat(
        &self,
        group_id: &StrBytes,
        generation_id: i32,
        member_id: &StrBytes,
        group_instance_id: Option<&StrBytes>,
    ) -> i16 {
        let mut groups = match self.served_groups(group_id).await {
            Ok(groups) => groups,
            Err(error) => return error,
        };
        let answer = state::heartbeat_step(
            &mut groups,
            group_id,
            generation_id,
            member_id,
            group_instance_id,
            Instant::now(),
        );
        let kept = state::kept_without_contact(&groups, group_id, member_id)
            .unwrap_or(self.config.min_session_timeout);
        drop(groups);
        let limit = kept / 2;
        if self.confirmed_within(group_id, limit.min(HEARTBEAT_CONFIRMED))
            || self.confirm(group_id, HEARTBEAT_CONFIRM_WAIT).await.is_ok()
            || self.confirmed_within(group_id, limit)
        {
            answer
        } else {
            ERROR_NOT_COORDINATOR
        }
    }

    /// Removes `request`'s members and releases whoever is parked on the group. Never parks.
    ///
    /// Removes no member unless the home confirms the group first. A gateway that took the group
    /// over still has the member, and only a leave there frees its partitions.
    pub async fn leave(&self, request: &LeaveRequest) -> LeaveResult {
        let wait = self.config.min_session_timeout / 2;
        if let Err(error) = self.confirm(&request.group_id, wait).await {
            return LeaveResult::error(error);
        }
        match self.served_groups(&request.group_id).await {
            Ok(mut groups) => state::leave_step(&mut groups, request, Instant::now()),
            Err(error) => LeaveResult::error(error),
        }
    }

    /// Snapshot of each distinct group, in first-seen order. `Ok(None)` means the group is not
    /// here. `Err` is the Kafka code of [`Self::serves`] for a group that this gateway did not
    /// coordinate at the time of the snapshot: such a group is missing here, also when it has
    /// members.
    ///
    /// Ids are deduped before the lock is taken. Under the lock each remaining group is ticked
    /// once and snapshotted once. A group that does not fit is returned with
    /// `UNKNOWN_SERVER_ERROR` instead of failing the whole response. Encoding happens
    /// after this returns.
    pub async fn describe_groups(
        &self,
        group_ids: &[StrBytes],
        version: i16,
        max_frame_size: usize,
    ) -> Vec<Result<Option<GroupDescription>, i16>> {
        let group_ids = dedup_first_seen(group_ids);
        let mut groups = self.groups.lock().await;
        let described = state::describe_groups(
            &mut groups,
            &group_ids,
            version,
            max_frame_size,
            Instant::now(),
        );
        let served: Vec<Result<(), i16>> = group_ids
            .iter()
            .map(|group_id| self.serves(group_id))
            .collect();
        drop(groups);
        served
            .into_iter()
            .zip(described)
            .map(|(served, group)| served.map(|()| group))
            .collect()
    }

    /// The commit of `request`, counted until it drops, when `request` may commit offsets for its
    /// group. Keep it until no Iggy call of the commit can land. A member's commit also refreshes
    /// its session. Never parks.
    ///
    /// # Errors
    ///
    /// The Kafka code that refuses the commit. `COORDINATOR_LOAD_IN_PROGRESS` while a deletion of
    /// the group's offsets runs, which clients retry.
    pub async fn validate_commit(&self, request: &CommitRequest) -> Result<RunningCommit, i16> {
        let mut groups = self.served_groups(&request.group_id).await?;
        match state::commit_step(&mut groups, request, Instant::now()) {
            ERROR_NONE => self
                .offset_work
                .begin_commit(&request.group_id)
                .ok_or(ERROR_COORDINATOR_LOAD_IN_PROGRESS),
            error => Err(error),
        }
    }

    /// Calls `queue` when `request` may still commit offsets for its group, as
    /// [`Self::validate_commit`] checks it. The group forms its next generation under the same
    /// lock, so what `queue` queues comes before everything that generation queues here. Never
    /// parks, and `queue` must not wait.
    ///
    /// # Errors
    ///
    /// The Kafka code that refuses the commit now.
    pub async fn queue_commit<T>(
        &self,
        request: &CommitRequest,
        queue: impl FnOnce() -> T,
    ) -> Result<T, i16> {
        let mut groups = self.served_groups(&request.group_id).await?;
        match state::commit_step(&mut groups, request, Instant::now()) {
            ERROR_NONE => Ok(queue()),
            error => Err(error),
        }
    }

    /// What `DeleteGroups` may do with each group of `group_ids`. One answer per id, in order. The
    /// deletion of the offsets of each group that is not [`GroupRemoval::Live`] runs until the
    /// returned value drops. Keep it until no Iggy call of the deletion can land. Removes no group,
    /// so a deletion that fails changes nothing, as in Kafka. Never parks.
    pub async fn group_deletion(
        &self,
        group_ids: &[StrBytes],
    ) -> (Vec<GroupRemoval>, RunningDeletion) {
        let mut groups = self.groups.lock().await;
        let now = Instant::now();
        let removals: Vec<GroupRemoval> = group_ids
            .iter()
            .map(|group_id| state::group_removal(&mut groups, group_id, now))
            .collect();
        let deleted = group_ids
            .iter()
            .zip(&removals)
            .filter(|(_, removal)| **removal != GroupRemoval::Live)
            .map(|(group_id, _)| group_id);
        let deletion = self.offset_work.begin_deletion(deleted);
        drop(groups);
        (removals, deletion)
    }

    /// Removes each group of `group_ids` that still has no joined members, with the ids that wait
    /// to join it. `DeleteGroups` calls it once the offsets of those groups are gone, while their
    /// deletion still runs, so no member joins in between. Never parks.
    pub async fn remove_empty(&self, group_ids: &[StrBytes]) {
        let mut groups = self.groups.lock().await;
        let now = Instant::now();
        for group_id in group_ids {
            state::remove_empty(&mut groups, group_id, now);
        }
    }

    /// What `OffsetDelete` may do with the offsets of `group_id`. The deletion runs until the
    /// returned value drops. Keep it until no Iggy call of the deletion can land. Never parks.
    pub async fn offset_deletion(&self, group_id: &StrBytes) -> (OffsetDeletion, RunningDeletion) {
        let mut groups = self.groups.lock().await;
        let allowed = state::offset_deletion(&mut groups, group_id, Instant::now());
        let deletion = self.offset_work.begin_deletion([group_id]);
        drop(groups);
        (allowed, deletion)
    }

    /// How long an `OffsetCommit` or `OffsetFetch` may hold its connection. A heartbeat there
    /// waits behind it. So it takes half the shortest session, and at most half of what is left
    /// of the session of `member`, the member that heartbeats on that connection. Never parks.
    pub async fn offset_hold(&self, member: Option<&GroupMember>) -> Duration {
        let hold = self.config.min_session_timeout / 2;
        let Some(member) = member else {
            return hold;
        };
        let groups = self.groups.lock().await;
        state::offset_hold(&groups, member, hold, Instant::now())
    }

    /// How long a `DeleteGroups` or `OffsetDelete` may hold its connection: `deletion_hold` when
    /// no member heartbeats there, else [`Self::offset_hold`]. Never parks.
    pub async fn deletion_hold(&self, member: Option<&GroupMember>) -> Duration {
        match member {
            Some(_) => self.offset_hold(member).await,
            None => self.config.deletion_hold,
        }
    }

    /// Every group in the map that this gateway coordinates, ordered by group id. A group whose
    /// partition stopped stays in the map until the home evicts it, but every call for it gets
    /// refused meanwhile.
    ///
    /// Does not tick. A list names no group, and sweeping here would open rebalances as a side
    /// effect of reading. Groups whose sessions and pending ids are already past `now` are left
    /// out, which is the same membership `DescribeGroups` would see after it did tick.
    pub async fn list_groups(&self) -> Vec<GroupListing> {
        let groups = self.groups.lock().await;
        let mut listings = state::list_groups(&groups, Instant::now());
        listings.retain(|group| self.serves(&group.group_id).is_ok());
        drop(groups);
        listings
    }

    /// The groups per Kafka state and their members, for the metrics. Counts a group until the home
    /// evicts it. Does not tick, as [`Self::list_groups`].
    pub async fn census(&self) -> GroupCensus {
        let groups = self.groups.lock().await;
        state::census(&groups, Instant::now())
    }

    /// Sleeps until the group changes or `wake_at` passes. `false` means the gateway is draining.
    async fn wait_until(&self, mut receiver: watch::Receiver<u64>, wake_at: Instant) -> bool {
        tokio::select! {
            _ = tokio::time::timeout_at(wake_at, receiver.changed()) => true,
            () = self.shutdown.cancelled() => false,
        }
    }
}

/// A step's outcome once the group's change channel has been captured under the same lock that
/// produced it: subscribing later would race the very wake-up being waited for.
enum Parked<T> {
    Done(T),
    Wait(StrBytes, Waiting, Instant, watch::Receiver<u64>),
}

fn park_outcome<T>(
    groups: &Groups,
    group_id: &StrBytes,
    step: Step<T>,
    on_missing: impl FnOnce(StrBytes) -> T,
) -> Parked<T> {
    match step {
        Step::Respond(result) => Parked::Done(result),
        Step::Wait {
            member_id,
            waiting,
            wake_at,
        } => groups.get(group_id).map_or_else(
            || Parked::Done(on_missing(member_id.clone())),
            |group| {
                Parked::Wait(
                    member_id.clone(),
                    waiting.clone(),
                    wake_at,
                    group.subscribe(),
                )
            },
        ),
    }
}

/// A `StrBytes` with its own allocation, detached from the frame it was decoded from.
fn owned_str(value: &StrBytes) -> StrBytes {
    StrBytes::from_string(value.as_str().to_owned())
}

fn millis_to_duration(millis: i32) -> Duration {
    u64::try_from(millis).map_or(Duration::ZERO, Duration::from_millis)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use kafka_protocol::messages::GroupId;
    use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
    use kafka_protocol::messages::leave_group_request::MemberIdentity;
    use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;

    use super::*;
    use crate::protocol::api::{
        ERROR_COORDINATOR_NOT_AVAILABLE, ERROR_ILLEGAL_GENERATION, ERROR_MEMBER_ID_REQUIRED,
    };

    #[test]
    fn given_a_v0_join_when_normalizing_should_use_the_session_timeout_as_rebalance_window() {
        let request = JoinGroupRequest::default()
            .with_session_timeout_ms(9_000)
            .with_rebalance_timeout_ms(-1);
        let normalized = JoinRequest::from((0, &request));

        assert_eq!(normalized.session_timeout, Duration::from_millis(9_000));
        assert_eq!(normalized.rebalance_timeout, Duration::from_millis(9_000));
    }

    /// The handler drops the decoded request before parking, which frees the frame only if
    /// nothing normalized out of it still points into it.
    #[test]
    fn given_a_decoded_join_when_normalizing_should_not_point_into_the_frame() {
        let frame = Bytes::from_static(b"g m i consumer range meta");
        let text = |range| StrBytes::from_utf8(frame.slice(range)).unwrap();
        let request = JoinGroupRequest::default()
            .with_group_id(GroupId(text(0..1)))
            .with_member_id(text(2..3))
            .with_group_instance_id(Some(text(4..5)))
            .with_protocol_type(text(6..14))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(text(15..20))
                    .with_metadata(frame.slice(21..25)),
            ]);

        let normalized = JoinRequest::from((9, &request));

        let within = |ptr: *const u8| frame.as_ptr_range().contains(&ptr);
        let (name, metadata) = &normalized.protocols[0];
        let pointers = [
            normalized.group_id.as_ptr(),
            normalized.member_id.as_ptr(),
            normalized.group_instance_id.as_ref().unwrap().as_ptr(),
            normalized.protocol_type.as_ptr(),
            name.as_ptr(),
            metadata.as_ptr(),
        ];
        assert!(pointers.into_iter().all(|ptr| !within(ptr)));
        assert_eq!(normalized.group_instance_id.as_deref(), Some("i"));
        assert_eq!(metadata.as_ref(), b"meta");
    }

    #[test]
    fn given_a_join_version_when_normalizing_should_require_a_known_member_id_from_v4() {
        let request = JoinGroupRequest::default()
            .with_session_timeout_ms(9_000)
            .with_rebalance_timeout_ms(30_000);

        assert!(!JoinRequest::from((3, &request)).require_known_member_id);
        assert!(JoinRequest::from((4, &request)).require_known_member_id);
        assert_eq!(
            JoinRequest::from((4, &request)).rebalance_timeout,
            Duration::from_secs(30)
        );
    }

    #[test]
    fn given_a_v2_leave_when_normalizing_should_use_the_top_level_member_id() {
        let request = LeaveGroupRequest::default()
            .with_group_id(StrBytes::from_static_str("g").into())
            .with_member_id(StrBytes::from_static_str("m-1"));

        let normalized = LeaveRequest::from((2, &request));

        assert_eq!(normalized.group_id.as_str(), "g");
        assert_eq!(normalized.members.len(), 1);
        assert_eq!(normalized.members[0].member_id.as_str(), "m-1");
        assert_eq!(normalized.members[0].group_instance_id, None);
    }

    #[test]
    fn given_a_v3_leave_when_normalizing_should_use_the_members_array() {
        let request = LeaveGroupRequest::default()
            .with_group_id(StrBytes::from_static_str("g").into())
            .with_member_id(StrBytes::from_static_str("ignored"))
            .with_members(vec![
                MemberIdentity::default().with_member_id(StrBytes::from_static_str("m-1")),
                MemberIdentity::default()
                    .with_member_id(StrBytes::new())
                    .with_group_instance_id(Some(StrBytes::from_static_str("i-2"))),
            ]);

        let normalized = LeaveRequest::from((3, &request));

        let identities: Vec<(&str, Option<&str>)> = normalized
            .members
            .iter()
            .map(|member| {
                (
                    member.member_id.as_str(),
                    member.group_instance_id.as_ref().map(StrBytes::as_str),
                )
            })
            .collect();
        assert_eq!(identities, vec![("m-1", None), ("", Some("i-2"))]);
    }

    /// No initial rebalance delay, so a first join completes at once.
    fn coordinator() -> GroupCoordinator {
        let config = GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::ZERO,
            ..GroupCoordinatorConfig::default()
        };
        GroupCoordinator::new(config, CancellationToken::new())
    }

    fn id(group: &str) -> StrBytes {
        StrBytes::from_string(group.to_owned())
    }

    fn join_request(group: &str) -> JoinRequest {
        JoinRequest {
            group_id: id(group),
            session_timeout: Duration::from_secs(10),
            rebalance_timeout: Duration::from_secs(10),
            member_id: StrBytes::new(),
            group_instance_id: None,
            client_id: StrBytes::new(),
            client_host: StrBytes::new(),
            protocol_type: StrBytes::from_static_str(CONSUMER_PROTOCOL_TYPE),
            protocols: vec![(StrBytes::from_static_str("range"), Bytes::new())],
            require_known_member_id: false,
            supports_skip_assignment: false,
        }
    }

    /// The sync of `leader`, which assigns to each member of its roster.
    fn leader_sync(leader: &JoinResult) -> SyncRequest {
        SyncRequest {
            assignments: leader
                .members
                .iter()
                .map(|member| (member.member_id.clone(), assignment_of(&member.member_id)))
                .collect(),
            ..follower_sync(leader)
        }
    }

    fn follower_sync(follower: &JoinResult) -> SyncRequest {
        SyncRequest {
            group_id: id("orders"),
            generation_id: follower.generation_id,
            member_id: follower.member_id.clone(),
            group_instance_id: None,
            protocol_type: None,
            protocol_name: None,
            assignments: Vec::new(),
        }
    }

    /// What [`leader_sync`] assigns to `member_id`.
    fn assignment_of(member_id: &StrBytes) -> Bytes {
        Bytes::copy_from_slice(member_id.as_bytes())
    }

    /// A commit made outside the group protocol, as admin tools send.
    fn standalone_commit(group: &str) -> CommitRequest {
        CommitRequest {
            group_id: id(group),
            generation_id: -1,
            member_id: StrBytes::new(),
            group_instance_id: None,
        }
    }

    /// Kafka's coordinator refuses a join or a commit of a group that `DeleteGroups` marked
    /// `Dead`. A member that joined during the deletion would see its commits wiped.
    #[tokio::test]
    async fn given_a_deletion_that_runs_should_refuse_joins_and_commits_of_its_groups() {
        let coordinator = coordinator();
        let (removals, deletion) = coordinator.group_deletion(&[id("orders")]).await;
        assert_eq!(removals, [GroupRemoval::Absent]);

        assert_eq!(
            coordinator.join(&join_request("orders")).await.error,
            ERROR_COORDINATOR_LOAD_IN_PROGRESS
        );
        assert_eq!(
            coordinator
                .validate_commit(&standalone_commit("orders"))
                .await
                .err(),
            Some(ERROR_COORDINATOR_LOAD_IN_PROGRESS)
        );
        assert!(
            coordinator
                .validate_commit(&standalone_commit("payments"))
                .await
                .is_ok(),
            "another group commits"
        );

        drop(deletion);
        assert!(
            coordinator
                .validate_commit(&standalone_commit("orders"))
                .await
                .is_ok()
        );
        assert_eq!(
            coordinator.join(&join_request("orders")).await.error,
            ERROR_NONE
        );
    }

    /// A group with members is not deleted, so its members go on committing.
    #[tokio::test]
    async fn given_a_live_group_when_deleting_should_not_refuse_its_commits() {
        let coordinator = coordinator();
        let joined = coordinator.join(&join_request("orders")).await;
        assert_eq!(joined.error, ERROR_NONE);
        let synced = coordinator
            .sync(SyncRequest {
                group_id: id("orders"),
                generation_id: joined.generation_id,
                member_id: joined.member_id.clone(),
                group_instance_id: None,
                protocol_type: None,
                protocol_name: None,
                assignments: vec![(joined.member_id.clone(), Bytes::new())],
            })
            .await;
        assert_eq!(synced.error, ERROR_NONE, "the group is stable");

        let (removals, _deletion) = coordinator.group_deletion(&[id("orders")]).await;
        assert_eq!(removals, [GroupRemoval::Live]);

        let commit = CommitRequest {
            generation_id: joined.generation_id,
            member_id: joined.member_id,
            ..standalone_commit("orders")
        };
        assert!(coordinator.validate_commit(&commit).await.is_ok());
    }

    /// A commit can wait between its check and the log, for example for Iggy's change log.
    #[tokio::test]
    async fn given_a_commit_that_waited_when_the_next_generation_formed_should_not_queue_it() {
        let coordinator = coordinator();
        let first = coordinator.join(&join_request("orders")).await;
        assert_eq!(
            coordinator.sync(leader_sync(&first)).await.error,
            ERROR_NONE
        );
        let old = CommitRequest {
            generation_id: first.generation_id,
            member_id: first.member_id.clone(),
            ..standalone_commit("orders")
        };
        assert!(coordinator.validate_commit(&old).await.is_ok());

        let next = coordinator.join(&rejoin(&first)).await;
        assert_eq!(next.generation_id, first.generation_id + 1);
        assert_eq!(coordinator.sync(leader_sync(&next)).await.error, ERROR_NONE);

        let mut queued = Vec::new();
        assert_eq!(
            coordinator.queue_commit(&old, || queued.push("old")).await,
            Err(ERROR_ILLEGAL_GENERATION)
        );
        let new = CommitRequest {
            generation_id: next.generation_id,
            ..old
        };
        assert_eq!(
            coordinator.queue_commit(&new, || queued.push("new")).await,
            Ok(())
        );
        assert_eq!(queued, ["new"]);
    }

    /// A home whose partition moves away during a store, as a release does. It answers `refusal`
    /// from then on.
    struct MovingHome {
        groups: GroupCoordinator,
        served: std::sync::atomic::AtomicBool,
        refusal: i16,
    }

    #[async_trait]
    impl GroupHome for MovingHome {
        fn serves(&self, _group_id: &str) -> Result<(), i16> {
            if self.served.load(std::sync::atomic::Ordering::Acquire) {
                Ok(())
            } else {
                Err(self.refusal)
            }
        }

        async fn store(&self, _group_id: &str, _snapshot: GroupSnapshot) -> Result<(), i16> {
            self.served
                .store(false, std::sync::atomic::Ordering::Release);
            self.groups.evict(|_| true).await;
            Ok(())
        }
    }

    /// `UNKNOWN_MEMBER_ID` would make the leader drop its id and rejoin, and the new coordinator
    /// would then wait a session timeout for the old id.
    #[tokio::test]
    async fn given_a_release_during_the_store_should_send_the_leader_to_the_new_coordinator() {
        let coordinator = coordinator();
        coordinator.set_home(Arc::new(MovingHome {
            groups: coordinator.clone(),
            served: std::sync::atomic::AtomicBool::new(true),
            refusal: ERROR_NOT_COORDINATOR,
        }));
        let joined = coordinator.join(&join_request("orders")).await;
        assert_eq!(joined.error, ERROR_NONE);

        let synced = coordinator
            .sync(SyncRequest {
                group_id: id("orders"),
                generation_id: joined.generation_id,
                member_id: joined.member_id.clone(),
                group_instance_id: None,
                protocol_type: None,
                protocol_name: None,
                assignments: vec![(joined.member_id, Bytes::new())],
            })
            .await;
        assert_eq!(synced.error, ERROR_NOT_COORDINATOR);
    }

    /// The Java consumer throws on `COORDINATOR_LOAD_IN_PROGRESS` in a `SyncGroup` answer. On
    /// `REBALANCE_IN_PROGRESS` it joins again.
    #[tokio::test]
    async fn given_a_group_that_loads_when_a_member_syncs_should_answer_rebalance_in_progress() {
        for loads_during_the_store in [false, true] {
            let coordinator = coordinator();
            let home = Arc::new(MovingHome {
                groups: coordinator.clone(),
                served: std::sync::atomic::AtomicBool::new(true),
                refusal: ERROR_COORDINATOR_LOAD_IN_PROGRESS,
            });
            coordinator.set_home(Arc::clone(&home) as Arc<dyn GroupHome>);
            let joined = coordinator.join(&join_request("orders")).await;
            assert_eq!(joined.error, ERROR_NONE);
            if !loads_during_the_store {
                home.served
                    .store(false, std::sync::atomic::Ordering::Release);
            }

            let synced = coordinator.sync(leader_sync(&joined)).await;

            assert_eq!(synced.error, ERROR_REBALANCE_IN_PROGRESS);
            assert_eq!(
                coordinator.join(&join_request("orders")).await.error,
                ERROR_COORDINATOR_LOAD_IN_PROGRESS,
                "clients retry a join on this code"
            );
        }
    }

    /// A request can wait for the lock while the gateway gives the group away. The group is then
    /// gone here, but its members keep their ids on the next coordinator. `UNKNOWN_MEMBER_ID` would
    /// make a consumer drop its id and start a rebalance there.
    #[tokio::test]
    async fn given_a_group_that_moves_away_when_requests_wait_for_the_lock_should_refuse_them() {
        for refusal in [ERROR_NOT_COORDINATOR, ERROR_COORDINATOR_LOAD_IN_PROGRESS] {
            let coordinator = coordinator();
            let home = Arc::new(MovingHome {
                groups: coordinator.clone(),
                served: std::sync::atomic::AtomicBool::new(true),
                refusal,
            });
            coordinator.set_home(Arc::clone(&home) as Arc<dyn GroupHome>);
            let member = coordinator.join(&join_request("orders")).await;
            assert_eq!(member.error, ERROR_NONE);

            let mut groups = coordinator.groups.lock().await;
            let requests = {
                let (coordinator, member) = (coordinator.clone(), member.clone());
                tokio::spawn(async move {
                    let commit = CommitRequest {
                        generation_id: member.generation_id,
                        member_id: member.member_id.clone(),
                        ..standalone_commit("orders")
                    };
                    let (first, again) = (join_request("orders"), rejoin(&member));
                    let leave = leave_of(&member);
                    tokio::join!(
                        heartbeat(&coordinator, &member),
                        coordinator.validate_commit(&commit),
                        coordinator.join(&first),
                        coordinator.join(&again),
                        coordinator.sync(leader_sync(&member)),
                        coordinator.leave(&leave),
                    )
                })
            };
            tokio::task::yield_now().await;
            home.served
                .store(false, std::sync::atomic::Ordering::Release);
            assert_eq!(state::evict(&mut groups, |_| true), 1);
            drop(groups);

            let (heartbeat, commit, joined, rejoined, synced, left) = requests.await.unwrap();
            assert_eq!(heartbeat, refusal);
            assert_eq!(commit.err(), Some(refusal));
            assert_eq!(joined.error, refusal);
            assert_eq!(rejoined.error, refusal);
            assert_eq!(rejoined.member_id, member.member_id);
            assert_eq!(left.error, refusal);
            let sync_refusal = if refusal == ERROR_COORDINATOR_LOAD_IN_PROGRESS {
                ERROR_REBALANCE_IN_PROGRESS
            } else {
                refusal
            };
            assert_eq!(synced.error, sync_refusal);
            assert!(
                coordinator.groups.lock().await.is_empty(),
                "a group that a join left here would hide the stored one from the next load"
            );
        }
    }

    #[tokio::test]
    async fn given_a_group_of_a_partition_that_stopped_when_listing_should_leave_it_out() {
        let coordinator = coordinator();
        let home = Arc::new(MovingHome {
            groups: coordinator.clone(),
            served: std::sync::atomic::AtomicBool::new(true),
            refusal: ERROR_NOT_COORDINATOR,
        });
        coordinator.set_home(Arc::clone(&home) as Arc<dyn GroupHome>);
        let member = coordinator.join(&join_request("orders")).await;
        assert_eq!(member.error, ERROR_NONE);
        assert_eq!(coordinator.list_groups().await.len(), 1);

        home.served
            .store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(coordinator.list_groups().await.len(), 0);
    }

    /// A home that keeps each stored snapshot, and refuses stores once told to.
    #[derive(Default)]
    struct KeepingHome {
        stored: std::sync::Mutex<Vec<GroupSnapshot>>,
        refusal: std::sync::Mutex<Option<i16>>,
    }

    #[async_trait]
    impl GroupHome for KeepingHome {
        fn serves(&self, _group_id: &str) -> Result<(), i16> {
            Ok(())
        }

        async fn store(&self, _group_id: &str, snapshot: GroupSnapshot) -> Result<(), i16> {
            let refusal = *self.refusal.lock().unwrap();
            if let Some(refusal) = refusal {
                return Err(refusal);
            }
            self.stored.lock().unwrap().push(snapshot);
            Ok(())
        }
    }

    /// One static member, `Stable` with its assignment stored.
    async fn stable_static_member(coordinator: &GroupCoordinator) -> (JoinRequest, JoinResult) {
        let join = JoinRequest {
            group_instance_id: Some(id("i-1")),
            ..join_request("orders")
        };
        let joined = coordinator.join(&join).await;
        assert_eq!(joined.error, ERROR_NONE);
        let synced = coordinator
            .sync(SyncRequest {
                group_id: id("orders"),
                generation_id: joined.generation_id,
                member_id: joined.member_id.clone(),
                group_instance_id: Some(id("i-1")),
                protocol_type: None,
                protocol_name: None,
                assignments: vec![(joined.member_id.clone(), Bytes::from_static(b"blob"))],
            })
            .await;
        assert_eq!(synced.error, ERROR_NONE);
        (join, joined)
    }

    #[tokio::test]
    async fn given_a_static_member_returning_to_a_stable_group_should_answer_after_the_store() {
        let coordinator = coordinator();
        let home = Arc::new(KeepingHome::default());
        coordinator.set_home(Arc::clone(&home) as Arc<dyn GroupHome>);
        let (join, joined) = stable_static_member(&coordinator).await;

        let returned = coordinator.join(&join).await;

        assert_eq!(returned.error, ERROR_NONE);
        assert_ne!(returned.member_id, joined.member_id);
        let stored = home.stored.lock().unwrap().last().cloned();
        let last = &stored.expect("the takeover is stored").members[0];
        assert_eq!(last.member_id, returned.member_id.as_str());
        assert_eq!(last.assignment, Bytes::from_static(b"blob"));
    }

    #[tokio::test]
    async fn given_a_static_takeover_whose_store_fails_should_keep_the_old_member() {
        let coordinator = coordinator();
        let home = Arc::new(KeepingHome::default());
        coordinator.set_home(Arc::clone(&home) as Arc<dyn GroupHome>);
        let (join, joined) = stable_static_member(&coordinator).await;
        *home.refusal.lock().unwrap() = Some(ERROR_NOT_COORDINATOR);

        let refused = coordinator.join(&join).await;

        assert_eq!(refused.error, ERROR_NOT_COORDINATOR);
        assert_eq!(
            coordinator
                .heartbeat(
                    &id("orders"),
                    joined.generation_id,
                    &joined.member_id,
                    Some(&id("i-1")),
                )
                .await,
            ERROR_NONE
        );
    }

    /// A home that confirmed its groups `behind` ago, as when its reads of the log hang. It confirms
    /// them again only while Iggy `answers`.
    #[derive(Default)]
    struct LaggingHome {
        behind: std::sync::Mutex<Duration>,
        answers: std::sync::atomic::AtomicBool,
    }

    impl LaggingHome {
        fn lag(&self, behind: Duration) {
            *self.behind.lock().unwrap() = behind;
        }

        fn answer(&self) {
            self.answers
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[async_trait]
    impl GroupHome for LaggingHome {
        fn serves(&self, _group_id: &str) -> Result<(), i16> {
            Ok(())
        }

        fn confirmed_within(&self, _group_id: &str, limit: Duration) -> bool {
            *self.behind.lock().unwrap() <= limit
        }

        async fn confirm(
            &self,
            _group_id: &str,
            _since: Instant,
            deadline: Instant,
        ) -> Result<(), i16> {
            if self.answers.load(std::sync::atomic::Ordering::Relaxed) {
                return Ok(());
            }
            tokio::time::sleep_until(deadline).await;
            Err(ERROR_NOT_COORDINATOR)
        }

        async fn store(&self, _group_id: &str, _snapshot: GroupSnapshot) -> Result<(), i16> {
            Ok(())
        }
    }

    /// The one member of a group on a [`LaggingHome`], with its assignment.
    async fn lagging_member(
        request: &JoinRequest,
    ) -> (GroupCoordinator, Arc<LaggingHome>, JoinResult) {
        let coordinator = coordinator();
        let home = Arc::new(LaggingHome::default());
        coordinator.set_home(Arc::clone(&home) as Arc<dyn GroupHome>);
        let member = coordinator.join(request).await;
        assert_eq!(
            coordinator.sync(leader_sync(&member)).await.error,
            ERROR_NONE
        );
        (coordinator, home, member)
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_home_behind_by_over_half_a_session_when_members_heartbeat_should_refuse_them()
    {
        let (coordinator, home, member) = lagging_member(&join_request("orders")).await;
        let stranger = JoinResult {
            member_id: id("stranger"),
            ..JoinResult::error(ERROR_NONE, StrBytes::new())
        };

        home.lag(Duration::from_secs(5));
        assert_eq!(heartbeat(&coordinator, &member).await, ERROR_NONE);

        home.lag(Duration::from_secs(6));
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_secs(4)).await;
            assert_eq!(
                heartbeat(&coordinator, &member).await,
                ERROR_NOT_COORDINATOR
            );
        }
        assert_eq!(
            heartbeat(&coordinator, &stranger).await,
            ERROR_NOT_COORDINATOR,
            "the gateway that took the group over can know this member"
        );

        home.lag(Duration::ZERO);
        assert_eq!(
            heartbeat(&coordinator, &member).await,
            ERROR_NONE,
            "the refused heartbeats kept the session of 10 s"
        );
        assert_eq!(
            heartbeat(&coordinator, &stranger).await,
            ERROR_UNKNOWN_MEMBER_ID
        );
    }

    /// The gateway that took the group over can end a rebalance without this member after 2 s, long
    /// before the end of its session.
    #[tokio::test(start_paused = true)]
    async fn given_a_rebalance_shorter_than_the_session_when_a_home_is_behind_should_refuse_sooner()
    {
        let join = JoinRequest {
            session_timeout: Duration::from_secs(30),
            rebalance_timeout: Duration::from_secs(2),
            ..join_request("orders")
        };
        let (coordinator, home, member) = lagging_member(&join).await;

        home.lag(Duration::from_secs(1));
        assert_eq!(heartbeat(&coordinator, &member).await, ERROR_NONE);

        home.lag(Duration::from_millis(1_001));
        assert_eq!(
            heartbeat(&coordinator, &member).await,
            ERROR_NOT_COORDINATOR
        );

        home.answer();
        assert_eq!(
            heartbeat(&coordinator, &member).await,
            ERROR_NONE,
            "Iggy shows that no other gateway took the group"
        );
    }

    /// The gateway that took the group over keeps the member, so only a leave there frees its
    /// partitions.
    #[tokio::test(start_paused = true)]
    async fn given_a_group_that_the_home_cannot_confirm_when_a_member_leaves_should_keep_it() {
        let (coordinator, home, member) = lagging_member(&join_request("orders")).await;

        let refused = coordinator.leave(&leave_of(&member)).await;
        assert_eq!(refused.error, ERROR_NOT_COORDINATOR);
        assert!(refused.members.is_empty());
        assert_eq!(heartbeat(&coordinator, &member).await, ERROR_NONE);

        home.answer();
        let left = coordinator.leave(&leave_of(&member)).await;
        assert_eq!(
            (left.error, left.members[0].error),
            (ERROR_NONE, ERROR_NONE)
        );
        assert_eq!(
            heartbeat(&coordinator, &member).await,
            ERROR_UNKNOWN_MEMBER_ID
        );
    }

    /// Ends one store of a [`HeldHome`] with the answer it is given.
    type HeldStore = oneshot::Sender<Result<(), i16>>;

    /// A home whose stores run until the test ends them, each on its own.
    struct HeldHome(mpsc::UnboundedSender<HeldStore>);

    #[async_trait]
    impl GroupHome for HeldHome {
        fn serves(&self, _group_id: &str) -> Result<(), i16> {
            Ok(())
        }

        async fn store(&self, _group_id: &str, _snapshot: GroupSnapshot) -> Result<(), i16> {
            let (end, ended) = oneshot::channel();
            self.0.send(end).unwrap();
            ended.await.unwrap()
        }
    }

    /// A coordinator on a [`HeldHome`], and its stores in the order they start.
    fn coordinator_with_held_stores() -> (GroupCoordinator, mpsc::UnboundedReceiver<HeldStore>) {
        let coordinator = coordinator();
        let (started, stores) = mpsc::unbounded_channel();
        coordinator.set_home(Arc::new(HeldHome(started)));
        (coordinator, stores)
    }

    fn spawn_sync(coordinator: &GroupCoordinator, request: SyncRequest) -> JoinHandle<SyncResult> {
        let coordinator = coordinator.clone();
        tokio::spawn(async move { coordinator.sync(request).await })
    }

    fn spawn_join(coordinator: &GroupCoordinator, request: JoinRequest) -> JoinHandle<JoinResult> {
        let coordinator = coordinator.clone();
        tokio::spawn(async move { coordinator.join(&request).await })
    }

    fn static_join() -> JoinRequest {
        JoinRequest {
            group_instance_id: Some(id("i-b")),
            ..join_request("orders")
        }
    }

    fn rejoin(member: &JoinResult) -> JoinRequest {
        JoinRequest {
            member_id: member.member_id.clone(),
            ..join_request("orders")
        }
    }

    fn leave_of(member: &JoinResult) -> LeaveRequest {
        LeaveRequest {
            group_id: id("orders"),
            members: vec![LeavingMember {
                member_id: member.member_id.clone(),
                group_instance_id: None,
            }],
        }
    }

    async fn heartbeat(coordinator: &GroupCoordinator, member: &JoinResult) -> i16 {
        coordinator
            .heartbeat(&id("orders"), member.generation_id, &member.member_id, None)
            .await
    }

    /// A leader and the static member `i-b`, joined in one generation that the leader did not sync.
    async fn joined_pair(coordinator: &GroupCoordinator) -> (JoinResult, JoinResult) {
        joined_with(coordinator, static_join()).await
    }

    /// A leader and the member of `follower`, joined in one generation that the leader did not sync.
    async fn joined_with(
        coordinator: &GroupCoordinator,
        follower: JoinRequest,
    ) -> (JoinResult, JoinResult) {
        let first = coordinator.join(&join_request("orders")).await;
        let follower = spawn_join(coordinator, follower);
        tokio::task::yield_now().await;
        let leader = coordinator.join(&rejoin(&first)).await;
        let follower = follower.await.unwrap();
        assert_eq!((leader.error, follower.error), (ERROR_NONE, ERROR_NONE));
        assert_eq!(leader.generation_id, follower.generation_id);
        assert_eq!(leader.members.len(), 2, "the leader has the roster");
        (leader, follower)
    }

    /// [`joined_pair`] in `Stable`, with the assignments that [`leader_sync`] gives.
    async fn stable_pair(
        coordinator: &GroupCoordinator,
        stores: &mut mpsc::UnboundedReceiver<HeldStore>,
    ) -> (JoinResult, JoinResult) {
        let (leader, follower) = joined_pair(coordinator).await;
        let leader_answer = spawn_sync(coordinator, leader_sync(&leader));
        stores.recv().await.unwrap().send(Ok(())).unwrap();
        assert_eq!(leader_answer.await.unwrap().error, ERROR_NONE);
        let synced = coordinator.sync(follower_sync(&follower)).await;
        assert_eq!(synced.assignment, assignment_of(&follower.member_id));
        (leader, follower)
    }

    /// An append to the log may take longer than the shortest session. The leader sends no
    /// heartbeat meanwhile.
    #[tokio::test(start_paused = true)]
    async fn given_a_store_that_outlasts_the_session_when_it_ends_should_answer_leader_and_follower()
     {
        let (coordinator, mut stores) = coordinator_with_held_stores();
        let (leader, follower) = joined_pair(&coordinator).await;
        let leader_answer = spawn_sync(&coordinator, leader_sync(&leader));
        let store = stores.recv().await.unwrap();
        let follower_answer = spawn_sync(&coordinator, follower_sync(&follower));

        tokio::time::sleep(Duration::from_secs(11)).await;
        store.send(Ok(())).unwrap();

        assert_eq!(leader_answer.await.unwrap().error, ERROR_NONE);
        let synced = follower_answer.await.unwrap();
        assert_eq!(synced.error, ERROR_NONE);
        assert_eq!(synced.assignment, assignment_of(&follower.member_id));
        assert_eq!(heartbeat(&coordinator, &leader).await, ERROR_NONE);
        assert_eq!(heartbeat(&coordinator, &follower).await, ERROR_NONE);
    }

    /// The end of the store wakes the leader first, so a request that is already queued can open the
    /// next rebalance before the follower runs again. The follower lost its connection and synced
    /// again on a new one, and nothing tells its first request that the client is gone.
    #[tokio::test]
    async fn given_a_stored_generation_when_the_leader_leaves_first_should_answer_the_follower() {
        let (coordinator, mut stores) = coordinator_with_held_stores();
        let (leader, follower) = joined_pair(&coordinator).await;
        let leader_answer = spawn_sync(&coordinator, leader_sync(&leader));
        let store = stores.recv().await.unwrap();
        let follower_answers = [(); 2].map(|()| spawn_sync(&coordinator, follower_sync(&follower)));
        tokio::task::yield_now().await;

        store.send(Ok(())).unwrap();
        let leaving = {
            let coordinator = coordinator.clone();
            let leave = leave_of(&leader);
            tokio::spawn(async move { coordinator.leave(&leave).await })
        };

        assert_eq!(leader_answer.await.unwrap().error, ERROR_NONE);
        assert_eq!(leaving.await.unwrap().members[0].error, ERROR_NONE);
        for answer in follower_answers {
            let synced = answer.await.unwrap();
            assert_eq!(synced.error, ERROR_NONE);
            assert_eq!(synced.assignment, assignment_of(&follower.member_id));
        }
        assert_eq!(
            heartbeat(&coordinator, &follower).await,
            ERROR_REBALANCE_IN_PROGRESS
        );
    }

    /// Nothing ticks a group whose only member waits for the store, so its session ends unnoticed.
    /// The end of the store starts it again.
    #[tokio::test(start_paused = true)]
    async fn given_a_refused_store_that_outlasts_the_session_should_keep_the_leader_a_member() {
        let (coordinator, mut stores) = coordinator_with_held_stores();
        let leader = coordinator.join(&join_request("orders")).await;
        let answer = spawn_sync(&coordinator, leader_sync(&leader));
        let store = stores.recv().await.unwrap();

        tokio::time::sleep(Duration::from_secs(11)).await;
        assert_eq!(coordinator.list_groups().await.len(), 1);
        store.send(Err(ERROR_COORDINATOR_NOT_AVAILABLE)).unwrap();

        assert_eq!(answer.await.unwrap().error, ERROR_COORDINATOR_NOT_AVAILABLE);
        assert_eq!(
            coordinator.join(&rejoin(&leader)).await.error,
            ERROR_NONE,
            "the leader keeps its member id"
        );
    }

    /// A group that empties and forms again starts at generation 1 again, so the store that its
    /// first leader left behind names the generation that the next leader stores.
    #[tokio::test]
    async fn given_a_store_left_behind_when_the_group_forms_again_should_not_complete_its_generation()
     {
        let refused = Err(ERROR_COORDINATOR_NOT_AVAILABLE);
        for (left_behind, own) in [(Ok(()), Ok(())), (Ok(()), refused), (refused, Ok(()))] {
            let (coordinator, mut stores) = coordinator_with_held_stores();
            let departed = coordinator.join(&join_request("orders")).await;
            let departed_answer = spawn_sync(&coordinator, leader_sync(&departed));
            let first_store = stores.recv().await.unwrap();
            let left = coordinator.leave(&leave_of(&departed)).await;
            assert_eq!(left.members[0].error, ERROR_NONE);
            let leader = coordinator.join(&join_request("orders")).await;
            assert_eq!(leader.generation_id, departed.generation_id);
            let leader_answer = spawn_sync(&coordinator, leader_sync(&leader));
            let second_store = stores.recv().await.unwrap();

            first_store.send(left_behind).unwrap();
            assert_eq!(
                departed_answer.await.unwrap().error,
                ERROR_UNKNOWN_MEMBER_ID
            );
            assert_eq!(
                coordinator.list_groups().await[0].state,
                GROUP_STATE_COMPLETING_REBALANCE,
                "the group waits for its own store"
            );

            second_store.send(own).unwrap();
            let synced = leader_answer.await.unwrap();
            assert_eq!(synced.error, own.err().unwrap_or(ERROR_NONE));
            if own.is_ok() {
                assert_eq!(synced.assignment, assignment_of(&leader.member_id));
            }
        }
    }

    /// A static member that comes back keeps its assignment, without a rebalance, however long the
    /// store of its new member id takes.
    #[tokio::test(start_paused = true)]
    async fn given_a_static_takeover_whose_store_outlasts_the_session_should_not_rebalance() {
        let (coordinator, mut stores) = coordinator_with_held_stores();
        let (leader, follower) = stable_pair(&coordinator, &mut stores).await;
        let returning = spawn_join(&coordinator, static_join());
        let store = stores.recv().await.unwrap();

        for _ in 0..4 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert_eq!(heartbeat(&coordinator, &leader).await, ERROR_NONE);
        }
        store.send(Ok(())).unwrap();

        let returned = returning.await.unwrap();
        assert_eq!(returned.error, ERROR_NONE);
        assert_eq!(returned.generation_id, follower.generation_id);
        let synced = coordinator.sync(follower_sync(&returned)).await;
        assert_eq!(synced.assignment, assignment_of(&follower.member_id));
        assert_eq!(heartbeat(&coordinator, &leader).await, ERROR_NONE);
    }

    /// The rebalance timeout is shorter than the store takes, so a generation forms with the new
    /// member id in the leader's roster before the store is refused. The old id must not come back:
    /// the leader's assignment would find no member, and nobody would consume those partitions.
    #[tokio::test(start_paused = true)]
    async fn given_a_generation_formed_before_a_takeover_is_refused_should_assign_to_the_member() {
        let (coordinator, mut stores) = coordinator_with_held_stores();
        let (leader, _) = stable_pair(&coordinator, &mut stores).await;
        let refused = spawn_join(&coordinator, static_join());
        let takeover = stores.recv().await.unwrap();

        let formed = coordinator.join(&rejoin(&leader)).await;
        assert_eq!(formed.generation_id, leader.generation_id + 1);
        takeover.send(Err(ERROR_COORDINATOR_NOT_AVAILABLE)).unwrap();
        assert_eq!(
            refused.await.unwrap().error,
            ERROR_COORDINATOR_NOT_AVAILABLE
        );
        let leader_answer = spawn_sync(&coordinator, leader_sync(&formed));
        stores.recv().await.unwrap().send(Ok(())).unwrap();
        assert_eq!(leader_answer.await.unwrap().error, ERROR_NONE);

        let returning = spawn_join(&coordinator, static_join());
        stores.recv().await.unwrap().send(Ok(())).unwrap();
        let returned = returning.await.unwrap();
        assert_eq!(returned.error, ERROR_NONE);
        let synced = coordinator.sync(follower_sync(&returned)).await;

        let assigned = formed
            .members
            .iter()
            .find(|member| member.group_instance_id.is_some())
            .expect("an absent static member stays in the roster");
        assert_eq!(synced.error, ERROR_NONE);
        assert_eq!(synced.assignment, assignment_of(&assigned.member_id));
    }

    #[tokio::test]
    async fn given_group_ids_should_name_those_without_a_group_here() {
        let coordinator = coordinator();
        assert_eq!(
            coordinator.join(&join_request("orders")).await.error,
            ERROR_NONE
        );
        assert_eq!(
            coordinator
                .absent(vec!["orders".to_string(), "payments".to_string()])
                .await,
            ["payments"]
        );
    }

    /// The first join of a member that must claim its id first. The answer carries that id.
    async fn pending_member(coordinator: &GroupCoordinator, group: &str) -> StrBytes {
        let first = JoinRequest {
            require_known_member_id: true,
            ..join_request(group)
        };
        let pending = coordinator.join(&first).await;
        assert_eq!(pending.error, ERROR_MEMBER_ID_REQUIRED);
        pending.member_id
    }

    fn claim(group: &str, member_id: StrBytes) -> JoinRequest {
        JoinRequest {
            member_id,
            require_known_member_id: true,
            ..join_request(group)
        }
    }

    /// Kafka changes nothing on a `DeleteGroups` that fails, so an id that waits to join still
    /// joins after a deletion that removed nothing.
    #[tokio::test]
    async fn given_a_deletion_that_ends_without_removing_should_keep_the_ids_that_wait_to_join() {
        let coordinator = coordinator();
        let member_id = pending_member(&coordinator, "orders").await;

        let (removals, deletion) = coordinator.group_deletion(&[id("orders")]).await;
        assert_eq!(removals, [GroupRemoval::Empty]);
        drop(deletion);

        assert_eq!(
            coordinator.join(&claim("orders", member_id)).await.error,
            ERROR_NONE
        );
    }

    #[tokio::test]
    async fn given_a_deletion_whose_offsets_went_should_remove_the_ids_that_wait_to_join() {
        let coordinator = coordinator();
        let member_id = pending_member(&coordinator, "orders").await;

        let (_, deletion) = coordinator.group_deletion(&[id("orders")]).await;
        coordinator.remove_empty(&[id("orders")]).await;
        drop(deletion);

        assert_eq!(
            coordinator.join(&claim("orders", member_id)).await.error,
            ERROR_UNKNOWN_MEMBER_ID,
            "the client joins again from scratch"
        );
    }

    /// A member that joined during `OffsetDelete` could subscribe to a topic whose offsets go.
    #[tokio::test]
    async fn given_an_offset_deletion_that_runs_should_refuse_joins_of_the_group() {
        let coordinator = coordinator();
        let (deletable, deletion) = coordinator.offset_deletion(&id("orders")).await;
        assert_eq!(deletable, OffsetDeletion::Absent);

        assert_eq!(
            coordinator.join(&join_request("orders")).await.error,
            ERROR_COORDINATOR_LOAD_IN_PROGRESS
        );

        drop(deletion);
        assert_eq!(
            coordinator.join(&join_request("orders")).await.error,
            ERROR_NONE
        );
    }

    /// The rebalance opened before the deletion, and it goes on without the members that do not join
    /// by its deadline.
    #[tokio::test(start_paused = true)]
    async fn given_an_offset_deletion_that_outlasts_a_rebalance_should_take_an_unchanged_rejoin() {
        for restarted in [false, true] {
            let coordinator = coordinator();
            let member = if restarted {
                static_join()
            } else {
                join_request("orders")
            };
            let (leader, follower) = joined_with(&coordinator, member.clone()).await;
            for sync in [leader_sync(&leader), follower_sync(&follower)] {
                assert_eq!(coordinator.sync(sync).await.error, ERROR_NONE);
            }
            let leader_answer = spawn_join(&coordinator, rejoin(&leader));
            tokio::task::yield_now().await;
            let (_, deletion) = coordinator.offset_deletion(&id("orders")).await;

            let retry = if restarted { member } else { rejoin(&follower) };
            tokio::time::sleep(Duration::from_secs(9)).await;
            let rejoined = coordinator.join(&retry).await;

            assert_eq!(rejoined.error, ERROR_NONE);
            assert_eq!(rejoined.generation_id, follower.generation_id + 1);
            assert_eq!(
                leader_answer.await.unwrap().members.len(),
                2,
                "one generation takes both members"
            );
            drop(deletion);
        }
    }

    /// The follower joins again without a pause, but sends no heartbeat, as the Java consumer does.
    /// It subscribes to other topics now, so the deletion refuses each of those joins.
    #[tokio::test(start_paused = true)]
    async fn given_an_offset_deletion_that_outlasts_a_session_should_keep_the_member_that_rejoins()
    {
        for restarted in [false, true] {
            let coordinator = coordinator();
            let (leader, follower) = joined_pair(&coordinator).await;
            for sync in [leader_sync(&leader), follower_sync(&follower)] {
                assert_eq!(coordinator.sync(sync).await.error, ERROR_NONE);
            }
            let patient = JoinRequest {
                rebalance_timeout: Duration::from_mins(1),
                ..rejoin(&leader)
            };
            let leader_answer = spawn_join(&coordinator, patient);
            tokio::task::yield_now().await;
            let (_, deletion) = coordinator.offset_deletion(&id("orders")).await;

            let unchanged = if restarted {
                static_join()
            } else {
                rejoin(&follower)
            };
            let topics = Bytes::from_static(b"other topics");
            let retry = JoinRequest {
                protocols: vec![(StrBytes::from_static_str("range"), topics)],
                ..unchanged
            };
            for _ in 0..4 {
                tokio::time::sleep(Duration::from_secs(3)).await;
                assert_eq!(
                    coordinator.join(&retry).await.error,
                    ERROR_COORDINATOR_LOAD_IN_PROGRESS
                );
            }
            drop(deletion);

            let rejoined = coordinator.join(&retry).await;
            assert_eq!(rejoined.error, ERROR_NONE);
            assert_eq!(rejoined.generation_id, follower.generation_id + 1);
            assert_eq!(
                leader_answer.await.unwrap().members.len(),
                2,
                "one generation takes both members"
            );
        }
    }

    /// A deletion can list every topic. On an admin client's connection no member waits behind
    /// it, so it may take longer there than an offset call may on a member's connection.
    #[tokio::test]
    async fn given_a_connection_without_a_member_a_deletion_should_hold_it_longer() {
        let coordinator = coordinator();
        let joined = coordinator.join(&join_request("orders")).await;
        let member = GroupMember {
            group_id: id("orders"),
            member_id: joined.member_id,
        };

        assert_eq!(
            coordinator.deletion_hold(None).await,
            GroupCoordinatorConfig::default().deletion_hold
        );
        assert_eq!(
            coordinator.deletion_hold(Some(&member)).await,
            coordinator.offset_hold(Some(&member)).await
        );
    }

    #[test]
    fn given_a_decoded_sync_when_normalizing_should_not_point_into_the_frame() {
        let frame = Bytes::from_static(b"g m consumer range f blob");
        let text = |range| StrBytes::from_utf8(frame.slice(range)).unwrap();
        let request = SyncGroupRequest::default()
            .with_group_id(GroupId(text(0..1)))
            .with_member_id(text(2..3))
            .with_protocol_type(Some(text(4..12)))
            .with_protocol_name(Some(text(13..18)))
            .with_assignments(vec![
                SyncGroupRequestAssignment::default()
                    .with_member_id(text(19..20))
                    .with_assignment(frame.slice(21..25)),
            ]);

        let normalized = SyncRequest::from(&request);

        let within = |ptr: *const u8| frame.as_ptr_range().contains(&ptr);
        let (member_id, assignment) = &normalized.assignments[0];
        let pointers = [
            normalized.group_id.as_ptr(),
            normalized.member_id.as_ptr(),
            normalized.protocol_type.as_ref().unwrap().as_ptr(),
            normalized.protocol_name.as_ref().unwrap().as_ptr(),
            member_id.as_ptr(),
            assignment.as_ptr(),
        ];
        assert!(pointers.into_iter().all(|ptr| !within(ptr)));
    }
}
