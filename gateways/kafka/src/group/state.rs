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

//! Synchronous state machine behind [`crate::group::GroupCoordinator`].
//!
//! Every entry point takes the whole group map, a config, and `now`, and returns either a
//! response or a deadline to park until. Nothing here allocates a future or touches a clock, so
//! the protocol rules are testable without a runtime and the coordinator's lock is never held
//! across an `.await`.
//!
//! A group with no joined members is reported as Kafka's `Empty`. One with neither members nor
//! pending member ids is dropped. Its offsets stay in Iggy, and the `ListGroups` and
//! `DescribeGroups` handlers report it as `Empty` from there.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::protocol::StrBytes;
use tokio::sync::watch;
use tokio::time::Instant;
use uuid::Uuid;

use crate::group::{
    CONSUMER_PROTOCOL_TYPE, CommitRequest, DESCRIBE_RESPONSE_TOO_LARGE,
    GROUP_STATE_COMPLETING_REBALANCE, GROUP_STATE_EMPTY, GROUP_STATE_PREPARING_REBALANCE,
    GROUP_STATE_STABLE, GroupCoordinatorConfig, GroupDescription, GroupListing, GroupMember,
    GroupRemoval, GroupSnapshot, JoinRequest, JoinResult, JoinedMember, LeaveRequest, LeaveResult,
    LeavingMember, LeftMember, MemberDescription, MemberSnapshot, OFFSETS_ONLY_PROTOCOL_TYPE,
    OffsetDeletion, Subscribed, SyncRequest, SyncResult, owned_str,
};
use crate::observability::GroupCensus;
use crate::protocol::api::{
    API_KEY_DESCRIBE_GROUPS, ERROR_COORDINATOR_NOT_AVAILABLE, ERROR_FENCED_INSTANCE_ID,
    ERROR_GROUP_MAX_SIZE_REACHED, ERROR_ILLEGAL_GENERATION, ERROR_INCONSISTENT_GROUP_PROTOCOL,
    ERROR_INVALID_GROUP_ID, ERROR_INVALID_REQUEST, ERROR_INVALID_SESSION_TIMEOUT,
    ERROR_MEMBER_ID_REQUIRED, ERROR_NONE, ERROR_REBALANCE_IN_PROGRESS, ERROR_UNKNOWN_MEMBER_ID,
    ERROR_UNKNOWN_SERVER_ERROR,
};
use crate::protocol::dedup::dedup_first_seen;
use crate::protocol::header::response_header_version;
use crate::protocol::wire_len::{kafka_compact_prefix, kafka_string_len};

/// An Iggy name caps at 255 bytes and a Kafka group's offset key is `kafka.cg.<group>`, so a
/// group id this gateway admits must leave room for that prefix (`docs/OFFSET_STORAGE.md`).
pub const MAX_GROUP_ID_BYTES: usize = 246;

/// Whether every group API admits `group_id`.
///
/// A longer one than [`MAX_GROUP_ID_BYTES`] cannot name its offsets in Iggy. Kafka refuses an
/// empty one only in the membership APIs, and accepts it in `OffsetCommit` and `OffsetFetch` for
/// old clients. This gateway refuses it in every API.
#[must_use]
pub const fn is_valid_group_id(group_id: &str) -> bool {
    !group_id.is_empty() && group_id.len() <= MAX_GROUP_ID_BYTES
}

/// Protocol selection is polynomial in this count under the coordinator lock. Stock clients list
/// one or two assignors.
pub const MAX_PROTOCOLS_PER_MEMBER: usize = 16;

/// Legacy Kafka strings are an `i16` length. `DescribeGroups` v0-v4 and `ListGroups` v0-v2 encode
/// `member_id` and (from v4) `group_instance_id` that way, and `kafka-protocol` refuses anything
/// longer instead of writing it.
const MAX_LEGACY_STRING_BYTES: usize = i16::MAX as usize;

/// `protocol_type` is stored on the group and echoed by every `ListGroups` row. `i16::MAX` would
/// let a few hundred pending-only joins pin 32 KiB types that sort ahead of real groups and fill
/// the list response. 255 covers `consumer` and any stock protocol name.
const MAX_PROTOCOL_TYPE_BYTES: usize = 255;

/// `generate_member_id` appends `-{uuid}`. A UUID's display form is 36 bytes, so the prefix has
/// to leave this much room or the id itself will not fit a legacy string.
const MEMBER_ID_SUFFIX_BYTES: usize = 1 + 36;

/// Cap on the `client_id` that a member keeps.
///
/// Kafka sets none, but a header can carry 32 KiB, and every member keeps the id twice: as its
/// client id, and as the start of its member id. Stock clients send well under 1 KiB, a Kafka
/// Streams thread included.
pub const MAX_CLIENT_ID_BYTES: usize = 1024;

const _: () = assert!(MAX_CLIENT_ID_BYTES + MEMBER_ID_SUFFIX_BYTES <= MAX_LEGACY_STRING_BYTES);

/// Prefix for a generated member id when the client sent no `group_instance_id` and no
/// `client_id`.
const DEFAULT_MEMBER_PREFIX: &str = "member";

/// Floor on how long a parked waiter sleeps. Every deadline a tick leaves behind is strictly in
/// the future, so this only guards against a future rule that forgets to maintain that and turns
/// a park into a spin.
const MIN_PARK: Duration = Duration::from_millis(1);

pub type Groups = HashMap<StrBytes, GroupState>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    PreparingRebalance,
    CompletingRebalance,
    Stable,
}

impl Phase {
    const fn as_kafka_state(self) -> &'static str {
        match self {
            Self::PreparingRebalance => GROUP_STATE_PREPARING_REBALANCE,
            Self::CompletingRebalance => GROUP_STATE_COMPLETING_REBALANCE,
            Self::Stable => GROUP_STATE_STABLE,
        }
    }
}

/// Outcome of one state-machine step: answer now, or park until `wake_at` and hold `waiting`
/// until the resume step ran.
pub enum Step<T> {
    Respond(T),
    Wait {
        member_id: StrBytes,
        waiting: Waiting,
        wake_at: Instant,
    },
}

/// Held by a request for as long as its member waits for the answer, on a barrier or on a store in
/// the coordinator log.
///
/// A connection serves one request at a time, so the member cannot send a heartbeat meanwhile, and
/// its session must not end. The member shares the count, so a request that is cancelled stops
/// waiting without a call. It is cloned only under the coordinator's lock, so a tick sees every
/// request that waits.
#[derive(Clone, Default)]
pub struct Waiting(Arc<()>);

/// Outcome of one `JoinGroup` step when the coordinator log keeps the groups.
pub enum JoinStep {
    Step(Step<JoinResult>),
    /// A static member took its instance id over in `Stable`, under a new member id, and keeps
    /// the assignment in effect. Store this state, then call [`finish_replacement`]: a takeover
    /// of the group before the store would restore the old member id and fence the member. Kafka
    /// stores this case too (`updateStaticMemberThenRebalanceOrCompleteJoin`).
    Store(GroupSnapshot, Replacement),
}

/// What [`finish_replacement`] needs to answer a replaced static member, or to put the member it
/// replaced back.
pub struct Replacement {
    generation_id: i32,
    instance_id: StrBytes,
    old_member_id: StrBytes,
    new_member_id: StrBytes,
    previous_leader: StrBytes,
    supports_skip_assignment: bool,
    previous: Box<PreviousJoin>,
    /// Held until the member is answered.
    _waiting: Waiting,
}

/// What a join changes on a member, as it was before.
struct PreviousJoin {
    client_id: StrBytes,
    client_host: StrBytes,
    session_timeout: Duration,
    rebalance_timeout: Duration,
    protocols: Vec<(StrBytes, Bytes)>,
}

/// Outcome of one `SyncGroup` step when the coordinator log keeps the groups.
pub enum SyncStep {
    Step(Step<SyncResult>),
    /// The leader's sync completes the generation. Store this state, then call
    /// [`finish_store`], and hold the leader's [`Waiting`] until then. The group stays
    /// `CompletingRebalance` meanwhile, so no member learns its assignment before the state is
    /// stored.
    Store(GroupSnapshot, Waiting),
}

/// What one `LeaveGroup` removed, which decides how the group reacts afterwards.
#[derive(Default)]
struct Departures {
    members: bool,
    pending: bool,
}

pub struct Member {
    group_instance_id: Option<StrBytes>,
    /// The `client_id` and `client_host` of the connection that the member last joined through.
    client_id: StrBytes,
    client_host: StrBytes,
    session_timeout: Duration,
    rebalance_timeout: Duration,
    protocols: Vec<(StrBytes, Bytes)>,
    assignment: Bytes,
    session_deadline: Instant,
    /// Shared with each request of this member that waits for its answer.
    waiting: Waiting,
    /// Has this member rejoined in the rebalance currently being prepared?
    rejoined: bool,
    /// Has this member sent `SyncGroup` in the current generation?
    synced: bool,
    /// Taken by the member's own parked `JoinGroup` handler. Snapshotting the answer at join
    /// completion means a rebalance that starts before the waiter wakes cannot change what the
    /// member is told about the generation it just completed.
    join_response: Option<JoinResult>,
    /// The answer to each `SyncGroup` of this member that waits, set when the leader's sync
    /// completes the generation, and dropped when the next generation forms. Never taken: a
    /// follower that lost its connection syncs again on a new one, and the first request still
    /// waits here.
    sync_response: Option<SyncResult>,
}

/// Copy what a member keeps out of the request frame.
///
/// `StrBytes` and `Bytes` are refcounted views, so retaining them verbatim keeps the whole frame
/// alive: a member whose counted metadata is a few hundred bytes can pin megabytes. Copying costs
/// one allocation per protocol on a control-plane path, and bounds what a member actually retains
/// to what the caps actually measure.
fn retained_protocols(protocols: &[(StrBytes, Bytes)]) -> Vec<(StrBytes, Bytes)> {
    protocols
        .iter()
        .map(|(name, metadata)| (owned_str(name), Bytes::copy_from_slice(metadata)))
        .collect()
}

impl Member {
    fn new(request: &JoinRequest, now: Instant, max_rebalance_timeout: Duration) -> Self {
        Self {
            group_instance_id: request.group_instance_id.as_ref().map(owned_str),
            client_id: request.client_id.clone(),
            client_host: request.client_host.clone(),
            session_timeout: request.session_timeout,
            rebalance_timeout: request.rebalance_timeout.min(max_rebalance_timeout),
            protocols: retained_protocols(&request.protocols),
            assignment: Bytes::new(),
            session_deadline: now + request.session_timeout,
            waiting: Waiting::default(),
            rejoined: true,
            synced: false,
            join_response: None,
            sync_response: None,
        }
    }

    /// Keeps `group_instance_id`: a rejoin that names one was already checked against it, and one
    /// that names none does not make a static member dynamic, as in Kafka.
    fn rejoin(&mut self, request: &JoinRequest, now: Instant, max_rebalance_timeout: Duration) {
        self.note_client(request);
        self.session_timeout = request.session_timeout;
        self.rebalance_timeout = request.rebalance_timeout.min(max_rebalance_timeout);
        self.protocols = retained_protocols(&request.protocols);
        self.session_deadline = now + request.session_timeout;
        self.rejoined = true;
        // Cleared here rather than when a rebalance opens: a member that has rejoined is asking
        // for the next generation's answer, while one still parked on the previous generation
        // must keep the snapshot it is waiting to collect.
        self.join_response = None;
    }

    fn note_client(&mut self, request: &JoinRequest) {
        self.client_id.clone_from(&request.client_id);
        self.client_host.clone_from(&request.client_host);
    }

    fn previous_join(&self) -> PreviousJoin {
        PreviousJoin {
            client_id: self.client_id.clone(),
            client_host: self.client_host.clone(),
            session_timeout: self.session_timeout,
            rebalance_timeout: self.rebalance_timeout,
            protocols: self.protocols.clone(),
        }
    }

    /// Undoes a join, and starts the session again at `now`, as Kafka does for the member it puts
    /// back.
    fn undo_join(&mut self, previous: PreviousJoin, now: Instant) {
        self.client_id = previous.client_id;
        self.client_host = previous.client_host;
        self.session_timeout = previous.session_timeout;
        self.rebalance_timeout = previous.rebalance_timeout;
        self.protocols = previous.protocols;
        self.session_deadline = now + self.session_timeout;
    }

    /// Does a request of this member wait for its answer?
    fn waits(&self) -> bool {
        Arc::strong_count(&self.waiting.0) > 1
    }

    fn roster_bytes(&self, member_id: &StrBytes) -> usize {
        roster_entry_bytes(member_id, self.group_instance_id.as_ref(), &self.protocols)
    }

    fn supports(&self, name: &StrBytes) -> bool {
        self.protocols
            .iter()
            .any(|(candidate, _)| candidate == name)
    }

    /// This member's vote: the first protocol it listed that the whole group can speak.
    fn vote<'a>(&self, candidates: &'a [StrBytes]) -> Option<&'a StrBytes> {
        self.protocols
            .iter()
            .find_map(|(name, _)| candidates.iter().find(|candidate| *candidate == name))
    }

    fn metadata_for(&self, name: &StrBytes) -> Bytes {
        self.protocols
            .iter()
            .find(|(candidate, _)| candidate == name)
            .map_or_else(Bytes::new, |(_, metadata)| metadata.clone())
    }

    fn metadata_len(&self, name: &StrBytes) -> usize {
        self.protocols
            .iter()
            .find(|(candidate, _)| candidate == name)
            .map_or(0, |(_, metadata)| metadata.len())
    }

    /// Encoded `DescribedGroupMember` size for `version`, without copying metadata or assignment.
    /// `include_blobs` is false for Kafka's `summaryNoMetadata` shape: member id and instance id
    /// stay, and metadata and assignment are empty.
    fn described_len(
        &self,
        version: i16,
        member_id: &StrBytes,
        protocol_name: Option<&StrBytes>,
        include_blobs: bool,
    ) -> usize {
        let flexible = version >= 5;
        let mut total = kafka_string_len(flexible, member_id.len());
        if version >= 4 {
            total += kafka_nullable_string_len(
                flexible,
                self.group_instance_id.as_ref().map(|id| id.len()),
            );
        }
        total += kafka_string_len(flexible, self.client_id.len());
        total += kafka_string_len(flexible, self.client_host.len());
        let metadata_len = if include_blobs {
            protocol_name.map_or(0, |name| self.metadata_len(name))
        } else {
            0
        };
        let assignment_len = if include_blobs {
            self.assignment.len()
        } else {
            0
        };
        total += kafka_bytes_len(flexible, metadata_len);
        total += kafka_bytes_len(flexible, assignment_len);
        if flexible {
            total += 1;
        }
        total
    }
}

pub struct GroupState {
    phase: Phase,
    /// A group that has completed one rebalance is at generation 1.
    generation_id: i32,
    protocol_type: StrBytes,
    protocol_name: Option<StrBytes>,
    leader: Option<StrBytes>,
    /// Ordered, not hashed: iteration decides leader fallback and protocol tie-breaks.
    members: BTreeMap<StrBytes, Member>,
    /// Ids handed out with `MEMBER_ID_REQUIRED` that have not rejoined yet, and their expiry.
    pending: BTreeMap<StrBytes, Instant>,
    join_deadline: Option<Instant>,
    sync_deadline: Option<Instant>,
    rebalance_started: Instant,
    /// First join of a new group: the barrier waits out the full delay even once every known
    /// member has joined, so a second consumer starting a moment later lands in generation 1.
    initial: bool,
    /// The member id holding each instance id. An entry is dropped with its holder, so the map
    /// never outgrows `members`.
    static_members: HashMap<StrBytes, StrBytes>,
    /// The leader's assignments while the coordinator log stores the generation they complete.
    storing: Option<Vec<(StrBytes, Bytes)>>,
    changed: watch::Sender<u64>,
}

impl GroupState {
    /// A new group's join window does not open here: it opens when the first member is admitted
    /// (`admit`). A `MEMBER_ID_REQUIRED` reply creates the group but adds no member, and a window
    /// opened at that moment would expire while the client was still on its way back with the id
    /// it was just given.
    fn new(protocol_type: StrBytes, now: Instant) -> Self {
        Self {
            phase: Phase::PreparingRebalance,
            generation_id: 0,
            protocol_type,
            protocol_name: None,
            leader: None,
            members: BTreeMap::new(),
            pending: BTreeMap::new(),
            join_deadline: None,
            sync_deadline: None,
            rebalance_started: now,
            initial: true,
            static_members: HashMap::new(),
            storing: None,
            changed: watch::channel(0).0,
        }
    }

    /// The group a coordinator log kept, `Stable` in the generation it stored. Each member's
    /// session starts again at `now`, and it keeps only the selected protocol, as Kafka's
    /// coordinator does when it loads a group. `None` for a snapshot with no members.
    ///
    /// The log does not say which members synced, so each counts as synced. A sync deadline would
    /// remove healthy members too, which send no second `SyncGroup`.
    pub(super) fn restore(
        snapshot: &GroupSnapshot,
        now: Instant,
        max_rebalance_timeout: Duration,
    ) -> Option<Self> {
        if snapshot.members.is_empty() {
            return None;
        }
        let protocol_name = snapshot.protocol_name.as_deref().map(str_bytes);
        let mut group = Self::new(str_bytes(&snapshot.protocol_type), now);
        group.phase = Phase::Stable;
        group.generation_id = snapshot.generation_id;
        group.protocol_name.clone_from(&protocol_name);
        group.leader = snapshot.leader.as_deref().map(str_bytes);
        group.initial = false;
        for stored in &snapshot.members {
            let session_timeout = Duration::from_millis(u64::from(stored.session_timeout_ms));
            let member = Member {
                group_instance_id: stored.group_instance_id.as_deref().map(str_bytes),
                client_id: str_bytes(&stored.client_id),
                client_host: str_bytes(&stored.client_host),
                session_timeout,
                rebalance_timeout: Duration::from_millis(u64::from(stored.rebalance_timeout_ms))
                    .min(max_rebalance_timeout),
                protocols: protocol_name
                    .iter()
                    .map(|name| (name.clone(), stored.metadata.clone()))
                    .collect(),
                assignment: stored.assignment.clone(),
                session_deadline: now + session_timeout,
                waiting: Waiting::default(),
                rejoined: false,
                synced: true,
                join_response: None,
                sync_response: None,
            };
            group.insert_member(str_bytes(&stored.member_id), member);
        }
        if group
            .leader
            .as_ref()
            .is_none_or(|leader| !group.members.contains_key(leader))
        {
            group.leader = group.members.keys().next().cloned();
        }
        Some(group)
    }

    /// This group as the coordinator log keeps it, with `assignments` as the leader's sync gave
    /// them. A member the leader left out keeps empty bytes, as [`Self::apply_assignments`] does.
    /// The blobs are shared, not copied: the snapshot lives only until its record is encoded.
    fn snapshot_with(&self, assignments: &[(StrBytes, Bytes)]) -> GroupSnapshot {
        let by_member = assignments_by_member(assignments);
        self.snapshot_by(|member_id, _| {
            by_member
                .get(member_id)
                .map_or_else(Bytes::new, |blob| Bytes::clone(blob))
        })
    }

    /// This group as the coordinator log keeps it, with the assignments in effect.
    fn snapshot(&self) -> GroupSnapshot {
        self.snapshot_by(|_, member| member.assignment.clone())
    }

    fn snapshot_by(&self, assignment_of: impl Fn(&StrBytes, &Member) -> Bytes) -> GroupSnapshot {
        let selected = self.protocol_name.clone().unwrap_or_default();
        GroupSnapshot {
            generation_id: self.generation_id,
            protocol_type: self.protocol_type.to_string(),
            protocol_name: self.protocol_name.as_ref().map(ToString::to_string),
            leader: self.leader.as_ref().map(ToString::to_string),
            members: self
                .members
                .iter()
                .map(|(member_id, member)| MemberSnapshot {
                    member_id: member_id.to_string(),
                    group_instance_id: member.group_instance_id.as_ref().map(ToString::to_string),
                    client_id: member.client_id.to_string(),
                    client_host: member.client_host.to_string(),
                    session_timeout_ms: duration_millis(member.session_timeout),
                    rebalance_timeout_ms: duration_millis(member.rebalance_timeout),
                    metadata: member.metadata_for(&selected),
                    assignment: assignment_of(member_id, member),
                })
                .collect(),
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// `send_modify`, never `send`: the latter errors once the last receiver is gone, which is
    /// the normal state of a group whose members are all between requests.
    fn bump(&self) {
        self.changed
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    const fn is_empty(&self) -> bool {
        self.members.is_empty() && self.pending.is_empty()
    }

    /// Joined members, not pending ids. A v4+ first join holds only a pending id and Kafka
    /// reports that group as `Empty`, which is what `--list --state Empty` filters on.
    const fn reported_state(&self) -> &'static str {
        if self.members.is_empty() {
            GROUP_STATE_EMPTY
        } else {
            self.phase.as_kafka_state()
        }
    }

    /// Every stored deadline is already due, and no member waits for an answer. Pending ids count:
    /// a group still waiting on `MEMBER_ID_REQUIRED` is visible until that id expires. An empty map
    /// is vacuously due, which only matters for a group tick should already have removed.
    fn deadlines_elapsed(&self, now: Instant) -> bool {
        self.members
            .values()
            .all(|member| member.session_deadline <= now && !member.waits())
            && self.pending.values().all(|deadline| *deadline <= now)
    }

    /// Would admitting `request` as `member_id` grow the leader's roster past its cap? The
    /// member's own current entry is replaced, not added to.
    fn roster_overflows(
        &self,
        config: &GroupCoordinatorConfig,
        member_id: &StrBytes,
        request: &JoinRequest,
    ) -> bool {
        self.roster_overflows_replacing(config, member_id, member_id, request)
    }

    /// [`Self::roster_overflows`] for `request` joining as `member_id` in place of `replaced`.
    fn roster_overflows_replacing(
        &self,
        config: &GroupCoordinatorConfig,
        replaced: &StrBytes,
        member_id: &StrBytes,
        request: &JoinRequest,
    ) -> bool {
        let others: usize = self
            .members
            .iter()
            .filter(|(id, _)| *id != replaced)
            .map(|(id, member)| member.roster_bytes(id))
            .sum();
        let joining = roster_entry_bytes(
            member_id,
            request.group_instance_id.as_ref(),
            &request.protocols,
        );
        let roster_bytes = others + joining;
        let overflows = roster_bytes > config.max_group_roster_bytes;
        if overflows {
            tracing::warn!(
                group_id = request.group_id.as_str(),
                bytes = roster_bytes,
                max_group_roster_bytes = config.max_group_roster_bytes,
                "a group's member list is over the roster cap; rejecting JoinGroup. \
                 IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES raises the cap"
            );
        }
        overflows
    }

    /// Whether the group has more members than `config` admits. Only a new member is refused
    /// then: the members that the group has can rejoin.
    const fn over_member_count(&self, config: &GroupCoordinatorConfig) -> bool {
        self.members.len() > config.max_members_per_group
    }

    /// The variables of the byte caps that this group exceeds as it stands. These stop a rejoin
    /// too: a `JoinGroup` or an assignment over the member cap is refused, and so is a `JoinGroup`
    /// that leaves the member list over the roster cap.
    fn byte_caps_exceeded(&self, config: &GroupCoordinatorConfig) -> Vec<&'static str> {
        let mut exceeded = Vec::new();
        let over_member_cap = self.members.values().any(|member| {
            let joined = join_bytes(
                &self.protocol_type,
                &member.protocols,
                member.group_instance_id.as_ref(),
            );
            joined.max(member.assignment.len()) > config.max_member_blob_bytes
        });
        if over_member_cap {
            exceeded.push("IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES");
        }
        let roster_bytes: usize = self
            .members
            .iter()
            .map(|(member_id, member)| member.roster_bytes(member_id))
            .sum();
        if roster_bytes > config.max_group_roster_bytes {
            exceeded.push("IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES");
        }
        exceeded
    }

    fn max_rebalance_timeout(&self) -> Duration {
        self.members
            .values()
            .map(|member| member.rebalance_timeout)
            .max()
            .unwrap_or(Duration::ZERO)
    }

    /// Expire whatever is overdue and complete whichever phase that unblocks.
    ///
    /// Expiry is judged against the recorded deadline, not against when this happens to run, so
    /// a request arriving after its own member's deadline finds that member already gone. That
    /// is stricter than a broker, whose timer thread may not have fired yet, and it is what
    /// makes eviction deterministic here.
    fn tick(&mut self, now: Instant) {
        let mut changed = false;

        let expired_pending: Vec<StrBytes> = self
            .pending
            .iter()
            .filter(|(_, deadline)| **deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired_pending {
            let _: Option<Instant> = self.pending.remove(id);
        }
        changed |= !expired_pending.is_empty();

        // A member whose request waits cannot send a heartbeat, so its session starts again here,
        // whoever ticks the group. The sweep would evict the member that did the right thing,
        // while one that never rejoined survives on its heartbeats. Kafka exempts such a member
        // outright (`MemberMetadata.hasSatisfiedHeartbeat`: `isAwaitingJoin || isAwaitingSync`).
        // Here its deadline stays in `next_deadline`, so no park sleeps through the whole
        // rebalance window.
        for member in self.members.values_mut().filter(|member| member.waits()) {
            member.session_deadline = now + member.session_timeout;
        }
        let expired: Vec<StrBytes> = self
            .members
            .iter()
            .filter(|(_, member)| member.session_deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            self.remove_member(id);
        }
        if !expired.is_empty() {
            changed = true;
            if !self.members.is_empty() && self.phase != Phase::PreparingRebalance {
                self.prepare_rebalance(now, None);
            }
        }

        if self.phase == Phase::PreparingRebalance {
            self.maybe_complete_join(now);
        }

        // The deadline outlives the leader's sync, as in Kafka's `expirePendingSync`: a member of
        // this generation that never syncs in `Stable` is removed too.
        if self.phase != Phase::PreparingRebalance
            && self.sync_deadline.is_some_and(|deadline| deadline <= now)
        {
            let unsynced: Vec<StrBytes> = self
                .members
                .iter()
                .filter(|(_, member)| !member.synced)
                .map(|(id, _)| id.clone())
                .collect();
            self.sync_deadline = None;
            if self.phase == Phase::CompletingRebalance || !unsynced.is_empty() {
                for id in &unsynced {
                    self.remove_member(id);
                }
                if !self.members.is_empty() {
                    self.prepare_rebalance(now, None);
                }
                changed = true;
            }
        }

        if changed {
            self.bump();
        }
    }

    /// Adds a member, indexing it under its instance id when it names one.
    fn insert_member(&mut self, member_id: StrBytes, member: Member) {
        if let Some(instance_id) = &member.group_instance_id {
            let _: Option<StrBytes> = self
                .static_members
                .insert(instance_id.clone(), member_id.clone());
        }
        let _: Option<Member> = self.members.insert(member_id, member);
    }

    /// Removes a member for good. Its instance id goes with it.
    fn remove_member(&mut self, member_id: &StrBytes) {
        if let Some(instance_id) = self
            .members
            .remove(member_id)
            .and_then(|member| member.group_instance_id)
        {
            let _: Option<StrBytes> = self.static_members.remove(&instance_id);
        }
        if self.leader.as_ref() == Some(member_id) {
            self.leader = self.members.keys().next().cloned();
        }
    }

    /// The member holding `instance_id`.
    fn static_holder(&self, instance_id: &StrBytes) -> Option<&StrBytes> {
        self.static_members.get(instance_id)
    }

    /// Kafka's `ClassicGroup.validateMember`: a named instance must be held, and by this member.
    fn validate_member(
        &self,
        member_id: &StrBytes,
        instance_id: Option<&StrBytes>,
    ) -> Result<(), i16> {
        if let Some(instance_id) = instance_id {
            match self.static_holder(instance_id) {
                None => return Err(ERROR_UNKNOWN_MEMBER_ID),
                Some(holder) if holder != member_id => return Err(ERROR_FENCED_INSTANCE_ID),
                Some(_) => {}
            }
        }
        if self.members.contains_key(member_id) {
            Ok(())
        } else {
            Err(ERROR_UNKNOWN_MEMBER_ID)
        }
    }

    /// Removes one `LeaveGroup` identity, following Kafka's `handleLeaveGroup` order.
    fn leave_one(&mut self, identity: &LeavingMember, departed: &mut Departures) -> i16 {
        let holder = identity
            .group_instance_id
            .as_ref()
            .and_then(|instance_id| self.static_holder(instance_id))
            .cloned();

        if identity.member_id.is_empty() {
            let Some(holder) = holder else {
                return ERROR_UNKNOWN_MEMBER_ID;
            };
            self.remove_member(&holder);
            departed.members = true;
            return ERROR_NONE;
        }
        if self.pending.remove(&identity.member_id).is_some() {
            departed.pending = true;
            return ERROR_NONE;
        }
        match (identity.group_instance_id.is_some(), holder) {
            (_, Some(holder)) if holder == identity.member_id => {}
            (_, Some(_)) => return ERROR_FENCED_INSTANCE_ID,
            (true, None) => return ERROR_UNKNOWN_MEMBER_ID,
            (false, None) if !self.members.contains_key(&identity.member_id) => {
                return ERROR_UNKNOWN_MEMBER_ID;
            }
            (false, None) => {}
        }
        self.remove_member(&identity.member_id);
        departed.members = true;
        ERROR_NONE
    }

    /// React to a `LeaveGroup` the way the session sweep reacts to an expiry.
    ///
    /// The rebalance opens only after the removals, so its join window is sized from the
    /// members that remain. The final `bump` is unconditional on any removal: it is what answers
    /// a waiter the departed member still has parked on another connection.
    fn after_departure(&mut self, departed: &Departures, now: Instant) {
        if departed.members && !self.members.is_empty() && self.phase != Phase::PreparingRebalance {
            self.prepare_rebalance(now, None);
        }
        // A join window left open with nobody in it would close on a later tick and clear the
        // ids still on their way back. The next admitted member reopens the barrier.
        if self.members.is_empty() && !self.pending.is_empty() {
            self.join_deadline = None;
        }
        if self.phase == Phase::PreparingRebalance {
            self.maybe_complete_join(now);
        }
        if departed.members || departed.pending {
            self.bump();
        }
    }

    /// Records `member_id`'s sync, and drops the sync deadline once nobody is left to sync.
    fn mark_synced(&mut self, member_id: &StrBytes) {
        if let Some(member) = self.members.get_mut(member_id) {
            member.synced = true;
        }
        if self.members.values().all(|member| member.synced) {
            self.sync_deadline = None;
        }
    }

    /// The earliest moment any rule in this group could fire.
    fn next_deadline(&self) -> Option<Instant> {
        let phase_deadline = match self.phase {
            Phase::PreparingRebalance => self.join_deadline,
            Phase::CompletingRebalance | Phase::Stable => self.sync_deadline,
        };
        phase_deadline
            .into_iter()
            .chain(self.members.values().map(|member| member.session_deadline))
            .chain(self.pending.values().copied())
            .min()
    }

    fn wake_at(&self, now: Instant) -> Instant {
        let floor = now + MIN_PARK;
        self.next_deadline().unwrap_or(floor).max(floor)
    }

    /// Parks a request of `member_id` until the group's next deadline.
    fn park<T>(&self, member_id: &StrBytes, now: Instant) -> Step<T> {
        Step::Wait {
            member_id: member_id.clone(),
            waiting: self.waiting(member_id),
            wake_at: self.wake_at(now),
        }
    }

    /// What a request of `member_id` holds while it waits. For a member that is not here, it keeps
    /// nobody alive.
    fn waiting(&self, member_id: &StrBytes) -> Waiting {
        self.members
            .get(member_id)
            .map_or_default(|member| member.waiting.clone())
    }

    fn restart_session(&mut self, member_id: &StrBytes, now: Instant) {
        if let Some(member) = self.members.get_mut(member_id) {
            member.session_deadline = now + member.session_timeout;
        }
    }

    fn prepare_rebalance(&mut self, now: Instant, trigger: Option<&StrBytes>) {
        self.phase = Phase::PreparingRebalance;
        self.storing = None;
        self.initial = false;
        self.rebalance_started = now;
        self.sync_deadline = None;
        self.join_deadline = Some(now + self.max_rebalance_timeout());
        for (member_id, member) in &mut self.members {
            member.rejoined = trigger == Some(member_id);
        }
        self.bump();
    }

    fn maybe_complete_join(&mut self, now: Instant) {
        let all_joined = !self.initial
            && self.pending.is_empty()
            && !self.members.is_empty()
            && self.members.values().all(|member| member.rejoined);
        if all_joined || self.join_deadline.is_some_and(|deadline| now >= deadline) {
            self.complete_join(now);
        }
    }

    /// Kafka's `completeClassicGroupJoin`: a dynamic member that did not rejoin is removed, a
    /// static one stays in the group and in the roster until its session expires or a sync
    /// deadline passes without it.
    fn complete_join(&mut self, now: Instant) {
        let absent_dynamic: Vec<StrBytes> = self
            .members
            .iter()
            .filter(|(_, member)| !member.rejoined && member.group_instance_id.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        for id in &absent_dynamic {
            self.remove_member(id);
        }
        self.join_deadline = None;
        self.initial = false;
        // A window that closes with nobody in it forms no generation, so the ids still on their
        // way back keep their own expiry and the next admitted member reopens the barrier.
        if self.members.is_empty() {
            self.leader = None;
            self.bump();
            return;
        }
        let rejoined_leader = self
            .leader
            .as_ref()
            .filter(|leader| {
                self.members
                    .get(*leader)
                    .is_some_and(|member| member.rejoined)
            })
            .or_else(|| {
                self.members
                    .iter()
                    .find(|(_, member)| member.rejoined)
                    .map(|(id, _)| id)
            })
            .cloned();
        // Only absent static members remain. Kafka postpones the join until their sessions
        // expire or one of them returns.
        let Some(leader) = rejoined_leader else {
            self.join_deadline = Some(now + self.max_rebalance_timeout());
            return;
        };
        self.pending.clear();

        let protocol = self.select_protocol(&leader);
        self.leader = Some(leader.clone());
        self.protocol_name.clone_from(&protocol);
        self.generation_id = self.generation_id.wrapping_add(1);
        self.phase = Phase::CompletingRebalance;
        self.sync_deadline = Some(now + self.max_rebalance_timeout());

        let selected = protocol.unwrap_or_default();
        let roster: Vec<JoinedMember> = self
            .members
            .iter()
            .map(|(member_id, member)| JoinedMember {
                member_id: member_id.clone(),
                group_instance_id: member.group_instance_id.clone(),
                metadata: member.metadata_for(&selected),
            })
            .collect();

        let generation_id = self.generation_id;
        let protocol_type = self.protocol_type.clone();
        for (member_id, member) in &mut self.members {
            let absent = !member.rejoined;
            member.synced = false;
            member.rejoined = false;
            member.assignment = Bytes::new();
            member.sync_response = None;
            // An absent member is not parked, so a snapshot would only be served stale later. Its
            // session keeps running from its last heartbeat.
            if absent {
                member.join_response = None;
                continue;
            }
            member.session_deadline = now + member.session_timeout;
            member.join_response = Some(JoinResult {
                error: ERROR_NONE,
                generation_id,
                protocol_type: Some(protocol_type.clone()),
                protocol_name: Some(selected.clone()),
                leader: leader.clone(),
                member_id: member_id.clone(),
                members: if *member_id == leader {
                    roster.clone()
                } else {
                    Vec::new()
                },
                skip_assignment: false,
            });
        }
        self.bump();
    }

    /// The protocol every member speaks, most first-preference votes winning.
    ///
    /// Candidates are walked in the leader's own listed order, which breaks a tie deterministically
    /// where Kafka breaks it by set iteration order.
    fn select_protocol(&self, leader_id: &StrBytes) -> Option<StrBytes> {
        let leader = self.members.get(leader_id)?;
        let candidates: Vec<StrBytes> = leader
            .protocols
            .iter()
            .map(|(name, _)| name.clone())
            .filter(|name| self.members.values().all(|member| member.supports(name)))
            .collect();

        let mut best: Option<(StrBytes, usize)> = None;
        for name in &candidates {
            let votes = self
                .members
                .values()
                .filter(|member| member.vote(&candidates) == Some(name))
                .count();
            if best.as_ref().is_none_or(|(_, most)| votes > *most) {
                best = Some((name.clone(), votes));
            }
        }
        best.map(|(name, _)| name)
    }

    /// Can `protocols` still leave one name every other member speaks?
    fn protocols_compatible(&self, member_id: &StrBytes, protocols: &[(StrBytes, Bytes)]) -> bool {
        protocols.iter().any(|(name, _)| {
            self.members
                .iter()
                .all(|(id, member)| id == member_id || member.supports(name))
        })
    }

    fn current_generation_result(&self, member_id: &StrBytes) -> JoinResult {
        // Only the leader runs an assignor, so only the leader is given the roster. Handing it an
        // empty one would have it assign nothing to everybody and leave the group consuming no
        // partitions, silently.
        let members = if self.leader.as_deref() == Some(member_id.as_ref()) {
            self.roster()
        } else {
            Vec::new()
        };
        JoinResult {
            error: ERROR_NONE,
            generation_id: self.generation_id,
            protocol_type: Some(self.protocol_type.clone()),
            protocol_name: self.protocol_name.clone(),
            leader: self.leader.clone().unwrap_or_default(),
            member_id: member_id.clone(),
            members,
            skip_assignment: false,
        }
    }

    /// The answer for a static member that replaced its previous incarnation while `Stable`,
    /// keeping the generation and assignment already in effect (Kafka's
    /// `updateStaticMemberThenRebalanceOrCompleteJoin`). From v9 a replaced leader gets the roster
    /// and `skip_assignment`. Below v9 the response names the previous leader, so a replaced
    /// leader acts as a follower and does not reassign.
    fn replaced_result(&self, replacement: &Replacement) -> JoinResult {
        let member_id = &replacement.new_member_id;
        let is_leader = self.leader.as_ref() == Some(member_id);
        let (leader, members, skip_assignment) = if replacement.supports_skip_assignment {
            let members = if is_leader { self.roster() } else { Vec::new() };
            (self.leader.clone().unwrap_or_default(), members, is_leader)
        } else {
            (replacement.previous_leader.clone(), Vec::new(), false)
        };
        JoinResult {
            error: ERROR_NONE,
            generation_id: self.generation_id,
            protocol_type: Some(self.protocol_type.clone()),
            protocol_name: self.protocol_name.clone(),
            leader,
            member_id: member_id.clone(),
            members,
            skip_assignment,
        }
    }

    /// Puts the member that `replacement` replaced back under its old id, with what its join
    /// changed undone.
    fn undo_replacement(&mut self, replacement: Replacement, now: Instant) {
        let Some(mut member) = self.members.remove(&replacement.new_member_id) else {
            return;
        };
        member.undo_join(*replacement.previous, now);
        self.insert_member(replacement.old_member_id.clone(), member);
        if self.leader.as_ref() == Some(&replacement.new_member_id) {
            self.leader = Some(replacement.old_member_id);
        }
        self.bump();
    }

    /// The member list an assignor needs, in the group's selected protocol.
    fn roster(&self) -> Vec<JoinedMember> {
        let selected = self.protocol_name.clone().unwrap_or_default();
        self.members
            .iter()
            .map(|(member_id, member)| JoinedMember {
                member_id: member_id.clone(),
                group_instance_id: member.group_instance_id.clone(),
                metadata: member.metadata_for(&selected),
            })
            .collect()
    }

    fn sync_result(&self, member_id: &StrBytes) -> SyncResult {
        SyncResult {
            error: ERROR_NONE,
            protocol_type: Some(self.protocol_type.clone()),
            protocol_name: self.protocol_name.clone(),
            assignment: self
                .members
                .get(member_id)
                .map_or_else(Bytes::new, |member| member.assignment.clone()),
        }
    }

    /// Fan the leader's blobs out to every member. A member the leader left out gets empty bytes,
    /// which is what a broker stores for it too.
    fn apply_assignments(&mut self, assignments: &[(StrBytes, Bytes)], now: Instant) {
        let by_member = assignments_by_member(assignments);
        for (member_id, member) in &mut self.members {
            member.assignment = by_member
                .get(member_id)
                .map_or_else(Bytes::new, |blob| Bytes::copy_from_slice(blob));
        }
        if let Some(leader) = self.leader.clone() {
            self.mark_synced(&leader);
        }
        // Kafka refreshes only the members whose sync it answers, so an absent member's session
        // keeps running toward expiry.
        for member in self.members.values_mut().filter(|member| member.synced) {
            member.session_deadline = now + member.session_timeout;
            member.sync_response = Some(SyncResult {
                error: ERROR_NONE,
                protocol_type: Some(self.protocol_type.clone()),
                protocol_name: self.protocol_name.clone(),
                assignment: member.assignment.clone(),
            });
        }
        self.phase = Phase::Stable;
        self.bump();
    }

    /// `summary` forces Kafka's `summaryNoMetadata` shape even in `Stable`: empty `protocol_data`,
    /// metadata and assignment. A group that is not `Stable` always uses that shape, because the
    /// assignment still on the member is the previous generation and a rejoin has already
    /// replaced the subscription.
    fn description(&self, group_id: &StrBytes, summary: bool) -> GroupDescription {
        let summary = summary || self.phase != Phase::Stable;
        let protocol_name = if summary {
            None
        } else {
            self.protocol_name.clone()
        };
        let members = self
            .members
            .iter()
            .map(|(member_id, member)| MemberDescription {
                member_id: member_id.clone(),
                group_instance_id: member.group_instance_id.clone(),
                client_id: member.client_id.clone(),
                client_host: member.client_host.clone(),
                metadata: if summary {
                    Bytes::new()
                } else {
                    protocol_name
                        .as_ref()
                        .map_or_else(Bytes::new, |name| member.metadata_for(name))
                },
                assignment: if summary {
                    Bytes::new()
                } else {
                    member.assignment.clone()
                },
            })
            .collect();
        GroupDescription {
            group_id: group_id.clone(),
            error: ERROR_NONE,
            state: self.reported_state(),
            protocol_type: self.protocol_type.clone(),
            protocol_name,
            members,
        }
    }

    /// Encoded `DescribedGroup` size for `version`. Same fields [`Self::description`] copies,
    /// priced from their lengths so the frame check does not have to build that snapshot first.
    fn described_len(&self, version: i16, group_id: &StrBytes, summary: bool) -> usize {
        let summary = summary || self.phase != Phase::Stable;
        let flexible = version >= 5;
        let mut total = 2;
        if version >= 6 {
            total += kafka_nullable_string_len(true, None);
        }
        total += kafka_string_len(flexible, group_id.len());
        total += kafka_string_len(flexible, self.reported_state().len());
        total += kafka_string_len(flexible, self.protocol_type.len());
        let protocol_len = if summary {
            0
        } else {
            self.protocol_name.as_ref().map_or(0, |name| name.len())
        };
        total += kafka_string_len(flexible, protocol_len);
        total += kafka_array_prefix(flexible, self.members.len());
        let protocol_name = if summary {
            None
        } else {
            self.protocol_name.as_ref()
        };
        for (member_id, member) in &self.members {
            total = total.saturating_add(member.described_len(
                version,
                member_id,
                protocol_name,
                !summary,
            ));
        }
        if version >= 3 {
            total += 4;
        }
        if flexible {
            total += 1;
        }
        total
    }

    /// The topics in each member's subscription for the selected protocol.
    fn subscribed(&self) -> Subscribed {
        let Some(protocol_name) = &self.protocol_name else {
            return Subscribed::All;
        };
        let mut topics = HashSet::new();
        for member in self.members.values() {
            if add_subscription_topics(&member.metadata_for(protocol_name), &mut topics).is_none() {
                return Subscribed::All;
            }
        }
        Subscribed::Topics(topics)
    }
}

/// The leader's blob for each member id, the first where a sync names a member twice.
fn assignments_by_member(assignments: &[(StrBytes, Bytes)]) -> HashMap<&StrBytes, &Bytes> {
    let mut by_member = HashMap::with_capacity(assignments.len());
    for (member_id, blob) in assignments {
        let _: &mut &Bytes = by_member.entry(member_id).or_insert(blob);
    }
    by_member
}

/// A `StrBytes` that owns a copy of `value`.
fn str_bytes(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_owned())
}

/// Kafka sends timeouts as milliseconds in an `i32`, so every one fits.
fn duration_millis(value: Duration) -> u32 {
    u32::try_from(value.as_millis()).unwrap_or(u32::MAX)
}

/// Restores the groups a coordinator log kept. A group already here keeps its own state: its
/// members joined after the snapshot was stored.
///
/// The caps apply when a member joins, so a restored group keeps every member, past the caps
/// here too. A gateway with lower caps than the one that stored the group warns. Past the member
/// count, the group admits no new member. Past a byte cap, a rejoin or a sync can be refused, so
/// the next rebalance of the group can fail.
pub fn restore_groups(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    snapshots: &[(String, GroupSnapshot)],
    now: Instant,
) {
    for (group_id, snapshot) in snapshots {
        let group_id = str_bytes(group_id);
        if groups.contains_key(&group_id) {
            continue;
        }
        if let Some(group) = GroupState::restore(snapshot, now, config.max_rebalance_timeout) {
            if group.over_member_count(config) {
                tracing::warn!(
                    group_id = group_id.as_str(),
                    members = group.members.len(),
                    max_members_per_group = config.max_members_per_group,
                    "a group restored from the coordinator log has more members than \
                     IGGY_KAFKA_MAX_MEMBERS_PER_GROUP admits on this gateway. Its members can \
                     rejoin, but a new member gets GROUP_MAX_SIZE_REACHED until the group is \
                     below the cap. Give every gateway the same caps"
                );
            }
            let exceeded = group.byte_caps_exceeded(config);
            if !exceeded.is_empty() {
                tracing::warn!(
                    group_id = group_id.as_str(),
                    members = group.members.len(),
                    caps = ?exceeded,
                    "a group restored from the coordinator log is over the byte caps of this \
                     gateway. A JoinGroup or an assignment that is still over them is refused, so \
                     the next rebalance of the group can fail. Give every gateway the same caps"
                );
            }
            let _: Option<GroupState> = groups.insert(group_id, group);
        }
    }
    let exceeded = capacity_exceeded(groups, config);
    if !exceeded.is_empty() {
        tracing::warn!(
            groups = groups.len(),
            max_groups = config.max_groups,
            members = total_members(groups),
            max_total_members = config.max_total_members,
            caps = ?exceeded,
            "the groups restored from the coordinator log take this gateway over its group or \
             member cap, so new groups and members get COORDINATOR_NOT_AVAILABLE until enough \
             leave. Size these caps for every group this gateway can take over"
        );
    }
}

/// The variables of the caps that all groups together exceed.
fn capacity_exceeded(groups: &Groups, config: &GroupCoordinatorConfig) -> Vec<&'static str> {
    let mut exceeded = Vec::new();
    if groups.len() > config.max_groups {
        exceeded.push("IGGY_KAFKA_MAX_GROUPS");
    }
    if total_members(groups) > config.max_total_members {
        exceeded.push("IGGY_KAFKA_MAX_TOTAL_MEMBERS");
    }
    exceeded
}

/// The members of all groups, with the ids handed out and not yet joined.
fn total_members(groups: &Groups) -> usize {
    groups
        .values()
        .map(|group| group.members.len() + group.pending.len())
        .sum()
}

/// Ticks every group and drops the ones that emptied.
pub fn sweep(groups: &mut Groups, now: Instant) {
    groups.retain(|_, group| {
        group.tick(now);
        !group.is_empty()
    });
}

/// Removes every group that `leaves` names, and wakes its parked members so they ask again.
pub fn evict(groups: &mut Groups, leaves: impl Fn(&str) -> bool) -> usize {
    let before = groups.len();
    groups.retain(|group_id, group| {
        if leaves(group_id) {
            group.bump();
            return false;
        }
        true
    });
    before - groups.len()
}

/// Tick every group and drop the ones that emptied, returning how many were reclaimed.
///
/// Only the coordinator log sweeps the groups. Without it, a group is only ever ticked by a
/// request naming it, so a group whose consumers all died is never reclaimed on its own: it holds
/// its slot against `max_groups` and its members against `max_total_members` forever. Clients that
/// mint a fresh group id per run, which `kafka-console-consumer` does, then walk the gateway into
/// permanent rejection. This runs only where a cap is about to reject, so the cost lands on the
/// path that would otherwise wedge and never on the hot path.
fn reclaim_expired(groups: &mut Groups, now: Instant, except: &StrBytes) -> usize {
    let before = groups.len();
    // `except` is the group the caller is mid-way through admitting. It is legitimately empty
    // until its first member lands, so sweeping it here would delete the group out from under
    // the request that just created it.
    groups.retain(|id, group| {
        if id == except {
            return true;
        }
        group.tick(now);
        !group.is_empty()
    });
    before - groups.len()
}

/// Expire what is overdue in `group_id`. `false` means the group is gone: either it never
/// existed, or ticking emptied it.
fn tick_group(groups: &mut Groups, group_id: &StrBytes, now: Instant) -> bool {
    let Some(group) = groups.get_mut(group_id) else {
        return false;
    };
    group.tick(now);
    if group.is_empty() {
        // Its offsets stay in Iggy, and the admin APIs find the group there.
        let _: Option<GroupState> = groups.remove(group_id);
        return false;
    }
    true
}

/// An upper bound on what one member adds to the leader's roster. Only the selected protocol's
/// metadata is sent, and which protocol wins is not known until the join completes, so the
/// largest one stands in for it.
fn roster_entry_bytes(
    member_id: &StrBytes,
    group_instance_id: Option<&StrBytes>,
    protocols: &[(StrBytes, Bytes)],
) -> usize {
    member_id.len()
        + group_instance_id.map_or(0, |id| id.len())
        + protocols
            .iter()
            .map(|(_, metadata)| metadata.len())
            .max()
            .unwrap_or(0)
}

/// Everything a `JoinGroup` can be rejected for before any group is touched.
fn join_request_error(config: &GroupCoordinatorConfig, request: &JoinRequest) -> Option<i16> {
    if !is_valid_group_id(&request.group_id) {
        return Some(ERROR_INVALID_GROUP_ID);
    }
    if request.session_timeout < config.min_session_timeout
        || request.session_timeout > config.max_session_timeout
    {
        return Some(ERROR_INVALID_SESSION_TIMEOUT);
    }
    if request.protocol_type.is_empty() || request.protocols.is_empty() {
        return Some(ERROR_INCONSISTENT_GROUP_PROTOCOL);
    }
    if request.protocols.len() > MAX_PROTOCOLS_PER_MEMBER || legacy_strings_too_long(request) {
        return Some(ERROR_INVALID_REQUEST);
    }
    let retained_bytes = join_bytes(
        &request.protocol_type,
        &request.protocols,
        request.group_instance_id.as_ref(),
    );
    if retained_bytes > config.max_member_blob_bytes {
        // Java answers this code with "See the broker logs", so the log names the cap.
        tracing::warn!(
            group_id = request.group_id.as_str(),
            bytes = retained_bytes,
            max_member_blob_bytes = config.max_member_blob_bytes,
            protocols = request.protocols.len(),
            "a JoinGroup is over the member cap, which counts the metadata of every protocol it \
             lists (one per assignor), their names, the protocol type and the instance id; \
             rejecting it. IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES raises the cap"
        );
        return Some(ERROR_INVALID_REQUEST);
    }
    None
}

/// What the member cap counts of one `JoinGroup`: the metadata of every protocol it lists, one per
/// assignor of a Java consumer. Names count too: they are retained alongside the metadata, and a
/// request can carry many long ones while declaring almost no metadata at all. `protocol_type`
/// is retained on the group itself and echoed for every listed group, so it counts the same way.
fn join_bytes(
    protocol_type: &StrBytes,
    protocols: &[(StrBytes, Bytes)],
    group_instance_id: Option<&StrBytes>,
) -> usize {
    protocol_type.len()
        + protocols
            .iter()
            .map(|(name, metadata)| name.len() + metadata.len())
            .sum::<usize>()
        + group_instance_id.map_or(0, |id| id.len())
}

/// A client-supplied `member_id`, `group_instance_id`, and each protocol `name` are echoed as
/// legacy strings. `DescribeGroups` v0-v4 writes the selected protocol name as `protocol_data`
/// with an i16 length. When the member id is generated, the instance id is the prefix and the
/// `-{uuid}` suffix has to fit in the same cap. `protocol_type` is tighter than that cap: see
/// [`MAX_PROTOCOL_TYPE_BYTES`].
fn legacy_strings_too_long(request: &JoinRequest) -> bool {
    if request.protocol_type.len() > MAX_PROTOCOL_TYPE_BYTES
        || request.member_id.len() > MAX_LEGACY_STRING_BYTES
        || request
            .protocols
            .iter()
            .any(|(name, _)| name.len() > MAX_LEGACY_STRING_BYTES)
    {
        return true;
    }
    let Some(instance_id) = &request.group_instance_id else {
        return false;
    };
    let limit = if request.member_id.is_empty() {
        MAX_LEGACY_STRING_BYTES - MEMBER_ID_SUFFIX_BYTES
    } else {
        MAX_LEGACY_STRING_BYTES
    };
    instance_id.len() > limit
}

/// Make sure `request.group_id` exists and is ticked, returning whether this call created it.
///
/// Reclamation runs only when the group cap is about to reject: walking every group on every
/// request would multiply the rebalance wakeup storm by the size of the whole map, while a group
/// that emptied only matters at the moment its slot is needed.
fn ensure_group(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    request: &JoinRequest,
    now: Instant,
) -> Result<bool, i16> {
    if groups.contains_key(&request.group_id) && tick_group(groups, &request.group_id, now) {
        return Ok(false);
    }
    if !request.member_id.is_empty() {
        return Err(ERROR_UNKNOWN_MEMBER_ID);
    }
    if groups.len() >= config.max_groups {
        let _: usize = reclaim_expired(groups, now, &request.group_id);
    }
    if groups.len() >= config.max_groups {
        tracing::warn!(
            max_groups = config.max_groups,
            "consumer group limit reached; rejecting JoinGroup. IGGY_KAFKA_MAX_GROUPS raises the \
             cap"
        );
        return Err(ERROR_COORDINATOR_NOT_AVAILABLE);
    }
    let _: Option<GroupState> = groups.insert(
        owned_str(&request.group_id),
        GroupState::new(owned_str(&request.protocol_type), now),
    );
    Ok(true)
}

#[cfg(test)]
pub fn join_step(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    request: &JoinRequest,
    now: Instant,
) -> Step<JoinResult> {
    match join_or_store_step(groups, config, request, now, false) {
        JoinStep::Step(step) => step,
        // Asked for no store, so never reached.
        JoinStep::Store(..) => Step::Respond(JoinResult::error(
            ERROR_UNKNOWN_SERVER_ERROR,
            request.member_id.clone(),
        )),
    }
}

/// `join_step`, except that with `store_first` a static member that takes its instance id over
/// in `Stable` asks for the group to be stored before it is answered.
pub fn join_or_store_step(
    all_groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    request: &JoinRequest,
    now: Instant,
    store_first: bool,
) -> JoinStep {
    let reject = |error: i16| {
        JoinStep::Step(Step::Respond(JoinResult::error(
            error,
            request.member_id.clone(),
        )))
    };
    // A group this call created must not outlive a rejection further down: the checks below run
    // after the insert, and a group left behind holds its `max_groups` slot with no member to
    // ever expire and release it.
    let reject_created = |groups: &mut Groups, created: bool, error: i16| {
        if created {
            let _: Option<GroupState> = groups.remove(&request.group_id);
        }
        reject(error)
    };

    if let Some(error) = join_request_error(config, request) {
        return reject(error);
    }

    let created = match ensure_group(all_groups, config, request, now) {
        Ok(fresh) => fresh,
        Err(error) => return reject(error),
    };

    let Some(group) = all_groups.get_mut(&request.group_id) else {
        return reject(ERROR_UNKNOWN_MEMBER_ID);
    };

    if group.protocol_type != request.protocol_type
        || !group.protocols_compatible(&request.member_id, &request.protocols)
    {
        return reject_created(all_groups, created, ERROR_INCONSISTENT_GROUP_PROTOCOL);
    }

    if request.member_id.is_empty()
        && let Some(holder) = request
            .group_instance_id
            .as_ref()
            .and_then(|instance_id| group.static_holder(instance_id))
            .cloned()
    {
        return replace_static(group, config, &holder, request, now, store_first);
    }

    if request.member_id.is_empty() {
        return JoinStep::Step(join_new_member(all_groups, config, request, created, now));
    }

    if group.pending.contains_key(&request.member_id) {
        // Kafka hands pending ids to dynamic joins only and throws on a static one. 25 sends the
        // client back with an empty member id, where its instance id is resolved.
        if request.group_instance_id.is_some() {
            let _: Option<Instant> = group.pending.remove(&request.member_id);
            let departed = Departures {
                members: false,
                pending: true,
            };
            group.after_departure(&departed, now);
            if group.is_empty() {
                let _: Option<GroupState> = all_groups.remove(&request.group_id);
            }
            return reject(ERROR_UNKNOWN_MEMBER_ID);
        }
        if group.roster_overflows(config, &request.member_id, request) {
            return reject(ERROR_GROUP_MAX_SIZE_REACHED);
        }
        return JoinStep::Step(admit(group, config, &request.member_id, request, now));
    }
    if let Err(error) =
        group.validate_member(&request.member_id, request.group_instance_id.as_ref())
    {
        return reject(error);
    }
    if group.roster_overflows(config, &request.member_id, request) {
        return reject(ERROR_GROUP_MAX_SIZE_REACHED);
    }
    let Some(member) = group.members.get(&request.member_id) else {
        return reject(ERROR_UNKNOWN_MEMBER_ID);
    };
    let protocols_changed = member.protocols != request.protocols;
    let is_leader = group.leader.as_ref() == Some(&request.member_id);

    JoinStep::Step(rejoin_step(
        group,
        config,
        request,
        is_leader,
        protocols_changed,
        now,
    ))
}

/// A join with no member id and no instance held: capacity checks, then `MEMBER_ID_REQUIRED` or
/// direct admission.
fn join_new_member(
    all_groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    request: &JoinRequest,
    created: bool,
    now: Instant,
) -> Step<JoinResult> {
    let reject = |groups: &mut Groups, error: i16| {
        if created {
            let _: Option<GroupState> = groups.remove(&request.group_id);
        }
        Step::Respond(JoinResult::error(error, request.member_id.clone()))
    };
    if total_members(all_groups) >= config.max_total_members {
        let _: usize = reclaim_expired(all_groups, now, &request.group_id);
    }
    let at_capacity = total_members(all_groups) >= config.max_total_members;

    let Some(group) = all_groups.get_mut(&request.group_id) else {
        return reject(all_groups, ERROR_UNKNOWN_MEMBER_ID);
    };
    if group.members.len() + group.pending.len() >= config.max_members_per_group {
        tracing::warn!(
            group_id = request.group_id.as_str(),
            max_members_per_group = config.max_members_per_group,
            "a group is full; rejecting JoinGroup. IGGY_KAFKA_MAX_MEMBERS_PER_GROUP raises the cap"
        );
        return reject(all_groups, ERROR_GROUP_MAX_SIZE_REACHED);
    }
    if at_capacity {
        tracing::warn!(
            max_total_members = config.max_total_members,
            "consumer group member limit reached; rejecting JoinGroup. \
             IGGY_KAFKA_MAX_TOTAL_MEMBERS raises the cap"
        );
        return reject(all_groups, ERROR_COORDINATOR_NOT_AVAILABLE);
    }
    let member_id = generate_member_id(request);
    // Checked before an id is handed out too, so a member that could never be admitted is
    // not sent round a `MEMBER_ID_REQUIRED` trip first.
    if group.roster_overflows(config, &member_id, request) {
        return reject(all_groups, ERROR_GROUP_MAX_SIZE_REACHED);
    }
    // A static member is admitted directly, as in Kafka: its instance id already names it.
    if request.require_known_member_id && request.group_instance_id.is_none() {
        let _: Option<Instant> = group
            .pending
            .insert(member_id.clone(), now + request.session_timeout);
        group.bump();
        return Step::Respond(JoinResult::error(ERROR_MEMBER_ID_REQUIRED, member_id));
    }
    admit(group, config, &member_id, request, now)
}

/// Dispatch for a member the group already knows, by phase.
fn rejoin_step(
    group: &mut GroupState,
    config: &GroupCoordinatorConfig,
    request: &JoinRequest,
    is_leader: bool,
    protocols_changed: bool,
    now: Instant,
) -> Step<JoinResult> {
    match group.phase {
        Phase::PreparingRebalance => {
            if let Some(member) = group.members.get_mut(&request.member_id) {
                member.rejoin(request, now, config.max_rebalance_timeout);
            }
            group.bump();
            group.maybe_complete_join(now);
            park_or_respond(group, &request.member_id, now)
        }
        Phase::Stable if is_leader || protocols_changed => {
            if let Some(member) = group.members.get_mut(&request.member_id) {
                member.rejoin(request, now, config.max_rebalance_timeout);
            }
            group.prepare_rebalance(now, Some(&request.member_id));
            group.maybe_complete_join(now);
            park_or_respond(group, &request.member_id, now)
        }
        Phase::CompletingRebalance if protocols_changed => {
            if let Some(member) = group.members.get_mut(&request.member_id) {
                member.rejoin(request, now, config.max_rebalance_timeout);
            }
            group.prepare_rebalance(now, Some(&request.member_id));
            group.maybe_complete_join(now);
            park_or_respond(group, &request.member_id, now)
        }
        Phase::Stable | Phase::CompletingRebalance => {
            if let Some(member) = group.members.get_mut(&request.member_id) {
                member.note_client(request);
                member.session_timeout = request.session_timeout;
                member.session_deadline = now + request.session_timeout;
                // Answering without consuming the snapshot would leave an uncollected one on a
                // member that is not parked, which a later rejoin would serve as a stale answer.
                member.join_response = None;
            }
            Step::Respond(group.current_generation_result(&request.member_id))
        }
    }
}

/// Whether `request` may join while a deletion of the group's offsets runs. Only a member that joins
/// with the subscription it has may: it adds no topic to those the group subscribes to.
///
/// The caller refuses any other join with a code that clients retry. A member that gets it keeps its
/// session: the Java consumer sends no heartbeat while it joins, so its retries are all that shows
/// it alive.
pub fn joins_during_deletion(groups: &mut Groups, request: &JoinRequest, now: Instant) -> bool {
    if !tick_group(groups, &request.group_id, now) {
        return false;
    }
    let Some(group) = groups.get_mut(&request.group_id) else {
        return false;
    };
    let instance_id = request.group_instance_id.as_ref();
    // A static member that restarted has no member id yet, and its instance id names it.
    let member_id = if request.member_id.is_empty() {
        instance_id.and_then(|instance_id| group.static_holder(instance_id))
    } else {
        Some(&request.member_id)
    };
    let Some(member_id) = member_id.cloned() else {
        return false;
    };
    if group.validate_member(&member_id, instance_id).is_err() {
        return false;
    }
    group.restart_session(&member_id, now);
    group
        .members
        .get(&member_id)
        .is_some_and(|member| member.protocols == request.protocols)
}

/// The waiter is checked against its instance id's holder again, so one whose instance was
/// taken over while it slept is answered `FENCED_INSTANCE_ID`, as Kafka's `replaceStaticMember`
/// answers it at once.
pub fn join_resume_step(
    groups: &mut Groups,
    group_id: &StrBytes,
    member_id: &StrBytes,
    group_instance_id: Option<&StrBytes>,
    now: Instant,
) -> Step<JoinResult> {
    if !tick_group(groups, group_id, now) {
        return Step::Respond(JoinResult::error(
            ERROR_UNKNOWN_MEMBER_ID,
            member_id.clone(),
        ));
    }
    let Some(group) = groups.get_mut(group_id) else {
        return Step::Respond(JoinResult::error(
            ERROR_UNKNOWN_MEMBER_ID,
            member_id.clone(),
        ));
    };
    if let Err(error) = group.validate_member(member_id, group_instance_id) {
        return Step::Respond(JoinResult::error(error, member_id.clone()));
    }
    park_or_respond(group, member_id, now)
}

pub fn heartbeat_step(
    groups: &mut Groups,
    group_id: &StrBytes,
    generation_id: i32,
    member_id: &StrBytes,
    group_instance_id: Option<&StrBytes>,
    now: Instant,
) -> i16 {
    if !tick_group(groups, group_id, now) {
        return ERROR_UNKNOWN_MEMBER_ID;
    }
    let Some(group) = groups.get_mut(group_id) else {
        return ERROR_UNKNOWN_MEMBER_ID;
    };
    if let Err(error) = group.validate_member(member_id, group_instance_id) {
        return error;
    }
    if generation_id != group.generation_id {
        return ERROR_ILLEGAL_GENERATION;
    }
    group.restart_session(member_id, now);
    if group.phase == Phase::PreparingRebalance {
        ERROR_REBALANCE_IN_PROGRESS
    } else {
        ERROR_NONE
    }
}

/// How long a gateway that takes the group over keeps `member_id` at least when the member does not
/// come to it: until its session ends, which starts again there, or until a rebalance that another
/// member opens ends without it. `None` when the group has no such member.
pub fn kept_without_contact(
    groups: &Groups,
    group_id: &StrBytes,
    member_id: &StrBytes,
) -> Option<Duration> {
    let member = groups.get(group_id)?.members.get(member_id)?;
    Some(member.session_timeout.min(member.rebalance_timeout))
}

#[cfg(test)]
pub fn sync_step(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    request: &SyncRequest,
    now: Instant,
) -> Step<SyncResult> {
    match sync_or_store_step(groups, config, request, now, false) {
        SyncStep::Step(step) => step,
        // Asked for no store, so never reached.
        SyncStep::Store(..) => Step::Respond(SyncResult::error(ERROR_UNKNOWN_SERVER_ERROR)),
    }
}

/// [`sync_step`], except that with `store_first` the leader's sync completing a generation asks
/// for that state to be stored before the group turns `Stable`.
pub fn sync_or_store_step(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    request: &SyncRequest,
    now: Instant,
    store_first: bool,
) -> SyncStep {
    if !tick_group(groups, &request.group_id, now) {
        return SyncStep::Step(Step::Respond(SyncResult::error(ERROR_UNKNOWN_MEMBER_ID)));
    }
    let largest_assignment = request
        .assignments
        .iter()
        .map(|(_, blob)| blob.len())
        .max()
        .unwrap_or(0);

    let Some(group) = groups.get_mut(&request.group_id) else {
        return SyncStep::Step(Step::Respond(SyncResult::error(ERROR_UNKNOWN_MEMBER_ID)));
    };
    if let Err(error) =
        group.validate_member(&request.member_id, request.group_instance_id.as_ref())
    {
        return SyncStep::Step(Step::Respond(SyncResult::error(error)));
    }
    if request.generation_id != group.generation_id {
        return SyncStep::Step(Step::Respond(SyncResult::error(ERROR_ILLEGAL_GENERATION)));
    }
    let protocol_mismatch = request
        .protocol_type
        .as_ref()
        .is_some_and(|protocol_type| *protocol_type != group.protocol_type)
        || request
            .protocol_name
            .as_ref()
            .is_some_and(|name| Some(name) != group.protocol_name.as_ref());
    if protocol_mismatch {
        return SyncStep::Step(Step::Respond(SyncResult::error(
            ERROR_INCONSISTENT_GROUP_PROTOCOL,
        )));
    }
    if largest_assignment > config.max_member_blob_bytes {
        tracing::warn!(
            group_id = request.group_id.as_str(),
            bytes = largest_assignment,
            max_member_blob_bytes = config.max_member_blob_bytes,
            "an assignment is over the member cap; rejecting SyncGroup. \
             IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES raises the cap"
        );
        return SyncStep::Step(Step::Respond(SyncResult::error(ERROR_INVALID_REQUEST)));
    }

    let step = match group.phase {
        Phase::PreparingRebalance => Step::Respond(SyncResult::error(ERROR_REBALANCE_IN_PROGRESS)),
        Phase::Stable => {
            group.mark_synced(&request.member_id);
            group.restart_session(&request.member_id, now);
            Step::Respond(group.sync_result(&request.member_id))
        }
        // A leader that syncs again while its first sync is stored waits like a follower.
        Phase::CompletingRebalance
            if group.leader.as_ref() == Some(&request.member_id) && group.storing.is_none() =>
        {
            if store_first {
                let snapshot = group.snapshot_with(&request.assignments);
                group.storing = Some(
                    request
                        .assignments
                        .iter()
                        .map(|(member_id, blob)| (owned_str(member_id), blob.clone()))
                        .collect(),
                );
                group.mark_synced(&request.member_id);
                group.restart_session(&request.member_id, now);
                return SyncStep::Store(snapshot, group.waiting(&request.member_id));
            }
            group.apply_assignments(&request.assignments, now);
            Step::Respond(group.sync_result(&request.member_id))
        }
        Phase::CompletingRebalance => {
            group.mark_synced(&request.member_id);
            group.restart_session(&request.member_id, now);
            group.park(&request.member_id, now)
        }
    };
    SyncStep::Step(step)
}

/// Ends the store that [`sync_or_store_step`] asked for, and answers the leader that sent
/// `request`. Once stored, the group turns `Stable` and its parked members get their assignments. A
/// refused store opens a rebalance, and the leader gets the refusal. A group that moved on during
/// the store, because a member left or a session ended, answers `REBALANCE_IN_PROGRESS`. A leader
/// that is no longer a member changes nothing. A group that is gone answers the refusal of the
/// store, else `gone`.
pub fn finish_store(
    groups: &mut Groups,
    request: &SyncRequest,
    stored: Result<(), i16>,
    gone: i16,
    now: Instant,
) -> SyncResult {
    let Some(group) = groups.get_mut(&request.group_id) else {
        return SyncResult::error(stored.err().unwrap_or(gone));
    };
    // A group that emptied during the store can have formed again, up to the same generation and a
    // store of its own. Member ids do not repeat, so the leader of that store is another member.
    if let Err(error) =
        group.validate_member(&request.member_id, request.group_instance_id.as_ref())
    {
        return SyncResult::error(error);
    }
    // The store can outlast the session, with no tick since.
    group.restart_session(&request.member_id, now);
    if group.phase != Phase::CompletingRebalance || group.generation_id != request.generation_id {
        return SyncResult::error(ERROR_REBALANCE_IN_PROGRESS);
    }
    let Some(assignments) = group.storing.take() else {
        return SyncResult::error(ERROR_REBALANCE_IN_PROGRESS);
    };
    match stored {
        Ok(()) => {
            group.apply_assignments(&assignments, now);
            group.sync_result(&request.member_id)
        }
        Err(refusal) => {
            group.prepare_rebalance(now, None);
            SyncResult::error(refusal)
        }
    }
}

/// Like [`join_resume_step`], the waiter is checked against its instance id's holder again.
pub fn sync_resume_step(
    groups: &mut Groups,
    group_id: &StrBytes,
    member_id: &StrBytes,
    group_instance_id: Option<&StrBytes>,
    generation_id: i32,
    now: Instant,
) -> Step<SyncResult> {
    if !tick_group(groups, group_id, now) {
        return Step::Respond(SyncResult::error(ERROR_UNKNOWN_MEMBER_ID));
    }
    let Some(group) = groups.get_mut(group_id) else {
        return Step::Respond(SyncResult::error(ERROR_UNKNOWN_MEMBER_ID));
    };
    if let Err(error) = group.validate_member(member_id, group_instance_id) {
        return Step::Respond(SyncResult::error(error));
    }
    if group.generation_id != generation_id {
        return Step::Respond(SyncResult::error(ERROR_REBALANCE_IN_PROGRESS));
    }
    if let Some(result) = group
        .members
        .get(member_id)
        .and_then(|member| member.sync_response.clone())
    {
        return Step::Respond(result);
    }
    match group.phase {
        Phase::PreparingRebalance => Step::Respond(SyncResult::error(ERROR_REBALANCE_IN_PROGRESS)),
        Phase::Stable => Step::Respond(group.sync_result(member_id)),
        Phase::CompletingRebalance => group.park(member_id, now),
    }
}

/// Never creates a group, and removes one the leave empties rather than leaving it for
/// `reclaim_expired`.
pub fn leave_step(groups: &mut Groups, request: &LeaveRequest, now: Instant) -> LeaveResult {
    if request.group_id.is_empty() {
        return LeaveResult::error(ERROR_INVALID_GROUP_ID);
    }
    let unknown = || LeaveResult {
        error: ERROR_NONE,
        members: request
            .members
            .iter()
            .map(|identity| LeftMember::from((identity, ERROR_UNKNOWN_MEMBER_ID)))
            .collect(),
    };
    if !tick_group(groups, &request.group_id, now) {
        return unknown();
    }
    let Some(group) = groups.get_mut(&request.group_id) else {
        return unknown();
    };

    let mut departed = Departures::default();
    let mut members = Vec::with_capacity(request.members.len());
    for identity in &request.members {
        let error = group.leave_one(identity, &mut departed);
        members.push(LeftMember::from((identity, error)));
    }
    group.after_departure(&departed, now);

    if group.is_empty() {
        let _: Option<GroupState> = groups.remove(&request.group_id);
    }
    LeaveResult {
        error: ERROR_NONE,
        members,
    }
}

/// Kafka's `ClassicGroup.validateDeleteGroup`. A group with no joined members is `Empty`, and
/// `DeleteGroups` deletes it.
pub fn group_removal(groups: &mut Groups, group_id: &StrBytes, now: Instant) -> GroupRemoval {
    if !tick_group(groups, group_id, now) {
        return GroupRemoval::Absent;
    }
    if groups
        .get(group_id)
        .is_some_and(|group| !group.members.is_empty())
    {
        GroupRemoval::Live
    } else {
        GroupRemoval::Empty
    }
}

/// Removes `group_id` when it is [`GroupRemoval::Empty`], with the ids that wait to join it. A join
/// with one of those ids gets `UNKNOWN_MEMBER_ID`, and the client joins again from scratch.
pub fn remove_empty(groups: &mut Groups, group_id: &StrBytes, now: Instant) {
    if group_removal(groups, group_id, now) == GroupRemoval::Empty {
        let _: Option<GroupState> = groups.remove(group_id);
    }
}

/// Kafka's `ClassicGroup.validateOffsetDelete` and `isSubscribedToTopic`.
pub fn offset_deletion(groups: &mut Groups, group_id: &StrBytes, now: Instant) -> OffsetDeletion {
    if !tick_group(groups, group_id, now) {
        return OffsetDeletion::Absent;
    }
    let Some(group) = groups.get(group_id) else {
        return OffsetDeletion::Absent;
    };
    if group.members.is_empty() {
        return OffsetDeletion::Allowed(Subscribed::Topics(HashSet::new()));
    }
    if group.protocol_type.as_str() != CONSUMER_PROTOCOL_TYPE {
        return OffsetDeletion::Refused;
    }
    OffsetDeletion::Allowed(group.subscribed())
}

/// Adds the topics of a consumer's `ConsumerProtocolSubscription` to `topics`. The bytes hold a
/// version, then the topics and the user data of v0, which every later version keeps as its
/// prefix. Kafka reads the same prefix. `None` when the bytes do not hold it, or for a negative
/// version, which Kafka's `ConsumerProtocol.checkSubscriptionVersion` refuses.
///
/// Read by hand, not by `kafka_protocol`, which sizes a `Vec` from a declared count before it
/// checks the bytes (see `protocol::bounds_guard`), and a member chose these bytes. Nothing is
/// reserved from the count either, since this runs under the coordinator's lock.
fn add_subscription_topics(metadata: &[u8], topics: &mut HashSet<String>) -> Option<()> {
    let mut rest = metadata;
    if take_i16(&mut rest)? < 0 {
        return None;
    }
    let count = usize::try_from(take_i32(&mut rest)?).ok()?;
    // Each topic takes at least its 2 length bytes.
    if count > rest.len() / 2 {
        return None;
    }
    for _ in 0..count {
        let len = usize::try_from(take_i16(&mut rest)?).ok()?;
        let (name, after) = rest.split_at_checked(len)?;
        let _: bool = topics.insert(String::from_utf8_lossy(name).into_owned());
        rest = after;
    }
    // A negative length is null user data.
    if let Ok(user_data_len) = usize::try_from(take_i32(&mut rest)?) {
        let _: &[u8] = rest.get(..user_data_len)?;
    }
    Some(())
}

fn take_i16(rest: &mut &[u8]) -> Option<i16> {
    let (bytes, after) = rest.split_first_chunk::<2>()?;
    *rest = after;
    Some(i16::from_be_bytes(*bytes))
}

fn take_i32(rest: &mut &[u8]) -> Option<i32> {
    let (bytes, after) = rest.split_first_chunk::<4>()?;
    *rest = after;
    Some(i32::from_be_bytes(*bytes))
}

/// How one requested id is answered. Priced before [`GroupState::description`] copies blobs.
#[derive(Clone, Copy)]
enum DescribedChoice {
    /// Not in the map after the tick. Encoded as `Empty` when the group holds offsets in Iggy,
    /// and as `Dead` otherwise.
    Missing,
    /// `summary` is Kafka's `summaryNoMetadata` shape.
    Present { summary: bool },
    /// Does not fit in the bytes still left in this response.
    TooLarge,
}

/// One entry per distinct id, first-seen order, after that group's usual expiry tick.
///
/// Ids are deduped before the tick, so a request that repeats one group does not walk it once
/// per copy. Each group is priced on its own. One that does not fit by itself is answered
/// without member metadata. One that does not fit in what the earlier groups left is answered
/// with [`ERROR_UNKNOWN_SERVER_ERROR`]. The connection is not closed: outbound frames are not
/// capped, and closing makes `kafka-consumer-groups.sh --describe --all-groups` retry the same
/// request until the client times out.
pub fn describe_groups(
    groups: &mut Groups,
    group_ids: &[StrBytes],
    version: i16,
    max_frame_size: usize,
    now: Instant,
) -> Vec<Option<GroupDescription>> {
    let group_ids = dedup_first_seen(group_ids);
    for group_id in &group_ids {
        let _: bool = tick_group(groups, group_id, now);
    }
    choose_described(version, groups, &group_ids, max_frame_size)
        .into_iter()
        .zip(group_ids)
        .map(|(choice, group_id)| match choice {
            DescribedChoice::Missing => None,
            DescribedChoice::TooLarge => Some(too_large_description(&group_id)),
            DescribedChoice::Present { summary } => groups
                .get(&group_id)
                .map(|group| group.description(&group_id, summary)),
        })
        .collect()
}

/// The groups per Kafka state and their members, counting the groups that [`list_groups`]
/// lists at `now`.
pub fn census(groups: &Groups, now: Instant) -> GroupCensus {
    let mut states: Vec<(&'static str, usize)> = [
        GROUP_STATE_EMPTY,
        GROUP_STATE_PREPARING_REBALANCE,
        GROUP_STATE_COMPLETING_REBALANCE,
        GROUP_STATE_STABLE,
    ]
    .map(|state| (state, 0))
    .to_vec();
    let mut members = 0;
    for group in groups
        .values()
        .filter(|group| !group.deadlines_elapsed(now))
    {
        let state = group.reported_state();
        match states.iter_mut().find(|(known, _)| *known == state) {
            Some((_, count)) => *count += 1,
            None => states.push((state, 1)),
        }
        members += group.members.len();
    }
    GroupCensus { states, members }
}

/// Groups currently in the map, ordered by group id.
///
/// Does not tick. Groups whose sessions and pending ids are already past `now` are skipped so
/// the list agrees with a describe of the same id, which would tick them away and answer `Dead`.
pub fn list_groups(groups: &Groups, now: Instant) -> Vec<GroupListing> {
    let mut listed: Vec<GroupListing> = groups
        .iter()
        .filter(|(_, group)| !group.deadlines_elapsed(now))
        .map(|(group_id, group)| GroupListing {
            group_id: group_id.clone(),
            protocol_type: group.protocol_type.clone(),
            state: group.reported_state(),
        })
        .collect();
    listed.sort_by(|left, right| left.group_id.cmp(&right.group_id));
    listed
}

fn too_large_description(group_id: &StrBytes) -> GroupDescription {
    GroupDescription {
        group_id: group_id.clone(),
        error: ERROR_UNKNOWN_SERVER_ERROR,
        state: "",
        protocol_type: StrBytes::from_static_str(""),
        protocol_name: None,
        members: Vec::new(),
    }
}

fn choose_described(
    version: i16,
    groups: &Groups,
    group_ids: &[StrBytes],
    max_frame_size: usize,
) -> Vec<DescribedChoice> {
    let mut used = describe_fixed_len(version, group_ids.len());
    let mut choices = Vec::with_capacity(group_ids.len());
    for group_id in group_ids {
        let Some(group) = groups.get(group_id) else {
            let missing = missing_described_len(version, group_id);
            if used.saturating_add(missing) <= max_frame_size {
                used += missing;
                choices.push(DescribedChoice::Missing);
            } else {
                used = used.saturating_add(too_large_described_len(version, group_id));
                choices.push(DescribedChoice::TooLarge);
            }
            continue;
        };
        let natural_summary = group.phase != Phase::Stable;
        let natural = group.described_len(version, group_id, natural_summary);
        if used.saturating_add(natural) <= max_frame_size {
            used += natural;
            choices.push(DescribedChoice::Present {
                summary: natural_summary,
            });
            continue;
        }
        // Full metadata does not fit in what is left. Use the summary shape only when the group
        // would not fit even as the only group in the response. A group that fits alone and
        // loses the rest of the batch gets an error, so a later describe of that id still
        // returns the assignment.
        if !natural_summary {
            let alone =
                describe_fixed_len(version, 1) + group.described_len(version, group_id, false);
            if alone > max_frame_size {
                let summary = group.described_len(version, group_id, true);
                if used.saturating_add(summary) <= max_frame_size {
                    used += summary;
                    choices.push(DescribedChoice::Present { summary: true });
                    continue;
                }
            }
        }
        used = used.saturating_add(too_large_described_len(version, group_id));
        choices.push(DescribedChoice::TooLarge);
    }
    choices
}

/// Header plus body for the choices [`choose_described`] would make. The 4-byte length prefix
/// `send_response` writes is not part of that value. Test-only: production prices inside
/// [`choose_described`] and does not need the summed total.
#[cfg(test)]
fn describe_frame_len(
    version: i16,
    groups: &Groups,
    group_ids: &[StrBytes],
    max_frame_size: usize,
) -> usize {
    let group_ids = dedup_first_seen(group_ids);
    let mut total = describe_fixed_len(version, group_ids.len());
    for (group_id, choice) in group_ids.iter().zip(choose_described(
        version,
        groups,
        &group_ids,
        max_frame_size,
    )) {
        let group_bytes = match choice {
            DescribedChoice::Missing => missing_described_len(version, group_id),
            DescribedChoice::TooLarge => too_large_described_len(version, group_id),
            DescribedChoice::Present { summary } => groups
                .get(group_id)
                .map_or(0, |group| group.described_len(version, group_id, summary)),
        };
        total = total.saturating_add(group_bytes);
    }
    total
}

fn describe_fixed_len(version: i16, group_count: usize) -> usize {
    let mut total = kafka_response_header_len(API_KEY_DESCRIBE_GROUPS, version);
    if version >= 1 {
        total += 4;
    }
    total += kafka_array_prefix(version >= 5, group_count);
    if version >= 5 {
        total += 1;
    }
    total
}

/// Per-group `UNKNOWN_SERVER_ERROR`. v6 carries [`DESCRIBE_RESPONSE_TOO_LARGE`]; older versions
/// have no `error_message` field. Matches `described_group` in the handler.
fn too_large_described_len(version: i16, group_id: &StrBytes) -> usize {
    let flexible = version >= 5;
    let mut total = 2;
    if version >= 6 {
        total += kafka_string_len(true, DESCRIBE_RESPONSE_TOO_LARGE.len());
    }
    total += kafka_string_len(flexible, group_id.len());
    total += kafka_string_len(flexible, 0);
    total += kafka_string_len(flexible, 0);
    total += kafka_string_len(flexible, 0);
    total += kafka_array_prefix(flexible, 0);
    if version >= 3 {
        total += 4;
    }
    if flexible {
        total += 1;
    }
    total
}

/// A group that is not in the map. The handler answers it after this lock is released, `Empty`
/// when it holds offsets in Iggy and `Dead` otherwise, so it is priced as the larger answer. A
/// `COORDINATOR_LOAD_IN_PROGRESS` answer, for when the handler cannot tell, is smaller than both.
fn missing_described_len(version: i16, group_id: &StrBytes) -> usize {
    dead_described_len(version, group_id).max(offsets_only_described_len(version, group_id))
}

/// v6 carries `GROUP_ID_NOT_FOUND` and `Group {id} not found.`. Older versions encode error 0 and
/// omit `error_message`. Matches `missing_group` in the handler.
fn dead_described_len(version: i16, group_id: &StrBytes) -> usize {
    let flexible = version >= 5;
    let mut total = 2;
    if version >= 6 {
        let message_len = "Group ".len() + group_id.len() + " not found.".len();
        total += kafka_string_len(true, message_len);
    }
    total += kafka_string_len(flexible, group_id.len());
    total += kafka_string_len(flexible, "Dead".len());
    total += kafka_string_len(flexible, 0);
    total += kafka_string_len(flexible, 0);
    total += kafka_array_prefix(flexible, 0);
    if version >= 3 {
        total += 4;
    }
    if flexible {
        total += 1;
    }
    total
}

/// Error 0 with a null v6 `error_message`, `Empty`, [`OFFSETS_ONLY_PROTOCOL_TYPE`], no protocol
/// and no members. Matches [`GroupDescription::offsets_only`] through `described_group`.
fn offsets_only_described_len(version: i16, group_id: &StrBytes) -> usize {
    let flexible = version >= 5;
    let mut total = 2;
    if version >= 6 {
        total += kafka_nullable_string_len(true, None);
    }
    total += kafka_string_len(flexible, group_id.len());
    total += kafka_string_len(flexible, GROUP_STATE_EMPTY.len());
    total += kafka_string_len(flexible, OFFSETS_ONLY_PROTOCOL_TYPE.len());
    total += kafka_string_len(flexible, 0);
    total += kafka_array_prefix(flexible, 0);
    if version >= 3 {
        total += 4;
    }
    if flexible {
        total += 1;
    }
    total
}

fn kafka_response_header_len(api_key: i16, version: i16) -> usize {
    if response_header_version(api_key, version) >= 1 {
        5
    } else {
        4
    }
}

fn kafka_nullable_string_len(flexible: bool, bytes: Option<usize>) -> usize {
    match bytes {
        Some(bytes) => kafka_string_len(flexible, bytes),
        None if flexible => 1,
        None => 2,
    }
}

fn kafka_bytes_len(flexible: bool, bytes: usize) -> usize {
    if flexible {
        kafka_compact_prefix(bytes) + bytes
    } else {
        4 + bytes
    }
}

fn kafka_array_prefix(flexible: bool, count: usize) -> usize {
    if flexible {
        kafka_compact_prefix(count)
    } else {
        4
    }
}
/// Kafka's `ClassicGroup.validateOffsetCommit`. Never creates a group.
///
/// A group with no members is Kafka's `Empty`: a negative generation commits without a member. A
/// gateway restart empties every group, so a member's next commit gets `UNKNOWN_MEMBER_ID` and it
/// rejoins. Kafka's v9 answer, `GROUP_ID_NOT_FOUND`, is fatal in the Java consumer.
pub fn commit_step(groups: &mut Groups, request: &CommitRequest, now: Instant) -> i16 {
    if !is_valid_group_id(&request.group_id) {
        return ERROR_INVALID_GROUP_ID;
    }
    let empty = || {
        if request.generation_id < 0 {
            ERROR_NONE
        } else {
            ERROR_UNKNOWN_MEMBER_ID
        }
    };
    if !tick_group(groups, &request.group_id, now) {
        return empty();
    }
    let Some(group) = groups.get_mut(&request.group_id) else {
        return empty();
    };
    if group.members.is_empty() {
        return empty();
    }
    if request.generation_id < 0
        && request.member_id.is_empty()
        && request.group_instance_id.is_none()
    {
        return ERROR_UNKNOWN_MEMBER_ID;
    }
    if let Some(instance_id) = &request.group_instance_id {
        match group.static_holder(instance_id) {
            None => return ERROR_UNKNOWN_MEMBER_ID,
            Some(holder) if *holder != request.member_id => return ERROR_FENCED_INSTANCE_ID,
            Some(_) => {}
        }
    }
    let (generation_id, phase) = (group.generation_id, group.phase);
    let Some(member) = group.members.get_mut(&request.member_id) else {
        return ERROR_UNKNOWN_MEMBER_ID;
    };
    if request.generation_id != generation_id {
        return ERROR_ILLEGAL_GENERATION;
    }
    // A member commits right before it rejoins, so `PreparingRebalance` accepts.
    if phase == Phase::CompletingRebalance {
        return ERROR_REBALANCE_IN_PROGRESS;
    }
    member.session_deadline = now + member.session_timeout;
    ERROR_NONE
}

/// How long an offset call may hold the connection that `member` heartbeats on: `hold`, and at
/// most half of what is left of that member's session, so a heartbeat that waits behind the call
/// still lands in time. A member that is not there, or whose session has ended, leaves `hold`.
pub fn offset_hold(
    groups: &Groups,
    member: &GroupMember,
    hold: Duration,
    now: Instant,
) -> Duration {
    let left = groups
        .get(&member.group_id)
        .and_then(|group| group.members.get(&member.member_id))
        .and_then(|found| found.session_deadline.checked_duration_since(now))
        .filter(|left| !left.is_zero());
    left.map_or(hold, |left| hold.min(left / 2))
}

fn admit(
    group: &mut GroupState,
    config: &GroupCoordinatorConfig,
    member_id: &StrBytes,
    request: &JoinRequest,
    now: Instant,
) -> Step<JoinResult> {
    let _: Option<Instant> = group.pending.remove(member_id);
    // A pending id arrives back as the client's copy of it, a view into its request frame.
    let member_id = &owned_str(member_id);
    group.insert_member(
        member_id.clone(),
        Member::new(request, now, config.max_rebalance_timeout),
    );
    if group.leader.is_none() {
        group.leader = Some(member_id.clone());
    }
    if group.phase == Phase::PreparingRebalance {
        if group.initial {
            if group.join_deadline.is_none() {
                group.rebalance_started = now;
            }
            let cap = group.rebalance_started + group.max_rebalance_timeout();
            group.join_deadline = Some((now + config.initial_rebalance_delay).min(cap));
        } else if group.join_deadline.is_none() {
            // The last member went while an id was on its way back, which closed the window. An
            // id that nobody claims would hold this member until that id's session ends.
            group.join_deadline = Some(now + group.max_rebalance_timeout());
        }
        group.bump();
    } else {
        group.prepare_rebalance(now, Some(member_id));
    }
    group.maybe_complete_join(now);
    park_or_respond(group, member_id, now)
}

/// A static member returning without its member id takes over the one holding its instance id,
/// under a new id (Kafka's `updateStaticMemberThenRebalanceOrCompleteJoin`).
///
/// The assignment and generation carry over, so a `Stable` group does not rebalance unless the
/// returning member's protocols change the selected protocol. With `store_first` that case asks
/// for the group to be stored before the member learns its new id. In `CompletingRebalance` the
/// leader may already be assigning to the old id, so a rebalance opens. Capacity caps do not
/// apply: the group does not grow.
fn replace_static(
    group: &mut GroupState,
    config: &GroupCoordinatorConfig,
    old_member_id: &StrBytes,
    request: &JoinRequest,
    now: Instant,
    store_first: bool,
) -> JoinStep {
    let new_member_id = generate_member_id(request);
    if group.roster_overflows_replacing(config, old_member_id, &new_member_id, request) {
        return JoinStep::Step(Step::Respond(JoinResult::error(
            ERROR_GROUP_MAX_SIZE_REACHED,
            request.member_id.clone(),
        )));
    }
    let previous_leader = group.leader.clone().unwrap_or_default();
    let instance_id = request.group_instance_id.clone().unwrap_or_default();
    let holder = group.static_members.get_mut(&instance_id);
    let (Some(holder), Some(mut rejoining)) = (holder, group.members.remove(old_member_id)) else {
        return JoinStep::Step(Step::Respond(JoinResult::error(
            ERROR_UNKNOWN_MEMBER_ID,
            request.member_id.clone(),
        )));
    };
    *holder = new_member_id.clone();
    let previous = rejoining.previous_join();
    rejoining.rejoin(request, now, config.max_rebalance_timeout);
    // A request of the previous incarnation can still wait, and says nothing about this one.
    rejoining.waiting = Waiting::default();
    let _: Option<Member> = group.members.insert(new_member_id.clone(), rejoining);
    if group.leader.as_ref() == Some(old_member_id) {
        group.leader = Some(new_member_id.clone());
    }

    match group.phase {
        Phase::Stable => {
            let leader = group.leader.clone().unwrap_or_default();
            if group.select_protocol(&leader) == group.protocol_name {
                if let Some(member) = group.members.get_mut(&new_member_id) {
                    member.rejoined = false;
                }
                // The replacement keeps the assignment in effect, so it owes no sync.
                group.mark_synced(&new_member_id);
                group.bump();
                let replacement = Replacement {
                    generation_id: group.generation_id,
                    instance_id,
                    old_member_id: old_member_id.clone(),
                    _waiting: group.waiting(&new_member_id),
                    new_member_id,
                    previous_leader,
                    supports_skip_assignment: request.supports_skip_assignment,
                    previous: Box::new(previous),
                };
                if store_first {
                    return JoinStep::Store(group.snapshot(), replacement);
                }
                return JoinStep::Step(Step::Respond(group.replaced_result(&replacement)));
            }
            group.prepare_rebalance(now, Some(&new_member_id));
        }
        Phase::CompletingRebalance => group.prepare_rebalance(now, Some(&new_member_id)),
        Phase::PreparingRebalance => group.bump(),
    }
    group.maybe_complete_join(now);
    JoinStep::Step(park_or_respond(group, &new_member_id, now))
}

/// Ends the store that [`join_or_store_step`] asked for, and answers the static member. Once
/// stored, it gets the generation in effect. A refused store puts the member it replaced back,
/// as Kafka does, and it gets the refusal with no member id. A member that another join of its
/// instance replaced meanwhile gets `FENCED_INSTANCE_ID`, and one whose instance left gets
/// `UNKNOWN_MEMBER_ID`. A group that is gone answers the refusal of the store, else `gone`.
///
/// Once a rebalance opened during the store, the new member id stays, also after a refusal. The
/// leader can already assign to it, and the member takes it over when it joins again. While that
/// rebalance is open, a stored member gets `UNKNOWN_MEMBER_ID` to join again at once. Java clients
/// before 2.8 throw on `REBALANCE_IN_PROGRESS` in a `JoinGroup` answer.
pub fn finish_replacement(
    groups: &mut Groups,
    group_id: &StrBytes,
    replacement: Replacement,
    stored: Result<(), i16>,
    gone: i16,
    now: Instant,
) -> JoinResult {
    let Some(group) = groups.get_mut(group_id) else {
        return JoinResult::error(stored.err().unwrap_or(gone), StrBytes::new());
    };
    match group.static_holder(&replacement.instance_id) {
        Some(holder) if *holder == replacement.new_member_id => {}
        Some(_) => return JoinResult::error(ERROR_FENCED_INSTANCE_ID, StrBytes::new()),
        None => return JoinResult::error(ERROR_UNKNOWN_MEMBER_ID, StrBytes::new()),
    }
    // As in `finish_store`.
    group.restart_session(&replacement.new_member_id, now);
    let unchanged =
        group.phase == Phase::Stable && group.generation_id == replacement.generation_id;
    match stored {
        Ok(()) if unchanged => group.replaced_result(&replacement),
        Ok(()) if group.phase == Phase::PreparingRebalance => {
            JoinResult::error(ERROR_UNKNOWN_MEMBER_ID, StrBytes::new())
        }
        Ok(()) => group.current_generation_result(&replacement.new_member_id),
        Err(refusal) => {
            if unchanged {
                group.undo_replacement(replacement, now);
            }
            JoinResult::error(refusal, StrBytes::new())
        }
    }
}

fn park_or_respond(group: &mut GroupState, member_id: &StrBytes, now: Instant) -> Step<JoinResult> {
    let Some(member) = group.members.get_mut(member_id) else {
        return Step::Respond(JoinResult::error(
            ERROR_UNKNOWN_MEMBER_ID,
            member_id.clone(),
        ));
    };
    if let Some(result) = member.join_response.take() {
        return Step::Respond(result);
    }
    // Two calls can be in flight for one member id, and only one snapshot is ever minted, so the
    // loser finds nothing here. While a barrier is open it is right to wait for the next one.
    // Once it has closed there is nothing left to wait for, and parking again would be
    // permanent: a member that waits is never reaped, so the waiter would hold its connection,
    // its `max_connections` permit and its member slot until the process dies, and the group
    // could never empty for reclamation either.
    if group.phase != Phase::PreparingRebalance {
        return Step::Respond(group.current_generation_result(member_id));
    }
    group.park(member_id, now)
}

/// Kafka shapes a member id as `groupInstanceId-UUID` for a static member, and as `clientId-UUID`
/// for any other. The UUID matters on its own: a counter would repeat across a gateway restart and
/// turn a stale client's `UNKNOWN_MEMBER_ID` into a silent identity theft.
fn generate_member_id(request: &JoinRequest) -> StrBytes {
    let prefix = match &request.group_instance_id {
        Some(instance_id) => instance_id.as_str(),
        None if !request.client_id.is_empty() => request.client_id.as_str(),
        None => DEFAULT_MEMBER_PREFIX,
    };
    StrBytes::from_string(format!("{prefix}-{}", Uuid::new_v4()))
}

#[cfg(test)]
mod tests;
