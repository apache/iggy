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

//! Consumer groups shared by several gateways, through a coordinator log in Iggy.
//!
//! Each group belongs to one of [`PARTITIONS`] log partitions, by a hash of its id. An Iggy
//! consumer group spreads the partitions over the gateways. The gateway that Iggy gives a
//! partition claims it in the log, and while its claim is the newest it coordinates the groups
//! of that partition: it answers their requests and appends each completed generation, each
//! offset commit and each deletion to the partition. When it stops, the next gateway reads the
//! partition and takes the groups over with their members and offsets.
//!
//! Every gateway announces the partitions it owns on a second topic and reads the others'
//! announcements, so any gateway can name the coordinator of a group and the controller.
//!
//! Each logged offset names its topic's incarnation, the op of Iggy's metadata log that created the
//! topic. The gateway learns of new and deleted topics from Iggy's metadata change log, so it
//! needs the bridge to read that log. An answer skips each offset of an older incarnation than the
//! change log shows. So a topic created again under a deleted one's name never starts at the
//! deleted topic's offsets, also when no gateway heard of the deletion.

mod owners;
mod partition;
pub mod record;
pub mod replay;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::future::join_all;
use kafka_protocol::protocol::StrBytes;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::{Notify, OwnedMutexGuard, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{
    Instant, MissedTickBehavior, interval, interval_at, sleep, sleep_until, timeout_at,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::bridge::{
    BridgeError, CoordinatorLink, DeletedTopic, IggyBridge, OffsetCalls, OffsetGroupListing,
    OffsetWrite, TopicShapes,
};
use crate::coordinator::owners::Owners;
use crate::coordinator::partition::{APPEND_TIMEOUT, LoadError, PartitionLog, Stop, Stopped};
use crate::coordinator::record::{Announcement, Body, CommittedOffset};
use crate::coordinator::replay::{ExpiredOffsets, GroupOffsets, PartitionState, TopicPartition};
use crate::group::{CommitRequest, GroupCoordinator, GroupHome, GroupRemoval, GroupSnapshot};
use crate::observability::CoordinatorCensus;
use crate::protocol::api::{
    ERROR_COORDINATOR_LOAD_IN_PROGRESS, ERROR_COORDINATOR_NOT_AVAILABLE, ERROR_NOT_COORDINATOR,
    ERROR_UNKNOWN_TOPIC_OR_PARTITION,
};

/// Partitions of the coordinator log.
///
/// Never changes: a new count would move nearly every group to another partition. Kafka uses 50
/// and Redpanda 16. 16 spreads evenly over 2, 4 and 8 gateways, and close to evenly over 3 to 7.
pub const PARTITIONS: u32 = 16;

/// How often a gateway reads its share of the partitions from Iggy.
const LEASE_POLL: Duration = Duration::from_secs(1);

/// How long that read may fail before the gateway stops serving its partitions. Iggy may have
/// given them to another gateway meanwhile.
const LEASE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a partition rests after it stopped or a load failed, before a load starts again.
const RELOAD_BACKOFF: Duration = Duration::from_secs(2);

/// How long a partition that a newer gateway wrote rests before a load tries it again.
const UNREADABLE_BACKOFF: Duration = Duration::from_mins(1);

/// How often groups whose members are all gone are dropped, and their state removed from the
/// log.
const SWEEP_EVERY: Duration = Duration::from_secs(5);

/// How long a read of the announcements waits in Iggy for one to land.
const ANNOUNCEMENT_WAIT: Duration = Duration::from_secs(5);

/// How often an owner announces its partitions again. Well inside the announcements' retention.
const DEFAULT_ANNOUNCE_EVERY: Duration = Duration::from_mins(10);

/// How far the last announcement of an owner can be from the last of all gateways before the owner
/// counts as gone. Leaves an owner time to announce itself again after an outage of Iggy.
const DEFAULT_OWNER_LIFETIME: Duration = Duration::from_mins(15);

/// How long a new controller adds no partitions to a topic.
///
/// The one before it can have begun to add some just before. By then that ended, so the count that
/// the new one reads has them. `CreatePartitions` asserts that the limits of its writes fit in it.
pub const DEFAULT_CONTROLLER_HANDOVER: Duration = Duration::from_secs(25);

/// The first pause, and the longest, before a failed announcement goes again. Until one lands,
/// the other gateways send the partition's groups to its last owner.
const ANNOUNCE_RETRY_FIRST: Duration = Duration::from_secs(1);
const ANNOUNCE_RETRY_MAX: Duration = Duration::from_secs(30);

/// Kafka's `offsets.retention.minutes` default. See [`CoordinationConfig::offsets_retention`].
const DEFAULT_OFFSETS_RETENTION: Duration = Duration::from_hours(24 * 7);

/// How often an owner looks for groups whose offsets expired. Kafka's
/// `offsets.retention.check.interval.ms` default.
const DEFAULT_RETENTION_CHECK: Duration = Duration::from_mins(10);

/// The records of one append that drops groups or their offsets, at most, so a sweep of many
/// groups stays under Iggy's message size.
const DROPS_PER_APPEND: usize = 1_000;

/// How long the listing of an expiry check, and each deletion of expired offsets in Iggy, may
/// take. A deletion cut off there can still land, and the next check finds nothing left to delete.
const EXPIRY_DEADLINE: Duration = Duration::from_secs(30);

/// The longest wait between expiry checks after checks that could not list the Iggy groups.
const EXPIRY_BACKOFF_MAX: Duration = Duration::from_hours(1);

/// How long a start waits for the bridge's first read of Iggy's metadata change log.
const CHANGE_LOG_WAIT: Duration = Duration::from_secs(10);

/// Clients that append to the log. A client sends one append at a time.
const WRITERS: usize = 4;

/// How long a load and each sweep still remove the offsets of a topic Iggy deleted. A partition
/// that changes owner meanwhile has no owner to remove them, and a takeover after a crash waits
/// for Iggy's session timeout, 36 s by default. A sweep also takes a commit that was in flight at
/// the deletion, and a removal that failed.
const DELETION_MEMORY: Duration = Duration::from_mins(2);

/// How the coordinator log behaves. Only `offsets_retention` has an environment variable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoordinationConfig {
    /// Records after which an owner writes a checkpoint, so a load reads at most about this many
    /// records past the state, or as many as the state holds when that is more. An owner also
    /// writes one when the last is 24 hours old.
    pub checkpoint_records: u64,
    /// How long the offsets of a group without members stay after its last commit, or after it
    /// lost its last member when that came later (`IGGY_KAFKA_OFFSETS_RETENTION_MINUTES`). The
    /// owner then deletes them in the log and in Iggy. `None` takes Kafka's default, 7 days.
    pub offsets_retention: Option<Duration>,
    /// How often an owner looks for groups whose offsets expired.
    pub retention_check: Duration,
    /// The groups whose offsets one check deletes, at most. The rest wait for the next check, so
    /// a backlog never keeps a check running for long.
    pub expiries_per_check: usize,
    /// The groups whose offsets one deletion in Iggy takes. Their joins and commits wait for it.
    pub expiries_per_deletion: usize,
    /// The groups without members whose state one append removes from the log, at most, so a
    /// cleanup of many groups stays under Iggy's message size.
    pub removals_per_append: usize,
    /// How often an owner announces its partitions again.
    pub announce_every: Duration,
    /// How far the last announcement of an owner can be from the last of all gateways before the
    /// owner counts as gone. Longer than `announce_every`, and the same on every gateway.
    pub owner_lifetime: Duration,
    /// How long after it became the controller a gateway adds no partitions to a topic. Only a test
    /// sets less than [`DEFAULT_CONTROLLER_HANDOVER`].
    pub controller_handover: Duration,
}

impl CoordinationConfig {
    /// [`Self::offsets_retention`], or Kafka's default.
    #[must_use]
    pub fn retention(&self) -> Duration {
        self.offsets_retention.unwrap_or(DEFAULT_OFFSETS_RETENTION)
    }
}

impl Default for CoordinationConfig {
    fn default() -> Self {
        Self {
            checkpoint_records: 10_000,
            offsets_retention: None,
            retention_check: DEFAULT_RETENTION_CHECK,
            expiries_per_check: 1_000,
            expiries_per_deletion: 100,
            removals_per_append: DROPS_PER_APPEND,
            announce_every: DEFAULT_ANNOUNCE_EVERY,
            owner_lifetime: DEFAULT_OWNER_LIFETIME,
            controller_handover: DEFAULT_CONTROLLER_HANDOVER,
        }
    }
}

/// FNV-1a: every gateway and every version maps a key to the same partition.
fn fnv1a(parts: &[&[u8]]) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for part in parts {
        for byte in *part {
            hash ^= u32::from(*byte);
            hash = hash.wrapping_mul(0x0100_0193);
        }
    }
    hash
}

/// The log partition that holds `group_id`.
#[must_use]
pub fn partition_of_group(group_id: &str) -> u32 {
    fnv1a(&[group_id.as_bytes()]) % PARTITIONS
}

/// Who owns each log partition at one moment, for one answer that names the controller and the
/// live gateways.
#[derive(Debug, Clone)]
pub struct Placement {
    own: u16,
    controller: Option<u16>,
    /// The owner of each partition, `None` where none is known. `None` as a whole without the
    /// coordinator log: then this gateway is the controller and every listed gateway is live.
    owners: Option<Vec<Option<u16>>>,
}

impl Placement {
    /// This gateway alone is the controller, and every listed gateway counts as live.
    #[must_use]
    pub const fn alone(own: u16) -> Self {
        Self {
            own,
            controller: Some(own),
            owners: None,
        }
    }

    /// A placement with `controller`, and with `owners` as the owner of each partition, for a test
    /// of the answers.
    #[cfg(test)]
    pub(crate) const fn with_owners(
        own: u16,
        controller: Option<u16>,
        owners: Vec<Option<u16>>,
    ) -> Self {
        Self {
            own,
            controller,
            owners: Some(owners),
        }
    }

    /// The controller, or `None` while none is known.
    #[must_use]
    pub const fn controller(&self) -> Option<u16> {
        self.controller
    }

    /// Whether `node_id` owns a partition, or is this gateway. Every gateway is live without the
    /// coordinator log.
    #[must_use]
    pub fn is_live(&self, node_id: u16) -> bool {
        node_id == self.own
            || self
                .owners
                .as_ref()
                .is_none_or(|owners| owners.contains(&Some(node_id)))
    }
}

/// This gateway's part in coordinating groups with the other gateways.
pub struct Coordination {
    node_id: u16,
    config: CoordinationConfig,
    link: Arc<CoordinatorLink>,
    /// Deletes the expired offsets in Iggy.
    bridge: Arc<IggyBridge>,
    groups: GroupCoordinator,
    /// The partitions this gateway serves, each with its log.
    served: RwLock<HashMap<u32, Arc<PartitionLog>>>,
    /// The partitions a load runs for.
    loading: Mutex<HashSet<u32>>,
    /// Until when each partition rests after it stopped here or its load failed.
    rested: Mutex<HashMap<u32, Instant>>,
    /// The announced owner of each partition.
    owners: RwLock<Owners>,
    /// The announcements of this gateway still to send, the newest per partition.
    announcements: Mutex<HashMap<u32, Announcement>>,
    /// Wakes the task that sends them.
    announce: Notify,
    /// The topics Iggy deleted within [`DELETION_MEMORY`], with when this gateway learned it.
    deleted_topics: Mutex<VecDeque<(Instant, DeletedTopic)>>,
    /// When this gateway last missed topic deletions, so loads look for them in `topics`.
    missed_deletions: Mutex<Option<Instant>>,
    /// The Kafka topics Iggy holds, as its change log shows them.
    topics: watch::Receiver<Arc<TopicShapes>>,
    /// The owners that a listener of this gateway does not list, each warned of once.
    unlisted: Mutex<HashSet<u16>>,
    stopped: mpsc::UnboundedSender<Stopped>,
    /// Stops the lease loop and the loads. A child of `cancel`, and the first step of a shutdown.
    leasing: CancellationToken,
    /// The lease loop, which a shutdown waits for.
    lease_loop: Mutex<Option<JoinHandle<()>>>,
    /// Stops the expiry checks. A child of `cancel`, cancelled first by a shutdown.
    expiry: CancellationToken,
    /// Held by each deletion of expired offsets, from its fence to its last append. A shutdown waits
    /// for it before it hands the partitions over, so the next owner's log matches Iggy.
    expiring: tokio::sync::Mutex<()>,
    /// Each expired group whose last deletion in Iggy failed, and when.
    failing: Mutex<HashMap<String, Instant>>,
    holds: ExpiryHolds,
    /// When the lease loop last read this gateway's share of the partitions from Iggy.
    lease_read: Mutex<Instant>,
    cancel: CancellationToken,
}

/// A group whose offsets expired, as one check found it.
struct Expiry {
    log: Arc<PartitionLog>,
    group_id: String,
}

/// Why an expiry check deleted nothing.
#[derive(Debug, thiserror::Error)]
enum ListingFailed {
    #[error(transparent)]
    Bridge(#[from] BridgeError),
    #[error("the bridge user may not list the Iggy groups of the Kafka topics {0:?}")]
    Unlisted(Vec<String>),
}

/// A step of an expiry check that a test can hold it at. See [`Coordination::hold_expiry`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryStep {
    /// The check found the expired groups and listed their Iggy groups. No group is fenced yet.
    Found,
    /// A deletion fenced its groups, and has not checked them again or deleted anything.
    Fenced,
}

/// Where tests hold expiry checks.
#[derive(Debug, Default)]
struct ExpiryHolds {
    found: Arc<tokio::sync::Mutex<()>>,
    fenced: Arc<tokio::sync::Mutex<()>>,
    /// The step a check waits at.
    waiting: watch::Sender<Option<ExpiryStep>>,
}

impl ExpiryHolds {
    const fn of(&self, step: ExpiryStep) -> &Arc<tokio::sync::Mutex<()>> {
        match step {
            ExpiryStep::Found => &self.found,
            ExpiryStep::Fenced => &self.fenced,
        }
    }

    /// Waits while a test holds `step`.
    async fn pass(&self, step: ExpiryStep) {
        let hold = self.of(step);
        if hold.try_lock().is_ok() {
            return;
        }
        let _: Option<ExpiryStep> = self.waiting.send_replace(Some(step));
        drop(hold.lock().await);
        let _: Option<ExpiryStep> = self.waiting.send_replace(None);
    }
}

impl Coordination {
    /// Reads which gateway owns each partition, joins the lease group and starts serving the
    /// partitions Iggy gives this gateway. Makes itself the home of `groups`.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidConfig`] when the bridge cannot read Iggy's metadata change log, or
    /// `config` sets a zero retention or check interval, and [`BridgeError::Timeout`] when the
    /// first read of the change log does not end in time. Another [`BridgeError`] when the log
    /// cannot be prepared in Iggy, the announcements not read or the lease group not joined.
    pub async fn start(
        bridge: &Arc<IggyBridge>,
        groups: GroupCoordinator,
        node_id: u16,
        config: CoordinationConfig,
        cancel: CancellationToken,
    ) -> Result<Arc<Self>, BridgeError> {
        if config.retention().is_zero()
            || config.retention_check.is_zero()
            || config.expiries_per_check == 0
            || config.expiries_per_deletion == 0
            || config.removals_per_append == 0
            || config.announce_every.is_zero()
        {
            return Err(BridgeError::InvalidConfig(
                "the offsets retention, the interval of its check, the expiries of a check, the \
                 removals of an append and the interval of the announcements must be above zero"
                    .to_string(),
            ));
        }
        // Before the join, so no deletion slips between a load and this.
        let deletions = bridge.topic_deletions();
        let topics = bridge.topic_shapes();
        match bridge
            .follows_change_log(Instant::now() + CHANGE_LOG_WAIT)
            .await
        {
            Some(true) => {}
            Some(false) => {
                return Err(BridgeError::InvalidConfig(
                    "the coordinator log needs Iggy's metadata change log, which the bridge \
                     cannot read: without it a topic created again under a deleted one's name \
                     starts at the deleted topic's offsets. Grant the bridge's Iggy user \
                     (IGGY_KAFKA_IGGY_USERNAME) the manage_servers permission, or set \
                     IGGY_KAFKA_COORDINATOR_LOG=false"
                        .to_string(),
                ));
            }
            None => return Err(BridgeError::Timeout),
        }
        let link = Arc::new(bridge.coordinator_link(PARTITIONS, WRITERS).await?);
        let (stopped, stops) = mpsc::unbounded_channel();
        let this = Arc::new(Self {
            node_id,
            config,
            link,
            bridge: Arc::clone(bridge),
            groups: groups.clone(),
            served: RwLock::new(HashMap::new()),
            loading: Mutex::new(HashSet::new()),
            rested: Mutex::new(HashMap::new()),
            owners: RwLock::new(Owners::new(config.owner_lifetime)),
            announcements: Mutex::new(HashMap::new()),
            announce: Notify::new(),
            deleted_topics: Mutex::new(VecDeque::new()),
            missed_deletions: Mutex::new(None),
            topics,
            unlisted: Mutex::new(HashSet::new()),
            stopped,
            leasing: cancel.child_token(),
            lease_loop: Mutex::new(None),
            expiry: cancel.child_token(),
            expiring: tokio::sync::Mutex::new(()),
            failing: Mutex::new(HashMap::new()),
            holds: ExpiryHolds::default(),
            lease_read: Mutex::new(Instant::now()),
            cancel,
        });
        if let Err(error) = this.join().await {
            this.link.close().await;
            return Err(error);
        }
        groups.set_home(Arc::clone(&this) as Arc<dyn GroupHome>);
        let lease_loop = tokio::spawn(Arc::clone(&this).lease_on(stops));
        *this
            .lease_loop
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(lease_loop);
        drop(tokio::spawn(Arc::clone(&this).follow_owners()));
        drop(tokio::spawn(Arc::clone(&this).announce_on()));
        drop(tokio::spawn(Arc::clone(&this).sweep_on()));
        drop(tokio::spawn(Arc::clone(&this).expire_on()));
        drop(tokio::spawn(
            Arc::clone(&this).forget_deleted_topics(deletions),
        ));
        drop(tokio::spawn(warn_when_lost(
            bridge.change_log_lost(),
            this.cancel.clone(),
        )));
        info!(
            node_id,
            "coordinating consumer groups with the other gateways"
        );
        Ok(this)
    }

    /// Reads the announcements, then joins the lease group. A gateway that serves its first client
    /// before it knows the other owners can name no coordinator and no controller. The join comes
    /// last, so a start that fails takes no partition from another gateway.
    async fn join(&self) -> Result<(), BridgeError> {
        self.read_owners(Duration::ZERO).await?;
        self.link.join_lease().await
    }

    /// Leaves the lease group, so Iggy hands this gateway's partitions to the others without
    /// waiting for its session to end, then stops serving them. Their groups move with their
    /// members, so they do not rebalance. Gives up on Iggy at `until`: the others then take over
    /// when the session ends.
    pub async fn shutdown(&self, until: Instant) {
        // A deletion of expired offsets in Iggy appends to the log before the partitions go.
        self.expiry.cancel();
        let expiring = timeout_at(until, self.expiring.lock()).await;
        drop(expiring);
        if timeout_at(until, self.leave()).await.is_err() {
            warn!(
                "could not leave the coordinator lease group in time; the other gateways take over when the session ends"
            );
        }
        self.release_all(Stop::Released).await;
        self.cancel.cancel();
    }

    /// Signs the log's clients out of Iggy, after [`Self::shutdown`].
    pub async fn close(&self) {
        self.link.close().await;
    }

    /// Leaves the lease group. The lease loop stops first, and its read in flight ends: a read
    /// that finds this gateway no member would join the group again, and Iggy would hand
    /// partitions back to it.
    async fn leave(&self) {
        self.leasing.cancel();
        let lease_loop = self
            .lease_loop
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(lease_loop) = lease_loop
            && let Err(error) = lease_loop.await
        {
            warn!(%error, "the coordinator lease loop did not end cleanly");
        }
        if let Err(error) = self.link.leave_lease().await {
            warn!(%error, "could not leave the coordinator lease group; the other gateways take over when the session ends");
        }
    }

    /// The gateway that coordinates `group_id`, or `None` while no gateway is known to.
    #[must_use]
    pub fn coordinator_of(&self, group_id: &str) -> Option<u16> {
        self.owner_of(partition_of_group(group_id))
    }

    /// The controller: the gateway that announced log partition 0 last, or the one that takes its
    /// place once it is gone. `None` while unknown.
    #[must_use]
    pub fn controller(&self) -> Option<u16> {
        self.owners().controller(self.node_id, |partition, claim| {
            self.serves_claim(partition, claim)
        })
    }

    /// Whether this gateway is the controller. Another gateway can have announced log partition 0
    /// since the last read here, so this reads the announcements to the end first, by `deadline`.
    pub async fn is_controller(&self, deadline: Instant) -> bool {
        self.controller_since(deadline).await.is_some()
    }

    /// Whether this gateway is the controller, and was for `controller_handover` before `read_at`.
    /// Then the partition count of a topic that it read at `read_at` counts those that a controller
    /// before it added. Makes sure of that by `deadline`, as [`Self::is_controller`].
    pub async fn controls_since(&self, read_at: Instant, deadline: Instant) -> bool {
        self.controller_since(deadline)
            .await
            .is_some_and(|since| since + self.config.controller_handover <= read_at)
    }

    /// When this gateway learned that it is the controller. `None` when it is not, or when the
    /// announcements do not read to their end by `deadline`.
    async fn controller_since(&self, deadline: Instant) -> Option<Instant> {
        let read = timeout_at(deadline, self.read_owners(Duration::ZERO)).await;
        if let Err(error) = read.unwrap_or(Err(BridgeError::Timeout)) {
            warn!(%error, "could not read the coordinator announcements; refusing a topic change");
            return None;
        }
        let owners = self.owners();
        let controller = owners.controller(self.node_id, |partition, claim| {
            self.serves_claim(partition, claim)
        });
        if controller == Some(self.node_id) {
            owners.controller_since()
        } else {
            None
        }
    }

    /// Warns, once per gateway, that `node_id` owns partitions but a listener of this gateway does
    /// not list it. Until every list names it, its groups get `COORDINATOR_NOT_AVAILABLE` here,
    /// and topic changes `NOT_CONTROLLER` while it is the controller.
    pub fn warn_unlisted(&self, node_id: u16) {
        let first = self
            .unlisted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(node_id);
        if first {
            warn!(
                node_id,
                "a gateway that IGGY_KAFKA_BROKERS does not list owns partitions of the \
                 coordinator log; FindCoordinator answers COORDINATOR_NOT_AVAILABLE (15) for its \
                 groups, and topic changes get NOT_CONTROLLER (41) while it is the controller, \
                 until this gateway restarts with a list that names it"
            );
        }
    }

    /// The partitions this gateway serves, and the age of its lease, for the metrics.
    #[must_use]
    pub fn census(&self) -> CoordinatorCensus {
        let mut served: Vec<u32> = self.served().keys().copied().collect();
        served.sort_unstable();
        let lease_read = *self
            .lease_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        CoordinatorCensus {
            served,
            partitions: PARTITIONS,
            lease_age: lease_read.elapsed(),
        }
    }

    /// Who owns each partition now.
    #[must_use]
    pub fn placement(&self) -> Placement {
        Placement {
            own: self.node_id,
            controller: self.controller(),
            owners: Some(
                (0..PARTITIONS)
                    .map(|partition| self.owner_of(partition))
                    .collect(),
            ),
        }
    }

    /// Appends the offsets of the commit `request`, each with its metadata, and waits until they
    /// count, at most until `deadline`: a heartbeat on the connection waits behind the commit.
    ///
    /// The group can form its next generation since the check of the commit, and that one can have
    /// committed. So the commit is checked again, under the lock that queues it.
    ///
    /// A commit equal to the logged one writes nothing (`PartitionLog::encode_commit`). Then no
    /// record shows that this gateway still owns the partition, so `PartitionLog::confirm` does. The
    /// commit is checked again after that, because the next generation can have logged the offset.
    ///
    /// # Errors
    ///
    /// The Kafka code for every partition of the commit: `COORDINATOR_LOAD_IN_PROGRESS` when the
    /// log does not confirm it by `deadline`, else as `Self::serving`, `PartitionLog::confirm`,
    /// `PartitionLog::encode_commit` and [`GroupCoordinator::queue_commit`].
    pub async fn commit_offsets(
        &self,
        request: &CommitRequest,
        offsets: Vec<(String, i32, CommittedOffset)>,
        deadline: Instant,
    ) -> Result<(), i16> {
        let late = ERROR_COORDINATOR_LOAD_IN_PROGRESS;
        let log = self.serving(&request.group_id)?;
        let since = Instant::now();
        let Some(encoded) = log.encode_commit(&request.group_id, offsets).await? else {
            log.confirm(&self.link, since, deadline).await?;
            return self.groups.queue_commit(request, || ()).await;
        };
        // Before the lock, under which nothing waits.
        let place = log.place(deadline, late).await?;
        let queued = self
            .groups
            .queue_commit(request, || place.queue(encoded))
            .await?;
        queued.read_back(deadline, late).await.map(drop)
    }

    /// Deletes the offsets of `group_id` for each of `keys`.
    ///
    /// # Errors
    ///
    /// The Kafka code that refuses the deletion. See `Self::serving`.
    pub async fn delete_offsets(
        &self,
        group_id: &str,
        keys: Vec<(String, i32)>,
    ) -> Result<(), i16> {
        if keys.is_empty() {
            return Ok(());
        }
        let log = self.serving(group_id)?;
        let bodies = keys
            .into_iter()
            .map(|(topic, partition)| Body::Offset {
                group_id: group_id.to_string(),
                topic,
                partition,
                committed: None,
            })
            .collect();
        log.append(bodies).await.map(drop)
    }

    /// Deletes `group_id` with every offset it holds.
    ///
    /// # Errors
    ///
    /// The Kafka code that refuses the deletion. See `Self::serving`.
    pub async fn delete_group(&self, group_id: &str) -> Result<(), i16> {
        let log = self.serving(group_id)?;
        log.append(vec![
            Body::GroupOffsetsDeleted {
                group_id: group_id.to_string(),
            },
            Body::Group {
                group_id: group_id.to_string(),
                snapshot: None,
            },
        ])
        .await
        .map(drop)
    }

    /// The offsets the log holds of `group_id` for the partitions of each topic of `partitions`,
    /// or for every partition with `None`. `None` when the log holds none of the group. Leaves
    /// out each offset of an older incarnation of its topic than the change log shows.
    ///
    /// They count at some time after `since`, when the request arrived: another gateway can hold
    /// newer ones only if it took the group over later.
    ///
    /// # Errors
    ///
    /// The Kafka code that sends the client elsewhere. See `Self::serving`, and
    /// `PartitionLog::confirm` for `since` and `deadline`.
    pub async fn offsets(
        &self,
        group_id: &str,
        partitions: Option<&[(&str, &[i32])]>,
        since: Instant,
        deadline: Instant,
    ) -> Result<Option<GroupOffsets>, i16> {
        let log = self.serving(group_id)?;
        log.confirm(&self.link, since, deadline).await?;
        // A newer incarnation that the change log shows proves the older one deleted, however
        // far the change log is behind the log.
        let topics = Arc::clone(&self.topics.borrow());
        let offsets = log
            .with_state(|state| {
                let offsets = state.offsets.get(group_id)?;
                let Some(partitions) = partitions else {
                    return Some(offsets.clone());
                };
                let mut entries = BTreeMap::new();
                for (topic, indexes) in partitions {
                    let mut key: TopicPartition = ((*topic).to_owned(), 0);
                    for index in *indexes {
                        key.1 = *index;
                        if let Some(entry) = offsets.entries.get(&key) {
                            let _: Option<Option<CommittedOffset>> =
                                entries.insert(key.clone(), entry.clone());
                        }
                    }
                }
                Some(GroupOffsets {
                    complete: offsets.complete,
                    entries,
                })
            })
            .await;
        Ok(offsets.map(|mut offsets| {
            offsets
                .drop_older_incarnations(|topic| topics.get(topic).map(|shape| shape.incarnation));
            offsets
        }))
    }

    /// Every group the log holds state or offsets for, in the partitions this gateway serves.
    pub async fn logged_groups(&self) -> BTreeSet<String> {
        let logs: Vec<Arc<PartitionLog>> = self
            .served()
            .values()
            .filter(|log| log.is_serving())
            .cloned()
            .collect();
        let mut groups = BTreeSet::new();
        for log in logs {
            log.with_state(|state| {
                groups.extend(
                    state
                        .groups
                        .keys()
                        .chain(state.offsets.keys())
                        .filter(|group_id| logs_group(state, group_id))
                        .cloned(),
                );
            })
            .await;
        }
        groups
    }

    /// Whether the log holds state or offsets for `group_id`, in a partition this gateway serves.
    pub async fn holds(&self, group_id: &str) -> bool {
        let log = self.served().get(&partition_of_group(group_id)).cloned();
        match log {
            Some(log) => log.with_state(|state| logs_group(state, group_id)).await,
            None => false,
        }
    }

    /// The log of the partition that holds `group_id`, when this gateway serves it.
    ///
    /// # Errors
    ///
    /// `COORDINATOR_LOAD_IN_PROGRESS` while this gateway loads the partition, `NOT_COORDINATOR`
    /// when another gateway owns it.
    fn serving(&self, group_id: &str) -> Result<Arc<PartitionLog>, i16> {
        let partition = partition_of_group(group_id);
        if let Some(log) = self.served().get(&partition).filter(|log| log.is_serving()) {
            return Ok(Arc::clone(log));
        }
        if self.loading().contains(&partition) {
            return Err(ERROR_COORDINATOR_LOAD_IN_PROGRESS);
        }
        Err(ERROR_NOT_COORDINATOR)
    }

    fn owner_of(&self, partition: u32) -> Option<u16> {
        if self
            .served()
            .get(&partition)
            .is_some_and(|log| log.is_serving())
        {
            return Some(self.node_id);
        }
        // An announcement of this gateway that it no longer serves is stale.
        self.owners()
            .node_of(partition)
            .filter(|node_id| *node_id != self.node_id)
    }

    /// Reads this gateway's share of the partitions every [`LEASE_POLL`], and loads or releases
    /// partitions to match it.
    ///
    /// Takes a stop first, also while a read runs: until then the stopped partition is not loaded
    /// again. The next read starts right after it, because the one before does not say who Iggy
    /// gives the partition to since.
    async fn lease_on(self: Arc<Self>, mut stops: mpsc::UnboundedReceiver<Stopped>) {
        let mut tick = interval(LEASE_POLL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut last_read = Instant::now();
        loop {
            let read = tokio::select! {
                biased;
                () = self.leasing.cancelled() => return,
                Some(stopped) = stops.recv() => {
                    self.take_stop(stopped).await;
                    continue;
                }
                read = self.link.assignment() => read,
            };
            match read {
                Ok(Some(assigned)) => {
                    last_read = self.read_lease_now();
                    self.reconcile(&assigned);
                }
                Ok(None) => {
                    last_read = self.read_lease_now();
                    self.release_all(Stop::Released).await;
                    if self.leasing.is_cancelled() {
                        return;
                    }
                    warn!(
                        "this gateway is no member of the coordinator lease group; joining again"
                    );
                    if let Err(error) = self.link.join_lease().await {
                        warn!(%error, "could not join the coordinator lease group");
                    }
                }
                Err(error) if last_read.elapsed() >= LEASE_TIMEOUT => {
                    if !self.served().is_empty() {
                        warn!(%error, "could not read the coordinator lease for {LEASE_TIMEOUT:?}; stopping every coordinator partition");
                    }
                    self.release_all(Stop::Released).await;
                }
                Err(error) => debug!(%error, "could not read the coordinator lease"),
            }
            tokio::select! {
                biased;
                () = self.leasing.cancelled() => return,
                Some(stopped) = stops.recv() => self.take_stop(stopped).await,
                _ = tick.tick() => {}
            }
        }
    }

    /// Loads the partitions Iggy gives this gateway. A partition that leaves its share stays served
    /// until another gateway claims it: Iggy can take until the lease group's rebalancing timeout
    /// to hand it over, and its groups keep a coordinator meanwhile.
    fn reconcile(self: &Arc<Self>, assigned: &[u32]) {
        let now = Instant::now();
        for partition in assigned
            .iter()
            .copied()
            .filter(|partition| *partition < PARTITIONS)
        {
            // A log that stopped on its own stays until `take_stop` releases it, which evicts the
            // partition's groups. A load before that would lose the groups it restored.
            let held = self.served().contains_key(&partition);
            let resting = self
                .rested()
                .get(&partition)
                .is_some_and(|until| *until > now);
            if held || resting || !self.loading().insert(partition) {
                continue;
            }
            drop(tokio::spawn(Arc::clone(self).load(partition)));
        }
    }

    /// Claims `partition`, restores its groups and serves it.
    async fn load(self: Arc<Self>, partition: u32) {
        // Groups of this partition left from an earlier claim would shadow the log's.
        let _: usize = self
            .groups
            .evict(|group_id| partition_of_group(group_id) == partition)
            .await;
        let claimed = tokio::select! {
            () = self.leasing.cancelled() => {
                let _: bool = self.loading().remove(&partition);
                return;
            }
            claimed = partition::claim(&self.link, partition, self.node_id) => claimed,
        };
        match claimed {
            Ok(Some(claimed)) => {
                let snapshots: Vec<(String, GroupSnapshot)> = claimed
                    .state
                    .groups
                    .iter()
                    .map(|(group_id, snapshot)| (group_id.clone(), snapshot.clone()))
                    .collect();
                self.groups.restore(&snapshots).await;
                let log = PartitionLog::serve(
                    Arc::clone(&self.link),
                    partition,
                    self.node_id,
                    self.config,
                    claimed,
                    self.stopped.clone(),
                    &self.cancel,
                );
                let claim = log.claim;
                let served = {
                    let mut served = self.served_mut();
                    // Under the lock that a shutdown's release takes after it stops the leasing: a
                    // load either serves before the release, or sees the shutdown and does not.
                    (!self.leasing.is_cancelled())
                        .then(|| served.insert(partition, Arc::clone(&log)))
                };
                let Some(previous) = served else {
                    log.stop();
                    let _: usize = self
                        .groups
                        .evict(|group_id| partition_of_group(group_id) == partition)
                        .await;
                    let _: bool = self.loading().remove(&partition);
                    return;
                };
                if let Some(previous) = previous {
                    previous.stop();
                }
                let _: bool = self.loading().remove(&partition);
                info!(
                    partition,
                    claim,
                    groups = snapshots.len(),
                    "took the coordinator log partition over"
                );
                self.announce(partition, claim);
                self.forget_recent_deletions(&log).await;
                if self.missed_recently() {
                    self.forget_missed_topics(&log).await;
                } else {
                    self.forget_older_incarnations(&log).await;
                }
            }
            Ok(None) => {
                info!(
                    partition,
                    "another gateway claimed the coordinator log partition first"
                );
                self.rest(partition);
                let _: bool = self.loading().remove(&partition);
            }
            Err(LoadError::Unreadable { offset, source }) => {
                error!(
                    partition,
                    offset,
                    %source,
                    "a newer gateway wrote the coordinator log partition, so this gateway does \
                     not serve it: its groups wait for a gateway of that version"
                );
                self.rest_for(partition, UNREADABLE_BACKOFF);
                let _: bool = self.loading().remove(&partition);
            }
            Err(error) => {
                warn!(partition, %error, "could not load the coordinator log partition");
                self.rest(partition);
                let _: bool = self.loading().remove(&partition);
            }
        }
    }

    /// A served partition stopped on its own: drop it, unless a later load serves it already.
    async fn take_stop(&self, stopped: Stopped) {
        let current = self
            .served()
            .get(&stopped.partition)
            .is_some_and(|log| log.claim == stopped.claim);
        if current {
            info!(
                partition = stopped.partition,
                stop = ?stopped.stop,
                "stopped serving the coordinator log partition"
            );
            self.release(stopped.partition, stopped.stop).await;
        }
    }

    async fn release(&self, partition: u32, stop: Stop) {
        let log = self.served_mut().remove(&partition);
        if let Some(log) = log {
            log.stop();
            if stop == Stop::Released {
                debug!(partition, "released the coordinator log partition");
            }
        }
        let evicted = self
            .groups
            .evict(|group_id| partition_of_group(group_id) == partition)
            .await;
        if evicted > 0 {
            debug!(partition, evicted, "moved the partition's groups away");
        }
        self.rest(partition);
    }

    async fn release_all(&self, stop: Stop) {
        let served: Vec<u32> = self.served().keys().copied().collect();
        for partition in served {
            self.release(partition, stop).await;
        }
    }

    fn rest(&self, partition: u32) {
        self.rest_for(partition, RELOAD_BACKOFF);
    }

    fn rest_for(&self, partition: u32, pause: Duration) {
        let _: Option<Instant> = self.rested().insert(partition, Instant::now() + pause);
    }

    /// Queues an announcement that this gateway owns `partition` under `claim`, for
    /// [`Self::announce_on`].
    fn announce(&self, partition: u32, claim: u64) {
        let announcement = Announcement {
            partition,
            claim,
            node_id: self.node_id,
        };
        let _: Option<Announcement> = self.announcements().insert(partition, announcement);
        self.announce.notify_one();
    }

    /// Sends the queued announcements, and those of every served partition again each
    /// `announce_every`. A send that fails goes again after a pause that doubles up to
    /// [`ANNOUNCE_RETRY_MAX`]. A task of its own, so no send holds up the lease loop.
    async fn announce_on(self: Arc<Self>) {
        let pause_between = self.config.announce_every;
        let mut every = interval_at(Instant::now() + pause_between, pause_between);
        every.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut pause = ANNOUNCE_RETRY_FIRST;
        let mut retry = None;
        loop {
            tokio::select! {
                () = self.cancel.cancelled() => return,
                () = self.announce.notified() => {}
                _ = every.tick() => self.queue_served(),
                () = wake_at(retry) => {}
            }
            let queued: Vec<Announcement> = self
                .announcements()
                .drain()
                .map(|(_, announcement)| announcement)
                .collect();
            let mut failed = false;
            for announcement in queued {
                // Another gateway owns it now, and its own announcement says so.
                if !self.serves_claim(announcement.partition, announcement.claim) {
                    continue;
                }
                if let Err(error) = self.link.announce(announcement.encode()).await {
                    let partition = announcement.partition;
                    if retry.is_none() {
                        warn!(partition, %error, "could not announce the coordinator log partition; retrying");
                    } else {
                        debug!(partition, %error, "could not announce the coordinator log partition");
                    }
                    let _: &mut Announcement = self
                        .announcements()
                        .entry(partition)
                        .or_insert(announcement);
                    failed = true;
                }
            }
            if failed {
                retry = Some(Instant::now() + pause);
                pause = pause.saturating_mul(2).min(ANNOUNCE_RETRY_MAX);
            } else {
                retry = None;
                pause = ANNOUNCE_RETRY_FIRST;
            }
        }
    }

    fn queue_served(&self) {
        let served: Vec<Announcement> = self
            .served()
            .iter()
            .filter(|(_, log)| log.is_serving())
            .map(|(partition, log)| Announcement {
                partition: *partition,
                claim: log.claim,
                node_id: self.node_id,
            })
            .collect();
        self.announcements().extend(
            served
                .into_iter()
                .map(|announcement| (announcement.partition, announcement)),
        );
    }

    fn serves_claim(&self, partition: u32, claim: u64) -> bool {
        self.served()
            .get(&partition)
            .is_some_and(|log| log.claim == claim && log.is_serving())
    }

    /// Reads each announcement as it lands. When one shows that this gateway counts as gone, it
    /// announces itself again at once.
    async fn follow_owners(self: Arc<Self>) {
        loop {
            let read = tokio::select! {
                () = self.cancel.cancelled() => return,
                read = self.read_owners(ANNOUNCEMENT_WAIT) => read,
            };
            if let Err(error) = read {
                debug!(%error, "could not read the coordinator announcements; retrying");
                tokio::select! {
                    () = self.cancel.cancelled() => return,
                    () = tokio::time::sleep(LEASE_POLL) => {}
                }
                continue;
            }
            let expired = self.owners().expired(self.node_id);
            for (partition, claim) in expired {
                if self.serves_claim(partition, claim) {
                    self.announce(partition, claim);
                }
            }
        }
    }

    /// Reads the announcements after those taken, to the end of the owner topic. Waits up to `wait`
    /// for one when there is none.
    async fn read_owners(&self, wait: Duration) -> Result<(), BridgeError> {
        loop {
            let next = self.owners().next();
            let read = self.link.read_announcements(next, wait).await?;
            let last = read.complete || read.records.is_empty();
            let mut owners = self.owners.write().unwrap_or_else(PoisonError::into_inner);
            for logged in read.records {
                let announcement = Announcement::decode(&logged.payload).unwrap_or_else(|error| {
                    debug!(%error, "skipping an announcement that does not decode");
                    None
                });
                owners.take(logged.offset, logged.timestamp, announcement);
            }
            drop(owners);
            if last {
                return Ok(());
            }
        }
    }

    /// Every [`SWEEP_EVERY`], drops the groups whose members are all gone, and removes the
    /// state the log keeps for them. Without it a member restored from the log that never comes
    /// back would stay listed.
    async fn sweep_on(self: Arc<Self>) {
        let mut tick = interval(SWEEP_EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = self.cancel.cancelled() => return,
                _ = tick.tick() => {}
            }
            self.groups.sweep().await;
            let logs: Vec<Arc<PartitionLog>> = self.served().values().cloned().collect();
            for log in logs {
                self.forget_gone_groups(&log).await;
                self.forget_recent_deletions(&log).await;
            }
        }
    }

    /// Every `retention_check`, deletes the offsets that expired. Apart from the sweep, since a
    /// deletion in Iggy can take seconds. A check that cannot list the Iggy groups stops, and the
    /// wait before the next doubles, up to [`EXPIRY_BACKOFF_MAX`]. It warns once until a check
    /// lists them again.
    async fn expire_on(self: Arc<Self>) {
        let every = self.config.retention_check;
        let longest = every.max(EXPIRY_BACKOFF_MAX);
        let (mut wait, mut failing) = (every, false);
        loop {
            tokio::select! {
                () = self.expiry.cancelled() => return,
                () = sleep(wait) => {}
            }
            // Not cancelled here: a deletion in Iggy appends to the log before it ends.
            match self.expire_offsets().await {
                Ok(()) => {
                    if failing {
                        info!("the gateway deletes the expired offsets of Kafka groups again");
                    }
                    (wait, failing) = (every, false);
                }
                Err(error) => {
                    if failing {
                        debug!(%error, "could not look for expired Kafka group offsets in Iggy");
                    } else {
                        warn!(
                            %error,
                            "could not look for expired Kafka group offsets in Iggy, so none \
                             expire; trying again later, less often while this lasts"
                        );
                    }
                    (wait, failing) = (wait.saturating_mul(2).min(longest), true);
                }
            }
        }
    }

    /// Removes from `log` the state of the groups that have no members here, up to the first
    /// append that fails.
    async fn forget_gone_groups(&self, log: &PartitionLog) {
        let logged: Vec<String> = log
            .with_state(|state| state.groups.keys().cloned().collect())
            .await;
        let gone = self.groups.absent(logged).await;
        for group_ids in gone.chunks(self.config.removals_per_append) {
            if let Err(error) = self.append_removals(log, group_ids).await {
                debug!(
                    partition = log.partition,
                    error, "could not remove the groups without members from the log"
                );
                return;
            }
        }
    }

    /// Removes from `log` the state of those of `group_ids` that still have no group here.
    ///
    /// Looks for the groups in the step that queues the removals. So a group that formed again
    /// keeps its state, and a group that forms later stores its state behind the removal.
    async fn append_removals(&self, log: &PartitionLog, group_ids: &[String]) -> Result<(), i16> {
        let deadline = Instant::now() + APPEND_TIMEOUT;
        let place = log.place(deadline, ERROR_COORDINATOR_NOT_AVAILABLE).await?;
        let queued = self
            .groups
            .queue_absent(group_ids, |absent| {
                log.encode_removals(absent)
                    .map(|removals| removals.map(|append| place.queue(append)))
            })
            .await?;
        if let Some(queued) = queued {
            let _: u64 = queued
                .read_back(deadline, ERROR_COORDINATOR_NOT_AVAILABLE)
                .await?;
        }
        Ok(())
    }

    /// Deletes the offsets of each group whose offsets expired (`PartitionState::expired`),
    /// so neither Iggy nor the log grows with every group that ever committed. Takes at most
    /// `expiries_per_check` groups, `expiries_per_deletion` at a time, and lists their Iggy groups
    /// once.
    ///
    /// The groups whose last deletion in Iggy failed come after the others, so that they hold none
    /// of them up.
    ///
    /// # Errors
    ///
    /// [`ListingFailed`] when the Iggy groups cannot all be listed. Nothing is deleted then.
    async fn expire_offsets(&self) -> Result<(), ListingFailed> {
        let mut expired = self.expired_groups().await;
        self.put_failing_last(&mut expired);
        expired.truncate(self.config.expiries_per_check);
        if expired.is_empty() {
            return Ok(());
        }
        let groups: Vec<&str> = expired
            .iter()
            .map(|expiry| expiry.group_id.as_str())
            .collect();
        let listing = self.list_in_iggy(&groups).await?;
        self.holds.pass(ExpiryStep::Found).await;
        self.expire_all(&expired, &listing).await;
        Ok(())
    }

    /// Puts the groups of `expired` whose last deletion in Iggy failed behind the others, the one that
    /// failed the longest ago first. Forgets the failures of every other group.
    fn put_failing_last(&self, expired: &mut [Expiry]) {
        let found: HashSet<&str> = expired
            .iter()
            .map(|expiry| expiry.group_id.as_str())
            .collect();
        let mut failing = self.failing();
        failing.retain(|group_id, _| found.contains(group_id.as_str()));
        // `None` sorts first.
        expired.sort_by_key(|expiry| failing.get(&expiry.group_id).copied());
        drop(failing);
    }

    /// The groups whose offsets expired on the partitions this gateway serves, except those that
    /// it took over a moment ago.
    ///
    /// A takeover knows only the members that the log holds, and the log can lack the state of a
    /// live group. Its members learn that from their next request, and join again. That takes one
    /// session at most, so this waits for the longest, however short the retention is.
    async fn expired_groups(&self) -> Vec<Expiry> {
        let retention = self.config.retention();
        let returned = self.groups.longest_session();
        let now = unix_millis();
        let logs: Vec<Arc<PartitionLog>> = self
            .served()
            .values()
            .filter(|log| log.is_serving() && log.serving_for() >= returned)
            .cloned()
            .collect();
        let mut expired = Vec::new();
        for log in logs {
            let found = log
                .with_state(|state| state.expired_groups(millis(retention), now))
                .await;
            expired.extend(found.into_iter().map(|group_id| Expiry {
                log: Arc::clone(&log),
                group_id,
            }));
        }
        expired
    }

    /// The Iggy groups that hold the offsets of `groups`.
    async fn list_in_iggy(&self, groups: &[&str]) -> Result<OffsetGroupListing, ListingFailed> {
        let listing = timeout_at(
            Instant::now() + EXPIRY_DEADLINE,
            self.bridge.list_offset_groups(groups),
        )
        .await
        .map_err(|_elapsed| BridgeError::Timeout)??;
        if listing.unlisted.is_empty() {
            Ok(listing)
        } else {
            Err(ListingFailed::Unlisted(listing.unlisted))
        }
    }

    /// [`Self::expire`] for `expired`, `expiries_per_deletion` at a time, until a shutdown.
    async fn expire_all(&self, expired: &[Expiry], listing: &OffsetGroupListing) {
        let retention = millis(self.config.retention());
        for batch in expired.chunks(self.config.expiries_per_deletion) {
            let _expiring = self.expiring.lock().await;
            if self.expiry.is_cancelled() {
                return;
            }
            self.expire(batch, listing, retention).await;
        }
    }

    /// Deletes the offsets of each group of `expired` while the groups take no join and no
    /// commit: in the log, and then in Iggy on each topic `listing` found, as `DeleteGroups` does.
    /// Once Iggy holds none of them, the log forgets the group. A group that a member joined, or
    /// that a commit reached, since it expired keeps its offsets.
    ///
    /// A group whose deletion in Iggy fails stays in the log, which then answers no offset for it.
    /// The next check tries it again.
    async fn expire(&self, expired: &[Expiry], listing: &OffsetGroupListing, retention: i64) {
        let names: Vec<StrBytes> = expired
            .iter()
            .map(|expiry| StrBytes::from_string(expiry.group_id.clone()))
            .collect();
        // Until this drops, the groups take no join and no commit.
        let (removals, deletion) = self.groups.group_deletion(&names).await;
        let deadline = Instant::now() + EXPIRY_DEADLINE;
        if !deletion.commits_ended(deadline).await {
            debug!(
                "a commit of a group whose offsets expired still runs; trying at the next check"
            );
            return;
        }
        self.holds.pass(ExpiryStep::Fenced).await;
        // Checked again just before the deletion, so a group that came back keeps its offsets,
        // and a partition that moved meanwhile deletes nothing.
        let now = unix_millis();
        let mut still: Vec<(&Expiry, ExpiredOffsets)> = Vec::with_capacity(expired.len());
        for (expiry, removal) in expired.iter().zip(removals) {
            if removal != GroupRemoval::Absent || !expiry.log.is_serving() {
                continue;
            }
            let offsets = expiry
                .log
                .with_state(|state| state.expired(&expiry.group_id, retention, now))
                .await;
            still.extend(offsets.map(|offsets| (expiry, offsets)));
        }
        // The log goes first. It refuses the deletion when another gateway took the partition over,
        // and it answers no offset of the group from here on, whatever Iggy still holds.
        let logged = join_all(still.iter().map(|(expiry, offsets)| {
            let deletions = offsets.deletions(&expiry.group_id);
            append_drops(&expiry.log, deletions, "expired offsets")
        }))
        .await;
        let still: Vec<(&Expiry, ExpiredOffsets)> = still
            .into_iter()
            .zip(logged)
            .filter_map(|(found, deleted)| deleted.then_some(found))
            .collect();
        // Each deletion keeps the groups fenced until it can no longer land, also past the
        // deadline, so no commit lands while a deletion can.
        let calls = OffsetCalls::new(deadline).keeping(deletion);
        let failed = self.delete_in_iggy(&still, listing, &calls).await;
        let done: Vec<(&Expiry, ExpiredOffsets)> = still
            .into_iter()
            .filter(|(expiry, _)| !failed.contains(expiry.group_id.as_str()))
            .collect();
        // Still fenced by `calls`, so no commit lands before the log forgets the group, and none
        // queues in `__consumer_offsets` before the deletions there.
        let forgotten = join_all(done.iter().map(|(expiry, _)| {
            let body = Body::GroupOffsetsExpired {
                group_id: expiry.group_id.clone(),
            };
            append_drops(&expiry.log, vec![body], "expired groups")
        }))
        .await;
        let mut gone = Vec::with_capacity(done.len());
        for ((expiry, offsets), dropped) in done.iter().zip(forgotten) {
            if !dropped {
                continue;
            }
            match offsets {
                ExpiredOffsets::Group => gone.push(expiry.group_id.as_str()),
                // The group can hold other offsets in Iggy, so it is not gone.
                ExpiredOffsets::Marked(partitions) => {
                    self.bridge
                        .append_partition_deletions(&expiry.group_id, partitions);
                }
            }
        }
        self.bridge.append_group_deletions(gone);
    }

    /// Deletes the offsets of `expired` in Iggy, those of a whole group on each topic `listing`
    /// found. The groups whose deletion failed.
    async fn delete_in_iggy<'e>(
        &self,
        expired: &[(&'e Expiry, ExpiredOffsets)],
        listing: &OffsetGroupListing,
        calls: &OffsetCalls,
    ) -> HashSet<&'e str> {
        let mut groups: Vec<&'e str> = Vec::new();
        let mut marked: Vec<(&'e str, &[TopicPartition])> = Vec::new();
        for (expiry, offsets) in expired {
            match offsets {
                ExpiredOffsets::Group => groups.push(&expiry.group_id),
                ExpiredOffsets::Marked(partitions) => marked.push((&expiry.group_id, partitions)),
            }
        }
        let (group_results, marked_results) = tokio::join!(
            self.bridge
                .delete_listed_offset_groups(&groups, listing, calls),
            join_all(
                marked
                    .iter()
                    .map(|(group, partitions)| self.delete_marked(group, partitions, calls))
            ),
        );
        let results = groups
            .into_iter()
            .zip(group_results.into_iter().map(|result| result.map(drop)))
            .chain(
                marked
                    .into_iter()
                    .map(|(group, _)| group)
                    .zip(marked_results),
            );
        let mut failed = HashSet::new();
        let mut first_failure = None;
        for (group, result) in results {
            match result {
                Ok(()) => {
                    let _: Option<Instant> = self.failing().remove(group);
                }
                Err(error) => {
                    let _: bool = failed.insert(group);
                    let _: &mut (&str, BridgeError) = first_failure.get_or_insert((group, error));
                }
            }
        }
        let failing: Vec<&str> = failed.iter().copied().collect();
        let new = self.note_failures(&failing);
        if let Some((group, error)) = first_failure {
            if new > 0 {
                warn!(
                    group,
                    failed = failed.len(),
                    %error,
                    "could not delete the expired offsets of Kafka groups in Iggy; trying again \
                     at the next check"
                );
            } else {
                debug!(
                    group,
                    failed = failed.len(),
                    %error,
                    "could not delete the expired offsets of Kafka groups in Iggy again"
                );
            }
        }
        failed
    }

    /// Deletes the offset of `group` in Iggy for each of `partitions`. A topic that is gone held none.
    async fn delete_marked(
        &self,
        group: &str,
        partitions: &[TopicPartition],
        calls: &OffsetCalls,
    ) -> Result<(), BridgeError> {
        let mut targets = Vec::with_capacity(partitions.len());
        for (topic, partition) in partitions {
            // The log marks only partitions that exist, and none of those is negative.
            if let Ok(index) = u32::try_from(*partition) {
                targets.push((self.bridge.topic_target(topic)?, index));
            }
        }
        let deletions: Vec<OffsetWrite<'_>> = targets
            .iter()
            .map(|(target, index)| OffsetWrite::new(target, *index, -1))
            .collect();
        for result in self
            .bridge
            .commit_group_offsets(group, &deletions, calls)
            .await
        {
            match result {
                Err(error) if error.to_kafka_error_code() != ERROR_UNKNOWN_TOPIC_OR_PARTITION => {
                    return Err(error);
                }
                Ok(()) | Err(_) => {}
            }
        }
        Ok(())
    }

    /// Notes that the deletion of each of `groups` failed now. How many did not fail the last time.
    fn note_failures(&self, groups: &[&str]) -> usize {
        let now = Instant::now();
        let mut failing = self.failing();
        groups
            .iter()
            .filter(|group| failing.insert((**group).to_owned(), now).is_none())
            .count()
    }

    /// Runs one expiry check now, as each `retention_check` does. Whether it could list the Iggy
    /// groups. For tests, which set a long check interval.
    #[doc(hidden)]
    pub async fn expire_now(&self) -> bool {
        self.expire_offsets().await.is_ok()
    }

    /// Holds expiry checks at `step` until the guard drops. For tests that land a join or a commit
    /// there. [`Self::expiry_waiting_at`] tells when a check waits.
    #[doc(hidden)]
    pub async fn hold_expiry(&self, step: ExpiryStep) -> OwnedMutexGuard<()> {
        Arc::clone(self.holds.of(step)).lock_owned().await
    }

    /// Ends once an expiry check waits at `step`, which [`Self::hold_expiry`] holds.
    #[doc(hidden)]
    pub async fn expiry_waiting_at(&self, step: ExpiryStep) {
        let mut waiting = self.holds.waiting.subscribe();
        // Cannot fail: `self.holds` keeps the sender.
        let _: Option<watch::Ref<'_, Option<ExpiryStep>>> =
            waiting.wait_for(|at| *at == Some(step)).await.ok();
    }

    fn failing(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        self.failing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Removes the offsets of each topic Iggy deletes from the partitions this gateway serves, so
    /// a new topic of that name starts with none, as in Kafka. A receiver that lags matches the
    /// logs to Iggy's topics instead.
    async fn forget_deleted_topics(
        self: Arc<Self>,
        mut deletions: broadcast::Receiver<DeletedTopic>,
    ) {
        loop {
            let deleted = tokio::select! {
                () = self.cancel.cancelled() => return,
                deleted = deletions.recv() => match deleted {
                    Ok(deleted) => deleted,
                    Err(RecvError::Lagged(missed)) => {
                        warn!(missed, "missed topic deletions; matching the coordinator log to Iggy's topics instead");
                        self.note_missed_deletions();
                        let logs: Vec<Arc<PartitionLog>> = self.served().values().cloned().collect();
                        for log in logs {
                            self.forget_missed_topics(&log).await;
                        }
                        continue;
                    }
                    Err(RecvError::Closed) => return,
                },
            };
            self.remember_deletion(&deleted);
            let logs: Vec<Arc<PartitionLog>> = self.served().values().cloned().collect();
            for log in logs {
                match forget_topic(&log, &deleted).await {
                    Ok(removed) => self.bridge.append_topic_deletion(&deleted.name, &removed),
                    Err(error) => warn!(
                        partition = log.partition,
                        topic = deleted.name,
                        error,
                        "could not remove a deleted topic's offsets from the coordinator log; the next sweep tries again"
                    ),
                }
            }
        }
    }

    fn remember_deletion(&self, deleted: &DeletedTopic) {
        let mut recent = self
            .deleted_topics
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        recent.retain(|(at, _)| at.elapsed() < DELETION_MEMORY);
        recent.push_back((Instant::now(), deleted.clone()));
    }

    /// Remembers that deletions were missed, so loads within [`DELETION_MEMORY`] look for them.
    fn note_missed_deletions(&self) {
        *self
            .missed_deletions
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
    }

    fn missed_recently(&self) -> bool {
        self.missed_deletions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|at| at.elapsed() < DELETION_MEMORY)
    }

    /// Removes from `log` the offsets of each topic incarnation that Iggy no longer holds. The
    /// change log shows a read's topics before it reports their deletions, so this finds the
    /// deletions that a lagged receiver missed.
    async fn forget_missed_topics(&self, log: &PartitionLog) {
        let bodies = log
            .with_state(|state| {
                // Read under the state's lock, so each commit it holds saw these topics or older.
                let topics = Arc::clone(&self.topics.borrow());
                state.deletions_against(|topic| topics.get(topic).map(|shape| shape.incarnation))
            })
            .await;
        let _: bool = append_drops(log, bodies, "missed topic deletions").await;
    }

    /// Removes from `log` the offsets of each topic incarnation older than the one the change log
    /// shows, so a deletion that no gateway heard of, as while every gateway was down, still
    /// reaches the log.
    async fn forget_older_incarnations(&self, log: &PartitionLog) {
        let bodies = log
            .with_state(|state| {
                let topics = Arc::clone(&self.topics.borrow());
                state.older_incarnations(|topic| topics.get(topic).map(|shape| shape.incarnation))
            })
            .await;
        let _: bool = append_drops(log, bodies, "older topic incarnations").await;
    }

    /// Removes from `log` the offsets of each topic Iggy deleted within [`DELETION_MEMORY`].
    async fn forget_recent_deletions(&self, log: &PartitionLog) {
        for deleted in self.recent_deletions() {
            match forget_topic(log, &deleted).await {
                Ok(removed) => self.bridge.append_topic_deletion(&deleted.name, &removed),
                Err(error) => debug!(
                    partition = log.partition,
                    topic = deleted.name,
                    error,
                    "could not remove a deleted topic's offsets from the coordinator log"
                ),
            }
        }
    }

    fn recent_deletions(&self) -> Vec<DeletedTopic> {
        self.deleted_topics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(at, _)| at.elapsed() < DELETION_MEMORY)
            .map(|(_, deleted)| deleted.clone())
            .collect()
    }

    /// Notes that the lease loop read the lease now, and returns now.
    fn read_lease_now(&self) -> Instant {
        let now = Instant::now();
        *self
            .lease_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = now;
        now
    }

    fn served(&self) -> std::sync::RwLockReadGuard<'_, HashMap<u32, Arc<PartitionLog>>> {
        self.served.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn served_mut(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<u32, Arc<PartitionLog>>> {
        self.served.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn loading(&self) -> std::sync::MutexGuard<'_, HashSet<u32>> {
        self.loading.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn rested(&self) -> std::sync::MutexGuard<'_, HashMap<u32, Instant>> {
        self.rested.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn owners(&self) -> std::sync::RwLockReadGuard<'_, Owners> {
        self.owners.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn announcements(&self) -> std::sync::MutexGuard<'_, HashMap<u32, Announcement>> {
        self.announcements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Milliseconds since the Unix epoch, as Kafka stamps a commit.
#[must_use]
pub fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, millis)
}

/// `duration` in milliseconds, the unit of a commit's time.
fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// Ends at `at`, or never without one.
async fn wake_at(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Warns once `lost` ends, unless `cancel` comes first.
async fn warn_when_lost(lost: impl Future<Output = ()>, cancel: CancellationToken) {
    tokio::select! {
        () = cancel.cancelled() => {}
        () = lost => warn!(
            "the bridge can no longer read Iggy's metadata change log, so the coordinator log \
             keeps the offsets of the topics that Iggy deletes from now on, and a topic created \
             again under such a name starts at them. Grant manage_servers to the bridge's Iggy \
             user again and restart the gateway"
        ),
    }
}

/// Appends `bodies`, records that drop groups or their offsets, a bounded number at a time, up to
/// the first append that fails. Whether the log holds them all.
async fn append_drops(log: &PartitionLog, bodies: Vec<Body>, what: &str) -> bool {
    let mut bodies = bodies.into_iter().peekable();
    while bodies.peek().is_some() {
        let chunk: Vec<Body> = bodies.by_ref().take(DROPS_PER_APPEND).collect();
        if let Err(error) = log.append(chunk).await {
            debug!(
                partition = log.partition,
                error, what, "could not drop from the log"
            );
            return false;
        }
    }
    true
}

/// Whether `state` holds the state of `group_id`, or an offset of it.
fn logs_group(state: &PartitionState, group_id: &str) -> bool {
    state.groups.contains_key(group_id)
        || state
            .offsets
            .get(group_id)
            .is_some_and(|offsets| offsets.entries.values().any(Option::is_some))
}

/// Removes from `log` the offsets that `deleted` takes, when it holds any. Returns the group and
/// partition of each committed offset it removed.
///
/// # Errors
///
/// The Kafka code of the failed append.
async fn forget_topic(
    log: &PartitionLog,
    deleted: &DeletedTopic,
) -> Result<Vec<(String, i32)>, i16> {
    let (holds, removed) = log
        .with_state(|state| {
            let removed = state
                .topic_offsets(&deleted.name, deleted.incarnation)
                .into_iter()
                .map(|(group, partition)| (group.to_owned(), partition))
                .collect::<Vec<_>>();
            (
                state.holds_topic(&deleted.name, deleted.incarnation),
                removed,
            )
        })
        .await;
    if !holds {
        return Ok(Vec::new());
    }
    let body = Body::TopicOffsetsDeleted {
        topic: deleted.name.clone(),
        incarnation: deleted.incarnation,
    };
    let _: u64 = log.append(vec![body]).await?;
    Ok(removed)
}

#[async_trait]
impl GroupHome for Coordination {
    fn serves(&self, group_id: &str) -> Result<(), i16> {
        self.serving(group_id).map(drop)
    }

    fn confirmed_within(&self, group_id: &str, limit: Duration) -> bool {
        self.serving(group_id).is_ok_and(|log| log.age() <= limit)
    }

    async fn confirm(&self, group_id: &str, since: Instant, deadline: Instant) -> Result<(), i16> {
        let log = self.serving(group_id)?;
        log.confirm(&self.link, since, deadline).await
    }

    async fn store(&self, group_id: &str, snapshot: GroupSnapshot) -> Result<(), i16> {
        let log = self.serving(group_id)?;
        log.append(vec![Body::Group {
            group_id: group_id.to_string(),
            snapshot: Some(snapshot),
        }])
        .await
        .map(drop)
    }
}

impl std::fmt::Debug for Coordination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Coordination")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_group_id_should_map_it_to_the_same_partition_every_time() {
        // Pinned, so a change of the hash, which moves every group, fails here.
        assert_eq!(partition_of_group("orders"), partition_of_group("orders"));
        assert_eq!(fnv1a(&[b"a"]), 0xe40c_292c);
        assert!((0..1_000).all(|n| partition_of_group(&format!("group-{n}")) < PARTITIONS));
    }

    #[test]
    fn given_many_groups_should_spread_them_over_every_partition() {
        let mut counts = [0_u32; PARTITIONS as usize];
        for n in 0..16_000 {
            counts[partition_of_group(&format!("group-{n}")) as usize] += 1;
        }
        assert!(
            counts.iter().all(|count| (800..1_200).contains(count)),
            "{counts:?}"
        );
    }
}
