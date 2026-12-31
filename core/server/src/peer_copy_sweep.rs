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

//! The sweep of the copies that this cluster keeps of its peers' segments,
//! for the copies of shadow partitions that committed metadata no longer
//! holds: a shadow topic its origin deleted and whose detached shadow
//! outlived `[geo] tombstone_grace`, a shadow of a retired origin that
//! expired, one a user deleted, or one that left the peer's
//! `keep_copy_topics`.
//!
//! Shard 0 of the caught-up metadata primary sweeps, at most once a
//! [`partitions::sweep_interval`] of `[tiered_storage] orphan_grace`, while
//! the node may write to its own store. A sweep reads which shadow
//! partitions committed metadata holds, then lists the copy manifests and
//! removal markers under the copy root of each peer that keeps a copy. A
//! copy stores a manifest before its first object, so the listing finds
//! every copy.
//!
//! A copy that no shadow partition holds is removed once sweeps found it so
//! for `orphan_grace` by this node's monotonic clock. The primary that
//! serves the copy may be another node, and during a rolling change of
//! `keep_copy_topics` it may still select the topic, so the removal first
//! stores a removal marker and deletes nothing until sweeps found that
//! marker for [`shard::removal_fence`]: by then the primary read the marker
//! and stopped reading and writing the copy, or no pass read it in time and
//! the partition stopped reading the copy anyway, and the polls planned
//! before that ended. A copy pass writes nothing while the marker is there,
//! so a copy selected again, as after a rename of the peer's stream, waits
//! for the deletes in flight instead of copying under the keys they delete.
//!
//! The removal then stores a version of the copy manifest that lists
//! nothing, deletes every object of the incarnation, then each version of
//! the copy manifest, and the marker last, so a sweep that stops halfway
//! finds the copy again and leaves no listed segment without its objects.
//! A sweep stops before its next write once the node may not write to its
//! store, once committed metadata holds the copy again, or once a copy pass
//! stored a newer version of the copy manifest. A copy that committed
//! metadata holds again has its marker deleted, once no delete of this
//! sweep is in flight.
//!
//! What the sweeps found lives in memory only, and is dropped when the node
//! may not sweep.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use configs::server::ServerConfig;
use consensus::MetadataHandle;
use iggy_object_store::{
    ManifestWriter, ObjectPrefix, ObjectStoreError, PartitionManifest, PutBody, TierScope,
    TierScopeToken,
};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::StreamsInner;
use partitions::sweep_interval;
use shard::{PeerCopyStore, REMOVAL_MARKER_BODY, removal_fence};
use tracing::{info, warn};

use crate::peer_manifests::CopySelection;
use crate::shell::ServerShard;

/// A copy of one shadow partition: the peer's origin and the incarnation of
/// the peer's partition.
pub type CopyKey = (String, ObjectPrefix);

/// The sweep of the copies of one node.
pub struct PeerCopySweep {
    /// `None` when off: no peer keeps a copy, or `orphan_grace` is zero.
    grace: Option<Duration>,
    /// How long sweeps find a removal marker before the copy is deleted.
    fence: Duration,
    selection: CopySelection,
    state: Rc<RefCell<State>>,
}

#[derive(Default)]
struct State {
    absent: AbsentCopies,
    /// The sweep in flight. Dropping the scope cancels it.
    running: Option<TierScope>,
    next_sweep_at: Option<Instant>,
}

/// Since when the sweeps have found each copy that no shadow partition
/// holds, and its removal marker, by the monotonic clock.
#[derive(Debug, Default)]
pub struct AbsentCopies {
    since: BTreeMap<CopyKey, Instant>,
    marked: BTreeMap<CopyKey, Instant>,
}

/// The copies a listing found: those with a version of their copy manifest
/// or a removal marker, and those with a removal marker.
#[derive(Debug, Default)]
pub struct ListedCopies {
    pub copies: BTreeSet<CopyKey>,
    pub marked: BTreeSet<CopyKey>,
}

/// What a sweep writes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SweepPlan {
    /// Copies that no shadow partition held for the grace: store their
    /// removal marker.
    pub mark: Vec<CopyKey>,
    /// Copies whose removal marker sweeps found for the fence: delete them.
    pub delete: Vec<CopyKey>,
    /// Copies that a shadow partition holds again: delete their marker.
    pub release: Vec<CopyKey>,
}

impl AbsentCopies {
    /// Take a sweep that started at `started`, listed `listed`, and read
    /// that committed metadata holds the shadow partitions `held` before it
    /// listed.
    pub fn sweep(
        &mut self,
        started: Instant,
        listed: &ListedCopies,
        held: &BTreeSet<CopyKey>,
        grace: Duration,
        fence: Duration,
    ) -> SweepPlan {
        self.since
            .retain(|copy, _| listed.copies.contains(copy) && !held.contains(copy));
        self.marked
            .retain(|copy, _| listed.marked.contains(copy) && !held.contains(copy));
        let mut plan = SweepPlan {
            release: listed.marked.intersection(held).cloned().collect(),
            ..SweepPlan::default()
        };
        for copy in listed.copies.difference(held) {
            let since = *self.since.entry(copy.clone()).or_insert(started);
            let marked = listed
                .marked
                .contains(copy)
                .then(|| *self.marked.entry(copy.clone()).or_insert(started));
            if started.saturating_duration_since(since) < grace {
                continue;
            }
            match marked {
                None => plan.mark.push(copy.clone()),
                Some(marked) if started.saturating_duration_since(marked) >= fence => {
                    plan.delete.push(copy.clone());
                }
                Some(_) => {}
            }
        }
        plan
    }

    #[cfg(test)]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.since.len()
    }

    #[cfg(test)]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.since.is_empty()
    }
}

impl PeerCopySweep {
    #[must_use]
    pub fn new(config: &ServerConfig) -> Self {
        let grace = config.tiered_storage.orphan_grace.get_duration();
        let selection = CopySelection::new(&config.geo);
        Self {
            grace: (!selection.is_empty() && !grace.is_zero()).then_some(grace),
            fence: removal_fence(config.geo.manifest_poll_interval.get_duration()),
            selection,
            state: Rc::default(),
        }
    }

    /// Start a sweep in a detached task when one is due at `monotonic`. A
    /// pass while that task runs starts nothing. A shard that may not sweep
    /// drops what the sweeps found and stops its task.
    pub fn pass(&self, shard: &Rc<ServerShard>, monotonic: Instant) {
        let Some(grace) = self.grace else {
            return;
        };
        let store = shard
            .peer_copy_store()
            .filter(|_| shard.id == 0 && shard.plane.metadata().is_caught_up_primary());
        let Some(store) = store else {
            self.stop();
            return;
        };
        let mut sweep_state = self.state.borrow_mut();
        if sweep_state.running.is_some()
            || sweep_state
                .next_sweep_at
                .is_some_and(|next| monotonic < next)
        {
            return;
        }
        sweep_state.next_sweep_at = Some(monotonic + sweep_interval(grace));
        let held = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| held_copies(inner, &self.selection));
        let scope = TierScope::new();
        let token = scope.token();
        sweep_state.running = Some(scope);
        drop(sweep_state);
        let origins: Vec<String> = self.selection.origins().map(str::to_owned).collect();
        let state = Rc::clone(&self.state);
        let checker = Rc::clone(shard);
        let selection = self.selection.clone();
        let fence = self.fence;
        // Committed metadata is read again before each write: a rename can
        // select the copy again while the sweep awaits the store.
        let selected = move |copy: &CopyKey| {
            let metadata = checker.plane.metadata();
            (checker.peer_copy_store().is_some() && metadata.is_caught_up_primary()).then(|| {
                metadata
                    .mux_stm
                    .streams()
                    .read(|inner| holds_copy(inner, &selection, copy))
            })
        };
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        shard.bus.spawn(async move {
            let may_delete = |copy: &CopyKey| selected(copy) == Some(false);
            let may_release = |copy: &CopyKey| selected(copy) == Some(true);
            let listed = match listed_copies(&*store, &origins, &token).await {
                Ok(listed) => listed,
                Err(error) => {
                    warn!(error, "listing the copies of the geo peers failed; the next sweep lists them again");
                    state.borrow_mut().running = None;
                    return;
                }
            };
            let plan = state
                .borrow_mut()
                .absent
                .sweep(monotonic, &listed, &held, grace, fence);
            for copy in &plan.release {
                if may_release(copy) {
                    release_copy(&*store, copy, &token).await;
                }
            }
            for copy in &plan.mark {
                if let Err(error) = mark_copy(&*store, copy, &may_delete, &token).await {
                    warn!(
                        origin = copy.0,
                        error,
                        "marking the copy of a removed shadow partition for removal failed; a \
                         later sweep marks it if no shadow partition holds it"
                    );
                }
            }
            for copy in plan.delete {
                let (origin, prefix) = &copy;
                match delete_copy(&*store, &copy, &may_delete, &token).await {
                    Ok(objects) => info!(
                        origin,
                        stream_id = prefix.stream_id,
                        topic_id = prefix.topic_id,
                        partition_id = prefix.partition_id,
                        created_revision = prefix.created_revision,
                        objects,
                        "deleted the copy of a shadow partition that this cluster no longer holds"
                    ),
                    Err(error) => {
                        warn!(
                            origin,
                            error,
                            "deleting the copy of a removed shadow partition stopped; a later \
                             sweep deletes it if no shadow partition holds it"
                        );
                        // No delete of this sweep is in flight any more.
                        if may_release(&copy) {
                            release_copy(&*store, &copy, &token).await;
                        }
                    }
                }
            }
            state.borrow_mut().running = None;
        });
    }

    /// Drop what the sweeps found and cancel the sweep in flight.
    pub fn stop(&self) {
        *self.state.borrow_mut() = State::default();
    }
}

/// The copies of the shadow partitions that committed metadata holds, of
/// the topics that `selection` holds, detached and retired ones too.
fn held_copies(inner: &StreamsInner, selection: &CopySelection) -> BTreeSet<CopyKey> {
    let mut held = BTreeSet::new();
    for (_, stream) in &inner.items {
        let Some(source) = stream.shadow.as_ref() else {
            continue;
        };
        for (topic_id, topic) in &stream.topics {
            let Some(shadow) = topic
                .shadow
                .filter(|_| selection.holds(&source.origin, &stream.name, &topic.name))
            else {
                continue;
            };
            for partition in &topic.partitions {
                let _: bool = held.insert((
                    source.origin.clone(),
                    ObjectPrefix {
                        stream_id: source.stream_id,
                        topic_id: topic_id as u64,
                        partition_id: partition.id as u64,
                        created_revision: shadow.created_revision,
                    },
                ));
            }
        }
    }
    held
}

/// Whether committed metadata holds a shadow partition of `copy`, of a
/// topic that `selection` holds. Reads only the shadow streams of the copy's
/// peer stream, not every partition.
fn holds_copy(inner: &StreamsInner, selection: &CopySelection, copy: &CopyKey) -> bool {
    let (origin, prefix) = copy;
    let (Ok(topic_id), Ok(partition_id)) = (
        usize::try_from(prefix.topic_id),
        usize::try_from(prefix.partition_id),
    ) else {
        return false;
    };
    inner.items.iter().any(|(_, stream)| {
        stream
            .shadow
            .as_ref()
            .is_some_and(|source| source.origin == *origin && source.stream_id == prefix.stream_id)
            && stream.topics.get(topic_id).is_some_and(|topic| {
                topic
                    .shadow
                    .is_some_and(|shadow| shadow.created_revision == prefix.created_revision)
                    && topic
                        .partitions
                        .iter()
                        .any(|partition| partition.id == partition_id)
                    && selection.holds(origin, &stream.name, &topic.name)
            })
    })
}

/// The copies with a version of their copy manifest or a removal marker
/// under the copy root of each of `origins`.
async fn listed_copies(
    store: &dyn PeerCopyStore,
    origins: &[String],
    token: &TierScopeToken,
) -> Result<ListedCopies, String> {
    let mut listed = ListedCopies::default();
    for origin in origins {
        let Ok(copy_root) = store.layout().peer_copy_root(origin) else {
            continue;
        };
        let keys = store
            .list(&copy_root.meta_prefix(), token)
            .await
            .map_err(|error| error.to_string())?;
        for key in &keys {
            if let Some((prefix, _)) = copy_root.parse_manifest_version_key(key) {
                let _: bool = listed.copies.insert((origin.clone(), prefix));
            } else if let Some(prefix) = copy_root.parse_removal_marker_key(key) {
                let _: bool = listed.copies.insert((origin.clone(), prefix));
                let _: bool = listed.marked.insert((origin.clone(), prefix));
            }
        }
    }
    Ok(listed)
}

/// Store the removal marker of `copy`, unless `may_delete` refuses. A
/// marker stored before counts.
async fn mark_copy(
    store: &dyn PeerCopyStore,
    copy: &CopyKey,
    may_delete: &dyn Fn(&CopyKey) -> bool,
    token: &TierScopeToken,
) -> Result<(), String> {
    let (origin, prefix) = copy;
    let copy_root = store
        .layout()
        .peer_copy_root(origin)
        .map_err(|error| error.to_string())?;
    if !may_delete(copy) {
        return Err(STOPPED.to_owned());
    }
    match store
        .create(
            &copy_root.removal_marker_key(prefix),
            PutBody::from_bytes(Bytes::from_static(REMOVAL_MARKER_BODY)),
            token,
        )
        .await
    {
        Ok(()) | Err(ObjectStoreError::PreconditionFailed { .. }) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

/// Delete the removal marker of `copy`, which a shadow partition holds
/// again, so its copy passes go on.
async fn release_copy(store: &dyn PeerCopyStore, copy: &CopyKey, token: &TierScopeToken) {
    let (origin, prefix) = copy;
    let Ok(copy_root) = store.layout().peer_copy_root(origin) else {
        return;
    };
    match store
        .delete(&[copy_root.removal_marker_key(prefix)], token)
        .await
    {
        Ok(()) => info!(
            origin,
            stream_id = prefix.stream_id,
            topic_id = prefix.topic_id,
            partition_id = prefix.partition_id,
            created_revision = prefix.created_revision,
            "the copy of a shadow partition is selected again; its removal ended"
        ),
        Err(error) => warn!(
            origin,
            %error,
            "ending the removal of a copy selected again failed; the next sweep tries again"
        ),
    }
}

/// Delete the copy `copy`, whose removal marker is stored: store a version
/// of its copy manifest that lists nothing, so a sweep that stops halfway
/// leaves no listed segment without its objects, then delete every object
/// of its incarnation, then every version of its copy manifest, then the
/// marker. It stops before a write that `may_delete` refuses, and before a
/// delete once the version that lists nothing is not the current one: a
/// copy pass that stored a newer one uses the copy again. Returns how many
/// objects and versions went.
async fn delete_copy(
    store: &dyn PeerCopyStore,
    copy: &CopyKey,
    may_delete: &dyn Fn(&CopyKey) -> bool,
    token: &TierScopeToken,
) -> Result<usize, String> {
    let (origin, prefix) = copy;
    let copy_root = store
        .layout()
        .peer_copy_root(origin)
        .map_err(|error| error.to_string())?;
    let versions_prefix = copy_root.manifest_versions_prefix(prefix);
    let marker = copy_root.removal_marker_key(prefix);
    let current = |keys: &[String]| {
        keys.iter()
            .filter_map(|key| copy_root.parse_manifest_version_key(key))
            .filter(|(listed, _)| listed == prefix)
            .map(|(_, version)| version)
            .max()
    };
    let list = |listing: &str| {
        let listing = listing.to_owned();
        async move {
            store
                .list(&listing, token)
                .await
                .map_err(|error| error.to_string())
        }
    };
    let unlisted = match current(&list(&versions_prefix).await?) {
        Some(latest) => {
            if !may_delete(copy) {
                return Err(STOPPED.to_owned());
            }
            let nothing = PartitionManifest {
                prefix: *prefix,
                published_at: 0,
                writer: ManifestWriter::default(),
                floor: None,
                trim_point: None,
                segments_keyed_by_both_offsets: false,
                may_hold_unpublished_whole_batches: false,
                segments: Vec::new(),
            };
            match store
                .create(
                    &copy_root.manifest_version_key(prefix, latest + 1),
                    PutBody::from_bytes(nothing.encode()),
                    token,
                )
                .await
            {
                Ok(()) => {}
                Err(ObjectStoreError::PreconditionFailed { .. }) => {
                    return Err(IN_USE.to_owned());
                }
                Err(error) => return Err(error.to_string()),
            }
            Some(latest + 1)
        }
        None => None,
    };
    let mut deleted = 0;
    for listing in [
        copy_root.incarnation_prefix(prefix),
        versions_prefix.clone(),
    ] {
        let mut keys = list(&listing).await?;
        keys.retain(|key| *key != marker);
        if !may_delete(copy) {
            return Err(STOPPED.to_owned());
        }
        if current(&list(&versions_prefix).await?) != unlisted {
            return Err(IN_USE.to_owned());
        }
        store
            .delete(&keys, token)
            .await
            .map_err(|error| error.to_string())?;
        deleted += keys.len();
    }
    store
        .delete(&[marker], token)
        .await
        .map_err(|error| error.to_string())?;
    Ok(deleted)
}

const STOPPED: &str =
    "the copy is selected again, or the node may not delete it any more; the sweep stopped";

const IN_USE: &str = "a copy pass stored a newer version of the copy manifest; the copy is in use";

#[cfg(test)]
#[expect(
    clippy::let_underscore_untyped,
    unused_results,
    reason = "test code discards the results it does not assert on"
)]
mod tests {
    use std::cell::Cell;
    use std::future::Future;

    use bytes::Bytes;
    use futures::FutureExt;
    use futures::executor::block_on;
    use iggy_object_store::{
        InlineTierExecutor, KeyLayout, ManifestSegment, MemoryStore, ObjectStore, PutOptions,
        SEGMENT_HASH_LEN, TierExecutor, TierJobHandle, TierJobRequest,
    };
    use shard::ExecutorPeerCopyStore;

    use super::*;
    use crate::peer_manifests::selection_fixtures::{copying, shadow_streams};

    /// One executor over one memory store for every job.
    #[derive(Clone)]
    struct Shared(Rc<InlineTierExecutor<MemoryStore>>);

    impl TierExecutor for Shared {
        type Store = MemoryStore;

        fn submit<T, F, Fut>(&self, request: TierJobRequest, job: F) -> TierJobHandle<T>
        where
            T: 'static,
            F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
            Fut: Future<Output = T> + 'static,
        {
            self.0.submit(request, job)
        }
    }

    /// This cluster's store, holding a copy of `dc-a` whose version 1 of
    /// the copy manifest lists one segment, and that segment's objects.
    struct CopyFixture {
        executor: Shared,
        store: ExecutorPeerCopyStore<Shared>,
        copy: CopyKey,
    }

    impl CopyFixture {
        fn new() -> Self {
            let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
            let fixture = Self {
                store: ExecutorPeerCopyStore::new(
                    executor.clone(),
                    KeyLayout::new("dc-b").unwrap(),
                ),
                executor,
                copy: copy("dc-a", 7),
            };
            let segment = ManifestSegment {
                start_offset: 0,
                end_offset: 9,
                start_timestamp: 0,
                end_timestamp: 9,
                max_timestamp: 9,
                size: 3,
                crc32c: 0,
                hash: [0; SEGMENT_HASH_LEN],
            };
            let listing = PartitionManifest {
                prefix: fixture.copy.1,
                published_at: 1,
                writer: ManifestWriter::default(),
                floor: Some(9),
                trim_point: None,
                segments_keyed_by_both_offsets: true,
                may_hold_unpublished_whole_batches: false,
                segments: vec![segment],
            };
            fixture.store_version(1, &listing);
            for object in ["0-9.log", "0-9.index"] {
                fixture.insert(&format!(
                    "{}{object}",
                    fixture.root().incarnation_prefix(&fixture.copy.1)
                ));
            }
            fixture.insert(&fixture.marker());
            fixture
        }

        /// The removal marker, which a sweep stored before it deletes.
        fn marker(&self) -> String {
            self.root().removal_marker_key(&self.copy.1)
        }

        fn marked(&self) -> bool {
            self.executor.0.store().keys().contains(&self.marker())
        }

        fn root(&self) -> KeyLayout {
            self.store.layout().peer_copy_root("dc-a").unwrap()
        }

        fn insert(&self, key: &str) {
            ObjectStore::put(
                self.executor.0.store(),
                key,
                PutBody::from_bytes(Bytes::from_static(b"log")),
                &PutOptions::default(),
            )
            .now_or_never()
            .unwrap()
            .unwrap();
        }

        /// Store `manifest` as `version` of the copy manifest, as a copy pass
        /// would.
        fn store_version(&self, version: u64, manifest: &PartitionManifest) {
            let key = self.root().manifest_version_key(&self.copy.1, version);
            ObjectStore::put(
                self.executor.0.store(),
                &key,
                PutBody::from_bytes(manifest.encode()),
                &PutOptions::default(),
            )
            .now_or_never()
            .unwrap()
            .unwrap();
        }

        fn objects(&self) -> Vec<String> {
            let incarnation = self.root().incarnation_prefix(&self.copy.1);
            self.keys(&incarnation)
        }

        /// The current version of the copy manifest and what it lists.
        fn current(&self) -> Option<(u64, PartitionManifest)> {
            let root = self.root();
            let key = self
                .keys(&root.manifest_versions_prefix(&self.copy.1))
                .into_iter()
                .filter(|key| root.parse_manifest_version_key(key).is_some())
                .max()?;
            let (_, version) = root.parse_manifest_version_key(&key)?;
            let stored = ObjectStore::get_range(self.executor.0.store(), &key, 0..u64::MAX)
                .now_or_never()
                .unwrap()
                .unwrap();
            Some((version, PartitionManifest::decode(&stored.bytes).unwrap()))
        }

        fn keys(&self, prefix: &str) -> Vec<String> {
            self.executor
                .0
                .store()
                .keys()
                .into_iter()
                .filter(|key| key.starts_with(prefix))
                .collect()
        }

        /// Run [`delete_copy`] with `may_delete` answering each check.
        fn delete(&self, may_delete: &dyn Fn(&CopyKey) -> bool) -> Result<usize, String> {
            let scope = TierScope::new();
            block_on(delete_copy(
                &self.store,
                &self.copy,
                may_delete,
                &scope.token(),
            ))
        }
    }

    /// Allows the first `allowed` checks and refuses the later ones.
    fn allowing(allowed: usize) -> impl Fn(&CopyKey) -> bool {
        let checks = Cell::new(0);
        move |_: &CopyKey| {
            checks.set(checks.get() + 1);
            checks.get() <= allowed
        }
    }

    #[test]
    fn given_a_removed_copy_when_deleting_should_delete_its_objects_and_every_manifest_version() {
        let fixture = CopyFixture::new();

        let deleted = fixture.delete(&|_| true);

        assert_eq!(deleted, Ok(4), "two objects and two versions");
        assert_eq!(
            fixture.executor.0.store().keys(),
            Vec::<String>::new(),
            "the marker goes last"
        );
    }

    #[test]
    fn given_a_sweep_that_stops_after_the_objects_when_deleting_should_leave_a_manifest_that_lists_nothing()
     {
        let fixture = CopyFixture::new();

        let stopped = fixture.delete(&allowing(2));

        assert_eq!(stopped, Err(STOPPED.to_owned()));
        assert_eq!(fixture.objects(), Vec::<String>::new());
        let (version, manifest) = fixture.current().unwrap();
        assert_eq!(version, 2);
        assert_eq!(
            manifest.segments,
            [],
            "a copy selected again lists no segment whose objects are gone"
        );
        assert!(
            fixture.marked(),
            "no pass copies before the sweep releases it"
        );
    }

    #[test]
    fn given_a_copy_selected_again_while_the_sweep_lists_when_deleting_should_delete_nothing() {
        let fixture = CopyFixture::new();

        let stopped = fixture.delete(&allowing(1));

        assert_eq!(stopped, Err(STOPPED.to_owned()));
        assert_eq!(fixture.objects().len(), 2, "the shard resumes from them");
    }

    #[test]
    fn given_a_copy_pass_that_stores_a_newer_version_when_deleting_should_delete_nothing() {
        let fixture = CopyFixture::new();
        let checks = Cell::new(0);
        let resumed = |_: &CopyKey| {
            checks.set(checks.get() + 1);
            if checks.get() == 2 {
                // A pass of a shard that took the copy again read the
                // version that lists nothing and copied a segment.
                let (_, listed) = fixture.current().unwrap();
                fixture.store_version(3, &listed);
            }
            true
        };

        let stopped = fixture.delete(&resumed);

        assert_eq!(stopped, Err(IN_USE.to_owned()));
        assert_eq!(fixture.objects().len(), 2);
    }

    fn copy(origin: &str, created_revision: u64) -> CopyKey {
        (
            origin.to_owned(),
            ObjectPrefix {
                stream_id: 1,
                topic_id: 2,
                partition_id: 0,
                created_revision,
            },
        )
    }

    fn listing(copies: &[CopyKey], marked: &[CopyKey]) -> ListedCopies {
        ListedCopies {
            copies: copies.iter().chain(marked).cloned().collect(),
            marked: marked.iter().cloned().collect(),
        }
    }

    const GRACE: Duration = Duration::from_hours(6);
    const FENCE: Duration = Duration::from_hours(1);

    #[test]
    fn given_a_copy_no_shadow_holds_when_sweeping_should_mark_it_after_the_grace_and_delete_it_after_the_fence()
     {
        let start = Instant::now();
        let mut absent = AbsentCopies::default();
        let held = BTreeSet::from([copy("dc-a", 8)]);
        let unmarked = listing(&[copy("dc-a", 7), copy("dc-a", 8)], &[]);
        let marked = listing(&[copy("dc-a", 8)], &[copy("dc-a", 7)]);
        let mark = |copies: Vec<CopyKey>| SweepPlan {
            mark: copies,
            ..SweepPlan::default()
        };
        let delete = |copies: Vec<CopyKey>| SweepPlan {
            delete: copies,
            ..SweepPlan::default()
        };

        assert_eq!(
            absent.sweep(start, &unmarked, &held, GRACE, FENCE),
            SweepPlan::default()
        );
        assert_eq!(
            absent.sweep(start + GRACE, &unmarked, &held, GRACE, FENCE),
            mark(vec![copy("dc-a", 7)])
        );
        let marked_at = start + GRACE + Duration::from_mins(5);
        assert_eq!(
            absent.sweep(marked_at, &marked, &held, GRACE, FENCE),
            SweepPlan::default(),
            "the fence starts when a sweep first finds the marker"
        );
        assert_eq!(
            absent.sweep(
                marked_at + Duration::from_mins(59),
                &marked,
                &held,
                GRACE,
                FENCE
            ),
            SweepPlan::default()
        );
        assert_eq!(
            absent.sweep(marked_at + FENCE, &marked, &held, GRACE, FENCE),
            delete(vec![copy("dc-a", 7)])
        );
    }

    #[test]
    fn given_a_marked_copy_a_new_primary_finds_when_sweeping_should_wait_the_whole_fence() {
        let start = Instant::now();
        let mut absent = AbsentCopies::default();
        let marked = listing(&[], &[copy("dc-a", 7)]);

        assert_eq!(
            absent.sweep(start, &marked, &BTreeSet::new(), GRACE, FENCE),
            SweepPlan::default()
        );
        assert_eq!(
            absent.sweep(start + GRACE, &marked, &BTreeSet::new(), GRACE, FENCE),
            SweepPlan {
                delete: vec![copy("dc-a", 7)],
                ..SweepPlan::default()
            }
        );
    }

    #[test]
    fn given_a_marked_copy_a_shadow_holds_again_when_sweeping_should_release_it_and_start_anew() {
        let start = Instant::now();
        let mut absent = AbsentCopies::default();
        let marked = listing(&[], &[copy("dc-a", 7)]);
        let held = BTreeSet::from([copy("dc-a", 7)]);

        let _ = absent.sweep(start, &marked, &BTreeSet::new(), GRACE, FENCE);
        let reselected = absent.sweep(start + GRACE, &marked, &held, GRACE, FENCE);

        assert_eq!(
            reselected,
            SweepPlan {
                release: vec![copy("dc-a", 7)],
                ..SweepPlan::default()
            }
        );
        assert!(absent.is_empty());
        assert_eq!(
            absent.sweep(
                start + GRACE + FENCE,
                &marked,
                &BTreeSet::new(),
                GRACE,
                FENCE
            ),
            SweepPlan::default(),
            "its grace starts anew"
        );
        assert_eq!(absent.len(), 1);
    }

    #[test]
    fn given_a_topic_that_left_keep_copy_topics_when_sweeping_should_mark_its_copy_after_the_grace()
    {
        let inner = shadow_streams();
        let start = Instant::now();
        let mut absent = AbsentCopies::default();
        let every = held_copies(&inner, &CopySelection::new(&copying(&[])));
        let listed = listing(&every.iter().cloned().collect::<Vec<_>>(), &[]);
        let held = held_copies(&inner, &CopySelection::new(&copying(&["orders/us"])));
        let topics = |copies: &[CopyKey]| {
            copies
                .iter()
                .map(|(origin, prefix)| (origin.clone(), prefix.stream_id, prefix.topic_id))
                .collect::<Vec<_>>()
        };

        assert_eq!(every.len(), 4);
        assert_eq!(
            topics(&held.iter().cloned().collect::<Vec<_>>()),
            [("dc-b".to_owned(), 7, 2), ("dc-c".to_owned(), 7, 1)]
        );
        assert_eq!(
            absent.sweep(start, &listed, &held, GRACE, FENCE),
            SweepPlan::default()
        );
        assert_eq!(
            topics(
                &absent
                    .sweep(start + GRACE, &listed, &held, GRACE, FENCE)
                    .mark
            ),
            [("dc-b".to_owned(), 7, 1), ("dc-b".to_owned(), 8, 1)]
        );
    }

    #[test]
    fn given_each_listed_copy_when_checking_one_should_agree_with_the_held_set() {
        let inner = shadow_streams();
        let every = held_copies(&inner, &CopySelection::new(&copying(&[])));
        let mut candidates: Vec<CopyKey> = every.iter().cloned().collect();
        candidates.extend(every.iter().map(|(origin, prefix)| {
            (
                origin.clone(),
                ObjectPrefix {
                    created_revision: prefix.created_revision + 100,
                    ..*prefix
                },
            )
        }));
        candidates.push(("dc-d".to_owned(), every.iter().next().unwrap().1));

        for selected in [&[][..], &["orders/us"], &["billing/*"], &["orders/eu"]] {
            let selection = CopySelection::new(&copying(selected));
            let held = held_copies(&inner, &selection);
            for candidate in &candidates {
                assert_eq!(
                    holds_copy(&inner, &selection, candidate),
                    held.contains(candidate),
                    "{selected:?} {candidate:?}"
                );
            }
        }
    }
}
