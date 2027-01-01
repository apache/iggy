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

//! Deterministic seed-based workload generator.
//!
//! - `actions::Action`: server command variants.
//! - `ops/<name>.rs`: per-op `sample`, `build_message`, `classify_reply`,
//!   `predicted_effect`.
//! - `shadow::Shadow`: predicted server entity state.
//! - `auditor::ServerAuditor`: in-flight expectations and invariants.
//! - `effect::Effect`: predicted shadow mutation per commit.

pub mod actions;
pub mod auditor;
mod change_log_oracle;
mod effect;
pub mod invariants;
pub mod ops;
pub mod options;
pub mod oracle;
pub mod readback;
pub mod shadow;
pub mod state_checker;

use crate::Simulator;
use crate::client::SimClient;
use crate::seeds::SimSeeds;
use crate::workload::ops::{
    InFlight, InFlightInput, InFlightOutcome, join_fixture_group, replace_fixture_topic,
};
use actions::Action;
use auditor::{OnReply, ServerAuditor};
use consensus::{MetadataHandle, PartitionsHandle};
use effect::Effect;
use iggy_binary_protocol::primitives::partition_history::{ConsumerGroupOwner, PartitionContext};
use iggy_binary_protocol::{
    AckLevel, GenericHeader, KIND_CONSUMER_GROUP, Operation, ReplyHeader, RoutedRequestHeader,
    result_code,
};
use iggy_common::IggyError;
use invariants::Invariants;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::result::result_code_recognized;
use options::{ActionWeights, RestartLoss, WorkloadOptions};
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use rand_xoshiro::rand_core::SeedableRng;
use readback::PollReadback;
use server_common::Message;
use server_common::send_messages::validated_request_size;
use server_common::sharding::IggyNamespace;
use shadow::{CapturedOwner, Shadow, ToggleFate};
use std::collections::{BTreeMap, HashSet};

/// Max in-flight requests per client. Must stay under the consensus
/// pipeline's queue limits.
pub const CLIENT_REQUEST_QUEUE_MAX: usize = 1;

/// An outstanding request, retained so the client can resend it.
///
/// The encoded message is kept verbatim rather than rebuilt from the sampled
/// `Input`: rebuilding would draw a fresh request id, and a resend must reuse the
/// original, which is what the metadata client table dedups on. A renumbered retry
/// commits a second time instead of returning the cached reply.
struct Outstanding {
    message: Message<RoutedRequestHeader>,
    /// Replica the most recent attempt went to. A resend moves to the next one,
    /// so a client whose primary died eventually finds the new one.
    target: u8,
    /// Tick of the most recent attempt, not of the first.
    attempted_tick: u64,
    attempts: u32,
    /// Set by a leader redirect. From then on only a reply from `target` answers
    /// the request: the SDK reads an attempt's result only on the link that
    /// carried it.
    redirected: bool,
}

/// One still-unanswered request, as the drain-failure report names it.
///
/// A struct rather than a five-tuple: every field is a bare integer, so a tuple
/// leaves the reader counting positions in the one report read after a failure.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OutstandingRow {
    pub client: u128,
    pub request: u64,
    pub action: Option<Action>,
    /// Replica the most recent attempt went to.
    pub target: u8,
    pub attempts: u32,
}

/// A transport rejection the dispatch path framed into the result section
/// instead of `ReplyHeader::status`.
///
/// `build_result_rejection_reply` uses the result section for the `IggyError`s a
/// client must see typed, stamps the REQUEST's own operation, and leaves `status`
/// at 0. Such a reply is shaped exactly like a commit while carrying a code no op's
/// result enum declares, so it has to be recognized before the committed-code path
/// claims it.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum TransientRejection {
    /// This attempt never entered a queue. An earlier copy may still commit,
    /// so retries keep the same request id. A backup's `NotPrimary` is one.
    NotAccepted,
    /// The request may or may not have committed. Only replaying the same request
    /// id settles it.
    NotCommitted,
}

impl TransientRejection {
    /// `RequestAlreadyApplied` is deliberately absent: the op DID commit and only
    /// its reply aged out of the client table's ring, so there is no honest shadow
    /// move to make. Left to the recognized-code assert, the right signal for a
    /// reply ring too small for the retry latency.
    pub(crate) const fn from_code(code: u32) -> Option<Self> {
        if code == IggyError::TransientNotAccepted.as_code()
            || code == IggyError::NotPrimary.as_code()
        {
            Some(Self::NotAccepted)
        } else if code == IggyError::TransientNotCommitted.as_code() {
            Some(Self::NotCommitted)
        } else {
            None
        }
    }
}

/// A seeded generator of client requests and the checker of their replies. It
/// samples each request from the shadow, records its expectation in the
/// auditor, and applies each committed reply to the shadow.
pub struct Workload {
    prng: Xoshiro256PlusPlus,
    /// The expectation of every outstanding request.
    pub auditor: ServerAuditor,
    /// The predicted server state that sampling reads and replies update.
    pub shadow: Shadow,
    /// The knobs this workload runs with.
    pub options: WorkloadOptions,
    /// The served polls, and the checks that each served message was committed.
    pub readback: PollReadback,
    /// Outstanding requests, keyed as the auditor keys its expectations so the two
    /// are removed together.
    ///
    /// A `BTreeMap`, not a `HashMap`: [`Self::due_resends`] walks it and the submit
    /// order is observable, so hash order would make replay diverge from the seed.
    ///
    /// TODO: reap on client disconnect; bounded today by the fixed
    /// `Simulator::new` set.
    outstanding: BTreeMap<(u128, u64), Outstanding>,
    /// Driver tick, advanced by [`Self::tick`]. A driver that never ticks never
    /// resends, which is what the hand-written scenario tests rely on.
    now: u64,
    /// Total resends issued, for the run summary.
    resends: u64,
    /// Client evictions survived, for the run summary. Only the dispatch shell
    /// produces them, and in practice only once replicas restart under it.
    evictions: u64,
    /// Requests moved to the metadata leader after a `NotPrimary`, for the run
    /// summary.
    redirects: u64,
    /// Partition ops of deleted fixture incarnations witnessed by more than one
    /// replica, for the run summary.
    deleted_partition_ops_compared: usize,
    stale_owner_stores: u64,
    owner_fence_refusals: u64,
    /// Group offset stores that the installed owner committed.
    valid_owner_stores: u64,
    /// Clients whose recovery or redirect handshake is in flight, with the replica
    /// and the tick it last went out on. Such a client submits nothing: its session
    /// is gone or moving, so anything it sent would be refused.
    pending_handshakes: BTreeMap<u128, (u8, u64)>,
    /// The replica each shell client last logged in to, which is the only one
    /// holding its session. Absent until a client logs in mid-run, and always on
    /// the raw path, which has no sessions to bind.
    homes: BTreeMap<u128, u8>,
    /// Debug counter for `sample()` returning `None` (a targeted outcome whose
    /// shadow precondition is unmet). Flags PRNG-trace drift during development.
    samples_none: u64,
    /// Whether the run is fully serial (one client, one in-flight slot), the
    /// standing precondition for comparing the shadow against committed state.
    /// Fixed at construction, unlike `strict_outcome_oracle`, the arm/disarm bit on
    /// top: an eviction disarms the oracle without making the run concurrent, and
    /// the quiesce comparison still runs to decide whether it can be re-armed.
    serial_run: bool,
    /// Assert the targeted outcome equals the committed one. Sound only on a serial
    /// run, where the shadow equals committed state at sample time so the target is
    /// always realized. Starts at `serial_run`, disarmed by
    /// [`Self::forget_evicted_client`], re-armed by [`Self::rearm_outcome_oracle`].
    strict_outcome_oracle: bool,
}

impl Workload {
    /// A workload over the fixture namespaces of `options`, with its PRNG
    /// derived from `options.seed`.
    #[must_use]
    pub fn new(options: WorkloadOptions) -> Self {
        let prng = Xoshiro256PlusPlus::seed_from_u64(SimSeeds::derive(options.seed).workload);
        let shadow = Shadow::new(options.namespaces.clone());
        // Both halves of the soundness precondition (see the field doc). Coupling
        // to the queue max disarms strict equality if it is raised, rather than
        // letting the assert fire on a legitimately raced outcome (a 2nd in-flight
        // request sampled against the shadow before the 1st commits).
        let serial_run = options.client_count == 1 && CLIENT_REQUEST_QUEUE_MAX == 1;
        let strict_outcome_oracle = serial_run;
        Self {
            prng,
            auditor: ServerAuditor::new(),
            shadow,
            options,
            readback: PollReadback::default(),
            outstanding: BTreeMap::new(),
            now: 0,
            resends: 0,
            evictions: 0,
            redirects: 0,
            deleted_partition_ops_compared: 0,
            stale_owner_stores: 0,
            owner_fence_refusals: 0,
            valid_owner_stores: 0,
            pending_handshakes: BTreeMap::new(),
            homes: BTreeMap::new(),
            samples_none: 0,
            serial_run,
            strict_outcome_oracle,
        }
    }

    /// True if the client has a free in-flight slot.
    #[must_use]
    pub fn client_idle(&self, client_id: u128) -> bool {
        self.client_in_flight(client_id) < CLIENT_REQUEST_QUEUE_MAX
    }

    /// Total in-flight requests across all clients. Read by the
    /// [`Invariants`]; draws no PRNG.
    #[must_use]
    pub(crate) const fn total_in_flight(&self) -> usize {
        self.outstanding.len()
    }

    /// Advance the resend clock by one tick. Called once per driver iteration;
    /// [`Self::due_resends`] measures against it.
    pub const fn tick(&mut self) {
        self.now += 1;
    }

    /// Total resends issued so far.
    #[must_use]
    pub const fn resends(&self) -> u64 {
        self.resends
    }

    /// Total client evictions survived.
    #[must_use]
    pub const fn evictions(&self) -> u64 {
        self.evictions
    }

    /// Total requests moved to the metadata leader.
    #[must_use]
    pub const fn redirects(&self) -> u64 {
        self.redirects
    }

    /// Partition ops of deleted fixture incarnations that more than one replica
    /// held when the delete was reached.
    #[must_use]
    pub const fn deleted_partition_ops_compared(&self) -> usize {
        self.deleted_partition_ops_compared
    }

    /// Forget outstanding requests after a successful rebind proves their session
    /// epoch is no longer current. A transport eviction alone does not prove that.
    ///
    /// The forgotten request's fate is genuinely unknown, which is why this disarms
    /// the strict outcome oracle. The refusal proves only that the ATTEMPT drawing
    /// it did not commit, and that attempt may have been a resend of a request whose
    /// original committed with its reply lost. The shadow is then missing an effect
    /// that did happen, and every later targeted outcome can disagree with what
    /// commits. Claiming the shadow is still authoritative would turn a known
    /// unknown into a spurious failure. A forgotten fixture toggle is probed again
    /// instead, see [`Shadow::begin_fixture_toggle`].
    ///
    /// Returns how many requests were forgotten.
    pub fn forget_evicted_client(&mut self, client_id: u128) -> usize {
        self.strict_outcome_oracle = false;
        self.outstanding.retain(|&(owner, _), _| owner != client_id);
        self.readback.forget_client(client_id);
        let forgotten = self.auditor.forget_client(client_id);
        for entry in &forgotten {
            self.finish_fixture_request(client_id, entry, ToggleFate::Unknown);
        }
        forgotten.len()
    }

    /// Whether this client is waiting on a recovery handshake and so must not be
    /// asked for a request.
    #[must_use]
    pub fn is_recovering(&self, client_id: u128) -> bool {
        self.pending_handshakes.contains_key(&client_id)
    }

    /// Record that a recovery handshake for `client_id` went out to `target`.
    pub fn note_handshake_submitted(&mut self, client_id: u128, target: u8) {
        self.pending_handshakes
            .insert(client_id, (target, self.now));
    }

    /// Handshakes whose reply is overdue, each paired with the replica to retry
    /// against. Rotates targets for the same reason `due_resends` does: the replica
    /// that looked live may be neither reachable nor able to forward.
    ///
    /// The interval is the request timeout rather than something tighter because
    /// every landed register commits and re-fences (see `register_preflight`), so an
    /// eager retry costs the client an extra recovery round trip.
    #[must_use = "returned handshakes must be submitted or the client stays wedged"]
    pub fn due_handshake_resends(&mut self, replica_count: u8) -> Vec<(u128, u8)> {
        let timeout = self.options.request_timeout_ticks;
        if timeout == 0 {
            return Vec::new();
        }
        let now = self.now;
        let replica_count = replica_count.max(1);
        let mut due = Vec::new();
        for (&client_id, (target, submitted)) in &mut self.pending_handshakes {
            if now.saturating_sub(*submitted) < timeout {
                continue;
            }
            *target = (*target + 1) % replica_count;
            *submitted = now;
            due.push((client_id, *target));
        }
        due
    }

    /// Take the pending handshake for the client this reply answers, if it is one.
    ///
    /// Returns the client id and the replica the handshake last went to, so the
    /// caller can bind the session there; `None` leaves the reply for
    /// [`Self::on_reply`], which is where every non-handshake reply belongs.
    pub fn take_pending_handshake(
        &mut self,
        from: u8,
        reply: &Message<ReplyHeader>,
    ) -> Option<(u128, u8)> {
        let header = reply.header();
        if header.operation != Operation::Register
            || self.pending_handshakes.get(&header.client)?.0 != from
        {
            return None;
        }
        self.pending_handshakes
            .remove(&header.client)
            .map(|(target, _)| (header.client, target))
    }

    /// Hold a request that a replica other than `leader` refused with
    /// `NotPrimary`, retargeted at `leader`, as the SDK's leader redirect does.
    /// The caller logs the client in there, because a session is bound to the
    /// replica it logged in to, and [`Self::rehome`] resends the request once the
    /// login lands. The attempt count stays: the refused attempt was never
    /// admitted, and [`Self::is_stale`] drops a late copy of its refusal.
    ///
    /// Returns `false` for any other reply, for a refusal from `leader` itself
    /// and for a client already logging in, which leaves the reply to
    /// [`Self::on_reply`].
    pub fn redirect(&mut self, reply: &Message<ReplyHeader>, leader: u8) -> bool {
        let header = reply.header();
        let not_primary = IggyError::NotPrimary.as_code();
        let refused = header.status == not_primary
            || (header.status == 0
                && header.operation.is_metadata()
                && reply
                    .as_slice()
                    .get(size_of::<ReplyHeader>()..header.size as usize)
                    .and_then(result_code)
                    == Some(not_primary));
        if !refused || self.is_recovering(header.client) {
            return false;
        }
        let key = (header.client, header.request);
        let (Some(action), Some(entry)) = (
            self.auditor.in_flight_action(key),
            self.outstanding.get_mut(&key),
        ) else {
            return false;
        };
        if entry.target == leader {
            return false;
        }
        entry.target = leader;
        entry.attempted_tick = self.now;
        entry.redirected = true;
        self.redirects += 1;
        self.auditor.note_transient_rejection(action, not_primary);
        true
    }

    /// Whether `reply`, sent by replica `from`, answers a redirected request from a
    /// replica that the request no longer goes to. The driver drops such a reply.
    #[must_use]
    pub fn is_stale(&self, from: u8, reply: &Message<ReplyHeader>) -> bool {
        let header = reply.header();
        self.outstanding
            .get(&(header.client, header.request))
            .is_some_and(|entry| entry.redirected && entry.target != from)
    }

    /// Make `home` the replica `client_id` sends to, now that its session is bound
    /// there, and return the requests it holds for a resend there. Shell only.
    #[must_use = "returned requests must be submitted or the client stays wedged"]
    pub fn rehome(&mut self, client_id: u128, home: u8) -> Vec<Message<RoutedRequestHeader>> {
        self.homes.insert(client_id, home);
        let now = self.now;
        self.outstanding
            .range_mut((client_id, 0)..=(client_id, u64::MAX))
            .map(|(_, entry)| {
                entry.target = home;
                entry.attempted_tick = now;
                entry.message.deep_copy()
            })
            .collect()
    }

    /// Requests whose reply has not arrived within
    /// [`WorkloadOptions::request_timeout_ticks`], each paired with the replica
    /// to retry it against. Callers must submit every returned message. A client
    /// whose login is pending sends nothing: its held request waits for
    /// [`Self::rehome`], as the SDK sends one attempt at a time.
    ///
    /// What a real client's read timeout does, needed for two reasons. A dropped
    /// request or reply otherwise strands the client's only in-flight slot for the
    /// rest of the run, so any packet loss wedges the workload. And a request lost
    /// to a crashed primary can only be answered by the next one, which the client
    /// reaches by rotating its target.
    ///
    /// Safe on both planes but not equally cheap: the metadata plane dedups on the
    /// retained request id and replays the cached reply, while the partition plane
    /// is at-least-once and may commit twice. The shadow models that, `Effect`
    /// application being driven by what committed rather than what was targeted.
    #[must_use = "returned requests must be submitted or the client stays wedged"]
    pub fn due_resends(&mut self) -> Vec<(u8, Message<RoutedRequestHeader>)> {
        let timeout = self.options.request_timeout_ticks;
        if timeout == 0 {
            return Vec::new();
        }
        let replica_count = self.options.replica_count.max(1);
        let now = self.now;
        let mut due = Vec::new();
        for (&(client_id, _), entry) in &mut self.outstanding {
            if self.pending_handshakes.contains_key(&client_id)
                || now.saturating_sub(entry.attempted_tick) < timeout
            {
                continue;
            }
            entry.target = (entry.target + 1) % replica_count;
            entry.attempted_tick = now;
            entry.attempts += 1;
            due.push((entry.target, entry.message.deep_copy()));
        }
        self.resends += due.len() as u64;
        due
    }

    /// Bytes needed for the largest outstanding send, or zero if none qualify.
    /// The primary strips routing fields and rejects malformed batches before
    /// reserving disk space.
    #[must_use]
    pub fn required_send_space(&self) -> u64 {
        let mut largest = 0;
        for request in self.outstanding.values() {
            let header = request.message.header();
            if header.operation == Operation::SendMessages
                && let Ok(bytes) =
                    validated_request_size(IggyNamespace::from_raw(header.group), &request.message)
            {
                largest = largest.max(bytes as u64);
            }
        }
        largest
    }

    /// Outstanding requests in key order. Diagnostic only: names what a run was
    /// waiting on when it failed to drain, including which op, since some cannot be
    /// answered twice and a resend of those stalls permanently.
    #[must_use]
    pub(crate) fn outstanding_summary(&self) -> Vec<OutstandingRow> {
        self.outstanding
            .iter()
            .map(|(&key, entry)| OutstandingRow {
                client: key.0,
                request: key.1,
                action: self.auditor.in_flight_action(key),
                target: entry.target,
                attempts: entry.attempts,
            })
            .collect()
    }

    /// In-flight count for one client. Keys are `(client, request)`, so the
    /// client's entries are one contiguous range.
    fn client_in_flight(&self, client_id: u128) -> usize {
        self.outstanding
            .range((client_id, 0)..=(client_id, u64::MAX))
            .count()
    }

    /// Aggregate in-flight ceiling: one queue's worth per declared client.
    /// Fixtures set `client_count` to the number of driven clients, the same
    /// coupling `strict_outcome_oracle` relies on.
    #[must_use]
    pub(crate) fn in_flight_bound(&self) -> usize {
        usize::from(self.options.client_count) * CLIENT_REQUEST_QUEUE_MAX
    }

    /// Whether the entity oracle is currently armed. A driver reports it: a run
    /// whose oracle was disarmed by an eviction and never re-armed asserted nothing
    /// about entity state, and without this looks identical to one that did.
    #[must_use]
    pub const fn strict_outcome_oracle(&self) -> bool {
        self.strict_outcome_oracle
    }

    /// True when the run is fully serial (one client, one in-flight slot), the
    /// regime where the shadow equals committed state. Separate from the arm/disarm
    /// bit above because an eviction disarms the oracle without making the run
    /// concurrent.
    #[must_use]
    pub const fn serial_run(&self) -> bool {
        self.serial_run
    }

    /// Re-arm the outcome oracle after the shadow has been PROVEN to equal
    /// committed state again.
    ///
    /// [`Self::forget_evicted_client`] disarms because a forgotten request's fate is
    /// unknown, and an unknown can leave the shadow missing an effect that happened.
    /// But an unknown is not proof of divergence: once the shadow and the leader's
    /// committed metadata are observed equal at rest, it has resolved in the
    /// shadow's favour.
    ///
    /// Without this, one eviction turns the entity oracle into a no-op for the rest
    /// of the run, and a fault run evicts routinely, so the strongest oracle was
    /// silently off for almost every run that mattered. Callable only from
    /// [`oracle::assert_converged`], which does the comparison this rests on.
    pub(crate) const fn rearm_outcome_oracle(&mut self) {
        self.strict_outcome_oracle = true;
    }

    /// Build the next request for `client`. Returns the message and target
    /// replica index, or `None` if the client has no idle slot or
    /// `ops::sample` could not synthesize an input.
    ///
    /// Note: `pick_action`/`pick_target_replica`/`pick_outcome` draw from the
    /// PRNG before `sample` runs, so they advance the trace even when `sample`
    /// returns `None` (a targeted outcome whose precondition is unmet, e.g. a
    /// duplicate-name target with an empty shadow). `samples_none` counts these.
    pub fn build_request(
        &mut self,
        client: &SimClient,
    ) -> Option<(u8, Message<RoutedRequestHeader>)> {
        self.build_request_with(client, None, |_, input| ops::build_message(client, input))
    }

    pub(crate) fn build_request_on(
        &mut self,
        client: &SimClient,
        sim: &Simulator,
    ) -> Option<(u8, Message<RoutedRequestHeader>)> {
        self.build_request_with(client, Some(sim), |target, input| {
            if let InFlightInput::ChangePassword(input) = input
                && !client.shell_wire()
            {
                return sim.raw_change_password(
                    client,
                    target,
                    &input.user,
                    &input.current_password,
                    &input.new_password,
                );
            }
            ops::build_message(client, input)
        })
    }

    fn build_request_with(
        &mut self,
        client: &SimClient,
        sim: Option<&Simulator>,
        build: impl FnOnce(u8, &InFlightInput) -> Message<RoutedRequestHeader>,
    ) -> Option<(u8, Message<RoutedRequestHeader>)> {
        if !self.client_idle(client.client_id()) {
            return None;
        }

        let action = self.pick_action();
        // Drawn even for a client with a home, so the PRNG trace does not depend on
        // where clients logged in.
        let drawn = self.pick_target_replica();
        let target = self
            .homes
            .get(&client.client_id())
            .copied()
            .unwrap_or(drawn);
        let outcome_id = self.pick_outcome(action);
        if action == Action::ManageCluster
            && let Err(violation) = self.shadow.cluster.observe(sim?, &self.options.namespaces)
        {
            panic!(
                "cluster model contradicted: {violation} seed={:#x}",
                self.options.seed
            );
        }

        let Some((input, outcome)) = ops::sample(
            action,
            &mut self.shadow,
            &mut self.prng,
            &self.options,
            outcome_id,
        ) else {
            self.samples_none += 1;
            return None;
        };
        if let InFlightInput::StoreStaleOwnerOffset(input) = &input {
            if input.captured.owner.client_id != client.client_id() {
                self.samples_none += 1;
                return None;
            }
            self.stale_owner_stores += 1;
        }
        let message = build(target, &input);

        let header = message.header();
        let key = (client.client_id(), header.request);
        let replacements = self
            .shadow
            .replacements(IggyNamespace::from_raw(header.group));
        self.auditor.record_in_flight(
            key,
            InFlight {
                action,
                input,
                outcome,
                request_namespace: header.group,
                replacements,
            },
        );
        if action == Action::PollMessages {
            self.readback.note_built(key);
        }
        self.outstanding.insert(
            key,
            Outstanding {
                message: message.deep_copy(),
                target,
                attempted_tick: self.now,
                attempts: 1,
                redirected: false,
            },
        );

        Some((target, message))
    }

    /// Offset stores sent with a stale owner token that the workload captured.
    #[must_use]
    pub const fn stale_owner_stores(&self) -> u64 {
        self.stale_owner_stores
    }

    /// Stale owner stores that a partition refused with
    /// `ConsumerGroupPartitionNotOwned`.
    #[must_use]
    pub const fn owner_fence_refusals(&self) -> u64 {
        self.owner_fence_refusals
    }

    /// Group offset stores that the installed owner committed.
    #[must_use]
    pub const fn valid_owner_stores(&self) -> u64 {
        self.valid_owner_stores
    }

    fn observe_fixture_owners(&mut self, sim: &Simulator) {
        if self.options.weights.weight(Action::StoreStaleOwnerOffset) == 0 {
            return;
        }
        for &namespace in &self.options.namespaces {
            let Some(captured) = primary_owner(sim, namespace, u64::from(shadow::FIXTURE_GROUP_ID))
            else {
                continue;
            };
            self.shadow
                .observe_owner(namespace, captured.owner, captured.context);
        }
    }

    /// Validate and apply a reply.
    ///
    /// Ignores unknown replies (duplicate or stale at-least-once). See
    /// `auditor::ServerAuditor::on_reply` for the per-variant contract.
    ///
    /// # Panics
    /// If a metadata reply carries a committed result code outside the op's
    /// declared result enum, a fixture request is refused with
    /// `HistoryUnavailable` when no replacement of the fixture was unsettled since
    /// it was sampled, a first fixture toggle finds its topic already gone or
    /// already there, or a group offset write commits from a client that never
    /// joined the group (all server bugs).
    pub fn on_reply(&mut self, reply: &Message<ReplyHeader>) {
        let header = reply.header();
        let key = (header.client, header.request);
        let entry = match self.auditor.on_reply(key, header) {
            OnReply::Match(entry) => entry,
            OnReply::Unknown => return,
        };
        if let InFlightInput::PollMessages(input) = &entry.input {
            let input = input.clone();
            self.on_poll_reply(key, entry, &input, reply);
            return;
        }
        let namespace = IggyNamespace::from_raw(entry.request_namespace);
        if entry.action == Action::StoreStaleOwnerOffset {
            assert_ne!(
                header.status, 0,
                "a captured stale owner committed an offset: input={:?}, request={}, seed={:#x}",
                entry.input, header.request, self.options.seed,
            );
            if header.status
                == IggyError::ConsumerGroupPartitionNotOwned(header.client, 0).as_code()
            {
                self.owner_fence_refusals += 1;
            }
        }
        let attempts = self.outstanding.get(&key).map_or(1, |entry| entry.attempts);
        // A refusal proves only that its own attempt did not commit.
        let refusal = if attempts > 1 {
            ToggleFate::Unknown
        } else {
            ToggleFate::Refused
        };

        // A transient refusal covers one attempt, not every network copy. Keep
        // the original request until its committed reply settles the outcome.
        if header.status != 0 {
            self.on_refused_reply(key, entry, namespace, refusal, header);
            return;
        }

        // Decode the committed result code. Metadata replies carry a
        // result section (see `ApplyReply::to_reply_body`); partition-plane
        // replies do not, hence the `is_metadata` gate.
        let committed_code = if header.operation.is_metadata() {
            let code = Self::metadata_result_code(reply, entry.action);
            // Dispatch also frames transient replies in the result section. They
            // establish no committed outcome for earlier copies of this request.
            if TransientRejection::from_code(code).is_some() {
                self.auditor.note_transient_rejection(entry.action, code);
                self.auditor.record_in_flight(key, entry);
                return;
            }

            if !header.has_committed_result()
                && code == IggyError::PersonalAccessTokensLimitReached(0, 0).as_code()
            {
                self.auditor.note_denial(entry.action, code);
                self.finish_fixture_request(header.client, &entry, refusal);
                self.release_outstanding(key);
                return;
            }

            // The state machine only commits codes its own result enum declares,
            // so an unrecognized one is a server bug (a race still yields a
            // declared code). Classify never guesses.
            assert!(
                result_code_recognized(header.operation, code),
                "metadata op {:?} returned unrecognized result code {code} \
                 (client={}, request={})",
                entry.action,
                header.client,
                header.request,
            );

            // A pending lifecycle refused a gated op in apply: a committed no-op
            // that its result enum does not declare, so the shadow must not move.
            if code == IggyError::LifecycleBusy.as_code() {
                self.auditor.note_committed_rejection();
                self.finish_fixture_request(header.client, &entry, ToggleFate::Refused);
                self.release_outstanding(key);
                return;
            }
            code
        } else {
            0
        };

        // Classify the *actual* committed outcome from the wire result code.
        let classified = ops::classify_reply(entry.action, committed_code);
        self.assert_toggle_not_already_reached(&entry, attempts, committed_code, header);

        // `CreatePersonalAccessToken` is the one op whose REPLAY is refused rather
        // than served from the reply cache: the committed secret is unrecoverable,
        // so a re-minted one would not match the stored hash and the metadata plane
        // answers `PersonalAccessTokenAlreadyExists`. On a resend that refusal proves
        // the ORIGINAL attempt committed, so the shadow has to record the token it
        // added or every later name draw is made against a shadow missing one. A
        // FIRST attempt answering the same code is a genuine duplicate, which is why
        // the attempt count is the discriminator.
        let classified = Self::token_replay_outcome(&entry, attempts, classified, header);

        // Equality oracle: the targeted outcome must match what committed. Sound
        // only for a fully serial run (see `strict_outcome_oracle`); with several
        // clients a concurrent commit can flip it (a targeted duplicate races a
        // delete), so there the recognized-code check above is the only oracle.
        if let InFlightInput::ManageCluster(input) = &entry.input {
            if committed_code == 0 {
                self.shadow.cluster.accepted(input, header.op);
            }
            if matches!(
                entry.outcome,
                InFlightOutcome::ManageCluster(
                    ops::manage_cluster::Outcome::RevisionChanged
                        | ops::manage_cluster::Outcome::RequestMismatch
                )
            ) {
                assert_ne!(
                    committed_code, 0,
                    "accepted a stale or conflicting cluster request {input:?} seed={:#x}",
                    self.options.seed
                );
            }
        } else if self.strict_outcome_oracle {
            assert_eq!(
                classified, entry.outcome,
                "outcome-first oracle: targeted {:?} but committed {classified:?} \
                 (action={:?}, code={committed_code}, client={}, request={})",
                entry.outcome, entry.action, header.client, header.request,
            );
        }

        self.apply_committed_outcome(key, &entry, namespace, classified, committed_code, reply);
    }

    /// Settle a reply that carries a nonzero status: a transient refusal keeps the
    /// request in flight, any other refusal finishes it.
    ///
    /// # Panics
    /// If a fixture request is refused with `HistoryUnavailable` when no
    /// replacement of the fixture was unsettled since it was sampled.
    fn on_refused_reply(
        &mut self,
        key: (u128, u64),
        entry: InFlight,
        namespace: IggyNamespace,
        refusal: ToggleFate,
        header: &ReplyHeader,
    ) {
        if TransientRejection::from_code(header.status).is_some() {
            self.auditor
                .note_transient_rejection(entry.action, header.status);
            self.auditor.record_in_flight(key, entry);
        } else {
            // Only a replacement can take a fixture's history, and only one
            // that had not settled when the request was sampled.
            let replacements = self.shadow.replacements(namespace);
            assert!(
                header.status != IggyError::HistoryUnavailable.as_code()
                    || !self.options.namespaces.contains(&namespace)
                    || replacements.may_replace(entry.replacements),
                "{:?} on fixture ns {namespace:?} got HistoryUnavailable \
                 (replacements at sample {:?}, now {replacements:?}, client={}, \
                 request={}, seed={:#x})",
                entry.action,
                entry.replacements,
                header.client,
                header.request,
                self.options.seed,
            );
            self.auditor.note_denial(entry.action, header.status);
            self.finish_fixture_request(header.client, &entry, refusal);
            self.release_outstanding(key);
        }
    }

    /// The result code in the result section of a metadata reply.
    ///
    /// # Panics
    /// If the reply size is below the header size, or if the result section is
    /// truncated or corrupt (server bugs).
    fn metadata_result_code(reply: &Message<ReplyHeader>, action: Action) -> u32 {
        let header = reply.header();
        // `size` spans header + body, but `Message::try_from` never gates
        // `size >= size_of::<ReplyHeader>()`, so a short `size` reaches here.
        // Assert it (loud server-bug diagnostic) before the slice below
        // panics with start > end.
        assert!(
            header.size as usize >= size_of::<ReplyHeader>(),
            "metadata op {:?} reply size {} below header size {} (client={}, request={})",
            action,
            header.size,
            size_of::<ReplyHeader>(),
            header.client,
            header.request,
        );
        let body = &reply.as_slice()[size_of::<ReplyHeader>()..header.size as usize];
        // A metadata reply always carries a well-formed result section, so
        // `None` is a truncated/corrupt one: a server bug, not a silent Ok
        // (the rejection->success flip "classify never guesses" forbids).
        let Some(code) = result_code(body) else {
            panic!(
                "metadata op {:?} reply has a truncated or corrupt result section \
                 (client={}, request={})",
                action, header.client, header.request,
            );
        };
        code
    }

    /// The outcome that committed for `entry`: `classified`, except for a resent
    /// `CreatePersonalAccessToken` whose refused replay proves that the original
    /// create committed.
    ///
    /// # Panics
    /// If such a refused replay carries no proof that the original create
    /// committed.
    fn token_replay_outcome(
        entry: &InFlight,
        attempts: u32,
        classified: InFlightOutcome,
        header: &ReplyHeader,
    ) -> InFlightOutcome {
        if attempts > 1
            && entry.outcome
                == InFlightOutcome::CreatePersonalAccessToken(
                    ops::create_personal_access_token::Outcome::Ok,
                )
            && classified
                == InFlightOutcome::CreatePersonalAccessToken(
                    ops::create_personal_access_token::Outcome::AlreadyExists,
                )
        {
            // Without the commit proof a client cannot settle its uncertain
            // create, and its metadata requests stay blocked behind it.
            assert!(
                header.has_committed_result(),
                "a refused PAT replay must prove that the original create committed \
                 (client={}, request={})",
                header.client,
                header.request,
            );
            entry.outcome
        } else {
            classified
        }
    }

    /// Drive the shadow off the outcome that committed and finish the request.
    fn apply_committed_outcome(
        &mut self,
        key: (u128, u64),
        entry: &InFlight,
        namespace: IggyNamespace,
        classified: InFlightOutcome,
        committed_code: u32,
        reply: &Message<ReplyHeader>,
    ) {
        let header = reply.header();
        if header.operation == Operation::SendMessages
            && let Some(sent) = self.outstanding.get(&key)
        {
            self.readback.note_acknowledged(&sent.message, reply);
        }
        // Effect-follows-actual: drive the shadow off the committed outcome, never
        // the targeted one. Success mutates; a nonzero code is a committed no-op
        // whose `predicted_effect` is `Effect::None`. Keeps the shadow correct
        // under at-least-once re-execution and races. A partition-plane success
        // sampled across a fixture replacement can belong to the deleted
        // incarnation, whose state the shadow dropped with it.
        let current = header.operation.is_metadata()
            || self.shadow.effect_is_current(namespace, entry.replacements);
        let effect = if current {
            ops::predicted_effect(&entry.input, &classified)
        } else {
            Effect::None
        };
        if committed_code != 0 {
            self.auditor.note_committed_rejection();
        }
        let result = self.shadow.apply(effect);
        let fate = if matches!(
            classified,
            InFlightOutcome::ReplaceFixtureTopic(replace_fixture_topic::Outcome::Reached)
                | InFlightOutcome::JoinFixtureGroup(join_fixture_group::Outcome::Reached)
        ) {
            ToggleFate::Reached { op: header.op }
        } else {
            ToggleFate::Refused
        };
        self.finish_fixture_request(header.client, entry, fate);
        self.assert_group_writer_joined(entry, header);
        if committed_code == 0
            && matches!(&entry.input, InFlightInput::StoreConsumerOffset(input)
                if input.consumer_kind == KIND_CONSUMER_GROUP)
        {
            self.valid_owner_stores += 1;
        }

        // Count a commit only on a success that mutated the shadow, so
        // `commits_per_action` tracks net shadow state (rejections and no-op
        // applies, e.g. AddTopic after a concurrent RemoveStream, are excluded).
        if committed_code == 0 && result.applied {
            self.auditor.note_committed(entry.action);
        }

        self.release_outstanding(key);
    }

    /// Move the fixture topic that `entry` toggles, or the fixture group that it
    /// joins for `client_id`, by `fate`. No-op for any other request.
    /// A poll moves no shadow state: the readback oracle checks what it served.
    fn on_poll_reply(
        &mut self,
        key: (u128, u64),
        entry: InFlight,
        input: &ops::poll_messages::Input,
        reply: &Message<ReplyHeader>,
    ) {
        let header = reply.header();
        if header.status != 0 {
            if TransientRejection::from_code(header.status).is_some() {
                self.auditor
                    .note_transient_rejection(entry.action, header.status);
                self.auditor.record_in_flight(key, entry);
            } else {
                self.auditor.note_denial(entry.action, header.status);
                self.readback.forget(key);
                self.release_outstanding(key);
            }
            return;
        }
        let body = &reply.as_slice()[size_of::<ReplyHeader>()..header.size as usize];
        self.readback.on_served(
            key,
            input.ns,
            (
                input.offset,
                input.count,
                input.consumer_kind == KIND_CONSUMER_GROUP,
            ),
            body,
            self.options.seed,
        );
        self.release_outstanding(key);
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two fixture requests move fixture state, and every other of the 27 ops \
                  of `InFlightInput` finishes nothing here"
    )]
    fn finish_fixture_request(&mut self, client_id: u128, entry: &InFlight, fate: ToggleFate) {
        match &entry.input {
            InFlightInput::ReplaceFixtureTopic(input) => {
                self.shadow.finish_fixture_toggle(input.fixture, fate);
            }
            InFlightInput::JoinFixtureGroup(input) => {
                self.shadow.finish_group_join(input.join, client_id, fate);
            }
            _ => {}
        }
    }

    /// Fail the run if a first fixture toggle found its topic already as it asked.
    /// Only a probe or a resend can meet that, see
    /// [`replace_fixture_topic::already_reached`].
    fn assert_toggle_not_already_reached(
        &self,
        entry: &InFlight,
        attempts: u32,
        code: u32,
        header: &ReplyHeader,
    ) {
        let InFlightInput::ReplaceFixtureTopic(input) = &entry.input else {
            return;
        };
        assert!(
            attempts > 1
                || self.shadow.fixture_probing(input.fixture)
                || !replace_fixture_topic::already_reached(code),
            "a first {:?} of fixture topic {} got result code {code}, so the topic was \
             already as the toggle asked (client={}, request={}, seed={:#x})",
            input.toggle,
            input.topic,
            header.client,
            header.request,
            self.options.seed,
        );
    }

    /// Fail the run if a group offset write committed from a client that never
    /// joined the group on an incarnation the write could reach. Only a member
    /// becomes an owner, and the write binds only an owner of its own client and
    /// session. This is only the membership check; the partition state checker
    /// compares each offset with the preceding owner installation in its log.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only a group offset store or delete has a group writer, and every other of the \
                  27 ops of `InFlightInput` has none to check"
    )]
    fn assert_group_writer_joined(&self, entry: &InFlight, header: &ReplyHeader) {
        let (namespace, group_id) = match &entry.input {
            InFlightInput::StoreConsumerOffset(input)
                if input.consumer_kind == KIND_CONSUMER_GROUP =>
            {
                (input.ns, input.consumer_id)
            }
            InFlightInput::DeleteConsumerOffset(input)
                if input.consumer_kind == KIND_CONSUMER_GROUP =>
            {
                (input.ns, input.consumer_id)
            }
            _ => return,
        };
        assert!(
            self.shadow
                .may_have_joined(namespace, group_id, header.client, entry.replacements),
            "{:?} of consumer group {group_id} on ns {namespace:?} committed from client {} \
             that never joined the group on an incarnation it could reach (replacements \
             at sample {:?}, now {:?}, request={}, seed={:#x})",
            entry.action,
            header.client,
            entry.replacements,
            self.shadow.replacements(namespace),
            header.request,
            self.options.seed,
        );
    }

    /// Compare the committed partition prefixes of every fixture namespace whose
    /// delete was reached since the last call. The deleted incarnation is gone
    /// once its topic is recreated, and the quiesce oracle sees only the last one.
    pub fn compare_deleted_fixture_logs(&mut self, sim: &Simulator) {
        let namespaces = self.shadow.take_deleted_namespaces();
        self.deleted_partition_ops_compared +=
            state_checker::assert_partition_prefixes_agree(sim, &namespaces, self.options.seed);
    }

    /// Settle every fixture replacement whose recreated incarnation every live
    /// replica hosts.
    pub fn settle_fixture_replacements(&mut self, sim: &Simulator) {
        self.shadow
            .settle_fixtures(|op, namespaces| sim.incarnation_settled(op, namespaces));
    }

    /// Drop a request's retry entry, freeing the client's slot. Paired with the
    /// auditor consuming its expectation for the same key.
    ///
    /// # Panics
    /// If no entry exists for `key`. The auditor reports a match or a namespace
    /// mismatch only for a key it was given, and `build_request` records both sides
    /// together, so a miss means the two drifted.
    fn release_outstanding(&mut self, key: (u128, u64)) {
        assert!(
            self.outstanding.remove(&key).is_some(),
            "no outstanding entry for (client={}, request={}); the auditor \
             matched a key the retry buffer never recorded",
            key.0,
            key.1,
        );
    }

    /// Debug counter for `sample()` returning `None`. Surfaces sampling
    /// preconditions that aren't met (e.g. shadow has no live stream
    /// when `DeleteStream` is drawn).
    #[must_use]
    pub const fn samples_none(&self) -> u64 {
        self.samples_none
    }

    fn pick_action(&mut self) -> Action {
        use strum::IntoEnumIterator;

        let r: u32 = self.prng.random_range(0..100);
        let weights = &self.options.weights;
        let mut cum: u32 = 0;
        for action in Action::iter() {
            cum += u32::from(weights.weight(action));
            if r < cum {
                return action;
            }
        }
        unreachable!("ActionWeights sum to 100; r < 100 must hit a bucket")
    }

    fn pick_target_replica(&mut self) -> u8 {
        let f: f32 = self.prng.random();
        if f < self.options.target_non_primary_ratio && self.options.replica_count > 1 {
            self.prng.random_range(1..self.options.replica_count)
        } else {
            0
        }
    }

    /// Pick which declared outcome to target for `action`. Single-outcome ops
    /// (the partition/offset plane: `SendMessages`, `StoreConsumerOffset`, ...)
    /// return 0; multi-outcome ops (most metadata ops) draw one, advancing the
    /// PRNG. Adding an outcome to a single-outcome op, or a weight change to which
    /// ops are sampled, shifts the draw order and reply trace - see the locked
    /// baseline in `workload_replay_is_deterministic`.
    fn pick_outcome(&mut self, action: Action) -> usize {
        let count = ops::outcome_count(action);
        if count <= 1 {
            0
        } else {
            self.prng.random_range(0..count)
        }
    }
}

/// Drive the simulator until `tick_budget` elapses, `replies_target` replies
/// arrive or a transfer exceeds the disk budget. Returns the number of replies seen.
///
/// The invariants are asserted after every tick, so a consensus or workload
/// regression panics at the tick it occurs (the seed in the message replays it).
/// Crash and restart injection runs through [`FaultInjector`], idle unless one of
/// the two probabilities is set. Discards the injector; use [`run_with_faults`] to
/// read the crash and restart counts back.
pub fn run(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    tick_budget: u64,
    replies_target: u64,
    invariants: &mut Invariants,
) -> u64 {
    let mut injector = FaultInjector::new(workload.options.seed, sim.replica_count);
    run_with_faults(
        sim,
        workload,
        clients,
        tick_budget,
        replies_target,
        &mut injector,
        invariants,
    )
}

/// [`run`] against a caller-owned [`FaultInjector`], so a test can assert what
/// was actually injected instead of trusting the probabilities to have fired.
///
/// [`Invariants`] is caller-owned for a second reason: the drain that follows this
/// call carries on with the same checker, and its high-water marks and canonical
/// commit chain are what let a regression spanning the two phases be seen at all.
/// # Panics
/// If `injector` was built for a different replica count than `sim` has.
pub fn run_with_faults(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    tick_budget: u64,
    replies_target: u64,
    injector: &mut FaultInjector,
    invariants: &mut Invariants,
) -> u64 {
    // The injector is caller-owned, and it sized `last_transition` from a count
    // nobody has checked against this simulator. Left unchecked the mismatch
    // surfaces as a bare "index out of bounds" from inside `stable_for`, with no
    // seed, replica or injector named, in a harness whose every panic is triaged as
    // "real bug or artifact?".
    assert_eq!(
        injector.replica_count(),
        sim.replica_count,
        "fault injector was built for {} replicas but this simulator has {} \
         (seed={:#x})",
        injector.replica_count(),
        sim.replica_count,
        workload.options.seed,
    );
    let mut replies_seen = 0u64;
    for _ in 0..tick_budget {
        workload.tick();
        injector.step(sim, workload);
        replies_seen += drive_tick(sim, workload, clients, invariants);
        if replies_seen >= replies_target || sim.oversized_transfer().is_some() {
            break;
        }
    }
    replies_seen
}

/// Create the fixture group of every fixture topic through the log.
///
/// Only for a run that joins fixture groups, which leaves the trace of every
/// other run alone, and only on the shell path: the raw path does not attach the
/// member identity that a replicated join needs.
///
/// # Panics
/// If a create does not commit.
pub fn create_fixture_groups(sim: &mut Simulator, workload: &mut Workload, client: &SimClient) {
    if !sim.is_shell() || !workload.options.weights.draws_fixture_groups() {
        return;
    }
    for (stream, topic) in workload.shadow.enable_fixture_groups() {
        let request = client
            .create_consumer_group(&stream, &topic, shadow::FIXTURE_GROUP_NAME)
            .into_generic();
        let reply = sim.await_setup_reply(
            client,
            0,
            &request,
            Operation::CreateConsumerGroup,
            "create_fixture_groups",
        );
        assert_eq!(
            result_code(reply.body()),
            Some(0),
            "the fixture group of {stream}/{topic} did not commit"
        );
    }
}

/// Recreate every deleted fixture topic and its fixture group, and step until
/// every replacement settles. Returns `false` on timeout or an oversized transfer.
///
/// The usual traffic keeps running until a join also committed on every fixture
/// group since its topic was last replaced, so the owner oracle has assignments
/// to compare. Run before the drain, so the quiesce oracle finds every fixture
/// namespace hosted. Starts no fixture delete, and injects no faults, as the
/// drain does not.
#[must_use]
pub fn restore_fixture_topics(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    max_ticks: u64,
    invariants: &mut Invariants,
) -> bool {
    workload.shadow.close_fixture_deletes();
    for _ in 0..max_ticks {
        if workload.shadow.fixtures_restored() {
            return true;
        }
        if sim.oversized_transfer().is_some() {
            return false;
        }
        workload.tick();
        drive_tick(sim, workload, clients, invariants);
    }
    workload.shadow.fixtures_restored()
}

/// Name of the group that [`run_group_lifecycle`] creates, retires and
/// recreates. Outside the `wl-` prefix, so the entity oracle leaves it out.
const LIFECYCLE_GROUP_NAME: &str = "sim-lifecycle-group";

/// Creates and deletes of the lifecycle group per run. Each round waits for its
/// retirement, so the second create gives the name a new id and its retirement
/// supersedes one already committed.
const LIFECYCLE_GROUP_ROUNDS: usize = 2;

/// Ticks one wait of [`run_group_lifecycle`] may take.
const LIFECYCLE_GROUP_WAIT_TICKS: u64 = 20_000;

/// Sends of one store of [`run_group_lifecycle`] that may end in a transient
/// refusal.
const LIFECYCLE_GROUP_STORE_ATTEMPTS: usize = 8;

/// Ticks between two sends of one store, for a fault behind a transient
/// refusal to clear.
const LIFECYCLE_GROUP_RETRY_TICKS: u64 = 500;

/// Drive one consumer group through its whole life on the first fixture topic.
///
/// Runs after the drain and before the views settle. The first client creates
/// the group, joins it, stores an offset, leaves, joins again, replays the
/// owner token from before the leave, stores again and deletes the group. Then
/// it creates, joins and deletes the group again.
///
/// The partition must refuse the replayed token on its generation alone, since
/// the same client and session own the partition again. Each delete leaves an
/// owner, and the first one an offset, that only the reconciler removes, so the
/// owner retirement runs end to end. Random draws reach neither path in every
/// run: only a client that regains ownership passes the membership fence.
///
/// Returns `None` unless the run joins fixture groups on the shell path, and
/// otherwise whether every step completed. A step that does not stops the
/// schedule.
pub fn run_group_lifecycle(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    invariants: &mut Invariants,
) -> Option<bool> {
    if !sim.is_shell() || !workload.options.weights.draws_fixture_groups() {
        return None;
    }
    let (Some(client), Some(&namespace)) = (clients.first(), workload.options.namespaces.first())
    else {
        return Some(false);
    };
    // Fixture 0 is the topic of the first workload namespace.
    let (stream, topic) = workload.shadow.fixture_names(0);
    let mut lifecycle = GroupLifecycle {
        sim,
        workload,
        invariants,
        client,
        namespace,
        stream,
        topic,
    };
    let completed = (0..LIFECYCLE_GROUP_ROUNDS).all(|round| lifecycle.round(round == 0).is_some());
    // A round ends once the partition primary retired the group. The settle
    // window lets the backups apply the retirement before the quiesce oracle
    // compares them.
    step_until(
        lifecycle.sim,
        lifecycle.workload,
        lifecycle.invariants,
        oracle::QUIESCE_SETTLE_TICKS,
        |_| false,
    );
    Some(completed)
}

#[derive(Clone, Copy)]
enum GroupStep {
    Create,
    Join,
    Leave,
    Delete,
}

struct GroupLifecycle<'a> {
    sim: &'a mut Simulator,
    workload: &'a mut Workload,
    invariants: &'a mut Invariants,
    client: &'a SimClient,
    namespace: IggyNamespace,
    stream: String,
    topic: String,
}

impl GroupLifecycle<'_> {
    /// One life of the group, from its create to its delete. `None` when a step
    /// does not complete.
    fn round(&mut self, replay: bool) -> Option<()> {
        self.step(GroupStep::Create)?;
        let group_id = lifecycle_group_id(self.sim, self.namespace)?;
        self.step(GroupStep::Join)?;
        let first = self.await_owner(group_id, |owner| !owner.is_unassigned())?;
        if replay {
            self.ensure_messages()?;
            self.store(group_id, None)?;
            self.step(GroupStep::Leave)?;
            self.await_owner(group_id, |owner| {
                owner.is_unassigned() && owner.generation > first.owner.generation
            })?;
            self.step(GroupStep::Join)?;
            self.await_owner(group_id, |owner| {
                !owner.is_unassigned() && owner.generation > first.owner.generation
            })?;
            self.store(group_id, Some(first))?;
            self.store(group_id, None)?;
        }
        self.step(GroupStep::Delete)?;
        let namespace = self.namespace;
        step_until(
            self.sim,
            self.workload,
            self.invariants,
            LIFECYCLE_GROUP_WAIT_TICKS,
            |sim| {
                lifecycle_group_id(sim, namespace).is_none()
                    && group_retired(sim, namespace, group_id)
            },
        )
        .then_some(())
    }

    /// Send one metadata request and require it to commit successfully.
    fn step(&mut self, step: GroupStep) -> Option<()> {
        let (stream, topic) = (self.stream.as_str(), self.topic.as_str());
        let request = match step {
            GroupStep::Create => {
                self.client
                    .create_consumer_group(stream, topic, LIFECYCLE_GROUP_NAME)
            }
            GroupStep::Join => self
                .client
                .join_consumer_group(stream, topic, LIFECYCLE_GROUP_NAME),
            GroupStep::Leave => {
                self.client
                    .leave_consumer_group(stream, topic, LIFECYCLE_GROUP_NAME)
            }
            GroupStep::Delete => {
                self.client
                    .delete_consumer_group(stream, topic, LIFECYCLE_GROUP_NAME)
            }
        };
        let operation = request.header().operation;
        let target = self.sim.metadata_leader().unwrap_or_default();
        let reply = self.send(target, &request.into_generic(), operation)?;
        (result_code(reply.body()) == Some(0)).then_some(())
    }

    /// Await the reply to `request`. The await steps the cluster without the
    /// invariants, so they check what committed meanwhile.
    fn send(
        &mut self,
        target: u8,
        request: &Message<GenericHeader>,
        operation: Operation,
    ) -> Option<Message<ReplyHeader>> {
        let reply = self
            .sim
            .try_await_setup_reply(self.client, target, request, operation);
        self.invariants.check(self.sim, self.workload);
        reply
    }

    /// Wait until the partition installed an owner that `wanted` accepts, and
    /// every live replica committed it in metadata, so the membership fence of
    /// any replica the next request reaches agrees with the partition. A
    /// joined owner is this client's.
    fn await_owner(
        &mut self,
        group_id: u64,
        wanted: impl Fn(ConsumerGroupOwner) -> bool,
    ) -> Option<CapturedOwner> {
        let (namespace, client_id, session) = (
            self.namespace,
            self.client.client_id(),
            self.client.session_id(),
        );
        let mut settled = None;
        step_until(
            self.sim,
            self.workload,
            self.invariants,
            LIFECYCLE_GROUP_WAIT_TICKS,
            |sim| {
                settled = settled_owner(sim, namespace, group_id).filter(|captured| {
                    wanted(captured.owner)
                        && (captured.owner.is_unassigned()
                            || (captured.owner.client_id, captured.owner.session)
                                == (client_id, session))
                });
                settled.is_some()
            },
        );
        settled
    }

    /// A store refuses an empty partition with `InvalidOffset` before its owner
    /// check, so send until one message is acknowledged.
    fn ensure_messages(&mut self) -> Option<()> {
        if self.workload.shadow.sends_committed(self.namespace) > 0 {
            return Some(());
        }
        let weights = std::mem::replace(
            &mut self.workload.options.weights,
            ActionWeights::new(&[(Action::SendMessages, 100)]),
        );
        let clients = std::slice::from_ref(self.client);
        let mut sent = false;
        for _ in 0..LIFECYCLE_GROUP_WAIT_TICKS {
            sent = self.workload.shadow.sends_committed(self.namespace) > 0
                && self.workload.total_in_flight() == 0;
            if sent || self.sim.oversized_transfer().is_some() {
                break;
            }
            self.workload.tick();
            drive_tick(self.sim, self.workload, clients, self.invariants);
        }
        self.workload.options.weights = weights;
        sent.then_some(())
    }

    /// Store the newest acknowledged offset as the installed owner, or with the
    /// token of `stale`, which the partition must refuse. A transient refusal,
    /// such as a backup's `NotPrimary`, comes before any owner check, so the
    /// store is sent again after a pause.
    fn store(&mut self, group_id: u64, stale: Option<CapturedOwner>) -> Option<()> {
        let consumer_id = u32::try_from(group_id).ok()?;
        let offset = self
            .workload
            .shadow
            .sends_committed(self.namespace)
            .checked_sub(1)?;
        let mut status = self.send_store(consumer_id, offset, stale)?;
        for _ in 1..LIFECYCLE_GROUP_STORE_ATTEMPTS {
            if TransientRejection::from_code(status).is_none() {
                break;
            }
            step_until(
                self.sim,
                self.workload,
                self.invariants,
                LIFECYCLE_GROUP_RETRY_TICKS,
                |_| false,
            );
            status = self.send_store(consumer_id, offset, stale)?;
        }
        let Some(captured) = stale else {
            self.workload.valid_owner_stores += u64::from(status == 0);
            return (status == 0).then_some(());
        };
        assert_ne!(
            status, 0,
            "a replayed owner token committed an offset: captured={captured:?}, seed={:#x}",
            self.workload.options.seed,
        );
        self.workload.stale_owner_stores += 1;
        if status == IggyError::ConsumerGroupPartitionNotOwned(0, 0).as_code() {
            self.workload.owner_fence_refusals += 1;
        }
        Some(())
    }

    /// Send one store to the partition primary and return the reply status.
    fn send_store(
        &mut self,
        consumer_id: u32,
        offset: u64,
        stale: Option<CapturedOwner>,
    ) -> Option<u32> {
        let request = if let Some(captured) = stale {
            ops::store_stale_owner_offset::build_message(
                self.client,
                &ops::store_stale_owner_offset::Input {
                    captured,
                    group_id: consumer_id,
                    offset,
                },
            )
        } else {
            self.sim.discover_partition_contexts(self.client);
            self.client.store_consumer_offset(
                self.namespace,
                KIND_CONSUMER_GROUP,
                consumer_id,
                offset,
                AckLevel::Quorum,
            )
        };
        let target = self.sim.primary_index(self.namespace).unwrap_or_default();
        let reply = self.send(
            target,
            &request.into_generic(),
            Operation::StoreConsumerOffset,
        )?;
        Some(reply.header().status)
    }
}

/// Step until `done`, answering every other reply, for at most `max_ticks`.
fn step_until(
    sim: &mut Simulator,
    workload: &mut Workload,
    invariants: &mut Invariants,
    max_ticks: u64,
    mut done: impl FnMut(&Simulator) -> bool,
) -> bool {
    for _ in 0..max_ticks {
        if done(sim) {
            return true;
        }
        if sim.oversized_transfer().is_some() {
            return false;
        }
        workload.tick();
        for reply in sim.step() {
            workload.on_reply(&reply);
        }
        invariants.check(sim, workload);
    }
    done(sim)
}

/// The id of [`LIFECYCLE_GROUP_NAME`] in the metadata of the leader.
fn lifecycle_group_id(sim: &Simulator, namespace: IggyNamespace) -> Option<u64> {
    let leader = sim.metadata_leader()?;
    sim.replicas[usize::from(leader)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?
                .consumer_groups
                .iter()
                .find(|(_, group)| group.name.as_ref() == LIFECYCLE_GROUP_NAME)
                .map(|(&group_id, _)| group_id)
        })
}

/// Whether the partition primary of `namespace` retired `group_id`.
fn group_retired(sim: &Simulator, namespace: IggyNamespace, group_id: u64) -> bool {
    sim.primary_index(namespace).is_some_and(|primary| {
        sim.replicas[usize::from(primary)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .is_some_and(|partition| partition.consumer_group_retired(group_id))
    })
}

/// The owner the partition primary installed for `group_id`, once every live
/// replica committed it in metadata with no successor pending.
fn settled_owner(
    sim: &Simulator,
    namespace: IggyNamespace,
    group_id: u64,
) -> Option<CapturedOwner> {
    let captured = primary_owner(sim, namespace, group_id)?;
    let owner = captured.owner;
    (0..sim.replica_count)
        .filter(|&replica| !sim.is_crashed(replica))
        .all(|replica| {
            sim.replicas[usize::from(replica)].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|inner| {
                    inner
                        .items
                        .get(namespace.stream_id())
                        .and_then(|stream| stream.topics.get(namespace.topic_id()))
                        .and_then(|topic| topic.consumer_groups.get(&group_id))
                        .and_then(|group| group.assignments.get(&namespace.partition_id()))
                        .is_some_and(|assignment| {
                            assignment.pending.is_none()
                                && assignment.owner.map_or_else(
                                    || owner.is_unassigned(),
                                    |committed| committed == owner,
                                )
                        })
                })
        })
        .then_some(captured)
}

/// The owner the partition primary of `namespace` installed for `group_id`, or
/// the default owner when it installed none, with the context that a store by
/// that owner carries.
fn primary_owner(
    sim: &Simulator,
    namespace: IggyNamespace,
    group_id: u64,
) -> Option<CapturedOwner> {
    let primary = usize::from(sim.primary_index(namespace)?);
    let incarnation = sim.partition_incarnation(primary, namespace)?;
    let owner = sim
        .installed_group_owner(primary, namespace, group_id)
        .unwrap_or_default();
    Some(CapturedOwner {
        namespace,
        owner,
        context: PartitionContext {
            incarnation,
            owner_generation: owner.generation,
            metadata_op: sim.replicas[primary].shards[0]
                .plane
                .metadata()
                .applied_frontier()
                .get(),
        },
    })
}

/// One driver tick after the clock and the fault injector moved: resends, a new
/// request from each idle client, the replies, the logs of deleted fixtures,
/// evicted clients, settled fixture replacements and the invariants. Returns the
/// replies the workload saw.
fn drive_tick(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    invariants: &mut Invariants,
) -> u64 {
    // Resend before sampling: a timed-out request still holds the client's
    // slot, so `build_request` would decline it anyway.
    resubmit_due(sim, workload);
    resubmit_due_handshakes(sim, workload, clients);
    workload.observe_fixture_owners(sim);
    workload.readback.observe_liveness(sim);
    for client in clients {
        // A client whose session is gone submits nothing: the request would be
        // refused and evict it again, and the eviction would look like a fresh
        // failure rather than the one already being recovered.
        if workload.is_recovering(client.client_id()) {
            continue;
        }
        sim.discover_partition_contexts(client);
        if let Some((target, msg)) = workload.build_request_on(client, sim) {
            sim.submit_request(client.client_id(), target, msg.into_generic());
        }
    }
    let mut replies_seen = 0;
    for (from, reply) in sim.step_with_senders() {
        if bind_recovered_client(sim, workload, clients, from, &reply) {
            continue;
        }
        replies_seen += 1;
        if workload.is_stale(from, &reply) || follow_leader_redirect(sim, workload, clients, &reply)
        {
            continue;
        }
        workload.on_reply(&reply);
    }
    workload.readback.check_served(sim, workload.options.seed);
    workload.compare_deleted_fixture_logs(sim);
    recover_evicted_clients(sim, workload, clients);
    workload.settle_fixture_replacements(sim);
    invariants.check(sim, workload);
    replies_seen
}

/// Crash and restart injection with stability windows: a crash must last a while
/// before it may be repaired, and a repaired replica must run a while before it may
/// fail again.
///
/// Owns the fault PRNG so crash scheduling stays reproducible from the seed yet
/// independent of the traffic draw order. Draws nothing while both probabilities
/// are zero, so a fault-free run replays bit-identically.
pub struct FaultInjector {
    prng: Xoshiro256PlusPlus,
    storage_faults: Xoshiro256PlusPlus,
    /// Tick of each replica's last crash or restart, indexed by replica id.
    /// Compared against the stability windows to decide eligibility.
    last_transition: Vec<u64>,
    now: u64,
    crashes: u64,
    restarts: u64,
    lossy_restarts: u64,
}

impl FaultInjector {
    /// An injector for `replica_count` replicas, with its fault PRNG derived
    /// from `seed`. No replica has crashed yet.
    #[must_use]
    pub fn new(seed: u64, replica_count: u8) -> Self {
        let seeds = SimSeeds::derive(seed);
        Self {
            prng: Xoshiro256PlusPlus::seed_from_u64(seeds.faults),
            storage_faults: Xoshiro256PlusPlus::seed_from_u64(seeds.storage_faults),
            last_transition: vec![0; usize::from(replica_count)],
            now: 0,
            crashes: 0,
            restarts: 0,
            lossy_restarts: 0,
        }
    }

    /// Replicas this injector was built for. A driver checks it against the
    /// simulator it is about to drive; see the assert in [`run_with_faults`].
    #[must_use]
    pub fn replica_count(&self) -> u8 {
        u8::try_from(self.last_transition.len()).unwrap_or(u8::MAX)
    }

    /// Crashes this injector injected so far.
    #[must_use]
    pub const fn crashes(&self) -> u64 {
        self.crashes
    }

    /// Restarts this injector performed so far.
    #[must_use]
    pub const fn restarts(&self) -> u64 {
        self.restarts
    }

    /// Restarts that discarded storage on the selected plane.
    #[must_use]
    pub const fn lossy_restarts(&self) -> u64 {
        self.lossy_restarts
    }

    /// Advance one tick and maybe crash or restart one replica.
    ///
    /// Restart is considered before crash so a single tick never both revives
    /// and kills, which would make the stability windows meaningless.
    pub fn step(&mut self, sim: &mut Simulator, workload: &Workload) {
        self.now += 1;
        self.maybe_restart(sim, workload);
        self.maybe_crash(sim, workload);
    }

    /// With probability `restart_per_tick_ratio`, restart one replica that has
    /// been down at least `crash_stability_ticks`.
    ///
    /// What exercises rejoin: the replica comes back with its durable superblock and
    /// metadata WAL but no volatile consensus state, asks the current view's primary
    /// for a `StartView`, and repairs the log it missed.
    fn maybe_restart(&mut self, sim: &mut Simulator, workload: &Workload) {
        if workload.options.restart_per_tick_ratio <= 0.0 {
            return;
        }
        let eligible: Vec<u8> = (0..sim.replica_count)
            .filter(|replica_idx| sim.is_crashed(*replica_idx))
            .filter(|replica_idx| {
                self.stable_for(*replica_idx) >= workload.options.crash_stability_ticks
            })
            .collect();
        if eligible.is_empty() {
            return;
        }
        let roll: f32 = self.prng.random();
        if roll >= workload.options.restart_per_tick_ratio {
            return;
        }
        let revived = eligible[self.prng.random_range(0..eligible.len())];
        match workload.options.restart_loss {
            RestartLoss::Partitions(chance) if self.storage_faults.random::<f32>() < chance => {
                sim.replica_restart_losing_partitions(revived, &workload.options.namespaces);
                self.lossy_restarts += 1;
            }
            RestartLoss::Metadata(chance) if self.storage_faults.random::<f32>() < chance => {
                sim.replica_restart_losing_metadata(revived);
                self.lossy_restarts += 1;
            }
            RestartLoss::None | RestartLoss::Partitions(_) | RestartLoss::Metadata(_) => {
                sim.replica_restart(revived);
            }
        }
        self.last_transition[usize::from(revived)] = self.now;
        self.restarts += 1;
    }

    /// With probability `crash_per_tick_ratio`, crash one live replica that has
    /// been up at least `restart_stability_ticks`, provided doing so leaves at
    /// least `min_survivors` live.
    ///
    /// Primaries are excluded unless `spare_primary` is off. The exclusion set comes
    /// from the partition plane. A metadata loss run also spares the metadata
    /// primary, since the two planes can be in different views.
    fn maybe_crash(&mut self, sim: &mut Simulator, workload: &Workload) {
        if workload.options.crash_per_tick_ratio <= 0.0 {
            return;
        }
        let live: Vec<u8> = (0..sim.replica_count)
            .filter(|replica_idx| !sim.is_crashed(*replica_idx))
            .collect();
        if live.len() <= usize::from(workload.options.min_survivors) {
            return;
        }
        let roll: f32 = self.prng.random();
        if roll >= workload.options.crash_per_tick_ratio {
            return;
        }
        let mut primaries = HashSet::new();
        if workload.options.spare_primary {
            primaries.extend(
                workload
                    .options
                    .namespaces
                    .iter()
                    .filter_map(|ns| sim.primary_index(*ns)),
            );
            if matches!(workload.options.restart_loss, RestartLoss::Metadata(_)) {
                primaries.extend(sim.metadata_leader());
            }
        }
        let eligible: Vec<u8> = live
            .iter()
            .copied()
            .filter(|replica_idx| !primaries.contains(replica_idx))
            .filter(|replica_idx| {
                self.stable_for(*replica_idx) >= workload.options.restart_stability_ticks
            })
            .filter(|&replica| Self::preserves_history(sim, &workload.options, &live, replica))
            .collect();
        if eligible.is_empty() {
            return;
        }
        let victim = eligible[self.prng.random_range(0..eligible.len())];
        sim.replica_crash(victim);
        self.last_transition[usize::from(victim)] = self.now;
        self.crashes += 1;
    }

    // A restarted process may still be awaiting its first transfer. Counting
    // it toward the survivor floor can erase the last quorum of intact copies.
    fn preserves_history(
        sim: &Simulator,
        options: &WorkloadOptions,
        live: &[u8],
        victim: u8,
    ) -> bool {
        let survivors = || live.iter().copied().filter(|&node| node != victim);
        let minimum = usize::from(options.min_survivors);
        match options.restart_loss {
            RestartLoss::None => true,
            RestartLoss::Partitions(_) => {
                let Some(metadata) = sim.latest_metadata() else {
                    return false;
                };
                metadata.mux_stm.streams().read(|state| {
                    options.namespaces.iter().all(|&namespace| {
                        let Some(assignment) = state.committed_partition(namespace) else {
                            // A deleted fixture has no group to protect until it is recreated.
                            return true;
                        };
                        let voters = assignment.replica_set(sim.initial_voters);
                        survivors()
                            .filter(|&node| voters.member(node).is_some())
                            .filter_map(|node| {
                                sim.partition_consensus_state(usize::from(node), namespace)
                            })
                            .filter(|copy| {
                                copy.ready_voter
                                    && copy.created_revision == assignment.created_revision
                                    && copy.epoch == assignment.configuration_epoch
                            })
                            .count()
                            >= minimum
                    })
                })
            }
            RestartLoss::Metadata(_) => {
                survivors()
                    .filter(|&node| {
                        sim.metadata_consensus(usize::from(node))
                            .is_some_and(oracle::metadata_ready)
                    })
                    .count()
                    >= minimum
            }
        }
    }

    /// Ticks since this replica last changed state. A replica that never
    /// transitioned counts from tick 0, so the first crash still has to wait out
    /// `restart_stability_ticks`.
    fn stable_for(&self, replica_idx: u8) -> u64 {
        self.now
            .saturating_sub(self.last_transition[usize::from(replica_idx)])
    }
}

/// Log any evicted client back in, which is what a real client does.
///
/// A replica restart drops its `SessionManager`, bindings being per-connection and
/// volatile, so a client that had a session there is unbound and its next
/// replicated request is refused with `Eviction(NoSession)`. The client table is
/// replicated metadata and survives. Rebinding the same identity and secret keeps
/// its epoch, so requests remain outstanding until the handshake proves whether
/// their retry session survived.
///
/// # Panics
/// If an evicted client id is not one the driver knows about, which would mean the
/// simulator and the driver disagree about who is connected.
fn recover_evicted_clients(sim: &mut Simulator, workload: &mut Workload, clients: &[SimClient]) {
    for (client_id, target) in sim.take_evictions() {
        let client = clients
            .iter()
            .find(|client| client.client_id() == client_id)
            .unwrap_or_else(|| {
                panic!("cluster evicted unknown client {client_id}: not one the driver drives")
            });
        workload.evictions += 1;
        if workload.is_recovering(client_id) {
            continue;
        }
        // Submitted, not awaited. The blocking helpers step the simulator up to
        // `SETUP_TOTAL_STEPS` times inside this tick, with no `Workload::tick`, no
        // fault injection and no invariant check, which is the per-tick checking
        // `run_with_faults` exists for. The reply is picked up by the driver's loop.
        //
        // `submit_handshake` also picks the frame this simulator's mode can answer.
        // Evictions are not shell-only: `Simulator::step` records them without
        // consulting the mode, and the raw wire ingress sends them for `NoSession`
        // and `SessionTooLow`. A login on the raw path then fails quietly rather
        // than loudly, `SimClient::login` being an `Operation::Register` frame that
        // the raw ingress answers by registering, so the client walks away with a
        // session minted by a path that never read the credentials while
        // `set_shell_wire` ends its coverage of the replicated PAT path.
        sim.submit_handshake(client, target);
        workload.note_handshake_submitted(client_id, target);
    }
}

/// Re-submit any recovery handshake whose reply is overdue.
fn resubmit_due_handshakes(sim: &mut Simulator, workload: &mut Workload, clients: &[SimClient]) {
    for (client_id, target) in workload.due_handshake_resends(sim.replica_count) {
        if let Some(client) = clients
            .iter()
            .find(|client| client.client_id() == client_id)
        {
            sim.submit_handshake(client, target);
        }
    }
}

/// Bind the session a recovery handshake reply carries, returning whether the reply
/// was one. A transient rejection is not an answer, so the handshake stays pending
/// and [`Workload::due_handshake_resends`] retries it.
///
/// On the shell the client then sends to the replica it logged in to, and a
/// request held by [`follow_leader_redirect`] goes out there.
fn bind_recovered_client(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    from: u8,
    reply: &Message<ReplyHeader>,
) -> bool {
    let Some(session) = sim.handshake_session(reply) else {
        // Still a handshake reply if it correlates, just not a usable one: leave the
        // entry pending so the retry fires, and swallow it either way, the auditor
        // having no expectation for a handshake.
        return reply.header().operation == Operation::Register
            && workload.is_recovering(reply.header().client);
    };
    let Some((client_id, home)) = workload.take_pending_handshake(from, reply) else {
        return false;
    };
    if let Some(client) = clients
        .iter()
        .find(|client| client.client_id() == client_id)
    {
        if client.session_id() != session {
            workload.forget_evicted_client(client_id);
        }
        client.bind_session(session);
    }
    if sim.is_shell() {
        for message in workload.rehome(client_id, home) {
            sim.submit_request(client_id, home, message.into_generic());
        }
    }
    true
}

/// Answer a `NotPrimary` from a backup the way the SDK does: log in to the
/// metadata leader and resend the request there once the login lands. Returns
/// whether the reply was consumed.
///
/// Shell metadata requests only. A partition's primary is independent, so its
/// retries keep rotating instead of returning to the metadata primary. The raw
/// path retains its existing retry rotation and replay trace.
fn follow_leader_redirect(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    reply: &Message<ReplyHeader>,
) -> bool {
    if !sim.is_shell() || !reply.header().operation.is_metadata() {
        return false;
    }
    let Some(leader) = sim.metadata_leader() else {
        return false;
    };
    let client_id = reply.header().client;
    let Some(client) = clients
        .iter()
        .find(|client| client.client_id() == client_id)
    else {
        return false;
    };
    if !workload.redirect(reply, leader) {
        return false;
    }
    sim.submit_handshake(client, leader);
    workload.note_handshake_submitted(client_id, leader);
    true
}

/// Submit every request whose reply is overdue (see [`Workload::due_resends`]).
///
/// The client id rides the retained message's header, so a resend re-enters the
/// network exactly as the original did, only aimed at the next replica.
pub fn resubmit_due(sim: &mut Simulator, workload: &mut Workload) {
    for (target, message) in workload.due_resends() {
        let client_id = message.header().client;
        sim.submit_request(client_id, target, message.into_generic());
    }
}

#[cfg(test)]
mod tests;
