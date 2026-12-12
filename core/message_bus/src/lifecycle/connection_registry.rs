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

//! Keyed connection registry shared by the client and replica TCP paths.
//!
//! Each entry owns:
//! - the `BusSender` used by `MessageBus::send_to_*` (a `try_send` into the
//!   per-peer bounded mpsc),
//! - the `JoinHandle` of the writer task (drains the mpsc and pushes batched
//!   `writev` to the wire),
//! - the `JoinHandle` of the reader task (read loop that hands inbound
//!   messages to the consumer's sync callback).
//!
//! Coordination is via the bus-wide [`ShutdownToken`]: triggering it makes
//! reader/writer tasks observe cancellation and exit. `drain` additionally
//! closes each `Sender` so writer tasks see the channel close and finish
//! any in-flight batch before exiting.
//!
//! [`ShutdownToken`]: crate::lifecycle::ShutdownToken

use compio::runtime::JoinHandle;
use futures::channel::oneshot;
use server_common::ResponseBacking;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::collections::hash_map::Entry as HmEntry;
use std::fmt::Debug;
use std::hash::Hash;
use std::time::{Duration, Instant};
use thiserror::Error;
use tracing::{debug, warn};

/// Opaque per-insert generation token.
///
/// Each successful [`ConnectionRegistry::insert`] / [`ReplicaRegistry::insert`]
/// mints a fresh monotonically increasing token and stores it alongside the
/// entry. Callers that want to release the slot from the post-loop of the
/// very install they spawned must use the `*_if_token_matches` variants so
/// a late-exiting predecessor cannot evict a later reinstall's slot.
///
/// Minted by a single-threaded `Cell<u64>` counter; single runtime = no
/// atomic needed. u64 means ~585 years of single-ns-per-install wraparound
/// headroom — treat as effectively unique within a process lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstanceToken(u64);

/// Minimum deadline reserved for reader-handle drain, in addition to the
/// writer drain's remaining budget.
///
/// A slow writer that consumes the shared deadline used to leave zero
/// runway for the reader handle, force-cancelling it even though reader
/// exit is usually immediate once the socket half-closes. Reserving a
/// small floor keeps the reader drain observable (`Clean` vs `Force`)
/// without meaningfully extending total shutdown time.
pub const READER_DRAIN_FLOOR: Duration = Duration::from_millis(250);

/// Payload type carried over every per-peer queue.
///
/// One frame as a list of `Frozen<MESSAGE_ALIGN>` fragments written back
/// to back. Consensus messages and most replies are a single fragment: the
/// dispatch layer freezes once and fan-out becomes a refcount bump per
/// target. A poll reply is a header fragment followed by the stored batch
/// buffers as they are, so record bytes are never copied. The writer task
/// hands the fragments straight to the socket write, so no conversion
/// happens on the hot path.
pub type BusMessage = ResponseBacking;

/// Producer side of a per-peer queue. Cloned out of the registry by
/// `send_to_*` and used with `try_send`.
pub type BusSender = async_channel::Sender<BusMessage>;

/// Consumer side of a per-peer queue. Owned by the writer task.
pub type BusReceiver = async_channel::Receiver<BusMessage>;

/// Rejected payload handed back to the caller when `insert` loses.
///
/// Exposes the writer and reader [`JoinHandle`]s plus the per-connection
/// [`Shutdown`] so the loser can explicitly drain (or force-cancel on
/// deadline) the orphan tasks. `install_aborted` prevents them from
/// dispatching frames or cleaning up the winning entry. Dropping a
/// [`JoinHandle`] cancels its task; explicitly draining allows cooperative
/// shutdown before the deadline. Triggering [`Shutdown`] wakes the reader
/// without waiting for peer EOF.
///
/// [`Shutdown`]: crate::lifecycle::Shutdown
#[derive(Debug)]
pub struct RejectedRegistration {
    /// Producer side of the losing queue. Drop or `close()` to wake the
    /// writer task with `Closed`.
    pub sender: BusSender,
    /// Writer task spawned before `insert` was attempted.
    pub writer_handle: JoinHandle<()>,
    /// Reader task spawned before `insert` was attempted.
    pub reader_handle: JoinHandle<()>,
    /// Per-connection shutdown the caller passed into the failed insert.
    /// Trigger to wake the reader without waiting for peer EOF.
    pub conn_shutdown: super::Shutdown,
}

/// Result of [`ConnectionRegistry::drain`] or [`crate::IggyMessageBus::shutdown`].
///
/// Counts are aggregate across all drained entries. `background_*` apply
/// only to bus-level background tasks (accept loops, reconnect periodic)
/// and stay zero when returned from [`ConnectionRegistry::drain`] directly.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DrainOutcome {
    /// Writer / reader tasks that exited within the deadline.
    pub clean: usize,
    /// Writer / reader tasks that had to be cancelled when the deadline
    /// elapsed.
    pub force: usize,
    /// Background tasks (accept loops, reconnect periodic) that exited
    /// within the deadline.
    pub background_clean: usize,
    /// Background tasks that had to be cancelled when the deadline
    /// elapsed.
    pub background_force: usize,
}

/// Where a client reply is delivered.
///
/// `Socket` is the wire path taken by every TCP / WS / QUIC client: the
/// reply is pushed into the per-peer queue exactly as before. `InProcess`
/// reifies an in-process reply target keyed by request id so a caller
/// holding the matching [`oneshot::Receiver`] can await its reply without a
/// socket. Both ends are shard-0-local, hence a single-threaded oneshot.
#[derive(Debug)]
enum ReplyTarget {
    Socket(BusSender),
    InProcess {
        by_request: HashMap<u64, oneshot::Sender<BusMessage>>,
    },
}

impl ReplyTarget {
    /// Wire sender for socket targets; `None` for in-process targets.
    const fn as_socket(&self) -> Option<&BusSender> {
        match self {
            Self::Socket(sender) => Some(sender),
            Self::InProcess { .. } => None,
        }
    }
}

/// Outcome of routing a client reply through an `Entry`'s reply target.
///
/// `Delivered` is the socket fast path: `try_send` was attempted and its
/// result is carried through unchanged. `InProcess` hands the message back
/// so the caller can decode the request id and fire the matching oneshot
/// via [`ConnectionRegistry::fire_in_process`], keeping that decode off the
/// socket path. `NoSlot` means no entry matches the captured installation.
/// `Stalled` means a waiting send found no room within its stall timeout: the
/// reply is dropped and its connection closed.
#[derive(Debug)]
#[must_use]
pub enum ReplyRoute {
    /// The socket path tried the send; the result of `try_send`.
    Delivered(Result<(), async_channel::TrySendError<BusMessage>>),
    /// The entry is in-process; the message comes back for
    /// [`ConnectionRegistry::fire_in_process`].
    InProcess(BusMessage),
    /// No entry matches the captured installation; the message comes back.
    NoSlot(BusMessage),
    /// The send found no room within its stall timeout, so the reply was
    /// dropped and its connection closed.
    Stalled,
}

/// Rejection reasons for [`ConnectionRegistry::install_reply_slot`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplySlotError {
    /// No registry entry exists for the key: the in-process entry was
    /// never installed or has already been torn down.
    #[error("no registry entry for this key")]
    EntryNotFound,
    /// The entry is a socket target. Socket replies go through the
    /// per-peer queue; a reply slot on such an entry could never fire.
    #[error("registry entry is a socket target")]
    NotInProcess,
    /// A waiter is already registered under this request id. Replacing it
    /// would drop the first waiter's sender and could deliver its reply
    /// to the wrong caller, so the second install is rejected instead.
    #[error("a reply slot for this request id is already installed")]
    DuplicateRequest,
}

/// Cancel-safety handle for an installed in-process reply slot.
///
/// Dropping the guard removes the slot unless the reply already fired
/// ([`ConnectionRegistry::fire_in_process`] consumes the slot on delivery,
/// making the drop a no-op) or the whole entry was replaced (fenced by the
/// entry's [`InstanceToken`], mirroring `remove_if_token_matches`). A
/// caller that times out or is cancelled therefore never leaks its oneshot
/// sender.
///
/// Contract: a request id must not be reused under the same key while a
/// previous guard for that id is still live; the stale guard's drop would
/// remove the new slot. Callers mint monotonically increasing request ids,
/// which rules this out.
#[must_use = "dropping the guard removes the reply slot"]
#[derive(Debug)]
pub struct ReplySlotGuard<'a, K>
where
    K: Eq + Hash + Copy + Debug + 'static,
{
    registry: &'a ConnectionRegistry<K>,
    key: K,
    request: u64,
    token: InstanceToken,
}

impl<K> Drop for ReplySlotGuard<'_, K>
where
    K: Eq + Hash + Copy + Debug + 'static,
{
    fn drop(&mut self) {
        let mut entries = self.registry.entries.borrow_mut();
        let Some(entry) = entries.get_mut(&self.key) else {
            return;
        };
        if entry.token != self.token {
            return;
        }
        let ReplyTarget::InProcess { by_request } = &mut entry.reply else {
            return;
        };
        let _: Option<_> = by_request.remove(&self.request);
    }
}

#[derive(Debug)]
struct Entry {
    reply: ReplyTarget,
    writer_handle: Option<JoinHandle<()>>,
    reader_handle: Option<JoinHandle<()>>,
    /// Generation token minted by the registry on insert. Entries that
    /// must be released only by their originating install compare against
    /// this value; a stale-install cleanup presenting a different token is
    /// a no-op.
    token: InstanceToken,
    /// Per-connection shutdown captured at install time. Kept here so its
    /// `Sender` survives until the entry is removed; dropping it earlier
    /// would close the broadcast channel and falsely wake readers waiting
    /// on `conn_token.wait()`. Triggered by
    /// [`ConnectionRegistry::try_send_to_instance`] when a client connection's
    /// queue refuses a reply, and by [`ConnectionRegistry::send_to_instance`]
    /// when it stalls. Dropped with the entry.
    conn_shutdown: super::Shutdown,
}

/// Map of live connections keyed by some transport-specific id.
///
/// For clients `K = u128` (the minted client id); for replicas `K = u8`
/// (the replica id carried in the replica handshake).
#[derive(Debug)]
pub struct ConnectionRegistry<K>
where
    K: Eq + Hash + Copy + Debug + 'static,
{
    entries: RefCell<HashMap<K, Entry>>,
    next_token: Cell<u64>,
}

impl<K> Default for ConnectionRegistry<K>
where
    K: Eq + Hash + Copy + Debug + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K> ConnectionRegistry<K>
where
    K: Eq + Hash + Copy + Debug + 'static,
{
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: RefCell::new(HashMap::new()),
            next_token: Cell::new(1),
        }
    }

    fn mint_token(&self) -> InstanceToken {
        let current = self.next_token.get();
        self.next_token.set(current.wrapping_add(1));
        InstanceToken(current)
    }

    /// Whether an entry, of any installation, is registered for `key`.
    #[must_use]
    pub fn contains(&self, key: K) -> bool {
        self.entries.borrow().contains_key(&key)
    }

    /// Number of registered entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.borrow().len()
    }

    /// Whether no entry is registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.borrow().is_empty()
    }

    /// Run `f` with the per-peer queue producer without cloning the `Sender`.
    ///
    /// `async_channel::Sender::try_send` takes `&self` so a borrow is
    /// sufficient; cloning would trigger an atomic RMW on the inner
    /// `Arc<State>` on every send.
    ///
    /// Scoping the borrow to `f` keeps the read guard on the stack for
    /// exactly the closure body. Any future edit that sneaks an `.await`
    /// between borrow and send becomes a compile error instead of a
    /// runtime `RefCell` panic on a concurrent `insert` / `remove` /
    /// `close_peer`.
    pub fn with_sender<R>(&self, key: K, f: impl FnOnce(&BusSender) -> R) -> Option<R> {
        let entries = self.entries.borrow();
        entries
            .get(&key)
            .and_then(|entry| entry.reply.as_socket())
            .map(f)
    }

    /// Route `msg` to the installation `instance` names, handing it back when
    /// no live target accepts it.
    ///
    /// Socket targets move `msg` straight into `try_send`; in-process targets
    /// hand it back via [`ReplyRoute::InProcess`] so the caller can resolve
    /// the request id and fire the oneshot without decoding on the socket
    /// path.
    ///
    /// Returns:
    /// - [`ReplyRoute::Delivered`]: socket target; carries the `try_send`
    ///   result (`Full` / `Closed` errors carry `msg` back per
    ///   `async_channel`'s contract).
    /// - [`ReplyRoute::InProcess`]: in-process target; `msg` handed back.
    /// - [`ReplyRoute::NoSlot`]: no entry for `key`, or a reinstall holds it;
    ///   `msg` handed back. A reply for a replaced installation answers a
    ///   request the newer connection never sent, so it must neither reach
    ///   that connection's queue nor close it on refusal.
    ///
    /// A `Full` refusal also closes the queue and triggers the per-connection
    /// shutdown of this exact installation, so later sends report `Closed`
    /// and the installer tears the socket down within `close_peer_timeout`.
    /// The dropped reply leaves its request unanswered, and a closed
    /// connection is what tells the client to fail it instead of waiting
    /// out its deadline. A reinstall under the same key owns another
    /// shutdown, so it is never closed by this refusal.
    pub fn try_send_to_instance(
        &self,
        key: K,
        instance: InstanceToken,
        msg: BusMessage,
    ) -> ReplyRoute {
        let entries = self.entries.borrow();
        let Some(entry) = entries.get(&key).filter(|entry| entry.token == instance) else {
            return ReplyRoute::NoSlot(msg);
        };
        match &entry.reply {
            ReplyTarget::Socket(sender) => {
                let sent = sender.try_send(msg);
                if matches!(sent, Err(async_channel::TrySendError::Full(_))) {
                    let _: bool = sender.close();
                    entry.conn_shutdown.trigger();
                }
                ReplyRoute::Delivered(sent)
            }
            ReplyTarget::InProcess { .. } => ReplyRoute::InProcess(msg),
        }
    }

    /// [`Self::try_send_to_instance`] that waits up to `stall_timeout` for room
    /// in a full socket queue before it closes the connection.
    ///
    /// The wait ends when the writer takes a frame off the queue, or with
    /// `Closed` when the connection goes away, a reinstall under `key`
    /// included, because only this installation's queue is waited on. A queue
    /// that stays full for `stall_timeout` belongs to a client that stopped
    /// reading. The reply is then dropped with [`ReplyRoute::Stalled`] and
    /// this installation is shut down as a refused reply shuts it down.
    pub async fn send_to_instance(
        &self,
        key: K,
        instance: InstanceToken,
        msg: BusMessage,
        stall_timeout: Duration,
    ) -> ReplyRoute {
        // Only a full queue clones the `Sender` to wait on it, so a reply that
        // finds room costs no atomic RMW on the channel state.
        let (sender, msg) = {
            let entries = self.entries.borrow();
            let Some(entry) = entries.get(&key).filter(|entry| entry.token == instance) else {
                return ReplyRoute::NoSlot(msg);
            };
            match &entry.reply {
                ReplyTarget::Socket(sender) => match sender.try_send(msg) {
                    Err(async_channel::TrySendError::Full(msg)) => (sender.clone(), msg),
                    sent => return ReplyRoute::Delivered(sent),
                },
                ReplyTarget::InProcess { .. } => return ReplyRoute::InProcess(msg),
            }
        };
        let Ok(sent) = compio::time::timeout(stall_timeout, sender.send(msg)).await else {
            let _: bool = sender.close();
            if let Some(entry) = self
                .entries
                .borrow()
                .get(&key)
                .filter(|entry| entry.token == instance)
            {
                entry.conn_shutdown.trigger();
            }
            return ReplyRoute::Stalled;
        };
        ReplyRoute::Delivered(sent.map_err(|async_channel::SendError(unsent)| {
            async_channel::TrySendError::Closed(unsent)
        }))
    }

    /// Token of the installation currently registered under `key`, for a
    /// later [`Self::try_send_to_instance`].
    #[must_use]
    pub fn instance(&self, key: K) -> Option<InstanceToken> {
        self.entries.borrow().get(&key).map(|entry| entry.token)
    }

    /// Fire the in-process reply registered under `request` for `key`.
    ///
    /// Companion to [`ReplyRoute::InProcess`]; the socket path never reaches
    /// here. Removes the matching oneshot and delivers `msg` on it.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when `key` has no in-process target or no waiter is
    /// registered for `request`, so the caller surfaces the same not-found
    /// outcome as a missing socket.
    pub fn fire_in_process(&self, key: K, request: u64, msg: BusMessage) -> Result<(), BusMessage> {
        let mut entries = self.entries.borrow_mut();
        let Some(entry) = entries.get_mut(&key) else {
            return Err(msg);
        };
        let ReplyTarget::InProcess { by_request } = &mut entry.reply else {
            return Err(msg);
        };
        match by_request.remove(&request) {
            Some(reply_tx) => reply_tx.send(msg),
            None => Err(msg),
        }
    }

    /// Register a oneshot waiter for the reply to `request` on `key`'s
    /// in-process entry.
    ///
    /// The returned receiver resolves when `send_to_client` routes a reply
    /// carrying this request id (via [`Self::fire_in_process`]), or with
    /// `Canceled` when the entry is torn down first. The guard removes the
    /// slot on drop; see [`ReplySlotGuard`] for the exact semantics.
    ///
    /// # Errors
    ///
    /// [`ReplySlotError::EntryNotFound`] when `key` has no entry,
    /// [`ReplySlotError::NotInProcess`] when the entry is a socket target,
    /// [`ReplySlotError::DuplicateRequest`] when a waiter is already
    /// registered under `request`.
    pub fn install_reply_slot(
        &self,
        key: K,
        request: u64,
    ) -> Result<(ReplySlotGuard<'_, K>, oneshot::Receiver<BusMessage>), ReplySlotError> {
        let mut entries = self.entries.borrow_mut();
        let Some(entry) = entries.get_mut(&key) else {
            return Err(ReplySlotError::EntryNotFound);
        };
        let token = entry.token;
        let ReplyTarget::InProcess { by_request } = &mut entry.reply else {
            return Err(ReplySlotError::NotInProcess);
        };
        let HmEntry::Vacant(slot) = by_request.entry(request) else {
            return Err(ReplySlotError::DuplicateRequest);
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        let _: &mut _ = slot.insert(reply_tx);
        Ok((
            ReplySlotGuard {
                registry: self,
                key,
                request,
                token,
            },
            reply_rx,
        ))
    }

    /// Register a new connection. Stores the producer side of the per-peer
    /// queue alongside the writer + reader task handles so graceful shutdown
    /// can drain everything.
    ///
    /// On success returns an [`InstanceToken`] the caller can later feed
    /// into [`remove_if_token_matches`](Self::remove_if_token_matches) /
    /// [`close_peer_if_token_matches`](Self::close_peer_if_token_matches)
    /// to fence stale-install cleanup from evicting a later reinstall.
    ///
    /// `conn_shutdown` is moved into the entry so its `Sender` outlives
    /// the connection: dropping it earlier would close the broadcast
    /// channel and falsely wake the reader's `select!`.
    ///
    /// # Errors
    ///
    /// On duplicate `key` returns the rejected payload (sender +
    /// both [`JoinHandle`]s + the per-connection [`Shutdown`]) so the
    /// caller can trigger the shutdown to wake the reader and explicitly
    /// drain the orphan tasks instead of leaking them on drop.
    ///
    /// [`Shutdown`]: crate::lifecycle::Shutdown
    pub fn insert(
        &self,
        key: K,
        sender: BusSender,
        writer_handle: JoinHandle<()>,
        reader_handle: JoinHandle<()>,
        conn_shutdown: super::Shutdown,
    ) -> Result<InstanceToken, RejectedRegistration> {
        let mut entries = self.entries.borrow_mut();
        if entries.contains_key(&key) {
            return Err(RejectedRegistration {
                sender,
                writer_handle,
                reader_handle,
                conn_shutdown,
            });
        }
        let token = self.mint_token();
        let _: Option<Entry> = entries.insert(
            key,
            Entry {
                reply: ReplyTarget::Socket(sender),
                writer_handle: Some(writer_handle),
                reader_handle: Some(reader_handle),
                token,
                conn_shutdown,
            },
        );
        Ok(token)
    }

    /// Register an in-process reply target for `key`.
    ///
    /// In-process peers have no socket and no reader / writer tasks:
    /// replies routed to `key` resolve request-keyed oneshots installed
    /// via [`Self::install_reply_slot`]. Teardown goes through
    /// [`Self::remove`] / [`Self::remove_if_token_matches`]; dropping the
    /// entry drops every pending sender, so all outstanding receivers
    /// resolve `Canceled`.
    ///
    /// Returns `None` when `key` is already registered (socket or
    /// in-process); the caller must tear the existing entry down first.
    pub fn insert_in_process(&self, key: K) -> Option<InstanceToken> {
        let mut entries = self.entries.borrow_mut();
        let HmEntry::Vacant(slot) = entries.entry(key) else {
            return None;
        };
        let token = self.mint_token();
        // Nothing ever waits on this shutdown (no reader to wake); it
        // exists only because every entry owns one.
        let (conn_shutdown, _) = super::Shutdown::new();
        let _: &mut Entry = slot.insert(Entry {
            reply: ReplyTarget::InProcess {
                by_request: HashMap::new(),
            },
            writer_handle: None,
            reader_handle: None,
            token,
            conn_shutdown,
        });
        Some(token)
    }

    /// Unregister a connection without awaiting its tasks.
    ///
    /// Returns `true` if an entry was removed. Dropping the entry drops the
    /// `Sender`, which makes the writer task observe `Closed` and exit. The
    /// reader task is independent and will exit on its own (read error) or
    /// when the bus shutdown token fires.
    ///
    /// Prefer [`close_peer`](Self::close_peer) when closing from the reader
    /// task: the explicit close-sender, await-writer sequence prevents a
    /// mid-writev cancellation from landing a truncated frame on the wire.
    ///
    /// Unfenced: callers that need generation-safety must use
    /// [`remove_if_token_matches`](Self::remove_if_token_matches).
    pub fn remove(&self, key: K) -> bool {
        // Dropping the Entry drops `conn_shutdown`; see its rustdoc on
        // `Entry` for why that wakes the reader and closes the channel.
        self.entries.borrow_mut().remove(&key).is_some()
    }

    /// Token-fenced variant of [`remove`](Self::remove).
    ///
    /// Removes the entry only if its stored token equals `token`. Returns
    /// `true` when the removal applied. Used by install post-loops so a
    /// lagging predecessor cannot evict a newer reinstall's slot.
    pub fn remove_if_token_matches(&self, key: K, token: InstanceToken) -> bool {
        let mut entries = self.entries.borrow_mut();
        let HmEntry::Occupied(slot) = entries.entry(key) else {
            return false;
        };
        if slot.get().token != token {
            return false;
        }
        let _: Entry = slot.remove();
        true
    }

    /// Close the entry keyed by `key` in the correct order: remove the
    /// entry from the registry, close its `BusSender` (so the writer task
    /// observes `Closed` and drains any in-flight batch cleanly), then
    /// await the writer handle up to `timeout`.
    ///
    /// The reader handle is dropped without awaiting because the typical
    /// caller of `close_peer` IS the reader task (self-remove path).
    /// Awaiting your own `JoinHandle` would deadlock.
    ///
    /// Returns a best-effort result: this is a lifecycle convenience, not
    /// a signal of a problem if the writer needed to be force-cancelled
    /// at the deadline.
    ///
    /// Unfenced: callers that need generation-safety must use
    /// [`close_peer_if_token_matches`](Self::close_peer_if_token_matches).
    pub async fn close_peer(&self, key: K, timeout: Duration) {
        let Some(mut entry) = self.entries.borrow_mut().remove(&key) else {
            return;
        };
        if let Some(sender) = entry.reply.as_socket() {
            let _: bool = sender.close();
        }
        if let Some(writer_handle) = entry.writer_handle.take() {
            // Bounded wait: a writer past the deadline is cancelled when its handle drops.
            let _: Option<_> = compio::time::timeout(timeout, writer_handle).await.ok();
        }
        drop(entry.reader_handle);
    }

    /// Token-fenced variant of [`close_peer`](Self::close_peer).
    ///
    /// Closes the entry only if its stored token equals `token`. Returns
    /// without effect when the token does not match (stale-install
    /// cleanup races against a newer reinstall).
    pub async fn close_peer_if_token_matches(
        &self,
        key: K,
        token: InstanceToken,
        timeout: Duration,
    ) -> bool {
        let mut entry = {
            let mut entries = self.entries.borrow_mut();
            let HmEntry::Occupied(slot) = entries.entry(key) else {
                return false;
            };
            if slot.get().token != token {
                return false;
            }
            slot.remove()
        };
        if let Some(sender) = entry.reply.as_socket() {
            let _: bool = sender.close();
        }
        if let Some(writer_handle) = entry.writer_handle.take() {
            // Bounded wait: a writer past the deadline is cancelled when its handle drops.
            let _: Option<_> = compio::time::timeout(timeout, writer_handle).await.ok();
        }
        drop(entry.reader_handle);
        true
    }

    /// Drain every entry, awaiting each task with a shared deadline.
    ///
    /// Order:
    /// 1. Take the entries out of the map (so concurrent inserts during
    ///    drain go to a fresh registry state - we do not block them).
    /// 2. Close each `Sender` so the writer task sees the channel close.
    ///    Combined with the bus shutdown token, both reader and writer
    ///    will exit cleanly.
    /// 3. Await both task handles per entry against the shared deadline.
    ///    A handle that does not finish in time is force-cancelled by drop.
    ///
    /// Entries are drained concurrently via a `FuturesUnordered`: total
    /// drain time is bounded by the slowest entry, not the sum across
    /// entries. Writer-before-reader sequencing is preserved inside each
    /// entry's future so a mid-writev cancellation cannot truncate a frame.
    pub async fn drain(&self, timeout: Duration) -> DrainOutcome {
        let drained: Vec<(K, Entry)> = self.entries.borrow_mut().drain().collect();
        drain_entries(drained, timeout).await
    }
}

/// Shared parallel-drain routine used by both [`ConnectionRegistry`] and
/// [`ReplicaRegistry`].
///
/// Callers take their entries out of storage in whatever way suits their
/// backing type and hand the pre-collected `Vec` to this helper. Each
/// entry's sender is closed, writer awaited, then reader awaited, all
/// concurrently across entries via `FuturesUnordered`.
async fn drain_entries<K>(drained: Vec<(K, Entry)>, timeout: Duration) -> DrainOutcome
where
    K: Debug + 'static,
{
    use futures::stream::{FuturesUnordered, StreamExt};

    if drained.is_empty() {
        return DrainOutcome::default();
    }

    let deadline = Instant::now() + timeout;

    let mut pending: FuturesUnordered<_> = drained
        .into_iter()
        .map(|(key, mut entry)| async move {
            // Closing the sender unblocks the writer task's
            // `recv().await` with `Err(Closed)` so it exits even if
            // the shutdown token has not been triggered. Writer is
            // awaited before the reader handle is dropped so a
            // mid-writev cancellation cannot truncate a frame.
            if let Some(sender) = entry.reply.as_socket() {
                let _: bool = sender.close();
            }
            // Writer gets the full shared deadline so a legitimately-
            // flushing `write_vectored_all` never loses budget to any
            // other entry in the same drain batch.
            let writer = drain_handle(entry.writer_handle.take(), deadline, &key).await;
            let reader_deadline = reader_deadline(deadline, Instant::now());
            let reader = drain_handle(entry.reader_handle.take(), reader_deadline, &key).await;
            (writer, reader)
        })
        .collect();

    let mut clean = 0usize;
    let mut force = 0usize;
    let mut tally = |outcome: TaskOutcome| match outcome {
        TaskOutcome::None => {}
        TaskOutcome::Clean => clean += 1,
        TaskOutcome::Force => force += 1,
    };
    while let Some((writer, reader)) = pending.next().await {
        tally(writer);
        tally(reader);
    }

    DrainOutcome {
        clean,
        force,
        background_clean: 0,
        background_force: 0,
    }
}

/// The deadline of a reader whose writer returned at `now`. Reader gets at
/// least half of what is left of the drain `deadline`, or
/// `READER_DRAIN_FLOOR`, whichever is larger. This prevents a slow writer
/// from force-cancelling the reader even though reader exit is usually
/// immediate on socket half-close.
fn reader_deadline(deadline: Instant, now: Instant) -> Instant {
    let remaining = deadline.saturating_duration_since(now);
    now + std::cmp::max(remaining / 2, READER_DRAIN_FLOOR)
}

#[derive(Debug)]
enum TaskOutcome {
    /// No handle to await (already taken).
    None,
    /// Task exited within the deadline.
    Clean,
    /// Task was force-cancelled at or past the deadline.
    Force,
}

async fn drain_handle<K: Debug>(
    handle: Option<JoinHandle<()>>,
    deadline: Instant,
    key: &K,
) -> TaskOutcome {
    let Some(handle) = handle else {
        return TaskOutcome::None;
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        debug!(?key, "drain deadline reached, cancelling task");
        drop(handle);
        return TaskOutcome::Force;
    }
    if compio::time::timeout(remaining, handle).await.is_ok() {
        TaskOutcome::Clean
    } else {
        warn!(?key, "task did not exit within deadline");
        TaskOutcome::Force
    }
}

/// Connection registry specialised for the replica keyspace (`u8`).
///
/// The client registry uses `u128` client ids so a `HashMap` backing is
/// the right trade-off. Replicas are capped at 256 by the keyspace, and
/// in practice the cluster has 3-7 replicas, so a fixed
/// `[Option<Entry>; 256]` avoids every send-path lookup paying hash +
/// bucket indirection. Storage is on the order of tens of KB per bus,
/// paid once at construction.
///
/// The API mirrors [`ConnectionRegistry`] exactly; `IggyMessageBus`
/// swaps the backing type transparently to every existing call site.
#[derive(Debug)]
pub struct ReplicaRegistry {
    slots: RefCell<[Option<Entry>; 256]>,
    len: Cell<usize>,
    next_token: Cell<u64>,
}

impl Default for ReplicaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicaRegistry {
    /// An empty registry with one slot per replica id.
    #[must_use]
    pub fn new() -> Self {
        Self {
            slots: RefCell::new(std::array::from_fn(|_| None)),
            len: Cell::new(0),
            next_token: Cell::new(1),
        }
    }

    fn mint_token(&self) -> InstanceToken {
        let current = self.next_token.get();
        self.next_token.set(current.wrapping_add(1));
        InstanceToken(current)
    }

    /// Whether a link of replica `key` is registered on this shard.
    #[must_use]
    pub fn contains(&self, key: u8) -> bool {
        self.slots.borrow()[usize::from(key)].is_some()
    }

    /// Number of registered replicas.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len.get()
    }

    /// Whether no replica is registered.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len.get() == 0
    }

    /// See [`ConnectionRegistry::with_sender`].
    pub fn with_sender<R>(&self, key: u8, f: impl FnOnce(&BusSender) -> R) -> Option<R> {
        let slots = self.slots.borrow();
        slots[usize::from(key)]
            .as_ref()
            .and_then(|entry| entry.reply.as_socket())
            .map(f)
    }

    /// Try to send `msg` to the replica socket registered under `key`, handing
    /// `msg` back as `Err` when no slot is present.
    ///
    /// Replicas only ever register socket reply targets, so unlike
    /// [`ConnectionRegistry::try_send_to_instance`] (which returns a
    /// [`ReplyRoute`] also covering the in-process case) this stays a flat
    /// `Result<try-send outcome, BusMessage>`.
    ///
    /// # Errors
    ///
    /// `Err(msg)` when `key` has no registered slot. The inner `Err` carries a
    /// `try_send` failure (`Full` / `Closed`), which returns `msg` per
    /// `async_channel`'s contract.
    pub fn try_send_or_return(
        &self,
        key: u8,
        msg: BusMessage,
    ) -> Result<Result<(), async_channel::TrySendError<BusMessage>>, BusMessage> {
        let slots = self.slots.borrow();
        match slots[usize::from(key)]
            .as_ref()
            .and_then(|entry| entry.reply.as_socket())
        {
            Some(sender) => Ok(sender.try_send(msg)),
            None => Err(msg),
        }
    }

    /// See [`ConnectionRegistry::insert`].
    ///
    /// # Errors
    ///
    /// On duplicate `key` returns the rejected payload so the caller
    /// can drain orphan tasks instead of leaking them on drop.
    pub fn insert(
        &self,
        key: u8,
        sender: BusSender,
        writer_handle: JoinHandle<()>,
        reader_handle: JoinHandle<()>,
        conn_shutdown: super::Shutdown,
    ) -> Result<InstanceToken, RejectedRegistration> {
        let mut slots = self.slots.borrow_mut();
        let slot = &mut slots[usize::from(key)];
        if slot.is_some() {
            return Err(RejectedRegistration {
                sender,
                writer_handle,
                reader_handle,
                conn_shutdown,
            });
        }
        let token = self.mint_token();
        *slot = Some(Entry {
            reply: ReplyTarget::Socket(sender),
            writer_handle: Some(writer_handle),
            reader_handle: Some(reader_handle),
            token,
            conn_shutdown,
        });
        self.len.set(self.len.get() + 1);
        Ok(token)
    }

    /// Trigger the per-connection shutdown of the entry under `key` and
    /// leave the entry in place: the connection's own exit path removes it
    /// and reports the close. Returns whether an entry was present.
    pub fn shutdown_connection(&self, key: u8) -> bool {
        self.slots.borrow()[usize::from(key)]
            .as_ref()
            .map(|entry| entry.conn_shutdown.trigger())
            .is_some()
    }

    /// See [`ConnectionRegistry::remove`].
    pub fn remove(&self, key: u8) -> bool {
        // Dropping the Entry drops `conn_shutdown`; see its rustdoc on
        // `Entry` for why that wakes the reader and closes the channel.
        if self.slots.borrow_mut()[usize::from(key)].take().is_some() {
            self.len.set(self.len.get() - 1);
            true
        } else {
            false
        }
    }

    /// See [`ConnectionRegistry::remove_if_token_matches`].
    pub fn remove_if_token_matches(&self, key: u8, token: InstanceToken) -> bool {
        let mut slots = self.slots.borrow_mut();
        let slot = &mut slots[usize::from(key)];
        if !slot.as_ref().is_some_and(|e| e.token == token) {
            return false;
        }
        *slot = None;
        self.len.set(self.len.get() - 1);
        true
    }

    /// See [`ConnectionRegistry::close_peer`].
    pub async fn close_peer(&self, key: u8, timeout: Duration) {
        let mut entry = {
            let mut slots = self.slots.borrow_mut();
            let Some(entry) = slots[usize::from(key)].take() else {
                return;
            };
            self.len.set(self.len.get() - 1);
            entry
        };
        if let Some(sender) = entry.reply.as_socket() {
            let _: bool = sender.close();
        }
        if let Some(writer_handle) = entry.writer_handle.take() {
            // Bounded wait: a writer past the deadline is cancelled when its handle drops.
            let _: Option<_> = compio::time::timeout(timeout, writer_handle).await.ok();
        }
        drop(entry.reader_handle);
    }

    /// See [`ConnectionRegistry::close_peer_if_token_matches`].
    ///
    pub async fn close_peer_if_token_matches(
        &self,
        key: u8,
        token: InstanceToken,
        timeout: Duration,
    ) -> bool {
        let mut entry = {
            let mut slots = self.slots.borrow_mut();
            let slot = &mut slots[usize::from(key)];
            let Some(removed_entry) = slot.take_if(|e| e.token == token) else {
                return false;
            };
            self.len.set(self.len.get() - 1);
            removed_entry
        };
        if let Some(sender) = entry.reply.as_socket() {
            let _: bool = sender.close();
        }
        if let Some(writer_handle) = entry.writer_handle.take() {
            // Bounded wait: a writer past the deadline is cancelled when its handle drops.
            let _: Option<_> = compio::time::timeout(timeout, writer_handle).await.ok();
        }
        drop(entry.reader_handle);
        true
    }

    /// See [`ConnectionRegistry::drain`].
    pub async fn drain(&self, timeout: Duration) -> DrainOutcome {
        let drained: Vec<(u8, Entry)> = {
            let mut slots = self.slots.borrow_mut();
            let mut out = Vec::with_capacity(self.len.get());
            for (idx, slot) in slots.iter_mut().enumerate() {
                if let Some(entry) = slot.take() {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "`slots` has 256 entries, one per `u8` key"
                    )]
                    out.push((idx as u8, entry));
                }
            }
            self.len.set(0);
            out
        };
        drain_entries(drained, timeout).await
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]
mod tests {
    use super::*;
    use crate::lifecycle::Shutdown;
    use futures::poll;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use server_common::Message;
    use std::pin::pin;

    #[expect(clippy::cast_possible_truncation, reason = "`HEADER_SIZE` is 256")]
    fn make_bus_msg() -> BusMessage {
        Message::<GenericHeader>::new(HEADER_SIZE)
            .transmute_header(|_, h: &mut GenericHeader| {
                h.command = Command::Ping;
                h.size = HEADER_SIZE as u32;
            })
            .into_frozen()
            .into()
    }

    fn spawn_dummy_writer(rx: BusReceiver) -> JoinHandle<()> {
        compio::runtime::spawn(async move {
            while let Ok(_msg) = rx.recv().await {
                // discard
            }
        })
    }

    fn spawn_dummy_reader(token: crate::lifecycle::ShutdownToken) -> JoinHandle<()> {
        compio::runtime::spawn(async move {
            token.wait().await;
        })
    }

    /// Throwaway per-connection [`Shutdown`] for tests that exercise
    /// `insert` but do not care about the reader-wake plumbing.
    fn dummy_conn_shutdown() -> Shutdown {
        let (s, _t) = Shutdown::new();
        s
    }

    #[compio::test]
    async fn insert_and_get_sender() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        let (tx, rx) = async_channel::bounded(8);
        let writer = spawn_dummy_writer(rx);
        let reader = spawn_dummy_reader(token);

        reg.insert(1u8, tx, writer, reader, dummy_conn_shutdown())
            .expect("insert ok");
        assert!(reg.contains(1u8));
        assert_eq!(reg.len(), 1);

        reg.with_sender(1u8, |sender| {
            sender.try_send(make_bus_msg()).expect("queue accepts msg");
        })
        .expect("sender present");
    }

    #[compio::test]
    async fn insert_duplicate_errors() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        let (tx1, rx1) = async_channel::bounded(8);
        let (tx2, rx2) = async_channel::bounded(8);
        let w1 = spawn_dummy_writer(rx1);
        let r1 = spawn_dummy_reader(token.clone());
        let w2 = spawn_dummy_writer(rx2);
        let r2 = spawn_dummy_reader(token);

        reg.insert(1u8, tx1, w1, r1, dummy_conn_shutdown())
            .expect("first insert");
        let err = reg.insert(1u8, tx2, w2, r2, dummy_conn_shutdown());
        assert!(err.is_err());
    }

    #[compio::test]
    async fn drain_after_shutdown_counts_both_tasks_per_entry() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (shutdown, token) = Shutdown::new();

        for k in 0..3u8 {
            let (tx, rx) = async_channel::bounded(8);
            let w = spawn_dummy_writer(rx);
            let r = spawn_dummy_reader(token.clone());
            reg.insert(k, tx, w, r, dummy_conn_shutdown()).unwrap();
        }

        shutdown.trigger();
        let outcome = reg.drain(Duration::from_secs(2)).await;
        // 3 entries * 2 tasks (writer + reader) each = 6 clean exits.
        assert_eq!(outcome.clean, 6);
        assert_eq!(outcome.force, 0);
        assert!(reg.is_empty());
    }

    #[compio::test]
    async fn drain_force_cancels_reader_that_refuses_to_exit() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, _token) = Shutdown::new();
        let (tx, rx) = async_channel::bounded(8);
        let w = spawn_dummy_writer(rx);
        // Reader ignores shutdown entirely.
        let r = compio::runtime::spawn(async move {
            loop {
                compio::time::sleep(Duration::from_secs(10)).await;
            }
        });
        reg.insert(1u8, tx, w, r, dummy_conn_shutdown()).unwrap();

        let outcome = reg.drain(Duration::from_millis(40)).await;
        // Writer exits because the sender is closed by drain. Reader is
        // force-cancelled.
        assert_eq!(outcome.clean, 1);
        assert_eq!(outcome.force, 1);
    }

    #[test]
    fn given_time_left_of_a_drain_when_setting_the_reader_deadline_should_give_half_but_at_least_the_floor()
     {
        let now = Instant::now();
        for (left, budget) in [
            (4 * READER_DRAIN_FLOOR, 2 * READER_DRAIN_FLOOR),
            (READER_DRAIN_FLOOR, READER_DRAIN_FLOOR),
            (Duration::ZERO, READER_DRAIN_FLOOR),
        ] {
            assert_eq!(
                reader_deadline(now + left, now),
                now + budget,
                "{left:?} left"
            );
        }
        let late = now + READER_DRAIN_FLOOR;
        assert_eq!(
            reader_deadline(now, late),
            late + READER_DRAIN_FLOOR,
            "a drain deadline that passed"
        );
    }

    #[compio::test]
    async fn close_peer_closes_sender_awaits_writer() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        let (tx, rx) = async_channel::bounded(8);
        let writer = spawn_dummy_writer(rx);
        let reader = spawn_dummy_reader(token);
        reg.insert(7u8, tx, writer, reader, dummy_conn_shutdown())
            .expect("insert ok");

        assert!(reg.contains(7u8));
        reg.close_peer(7u8, Duration::from_secs(1)).await;
        assert!(!reg.contains(7u8));
    }

    #[compio::test]
    async fn close_peer_noop_on_missing_key() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        reg.close_peer(42u8, Duration::from_millis(10)).await;
    }

    /// Writer consumes nearly the whole shared deadline; reader still
    /// gets at least `READER_DRAIN_FLOOR` of runway and exits cleanly.
    /// Before the split the reader would be force-cancelled with zero
    /// remaining time.
    #[compio::test]
    async fn drain_reader_keeps_floor_when_writer_slow() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (shutdown, token) = Shutdown::new();

        let (tx, rx) = async_channel::bounded::<BusMessage>(8);
        // Writer sleeps just under the shared deadline before returning.
        let writer = compio::runtime::spawn(async move {
            while rx.recv().await.is_ok() {}
            compio::time::sleep(Duration::from_millis(180)).await;
        });
        let reader = spawn_dummy_reader(token);
        reg.insert(1u8, tx, writer, reader, dummy_conn_shutdown())
            .unwrap();

        shutdown.trigger();
        // Shared deadline = 200 ms. Writer consumes ~180 ms, leaving
        // ~20 ms. Without the reader floor that would force the reader.
        let outcome = reg.drain(Duration::from_millis(200)).await;
        assert_eq!(outcome.force, 0, "reader should drain cleanly: {outcome:?}");
        assert_eq!(outcome.clean, 2);
    }

    /// Every entry's writer takes ~80 ms to exit (simulating a slow
    /// in-flight batch). With sequential drain that would be N * 80 ms.
    /// With parallel drain it should be bounded by the slowest entry.
    #[compio::test]
    async fn drain_runs_entries_concurrently() {
        const N: u8 = 10;
        const PER_ENTRY_LATENCY: Duration = Duration::from_millis(80);

        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (shutdown, token) = Shutdown::new();

        for k in 0..N {
            let (tx, rx) = async_channel::bounded::<BusMessage>(8);
            // Writer waits PER_ENTRY_LATENCY after observing channel
            // close before returning, mimicking a slow tail batch.
            let writer = compio::runtime::spawn(async move {
                while rx.recv().await.is_ok() {}
                compio::time::sleep(PER_ENTRY_LATENCY).await;
            });
            let reader = spawn_dummy_reader(token.clone());
            reg.insert(k, tx, writer, reader, dummy_conn_shutdown())
                .unwrap();
        }

        // Shutdown so readers (which wait on the token) exit cleanly.
        shutdown.trigger();

        let start = Instant::now();
        let outcome = reg.drain(Duration::from_secs(5)).await;
        let elapsed = start.elapsed();

        assert_eq!(outcome.clean, usize::from(N) * 2);
        assert_eq!(outcome.force, 0);
        // Sequential lower bound would be N * PER_ENTRY_LATENCY.
        // Allow 3x the single-entry latency as headroom for scheduling.
        let parallel_budget = PER_ENTRY_LATENCY * 3;
        assert!(
            elapsed < parallel_budget,
            "drain took {:?}, expected parallel < {:?} (serial would be ~{:?})",
            elapsed,
            parallel_budget,
            PER_ENTRY_LATENCY * u32::from(N),
        );
    }

    /// Each successful insert mints a distinct token.
    #[compio::test]
    async fn insert_mints_unique_tokens() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();

        let (tx1, rx1) = async_channel::bounded(8);
        let tok1 = reg
            .insert(
                1u8,
                tx1,
                spawn_dummy_writer(rx1),
                spawn_dummy_reader(token.clone()),
                dummy_conn_shutdown(),
            )
            .expect("first insert ok");

        assert!(reg.remove(1u8));

        let (tx2, rx2) = async_channel::bounded(8);
        let tok2 = reg
            .insert(
                1u8,
                tx2,
                spawn_dummy_writer(rx2),
                spawn_dummy_reader(token),
                dummy_conn_shutdown(),
            )
            .expect("second insert ok");

        assert_ne!(tok1, tok2, "reinsert after remove must mint a fresh token");
    }

    /// Sequential install -> remove -> reinstall: an old install's stale
    /// `remove_if_token_matches` call must NOT evict the new slot.
    #[compio::test]
    async fn stale_remove_does_not_evict_reinstall() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();

        let (tx_a, rx_a) = async_channel::bounded(8);
        let tok_a = reg
            .insert(
                1u8,
                tx_a,
                spawn_dummy_writer(rx_a),
                spawn_dummy_reader(token.clone()),
                dummy_conn_shutdown(),
            )
            .expect("install A ok");

        reg.remove(1u8);

        let (tx_b, rx_b) = async_channel::bounded(8);
        let tok_b = reg
            .insert(
                1u8,
                tx_b,
                spawn_dummy_writer(rx_b),
                spawn_dummy_reader(token),
                dummy_conn_shutdown(),
            )
            .expect("install B (reinstall) ok");

        // Late-exiting A presents its stale token. Must be a no-op.
        let evicted = reg.remove_if_token_matches(1u8, tok_a);
        assert!(!evicted, "stale token must not evict newer slot");
        assert!(reg.contains(1u8));

        // B's own cleanup releases correctly.
        assert!(reg.remove_if_token_matches(1u8, tok_b));
        assert!(!reg.contains(1u8));
    }

    /// Same invariant on the fixed-array replica registry.
    #[compio::test]
    async fn replica_stale_close_does_not_evict_reinstall() {
        let reg = ReplicaRegistry::new();
        let (_shutdown, token) = Shutdown::new();

        let (tx_a, rx_a) = async_channel::bounded(8);
        let tok_a = reg
            .insert(
                2u8,
                tx_a,
                spawn_dummy_writer(rx_a),
                spawn_dummy_reader(token.clone()),
                dummy_conn_shutdown(),
            )
            .expect("install A ok");

        reg.remove(2u8);

        let (tx_b, rx_b) = async_channel::bounded(8);
        let tok_b = reg
            .insert(
                2u8,
                tx_b,
                spawn_dummy_writer(rx_b),
                spawn_dummy_reader(token),
                dummy_conn_shutdown(),
            )
            .expect("install B ok");

        let closed = reg
            .close_peer_if_token_matches(2u8, tok_a, Duration::from_millis(100))
            .await;
        assert!(!closed, "stale token must not close newer slot");
        assert!(reg.contains(2u8));

        // New slot still owns the writer / reader pair.
        let closed = reg
            .close_peer_if_token_matches(2u8, tok_b, Duration::from_millis(100))
            .await;
        assert!(closed);
        assert!(!reg.contains(2u8));
    }

    /// Insert a replica entry under `key` whose writer drains the queue and
    /// whose reader exits on `token`. Returns a handle on the same queue.
    fn insert_replica(
        reg: &ReplicaRegistry,
        key: u8,
        token: &crate::lifecycle::ShutdownToken,
    ) -> (InstanceToken, BusSender) {
        let (tx, rx) = async_channel::bounded(8);
        let instance = reg
            .insert(
                key,
                tx.clone(),
                spawn_dummy_writer(rx),
                spawn_dummy_reader(token.clone()),
                dummy_conn_shutdown(),
            )
            .expect("free registry slot");
        (instance, tx)
    }

    /// A late cleanup of a replaced link presents its old token. It must
    /// leave the reinstall routable and the count of live entries intact.
    #[compio::test]
    async fn given_replica_reinstall_when_removing_by_stale_token_should_keep_the_new_entry() {
        let reg = ReplicaRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        assert!(reg.is_empty());
        insert_replica(&reg, 1u8, &token);
        let (stale, _) = insert_replica(&reg, 2u8, &token);
        assert!(!reg.is_empty());
        assert_eq!(reg.len(), 2);

        assert!(reg.remove(2u8));
        assert!(!reg.remove(2u8));
        assert_eq!(reg.len(), 1);
        let (fresh, fresh_queue) = insert_replica(&reg, 2u8, &token);

        assert!(!reg.remove_if_token_matches(2u8, stale));
        assert_eq!(
            reg.with_sender(2u8, |sender| sender.same_channel(&fresh_queue)),
            Some(true)
        );
        assert_eq!(reg.len(), 2);

        assert!(reg.remove_if_token_matches(2u8, fresh));
        assert_eq!(reg.with_sender(2u8, |_| ()), None);
        assert_eq!(reg.len(), 1);
    }

    /// Closing a link and draining the rest close every queue, so each
    /// writer flushes and exits, and leave nothing in the registry.
    #[compio::test]
    async fn given_replica_entries_when_closed_and_drained_should_close_every_queue_and_empty() {
        const TIMEOUT: Duration = Duration::from_secs(2);
        let reg = ReplicaRegistry::new();
        let (shutdown, token) = Shutdown::new();
        let (_, closed_queue) = insert_replica(&reg, 1u8, &token);
        let (fenced, fenced_queue) = insert_replica(&reg, 2u8, &token);
        let (_, drained_queue) = insert_replica(&reg, 3u8, &token);

        reg.close_peer(1u8, TIMEOUT).await;
        assert!(!reg.contains(1u8));
        assert!(closed_queue.is_closed());
        assert_eq!(reg.len(), 2);

        assert!(reg.close_peer_if_token_matches(2u8, fenced, TIMEOUT).await);
        assert!(fenced_queue.is_closed());
        assert_eq!(reg.len(), 1);

        shutdown.trigger();
        assert_eq!(
            reg.drain(TIMEOUT).await,
            DrainOutcome {
                clean: 2,
                ..DrainOutcome::default()
            }
        );
        assert!(drained_queue.is_closed());
        assert!(reg.is_empty());
    }

    /// Fast-path: slot present, queue accepts. Verifies the consuming
    /// `try_send_to_instance` shape replaces `with_sender(_, |s| s.try_send(msg.clone()))`
    /// without dropping behaviour. The same reply by key alone never reaches
    /// the socket.
    #[compio::test]
    async fn try_send_to_instance_succeeds_when_slot_present() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        let (tx, rx) = async_channel::bounded(8);
        let writer = spawn_dummy_writer(rx.clone());
        let reader = spawn_dummy_reader(token);
        let instance = reg
            .insert(1u8, tx, writer, reader, dummy_conn_shutdown())
            .expect("insert ok");

        let outer = reg.try_send_to_instance(1u8, instance, make_bus_msg());
        assert!(matches!(outer, ReplyRoute::Delivered(Ok(()))));
        // Receiver drains the message; closing the writer's rx end via
        // close_peer is not necessary for this assertion.
        let received = rx.recv().await.expect("queue had message");
        assert_eq!(received.total_len(), HEADER_SIZE);
    }

    /// No slot for `key`: the message is handed back to the caller.
    #[compio::test]
    async fn try_send_to_instance_returns_msg_when_slot_missing() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let msg = make_bus_msg();
        let original_len = msg.total_len();

        let outcome = reg.try_send_to_instance(99u8, InstanceToken(1), msg);
        let ReplyRoute::NoSlot(returned) = outcome else {
            panic!("missing slot should return msg");
        };
        assert_eq!(returned.total_len(), original_len);
    }

    /// Slot present but queue full: inner `Err(TrySendError::Full(msg))` so
    /// the caller can map to `SendError::Backpressure`.
    #[compio::test]
    async fn try_send_to_instance_reports_full_when_queue_at_capacity() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        // Capacity-1 queue, no draining receiver.
        let (tx, rx) = async_channel::bounded(1);
        // Spawn a no-op task that simply holds the receiver alive without
        // recv-ing, so the queue stays full.
        let writer = compio::runtime::spawn(async move {
            let _keep = rx;
            std::future::pending::<()>().await;
        });
        let reader = spawn_dummy_reader(token);
        let instance = reg
            .insert(1u8, tx, writer, reader, dummy_conn_shutdown())
            .expect("insert ok");

        // Saturate the queue.
        assert!(matches!(
            reg.try_send_to_instance(1u8, instance, make_bus_msg()),
            ReplyRoute::Delivered(Ok(()))
        ));
        // Second send: slot present, queue full.
        let outcome = reg.try_send_to_instance(1u8, instance, make_bus_msg());
        assert!(matches!(
            outcome,
            ReplyRoute::Delivered(Err(async_channel::TrySendError::Full(_)))
        ));
    }

    /// The waiting send delivers at once while the queue has room, waits on a
    /// full queue until the writer takes a frame, and never closes it.
    #[compio::test]
    async fn send_to_instance_waits_only_for_a_full_queue() {
        const STALL_TIMEOUT: Duration = Duration::from_secs(30);
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (_shutdown, token) = Shutdown::new();
        let (tx, rx) = async_channel::bounded(1);
        let writer = compio::runtime::spawn(std::future::pending::<()>());
        let reader = spawn_dummy_reader(token);
        let instance = reg
            .insert(1u8, tx, writer, reader, dummy_conn_shutdown())
            .expect("insert ok");

        assert!(matches!(
            reg.send_to_instance(1u8, instance, make_bus_msg(), STALL_TIMEOUT)
                .await,
            ReplyRoute::Delivered(Ok(()))
        ));
        let mut waiting = pin!(reg.send_to_instance(1u8, instance, make_bus_msg(), STALL_TIMEOUT));
        assert!(poll!(waiting.as_mut()).is_pending());
        rx.recv().await.expect("the first reply is queued");
        assert!(matches!(waiting.await, ReplyRoute::Delivered(Ok(()))));
        assert_eq!(rx.len(), 1);
        assert!(!rx.is_closed());
    }

    /// A client that leaves its socket unread keeps its queue full. A reply
    /// that finds no room within the stall timeout closes that exact
    /// connection, so the replies and tasks it pins are released, and every
    /// reply still waiting on that queue ends with `Closed`.
    #[compio::test]
    async fn given_stalled_reply_queue_when_waiting_past_stall_timeout_should_close_that_connection()
     {
        const STALL: Duration = Duration::from_millis(50);
        const TEST_BOUND: Duration = Duration::from_secs(5);
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (stalled, stalled_rx, stalled_token) = insert_stalled(&reg, 1u8);
        let (other, other_rx, other_token) = insert_stalled(&reg, 2u8);
        assert!(matches!(
            reg.send_to_instance(1u8, stalled, make_bus_msg(), STALL)
                .await,
            ReplyRoute::Delivered(Ok(()))
        ));

        let mut behind = pin!(reg.send_to_instance(1u8, stalled, make_bus_msg(), TEST_BOUND));
        assert!(poll!(behind.as_mut()).is_pending());
        let outcome = compio::time::timeout(
            TEST_BOUND,
            reg.send_to_instance(1u8, stalled, make_bus_msg(), STALL),
        )
        .await
        .expect("a reply must stop waiting at the stall timeout");
        assert!(matches!(outcome, ReplyRoute::Stalled));
        assert!(
            stalled_token.is_triggered(),
            "the stalled connection must shut down"
        );
        assert!(stalled_rx.is_closed());
        assert_eq!(
            stalled_rx.len(),
            1,
            "the reply queued before the stall stays for the writer"
        );
        assert!(matches!(
            behind.await,
            ReplyRoute::Delivered(Err(async_channel::TrySendError::Closed(_)))
        ));

        assert!(
            !other_token.is_triggered(),
            "an unrelated connection must stay open"
        );
        assert!(matches!(
            reg.send_to_instance(2u8, other, make_bus_msg(), STALL)
                .await,
            ReplyRoute::Delivered(Ok(()))
        ));
        assert_eq!(other_rx.len(), 1);
    }

    /// A refused reply leaves its request unanswered, so the refusal must
    /// close that exact connection: its shutdown fires and later replies
    /// report `Closed`. An unrelated connection keeps delivering, and the
    /// fenced close the installer runs next spares a reinstall that reuses
    /// the key.
    #[compio::test]
    async fn given_full_reply_queue_when_sending_should_close_only_that_connection() {
        const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (refused, refused_rx, refused_token) = insert_stalled(&reg, 1u8);
        let (other, other_rx, other_token) = insert_stalled(&reg, 2u8);

        assert!(matches!(
            reg.try_send_to_instance(1u8, refused, make_bus_msg()),
            ReplyRoute::Delivered(Ok(()))
        ));
        assert!(matches!(
            reg.try_send_to_instance(1u8, refused, make_bus_msg()),
            ReplyRoute::Delivered(Err(async_channel::TrySendError::Full(_)))
        ));
        assert!(
            refused_token.is_triggered(),
            "the refusing connection must shut down"
        );
        assert!(matches!(
            reg.try_send_to_instance(1u8, refused, make_bus_msg()),
            ReplyRoute::Delivered(Err(async_channel::TrySendError::Closed(_)))
        ));
        assert_eq!(
            refused_rx.len(),
            1,
            "the reply queued before the refusal stays for the writer"
        );

        assert!(
            !other_token.is_triggered(),
            "an unrelated connection must stay open"
        );
        assert!(matches!(
            reg.try_send_to_instance(2u8, other, make_bus_msg()),
            ReplyRoute::Delivered(Ok(()))
        ));
        assert_eq!(other_rx.len(), 1);

        assert!(
            reg.close_peer_if_token_matches(1u8, refused, CLOSE_TIMEOUT)
                .await
        );
        let (reused, reused_rx, reused_token) = insert_stalled(&reg, 1u8);
        assert!(
            !reg.close_peer_if_token_matches(1u8, refused, CLOSE_TIMEOUT)
                .await,
            "a stale close must not reach the connection that reuses the key"
        );
        assert!(!reused_token.is_triggered());
        assert!(matches!(
            reg.try_send_to_instance(1u8, reused, make_bus_msg()),
            ReplyRoute::Delivered(Ok(()))
        ));
        assert_eq!(reused_rx.len(), 1);
    }

    /// A reply addressed to an installation answers that connection's
    /// request, so a reinstall under the same key must neither take it nor be
    /// closed by it, even with a full queue. Addressed to the reinstall, the
    /// same refusal closes it.
    #[compio::test]
    async fn given_reinstalled_key_when_sending_to_old_instance_should_spare_new_connection() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let (replaced, _replaced_rx, _replaced_token) = insert_stalled(&reg, 1u8);
        assert_eq!(reg.instance(1u8), Some(replaced));
        assert!(reg.remove(1u8));
        let (reused, reused_rx, reused_token) = insert_stalled(&reg, 1u8);
        assert!(matches!(
            reg.try_send_to_instance(1u8, reused, make_bus_msg()),
            ReplyRoute::Delivered(Ok(()))
        ));

        assert!(matches!(
            reg.try_send_to_instance(1u8, replaced, make_bus_msg()),
            ReplyRoute::NoSlot(_)
        ));
        assert!(
            !reused_token.is_triggered(),
            "a reply for the replaced connection must not close the reinstall"
        );
        assert_eq!(reused_rx.len(), 1);

        assert!(matches!(
            reg.try_send_to_instance(1u8, reused, make_bus_msg()),
            ReplyRoute::Delivered(Err(async_channel::TrySendError::Full(_)))
        ));
        assert!(reused_token.is_triggered());
    }

    /// Insert a socket entry under `key` whose capacity-1 queue nobody
    /// drains, as when the writer is blocked on a socket the client stopped
    /// reading. Its writer and reader exit on the per-connection shutdown.
    fn insert_stalled(
        reg: &ConnectionRegistry<u8>,
        key: u8,
    ) -> (InstanceToken, BusReceiver, crate::lifecycle::ShutdownToken) {
        let (tx, rx) = async_channel::bounded(1);
        let (conn_shutdown, conn_token) = Shutdown::new();
        let stalled_rx = rx.clone();
        let writer_token = conn_token.clone();
        let writer = compio::runtime::spawn(async move {
            let _stalled = stalled_rx;
            writer_token.wait().await;
        });
        let reader = spawn_dummy_reader(conn_token.clone());
        let token = reg
            .insert(key, tx, writer, reader, conn_shutdown)
            .expect("insert ok");
        (token, rx, conn_token)
    }

    /// Mirror of `try_send_to_instance_returns_msg_when_slot_missing` for the
    /// fixed-array `ReplicaRegistry`. Guards the slow-path forward in
    /// `send_to_replica` against silent payload loss when no slot exists.
    #[compio::test]
    async fn replica_try_send_or_return_returns_msg_when_slot_missing() {
        let reg = ReplicaRegistry::new();
        let msg = make_bus_msg();
        let original_len = msg.total_len();

        let outcome = reg.try_send_or_return(7u8, msg);
        let returned = outcome.expect_err("missing slot should return msg");
        assert_eq!(returned.total_len(), original_len);
    }

    /// End-to-end registry seam: install entry + slot, route, fire, await.
    #[compio::test]
    async fn in_process_slot_receives_fired_reply() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        let instance = reg.insert_in_process(1u8).expect("fresh key");

        let (guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("slot installs");
        let msg = match reg.try_send_to_instance(1u8, instance, make_bus_msg()) {
            ReplyRoute::InProcess(msg) => msg,
            other @ (ReplyRoute::Delivered(_) | ReplyRoute::NoSlot(_) | ReplyRoute::Stalled) => {
                panic!("expected InProcess route, got {other:?}")
            }
        };
        reg.fire_in_process(1u8, 42, msg).expect("waiter present");

        let received = reply_rx.await.expect("reply delivered");
        assert_eq!(received.total_len(), HEADER_SIZE);
        drop(guard);
        assert!(reg.contains(1u8), "guard drop must not remove the entry");
    }

    #[compio::test]
    async fn insert_in_process_duplicate_key_returns_none() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        assert!(reg.insert_in_process(1u8).is_some());
        assert!(reg.insert_in_process(1u8).is_none());
        assert_eq!(reg.len(), 1);
    }

    #[compio::test]
    async fn install_reply_slot_rejects_missing_and_socket_entries() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        assert_eq!(
            reg.install_reply_slot(1u8, 1).unwrap_err(),
            ReplySlotError::EntryNotFound
        );

        let (_shutdown, token) = Shutdown::new();
        let (tx, rx) = async_channel::bounded(8);
        reg.insert(
            1u8,
            tx,
            spawn_dummy_writer(rx),
            spawn_dummy_reader(token),
            dummy_conn_shutdown(),
        )
        .expect("socket insert ok");
        assert_eq!(
            reg.install_reply_slot(1u8, 1).unwrap_err(),
            ReplySlotError::NotInProcess
        );
    }

    /// Second install under a live request id must be rejected, and the
    /// first waiter must stay wired (the reply still reaches it).
    #[compio::test]
    async fn install_reply_slot_rejects_duplicate_request() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        reg.insert_in_process(1u8).expect("fresh key");

        let (_guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("first install");
        assert_eq!(
            reg.install_reply_slot(1u8, 42).unwrap_err(),
            ReplySlotError::DuplicateRequest
        );

        reg.fire_in_process(1u8, 42, make_bus_msg())
            .expect("first waiter still registered");
        assert_eq!(
            reply_rx.await.expect("reply delivered").total_len(),
            HEADER_SIZE
        );
    }

    /// Reply for a request id nobody waits on: handed back, no panic, and
    /// the unrelated slot stays registered.
    #[compio::test]
    async fn fire_in_process_unknown_request_returns_msg() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        reg.insert_in_process(1u8).expect("fresh key");
        let (_guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("slot installs");

        let msg = make_bus_msg();
        let original_len = msg.total_len();
        let returned = reg
            .fire_in_process(1u8, 7, msg)
            .expect_err("no waiter for request 7");
        assert_eq!(returned.total_len(), original_len);

        reg.fire_in_process(1u8, 42, make_bus_msg())
            .expect("slot 42 untouched");
        assert_eq!(
            reply_rx.await.expect("reply delivered").total_len(),
            HEADER_SIZE
        );
    }

    /// Timeout / cancellation path: dropping the guard removes the slot,
    /// cancels the receiver, and a later reply is shed as no-waiter.
    #[compio::test]
    async fn dropped_guard_removes_slot_and_cancels_receiver() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        reg.insert_in_process(1u8).expect("fresh key");

        let (guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("slot installs");
        drop(guard);

        assert!(reply_rx.await.is_err(), "sender dropped with the slot");
        assert!(
            reg.fire_in_process(1u8, 42, make_bus_msg()).is_err(),
            "late reply must be handed back, not delivered"
        );
        let (_guard, _reply_rx) = reg
            .install_reply_slot(1u8, 42)
            .expect("request id reusable after guard drop");
    }

    /// After the reply fired the slot is gone; the guard's drop is a no-op
    /// and the request id becomes reusable.
    #[compio::test]
    async fn guard_drop_is_noop_after_reply_fired() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        reg.insert_in_process(1u8).expect("fresh key");

        let (guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("slot installs");
        reg.fire_in_process(1u8, 42, make_bus_msg())
            .expect("waiter present");
        drop(guard);

        assert_eq!(
            reply_rx.await.expect("reply delivered").total_len(),
            HEADER_SIZE
        );
        let (_guard, _reply_rx) = reg
            .install_reply_slot(1u8, 42)
            .expect("request id reusable after fire + drop");
    }

    /// Entry teardown with a pending waiter: the receiver resolves
    /// `Canceled` instead of hanging, and the stale guard's later drop
    /// must not disturb a reinstalled entry's slot (token fence).
    #[compio::test]
    async fn entry_teardown_cancels_pending_receiver_and_fences_stale_guard() {
        let reg: ConnectionRegistry<u8> = ConnectionRegistry::new();
        reg.insert_in_process(1u8).expect("fresh key");
        let (stale_guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("slot installs");

        assert!(reg.remove(1u8));
        assert!(reply_rx.await.is_err(), "teardown cancels pending waiter");

        reg.insert_in_process(1u8)
            .expect("reinstall after teardown");
        let (_guard, reply_rx) = reg.install_reply_slot(1u8, 42).expect("slot installs");
        drop(stale_guard);
        reg.fire_in_process(1u8, 42, make_bus_msg())
            .expect("stale guard must not evict the new slot");
        assert_eq!(
            reply_rx.await.expect("reply delivered").total_len(),
            HEADER_SIZE
        );
    }
}
