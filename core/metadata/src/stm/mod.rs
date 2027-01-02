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

/// Release activation state, frozen participants and barrier receipts.
pub mod activation;
pub mod authz;
pub mod cluster;
pub mod consumer_group;
pub mod id_slab;
/// Validated install of a migrated catalog at the source cluster's ids.
pub mod import;
pub mod lifecycle;
pub mod migration;
pub mod mux;
pub mod partition_directory;
pub mod placement_operation;
pub mod result;
pub mod retention_floor;
pub mod segment;
pub mod shadow;
pub mod snapshot;
pub mod stamped_slab;
pub mod store_duties;
pub mod stream;
pub mod user;
/// Install of migrated users at their ids.
pub mod user_import;
pub mod walk;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::{PrepareHeader, WireEncode};
use iggy_common::Either;
use left_right::{Absorb, ReadHandle, ReadHandleFactory, WriteHandle};
use std::cell::Cell;
use std::cell::UnsafeCell;
use std::sync::Arc;

pub use left_right::ReadHandleFactory as LeftRightFactory;

/// Identity of the committed operation driving a metadata transition.
/// The Streams revision is an incarnation counter and cannot replace `metadata_op`.
#[derive(Debug, Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub struct ApplyContext {
    /// The op of the committed prepare: its position in the metadata log.
    pub metadata_op: u64,
    /// Checksum of the committed prepare, used to identify a metadata barrier.
    #[serde(skip)]
    pub prepare_checksum: u128,
    /// The client that sent the request, copied from the prepare.
    pub client_id: u128,
    /// The Register commit of the client's session. Zero for a registration
    /// and for an operation that the server sent.
    pub session: u64,
    /// The request number of the client, copied from the prepare.
    pub request: u64,
    /// The acting user, copied from the prepare.
    pub user_id: u32,
}

impl From<&PrepareHeader> for ApplyContext {
    fn from(header: &PrepareHeader) -> Self {
        Self {
            metadata_op: header.op,
            prepare_checksum: header.checksum,
            client_id: header.client,
            session: header.session,
            request: header.request,
            user_id: header.user_id,
        }
    }
}

pub(crate) struct WriteCell<T, O>
where
    T: Absorb<O>,
{
    inner: UnsafeCell<WriteHandle<T, O>>,
}

impl<T, O> std::fmt::Debug for WriteCell<T, O>
where
    T: Absorb<O>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteCell").finish_non_exhaustive()
    }
}

impl<T, O> WriteCell<T, O>
where
    T: Absorb<O>,
{
    pub const fn new(write: WriteHandle<T, O>) -> Self {
        Self {
            inner: UnsafeCell::new(write),
        }
    }

    /// # Panics
    /// Panics if the inner `UnsafeCell` pointer is null (should never happen
    /// unless the writer was not properly initialized).
    pub fn apply(&self, cmd: O) {
        self.apply_all(std::iter::once(cmd));
    }

    /// Applies `cmds` in order and publishes once, so readers see all of them
    /// or none.
    ///
    /// # Panics
    /// Panics if the inner `UnsafeCell` pointer is null (should never happen
    /// unless the writer was not properly initialized).
    pub fn apply_all(&self, cmds: impl IntoIterator<Item = O>) {
        #[expect(
            unsafe_code,
            reason = "`UnsafeCell` makes a `WriteCell` `!Sync`, so no two threads call this at \
                      once, and no call re-enters it while the handle lives: a handler gets \
                      only the state, and every caller passes an array or `iter::once`, never \
                      an iterator that applies to the same state"
        )]
        #[expect(
            clippy::expect_used,
            reason = "`UnsafeCell::get` points at the owned handle, so it is never null"
        )]
        let hdl = unsafe {
            self.inner
                .get()
                .as_mut()
                .expect("[apply]: called on uninit writer")
        };
        hdl.extend(cmds);
        let _: &mut WriteHandle<T, O> = hdl.publish();
    }
}

/// Parses type-erased input into a command. Macro-generated.
/// Returns:
/// - `Ok(Either::Left(cmd))` if applicable
/// - `Ok(Either::Right(input))` to pass ownership back
/// - `Err(error)` for malformed payload/parse errors
pub trait Command {
    /// The command that an input of this state parses into.
    type Cmd;
    /// The type-erased input, a committed prepare.
    type Input;
    /// The error of an input of this state that does not parse.
    type Error;

    /// Parse `input` into a command of this state, or hand it back when it
    /// names an operation of another state.
    ///
    /// # Errors
    ///
    /// Returns an error when `input` names an operation of this state and its
    /// body does not decode.
    fn parse(input: Self::Input) -> Result<Either<Self::Cmd, Self::Input>, Self::Error>;
}

/// Per-command handler for a given state type.
///
/// Each command implements it for the state it mutates, returning an
/// [`ApplyReply`](result::ApplyReply): a `code` (0 = success) plus the typed reply `body` to thread
/// into the Reply message.
///
/// Apply MUST be deterministic across replicas: both left/right buffers recompute
/// it independently and must agree. So `timestamp` (the primary's stamp from the
/// enclosing `PrepareHeader`, replicated to every replica) is the only wall-clock
/// source a handler may record, never `IggyTimestamp::now()`; and the result
/// `code` must be a pure function of `(state, command)`, never of clocks or
/// allocator reads.
pub trait StateHandler {
    /// The state that the command changes.
    type State;
    /// Apply this command to `state` and return its reply. `timestamp` is the
    /// stamp of the primary, as the trait doc says.
    fn apply(
        &self,
        state: &mut Self::State,
        timestamp: iggy_common::IggyTimestamp,
    ) -> result::ApplyReply;
}

/// The left-right pair of one state machine on one thread: the read handle,
/// and the write handle on the owning shard. A reader built by
/// [`Self::from_factory`] holds no write handle.
#[derive(Debug)]
pub struct LeftRight<T, C>
where
    T: Absorb<C>,
{
    write: Option<WriteCell<T, C>>,
    read: Arc<ReadHandle<T>>,
}

impl<T, C> LeftRight<T, C>
where
    T: Absorb<C>,
{
    /// # Panics
    /// Panics when the write handle of this state was dropped, as
    /// `ReadHandle::enter` returns `None` then.
    #[expect(
        clippy::expect_used,
        reason = "`enter` fails only once the write handle of this state is dropped. A writer \
                  holds its own, and the server keeps the writer of shard 0 until the reader \
                  shards exit (`PeerExitWait`) or the shutdown deadline passes"
    )]
    pub fn read<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&T) -> R,
    {
        let guard = self.read.enter().expect("read handle should be accessible");
        f(&*guard)
    }

    /// Produce a `Send + Sync` factory that can mint additional [`ReadHandle`]s
    /// on other threads. Use this to share the read side across compio shard
    /// runtimes without sharing the (`!Sync`) [`ReadHandle`] itself.
    #[must_use]
    pub fn factory(&self) -> ReadHandleFactory<T> {
        self.read.factory()
    }

    /// Build a reader-only [`LeftRight`] from a factory minted on the owning
    /// thread. The new [`ReadHandle`] is materialised here (the caller's
    /// thread), keeping the `!Sync` discipline local. `write` stays `None`,
    /// so [`Self::try_apply`] returns
    /// [`ApplyOnReaderError::ReaderOnly`] instead of mutating state if the
    /// routing layer ever dispatches a write to this instance.
    ///
    /// Takes the factory by value so the constructor reads as ownership
    /// transfer from the owning shard to the peer-shard reader.
    #[must_use]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "the factory moves from the owning shard to this reader, as the doc says"
    )]
    pub fn from_factory(factory: ReadHandleFactory<T>) -> Self {
        Self {
            write: None,
            read: Arc::new(factory.handle()),
        }
    }
}

/// Error returned by [`LeftRight::try_apply`] when invoked on a
/// reader-only instance built via [`LeftRight::from_factory`].
///
/// A reader-only [`LeftRight`] holds no `WriteCell` (`write` is `None`)
/// because peer shards rebuild their state machine from a
/// [`ReadHandleFactory`] minted on the owning shard. Hitting this error
/// means the routing layer dispatched a write to a non-owner shard,
/// which is a programming error - the namespace-to-shard mapping owns
/// the invariant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ApplyOnReaderError {
    /// `try_apply` was called on a reader-only [`LeftRight`] (no write
    /// handle). The command was not applied; state is unchanged.
    ReaderOnly,
}

impl std::fmt::Display for ApplyOnReaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReaderOnly => f.write_str(
                "apply invoked on reader-only LeftRight (no write handle on this shard)",
            ),
        }
    }
}

impl std::error::Error for ApplyOnReaderError {}

impl<T> From<T> for LeftRight<T, <T as Command>::Cmd>
where
    T: Absorb<<T as Command>::Cmd> + Clone + Command,
{
    fn from(inner: T) -> Self {
        let (write, read) = {
            let (w, r) = left_right::new_from_empty(inner);
            (WriteCell::new(w).into(), r.into())
        };
        Self { write, read }
    }
}

impl<T> LeftRight<T, <T as Command>::Cmd>
where
    T: Absorb<<T as Command>::Cmd> + Clone + Command,
{
    /// Apply `cmd` to the underlying writer.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyOnReaderError::ReaderOnly`] when invoked on an
    /// instance built via [`Self::from_factory`] (peer-shard reader). The
    /// command is dropped without mutating state - the caller is the
    /// routing layer and the invariant violation must be surfaced, not
    /// hidden behind a panic.
    pub fn try_apply(&self, cmd: <T as Command>::Cmd) -> Result<(), ApplyOnReaderError> {
        let cell = self.write.as_ref().ok_or(ApplyOnReaderError::ReaderOnly)?;
        cell.apply(cmd);
        Ok(())
    }

    /// Apply `cmds` in order with one publish, so readers see all of them or
    /// none.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyOnReaderError::ReaderOnly`] like [`Self::try_apply`],
    /// with no command applied.
    pub fn try_apply_all(
        &self,
        cmds: impl IntoIterator<Item = <T as Command>::Cmd>,
    ) -> Result<(), ApplyOnReaderError> {
        let cell = self.write.as_ref().ok_or(ApplyOnReaderError::ReaderOnly)?;
        cell.apply_all(cmds);
        Ok(())
    }
}

/// Public interface for state handlers.
pub trait State {
    /// The reply of an applied command.
    type Output;
    /// The type-erased input, a committed prepare.
    type Input;
    /// The error of an input of this state that it cannot apply.
    type Error;

    /// Apply `input` when it names an operation of this state, or hand it
    /// back.
    ///
    /// # Errors
    ///
    /// Returns an error when the body of an input of this state does not
    /// decode, and when this instance only reads.
    fn apply(&self, input: Self::Input) -> Result<Either<Self::Output, Self::Input>, Self::Error>;
}

/// A state machine that applies committed prepares: one state, or a mux of
/// several.
pub trait StateMachine {
    /// The type-erased input, a committed prepare.
    type Input;
    /// The reply of an applied input.
    type Output;
    /// The error of an input that its state cannot apply.
    type Error;
    /// Apply `input` to the state that owns its operation.
    ///
    /// # Errors
    ///
    /// Returns the error of that state, see [`State::apply`].
    fn update(&self, input: Self::Input) -> Result<Self::Output, Self::Error>;
}

/// How many assignments fit after the unassigned body. The member lists
/// share a single width byte. Even the empty prepare must fit the frame.
pub(crate) fn partitions_per_prepare(
    unassigned: &impl WireEncode,
    members: usize,
    frame_limit: usize,
) -> Option<usize> {
    let remaining =
        frame_limit.checked_sub(size_of::<PrepareHeader>() + unassigned.encoded_size())?;
    let width_byte = usize::from(members > 0);
    let per_partition = CreatedPartitionAssignment::ENCODED_SIZE + members;
    Some(remaining.saturating_sub(width_byte) / per_partition)
}

/// Hands out the consensus group ids of new partitions, each above every id
/// that it saw committed or handed out.
#[derive(Debug)]
pub struct ConsensusGroupAllocator {
    highest: Cell<u64>,
}

impl ConsensusGroupAllocator {
    #[must_use]
    pub(crate) const fn new(initial_highest: u64) -> Self {
        Self {
            highest: Cell::new(initial_highest),
        }
    }

    /// The highest id that the allocator saw or handed out.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn highest(&self) -> u64 {
        self.highest.get()
    }

    pub(crate) fn observe(&self, assigned: u64) {
        if assigned > self.highest.get() {
            self.highest.set(assigned);
        }
    }

    #[must_use]
    ///
    /// # Panics
    /// Panics if allocating `count` more group IDs would overflow `u64`.
    #[expect(
        clippy::expect_used,
        reason = "this is the only product code that makes a consensus group id, one above \
                  the highest id that the allocator saw or that committed state holds, so \
                  `u64` runs out only after 2^64 partition creates or on an id that no \
                  allocator made"
    )]
    pub fn allocate_many(&self, count: usize) -> Vec<u64> {
        let mut allocated = Vec::with_capacity(count);
        let mut current = self.highest.get();
        for _ in 0..count {
            current = current.checked_add(1).expect("consensus group id overflow");
            allocated.push(current);
        }
        self.highest.set(current);
        allocated
    }
}

/// Generates the state's inner struct and wrapper type.
///
/// # Generated items
/// - `{$state}Inner` struct with the specified fields (the data), plus a
///   `pub(crate) last_result`
/// - `$state` wrapper struct (contains `LeftRight` storage)
/// - `From<LeftRight<...>>` impl for `$state`
/// - `From<{$state}Inner>` impl for `$state`
///
/// Each field carries its own visibility, written as in a struct definition.
/// Declare a field `pub(crate)` when other crates must reach it only through
/// this crate's accessors, such as a name-to-id index behind a resolver: a
/// `pub` index lets another crate write it or fork the resolver.
///
/// The command enum, parsing, dispatch, and Absorb impl are generated
/// by `collect_handlers!` separately, keeping state definition decoupled
/// from the set of operations.
#[macro_export]
macro_rules! define_state {
    (
        $state:ident {
            $($(#[$field_meta:meta])* $field_vis:vis $field_name:ident : $field_type:ty),* $(,)?
        }
    ) => {
        paste::paste! {
            #[doc = "The data of the `" $state "` state machine. Left-right keeps two copies of it, and each command applies to both."]
            #[derive(Debug, Clone, Default)]
            pub struct [<$state Inner>] {
                $(
                    $(#[$field_meta])*
                    $field_vis $field_name: $field_type,
                )*
                pub(crate) installed_snapshot_op: u64,
                pub(crate) last_result: Option<$crate::stm::result::ApplyReply>,
                pub(crate) apply_context: $crate::stm::ApplyContext,
            }

            impl [<$state Inner>] {
                /// An empty state, the same as its `Default`.
                pub fn new() -> Self {
                    Self::default()
                }
            }

            #[doc = "The `" $state "` state machine over a left-right pair of `" $state "Inner`. A writer applies commands, and a reader built with `from_factory` only reads."]
            #[derive(Debug)]
            pub struct $state {
                inner: $crate::stm::LeftRight<[<$state Inner>], [<$state Command>]>,
            }

            impl From<$crate::stm::LeftRight<[<$state Inner>], [<$state Command>]>> for $state {
                fn from(inner: $crate::stm::LeftRight<[<$state Inner>], [<$state Command>]>) -> Self {
                    Self { inner }
                }
            }

            impl From<[<$state Inner>]> for $state {
                fn from(inner: [<$state Inner>]) -> Self {
                    let left_right: $crate::stm::LeftRight<[<$state Inner>], [<$state Command>]> = inner.into();
                    left_right.into()
                }
            }

            impl Default for $state {
                fn default() -> Self {
                    [<$state Inner>]::new().into()
                }
            }

            impl $state {
                /// Mint a `Send + Sync` `ReadHandleFactory` for this state.
                /// Allows the read side to be carried across shard threads
                /// without sharing the underlying `!Sync` `ReadHandle`.
                #[must_use]
                pub fn factory(&self) -> $crate::stm::LeftRightFactory<[<$state Inner>]> {
                    self.inner.factory()
                }

                /// Construct a reader-only state wrapper from a factory minted
                /// by the writer-side shard. The thread that calls this owns
                /// the resulting `ReadHandle`; calling `apply` on the
                /// returned wrapper panics because `write` is `None`.
                #[must_use]
                pub fn from_factory(
                    factory: $crate::stm::LeftRightFactory<[<$state Inner>]>,
                ) -> Self {
                    Self {
                        inner: $crate::stm::LeftRight::from_factory(factory),
                    }
                }

                /// The change records of the command applied last.
                pub(crate) fn last_changes(&self) -> Vec<$crate::change_log::AppliedChange> {
                    self.inner.read(|state| {
                        state
                            .last_result
                            .as_ref()
                            .map(|reply| reply.changes.clone())
                            .unwrap_or_default()
                    })
                }
            }

            impl $crate::stm::mux::WithFactory for $state {
                type Bundle = $crate::stm::LeftRightFactory<[<$state Inner>]>;

                fn factory_bundle(&self) -> Self::Bundle {
                    self.factory()
                }

                fn from_factory_bundle(bundle: Self::Bundle) -> Self {
                    Self::from_factory(bundle)
                }
            }
        }
    };
}

/// Generates the command enum, parsing, dispatch, State, and Absorb for a state type.
///
/// # Generated items
/// - `{$state}Command` enum with one variant per operation
/// - `Command` impl for `{$state}Inner` (parses `Message<PrepareHeader>`)
/// - `{$state}Inner::dispatch()` method (routes each variant to `StateHandler::apply()`)
/// - `State` impl for `$state` wrapper
/// - `Absorb<{$state}Command>` impl for `{$state}Inner`
///
/// # Requirements
/// Each listed operation must have a corresponding `{Operation}Request` wire type
/// that implements `WireDecode` and `StateHandler<State = {$state}Inner>`.
/// Internal commands only implement `StateHandler` and are never decoded from wire data.
#[macro_export]
macro_rules! collect_handlers {
    (
        $state:ident {
            $($operation:ident),* $(,)?
        }
        $(internal { $($internal:ident),* $(,)? })?
    ) => {
        paste::paste! {
            #[doc = "A command of the `" $state "` state machine. Each variant but `RestoreSnapshot` holds its request, the timestamp that the apply records and the context of the committed op."]
            #[derive(Debug, Clone)]
            pub enum [<$state Command>] {
                $(
                    #[doc = "The committed `" $operation "` operation."]
                    $operation([<$operation Request>], ::iggy_common::IggyTimestamp, $crate::stm::ApplyContext),
                )*
                $($(
                    #[doc = "The internal `" $internal "` command, which a replica builds and applies itself. No prepare parses into it."]
                    $internal([<$internal Request>], ::iggy_common::IggyTimestamp, $crate::stm::ApplyContext),
                )*)?
                /// Replace the whole state from a snapshot section, in place.
                /// Never parsed off the wire (state transfer installs it via
                /// `RestoreSnapshotInPlace`); absorbed on both left-right
                /// buffers like any op, which is what makes an in-place
                /// restore sound under the double-apply contract.
                RestoreSnapshot(Box<[<$state Snapshot>]>, u64),
            }

            impl $crate::stm::Command for [<$state Inner>] {
                type Cmd = [<$state Command>];
                type Input = ::server_common::Message<::iggy_binary_protocol::PrepareHeader>;
                type Error = ::iggy_common::IggyError;

                fn parse(input: Self::Input) -> Result<::iggy_common::Either<Self::Cmd, Self::Input>, Self::Error> {
                    use ::iggy_binary_protocol::WireDecode;
                    use ::iggy_common::Either;
                    use ::iggy_binary_protocol::Operation;

                    // Both scalars copied out of one header read. `header()`
                    // re-validates the bit pattern on each call, and the borrow has
                    // to end before the pass-through arm can move `input` on.
                    let (operation, timestamp, context) = {
                        let header = input.header();
                        (header.operation, header.timestamp, $crate::stm::ApplyContext::from(header))
                    };

                    match operation {
                        $(
                            Operation::$operation => {
                                // Decoded straight off the backing buffer. Every field a
                                // request keeps is owned, so nothing borrows past this
                                // call and the body never needs a copy of its own.
                                let cmd = [<$operation Request>]::decode_from(input.body())
                                    .map_err(|_| ::iggy_common::IggyError::InvalidCommand)?;
                                let ts = ::iggy_common::IggyTimestamp::from(timestamp);
                                Ok(Either::Left([<$state Command>]::$operation(cmd, ts, context)))
                            },
                        )*
                        _ => Ok(Either::Right(input)),
                    }
                }
            }

            impl [<$state Inner>] {
                fn dispatch(&mut self, cmd: &[<$state Command>]) {
                    self.last_result = Some(match cmd {
                        $(
                            [<$state Command>]::$operation(payload, ts, context) => {
                                self.apply_context = *context;
                                $crate::stm::StateHandler::apply(payload, self, *ts)
                            },
                        )*
                        $($(
                            [<$state Command>]::$internal(payload, ts, context) => {
                                self.apply_context = *context;
                                $crate::stm::StateHandler::apply(payload, self, *ts)
                            },
                        )*)?
                        [<$state Command>]::RestoreSnapshot(snapshot, op) => {
                            self.restore_in_place(snapshot.as_ref().clone());
                            self.installed_snapshot_op = *op;
                            $crate::stm::result::ApplyReply::default()
                        },
                    });
                }
            }

            impl $crate::stm::State for $state {
                type Input = <[<$state Inner>] as $crate::stm::Command>::Input;
                type Output = $crate::stm::result::ApplyReply;
                type Error = <[<$state Inner>] as $crate::stm::Command>::Error;

                fn apply(&self, input: Self::Input) -> Result<::iggy_common::Either<Self::Output, Self::Input>, Self::Error> {
                    use ::iggy_common::Either;

                    match <[<$state Inner>] as $crate::stm::Command>::parse(input)? {
                        Either::Left(cmd) => {
                            self.inner.try_apply(cmd).map_err(|err| {
                                ::tracing::error!(
                                    state = stringify!($state),
                                    "metadata write dispatched to reader-only \
                                     state machine: {err}; the routing layer must \
                                     own namespace-to-shard mapping for this state"
                                );
                                ::iggy_common::IggyError::InvalidConfiguration
                            })?;
                            let result = self.inner.read(|state| {
                                state.last_result.clone().unwrap_or_default()
                            });
                            Ok(Either::Left(result))
                        }
                        Either::Right(input) => {
                            Ok(Either::Right(input))
                        }
                    }
                }
            }

            impl left_right::Absorb<[<$state Command>]> for [<$state Inner>] {
                fn absorb_first(&mut self, cmd: &mut [<$state Command>], _other: &Self) {
                    self.dispatch(cmd);
                }

                fn absorb_second(&mut self, cmd: [<$state Command>], _other: &Self) {
                    self.dispatch(&cmd);
                }

                fn sync_with(&mut self, first: &Self) {
                    *self = first.clone();
                }
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use left_right::Absorb;
    use std::cell::RefCell;
    use std::rc::Rc;

    #[derive(Debug, Default, Clone)]
    struct Counter(u64);

    #[derive(Debug, Clone, Copy)]
    enum CounterCmd {
        Inc,
    }

    impl Absorb<CounterCmd> for Counter {
        fn absorb_first(&mut self, _cmd: &mut CounterCmd, _other: &Self) {
            self.0 += 1;
        }

        fn absorb_second(&mut self, _cmd: CounterCmd, _other: &Self) {
            self.0 += 1;
        }

        fn sync_with(&mut self, first: &Self) {
            *self = first.clone();
        }
    }

    impl Command for Counter {
        type Cmd = CounterCmd;
        type Input = ();
        type Error = ();

        fn parse(_input: Self::Input) -> Result<Either<Self::Cmd, Self::Input>, Self::Error> {
            Ok(Either::Left(CounterCmd::Inc))
        }
    }

    #[test]
    fn try_apply_on_writer_mutates_state() {
        let lr: LeftRight<Counter, CounterCmd> = Counter::default().into();
        lr.try_apply(CounterCmd::Inc)
            .expect("writer must accept apply");
        assert_eq!(lr.read(|c| c.0), 1);
    }

    #[test]
    fn try_apply_on_reader_returns_reader_only_error() {
        // Reader-only LeftRight (built from a factory minted on the writer)
        // must surface `ApplyOnReaderError::ReaderOnly` instead of mutating
        // state or panicking - the routing layer is the only caller and the
        // invariant violation has to be visible to it.
        let writer: LeftRight<Counter, CounterCmd> = Counter::default().into();
        let reader = LeftRight::<Counter, CounterCmd>::from_factory(writer.factory());
        let err = reader
            .try_apply(CounterCmd::Inc)
            .expect_err("reader-only instance must reject try_apply");
        assert_eq!(err, ApplyOnReaderError::ReaderOnly);
        assert_eq!(
            reader.read(|c| c.0),
            0,
            "reader state must be unchanged after a rejected try_apply"
        );
    }

    /// `absorb_first` gets the copy that readers see, so each first absorb
    /// logs how many commands readers saw then. Both copies share the log.
    #[derive(Debug, Default, Clone)]
    struct PublishProbe {
        applied: u64,
        visible_at_absorb: Rc<RefCell<Vec<u64>>>,
    }

    impl Absorb<CounterCmd> for PublishProbe {
        fn absorb_first(&mut self, _cmd: &mut CounterCmd, other: &Self) {
            self.visible_at_absorb.borrow_mut().push(other.applied);
            self.applied += 1;
        }

        fn absorb_second(&mut self, _cmd: CounterCmd, _other: &Self) {
            self.applied += 1;
        }

        fn sync_with(&mut self, first: &Self) {
            *self = first.clone();
        }
    }

    impl Command for PublishProbe {
        type Cmd = CounterCmd;
        type Input = ();
        type Error = ();

        fn parse(_input: Self::Input) -> Result<Either<Self::Cmd, Self::Input>, Self::Error> {
            Ok(Either::Left(CounterCmd::Inc))
        }
    }

    #[test]
    fn given_two_commands_when_applied_together_should_publish_them_at_once() {
        let lr: LeftRight<PublishProbe, CounterCmd> = PublishProbe::default().into();
        // Until its first publish, left-right absorbs in place, past `absorb_first`.
        lr.try_apply(CounterCmd::Inc)
            .expect("writer must accept apply");
        lr.try_apply_all([CounterCmd::Inc, CounterCmd::Inc])
            .expect("writer must accept apply");
        let visible_at_absorb = lr.read(|probe| Rc::clone(&probe.visible_at_absorb));
        assert_eq!(
            *visible_at_absorb.borrow(),
            [1, 1],
            "readers must see no command of the batch before all of them apply"
        );
        assert_eq!(lr.read(|probe| probe.applied), 3);
    }

    #[test]
    fn given_a_writer_and_a_reader_when_formatting_should_show_which_holds_the_write_handle() {
        let writer: LeftRight<Counter, CounterCmd> = Counter::default().into();
        let reader = LeftRight::<Counter, CounterCmd>::from_factory(writer.factory());

        assert!(format!("{writer:?}").contains("WriteCell"), "{writer:?}");
        assert!(!format!("{reader:?}").contains("WriteCell"), "{reader:?}");
        let refusal = reader.try_apply(CounterCmd::Inc).unwrap_err().to_string();
        assert!(refusal.contains("reader-only"), "{refusal}");
    }

    #[test]
    fn given_observed_ids_when_allocating_should_hand_out_only_ids_above_every_one_seen() {
        let allocator = ConsensusGroupAllocator::new(5);
        assert_eq!(allocator.highest(), 5);

        allocator.observe(7);
        allocator.observe(6);
        assert_eq!(allocator.highest(), 7, "a lower id must not lower the mark");
        assert_eq!(allocator.allocate_many(2), [8, 9]);
        assert_eq!(allocator.highest(), 9);
    }
}
