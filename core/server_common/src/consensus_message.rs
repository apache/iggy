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

use crate::iobuf::{Frozen, Owned};
use crate::sharding::METADATA_GROUP;
use aligned_vec::{AVec, ConstAlign};
use futures::channel::oneshot;
use iggy_binary_protocol::{
    ActivationReadinessHeader, Command, CommitHeader, CommitReplyHeader, ConsensusError,
    ConsensusHeader, ConsumerSessionHeartbeatHeader, DoViewChangeHeader, ForwardCompletionHeader,
    ForwardLogoutHeader, ForwardLogoutResultHeader, ForwardRegisterHeader,
    ForwardRegisterResultHeader, GenericHeader, HEADER_SIZE, Operation, PrepareHeader,
    PrepareOkHeader, PrepareProgressHeader, PrimaryRebalanceHeader, RepairPrepareHeader,
    RepairRangeReplyHeader, RequestHeader, RequestPreparesHeader, RequestStartViewHeader,
    RequestStateChunkHeader, RequestStateTransferHeader, RoutedRequestHeader, SegmentDeleteHeader,
    StartViewChangeHeader, StartViewHeader, StateChunkHeader, StateTransferTargetHeader,
    frame_checksum_bytes, prepare_identity_checksum_bytes,
};
use smallvec::SmallVec;
use std::sync::{Arc, Mutex};
use std::{
    marker::PhantomData,
    mem::{offset_of, size_of},
};

/// Alignment of every consensus frame buffer, in bytes: one 4 KiB page.
pub const MESSAGE_ALIGN: usize = 4096;

/// Fragment list behind a [`ResponseBacking`].
///
/// Inline for the single-buffer
/// frame every reply but a poll is, so the per-connection mailboxes and the
/// inter-shard reply lane stay one word wider than a bare [`Frozen`]; a
/// vectored poll reply spills its fragment table to the heap once.
pub type ResponseFragments = SmallVec<[Frozen<MESSAGE_ALIGN>; 1]>;

/// The bytes behind a [`Message`]: one owned buffer for a request, or a list
/// of frozen fragments for a response.
pub trait MessageBacking<H>
where
    H: ConsensusHeader,
{
    /// The typed header at the front of the frame.
    fn header(&self) -> &H;
    /// The bytes that hold the header: the whole buffer, or the first
    /// fragment.
    fn header_storage(&self) -> &[u8];
    /// The length of the frame in bytes, over all fragments.
    fn total_len(&self) -> usize;
}

/// Marks a backing of one owned, writable buffer.
pub trait RequestBackingKind {}
/// Marks a backing of frozen fragments written back to back.
pub trait ResponseBackingKind {}

/// A backing whose bytes are one slice, readable and writable.
pub trait MutableBacking<H>: MessageBacking<H> + RequestBackingKind
where
    H: ConsensusHeader,
{
    /// The bytes of the frame.
    fn as_slice(&self) -> &[u8];
    /// The bytes of the frame, writable.
    fn as_mut_slice(&mut self) -> &mut [u8];
}

mod sealed {
    pub trait Sealed {}
}

/// A backing of frozen fragments that a vectored write sends back to back.
/// Only [`ResponseBacking`] implements it.
pub trait FragmentedBacking<H>: MessageBacking<H> + ResponseBackingKind + sealed::Sealed
where
    H: ConsensusHeader,
{
    /// The fragments, in wire order.
    fn fragments(&self) -> &[Frozen<MESSAGE_ALIGN>];
}

impl sealed::Sealed for ResponseBacking {}

/// The backing of a received or built frame: one owned, aligned buffer.
#[derive(Debug, Clone)]
pub struct RequestBacking {
    owned: Owned<MESSAGE_ALIGN>,
}

/// An outbound frame as a list of buffers written back to back: the wire bytes
/// are the concatenation of `fragments`. Never empty; the first fragment holds
/// the whole frame header.
#[derive(Debug, Clone)]
pub struct ResponseBacking {
    fragments: ResponseFragments,
    write_receipt: Option<WriteReceipt>,
}

/// Completed by the transport only after the whole frame is written and flushed.
/// Dropping every copy without completion cancels the observer.
#[derive(Debug, Clone)]
pub struct WriteReceipt(Arc<Mutex<Option<oneshot::Sender<()>>>>);

impl WriteReceipt {
    #[expect(
        clippy::significant_drop_in_scrutinee,
        reason = "the guard lives through the `send`, and taking the sender out first would \
                  release the lock earlier, which changes the lock scope"
    )]
    #[expect(
        clippy::let_underscore_must_use,
        clippy::let_underscore_untyped,
        reason = "the send fails only when the observer stopped waiting, and the result drops \
                  at the end of the statement, still under the lock"
    )]
    pub fn complete(self) {
        if let Some(sender) = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = sender.send(());
        }
    }
}

impl RequestBackingKind for RequestBacking {}
impl ResponseBackingKind for ResponseBacking {}

impl ResponseBacking {
    /// Attaches a receipt that the transport completes once the whole frame is
    /// written and flushed. The returned receiver resolves then, or reports a
    /// cancellation if every copy of the receipt drops first.
    pub fn track_write(&mut self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        self.write_receipt = Some(WriteReceipt(Arc::new(Mutex::new(Some(sender)))));
        receiver
    }

    /// Takes the receipt that [`Self::track_write`] attached, for the
    /// transport to complete.
    pub const fn take_write_receipt(&mut self) -> Option<WriteReceipt> {
        self.write_receipt.take()
    }

    /// The fragment carrying the frame header.
    ///
    /// # Panics
    ///
    /// Panics only if the fragment list is empty, which construction refuses.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "every constructor puts at least one fragment in the list"
    )]
    pub fn first(&self) -> &Frozen<MESSAGE_ALIGN> {
        self.fragments
            .first()
            .expect("response backing is never empty")
    }

    /// The fragments, in wire order.
    #[must_use]
    pub fn fragments(&self) -> &[Frozen<MESSAGE_ALIGN>] {
        &self.fragments
    }

    /// The fragments, in wire order. A receipt that was not taken drops,
    /// which cancels its observer.
    #[must_use]
    pub fn into_fragments(self) -> ResponseFragments {
        self.fragments
    }

    /// The length of the frame in bytes, over all fragments.
    #[must_use]
    pub fn total_len(&self) -> usize {
        self.fragments.iter().map(Frozen::len).sum()
    }

    /// The frame as one buffer: the single fragment as is, or the fragments
    /// copied back to back. For writers whose record layer needs a contiguous
    /// payload (WebSocket frames, in-process reply decoding).
    #[must_use]
    pub fn into_contiguous(self) -> Frozen<MESSAGE_ALIGN> {
        match self.fragments.as_slice() {
            [single] => single.clone(),
            fragments => {
                let mut joined: AVec<u8, ConstAlign<MESSAGE_ALIGN>> =
                    AVec::with_capacity(MESSAGE_ALIGN, self.total_len());
                for fragment in fragments {
                    joined.extend_from_slice(fragment);
                }
                let mut frame = Frozen::from(Owned::from(joined));
                if let Some(permit) = self.first().permit() {
                    frame.hold_permit(Arc::clone(permit));
                }
                frame
            }
        }
    }
}

impl From<Frozen<MESSAGE_ALIGN>> for ResponseBacking {
    fn from(frozen: Frozen<MESSAGE_ALIGN>) -> Self {
        Self {
            fragments: smallvec::smallvec![frozen],
            write_receipt: None,
        }
    }
}

impl RequestBacking {
    fn into_owned(self) -> Owned<MESSAGE_ALIGN> {
        self.owned
    }

    fn into_frozen(self) -> Frozen<MESSAGE_ALIGN> {
        self.owned.into()
    }
}

impl<H> MessageBacking<H> for RequestBacking
where
    H: ConsensusHeader,
{
    #[expect(
        clippy::expect_used,
        reason = "a message is typed only after its header bytes passed the checked cast to `H`"
    )]
    fn header(&self) -> &H {
        let bytes = &self.owned.as_slice()[..size_of::<H>()];
        bytemuck::checked::try_from_bytes(bytes)
            .expect("header bytes must match the requested header type")
    }

    fn header_storage(&self) -> &[u8] {
        self.owned.as_slice()
    }

    fn total_len(&self) -> usize {
        self.owned.as_slice().len()
    }
}

impl<H> MutableBacking<H> for RequestBacking
where
    H: ConsensusHeader,
{
    fn as_slice(&self) -> &[u8] {
        self.owned.as_slice()
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        self.owned.as_mut_slice()
    }
}

impl<H> MessageBacking<H> for ResponseBacking
where
    H: ConsensusHeader,
{
    #[expect(
        clippy::expect_used,
        reason = "construction refuses an empty fragment list, and a message is typed only \
                  after its header bytes passed the checked cast to `H`"
    )]
    fn header(&self) -> &H {
        let first = self
            .fragments
            .first()
            .expect("response backing validated at construction time");
        let bytes = &first.as_slice()[..size_of::<H>()];
        bytemuck::checked::try_from_bytes(bytes)
            .expect("response header bytes must match the requested header type")
    }

    #[expect(
        clippy::expect_used,
        reason = "construction refuses an empty fragment list"
    )]
    fn header_storage(&self) -> &[u8] {
        self.fragments
            .first()
            .expect("response backing validated at construction time")
            .as_slice()
    }

    fn total_len(&self) -> usize {
        self.fragments.iter().map(Frozen::len).sum()
    }
}

impl<H> FragmentedBacking<H> for ResponseBacking
where
    H: ConsensusHeader,
{
    fn fragments(&self) -> &[Frozen<MESSAGE_ALIGN>] {
        &self.fragments
    }
}

/// A consensus frame with a typed header.
pub trait ConsensusMessage<H>
where
    H: ConsensusHeader,
{
    /// The typed header of the frame.
    fn header(&self) -> &H;
}

impl<H, B> ConsensusMessage<H> for Message<H, B>
where
    H: ConsensusHeader,
    B: MessageBacking<H>,
{
    fn header(&self) -> &H {
        self.backing.header()
    }
}

/// A consensus frame with a header of type `H`, in the backing `B`.
///
/// A frame parsed with `TryFrom` or [`Self::try_into_typed`] has a header that
/// passed the checks of `H`. [`Message::new`] builds a zeroed frame whose
/// header the caller stamps.
#[derive(Debug)]
#[repr(C)]
pub struct Message<H, B = RequestBacking> {
    backing: B,
    _marker: PhantomData<H>,
}

impl<H, B> Message<H, B>
where
    H: ConsensusHeader,
    B: MessageBacking<H>,
{
    /// The typed header of the frame.
    pub fn header(&self) -> &H {
        self.backing.header()
    }

    /// The length of the frame in bytes.
    pub fn total_len(&self) -> usize {
        self.backing.total_len()
    }

    /// The backing, without the type of the header.
    pub fn into_inner(self) -> B {
        self.backing
    }

    /// The same frame, typed by its [`GenericHeader`] only.
    pub fn into_generic(self) -> Message<GenericHeader, B>
    where
        B: MessageBacking<GenericHeader>,
    {
        Message {
            backing: self.backing,
            _marker: PhantomData,
        }
    }

    /// A view of the same frame, typed by its [`GenericHeader`] only.
    #[expect(
        unsafe_code,
        reason = "`Message` is `repr(C)` and `H` is only a `PhantomData` marker, so every \
                  `Message<_, B>` has the layout of `B` and the cast keeps the borrow"
    )]
    pub const fn as_generic(&self) -> &Message<GenericHeader, B>
    where
        B: MessageBacking<GenericHeader>,
    {
        unsafe { &*std::ptr::from_ref(self).cast::<Message<GenericHeader, B>>() }
    }

    /// # Errors
    ///
    /// Returns [`ConsensusError`] if the backing is too short for `T`, the
    /// command encoded in the generic header does not match `T::COMMAND`, or
    /// the typed header fails validation.
    pub fn try_into_typed<T>(self) -> Result<Message<T, B>, ConsensusError>
    where
        T: ConsensusHeader,
        B: MessageBacking<GenericHeader> + MessageBacking<T>,
    {
        if self.total_len() < size_of::<T>() {
            return Err(ConsensusError::InvalidCommand {
                expected: T::COMMAND,
                found: Command::Reserved,
            });
        }

        let generic = self.as_generic();
        if !T::accepts(generic.header().command) {
            return Err(ConsensusError::InvalidCommand {
                expected: T::COMMAND,
                found: generic.header().command,
            });
        }

        let bytes = <B as MessageBacking<T>>::header_storage(&self.backing);
        let typed = bytemuck::checked::try_from_bytes::<T>(&bytes[..size_of::<T>()])
            .map_err(|_| classify_failed_cast::<T>(bytes))?;
        // Before `validate`: a header that did not survive the link intact cannot
        // have any of its fields believed, and `validate` reads them.
        typed.verify_frame()?;
        typed.validate()?;

        Ok(Message {
            backing: self.backing,
            _marker: PhantomData,
        })
    }

    /// # Errors
    ///
    /// Returns [`ConsensusError`] if the backing is too short for `T`, the
    /// command encoded in the generic header does not match `T::COMMAND`, or
    /// the typed header fails validation.
    pub fn try_as_typed<T>(&self) -> Result<&Message<T, B>, ConsensusError>
    where
        T: ConsensusHeader,
        B: MessageBacking<GenericHeader> + MessageBacking<T>,
    {
        if self.total_len() < size_of::<T>() {
            return Err(ConsensusError::InvalidCommand {
                expected: T::COMMAND,
                found: Command::Reserved,
            });
        }

        let generic = self.as_generic();
        if !T::accepts(generic.header().command) {
            return Err(ConsensusError::InvalidCommand {
                expected: T::COMMAND,
                found: generic.header().command,
            });
        }

        let bytes = <B as MessageBacking<T>>::header_storage(&self.backing);
        let typed = bytemuck::checked::try_from_bytes::<T>(&bytes[..size_of::<T>()])
            .map_err(|_| classify_failed_cast::<T>(bytes))?;
        // Before `validate`: a header that did not survive the link intact cannot
        // have any of its fields believed, and `validate` reads them.
        typed.verify_frame()?;
        typed.validate()?;

        #[expect(
            unsafe_code,
            reason = "the header bytes passed the checks of `T` above, and every \
                      `Message<_, B>` has the layout of `B`, so the cast keeps the borrow"
        )]
        let typed_message = unsafe { &*std::ptr::from_ref(self).cast::<Message<T, B>>() };
        let _: &T = typed;
        Ok(typed_message)
    }

    /// Construct a typed `Message<H, B>` without re-validating the header.
    ///
    /// # Safety
    ///
    /// Caller must guarantee:
    /// * `backing.total_len() >= size_of::<H>()`.
    /// * Header bytes are a valid `H` bit pattern (`try_from_bytes` would succeed).
    /// * `H::validate` would return `Ok`.
    ///
    /// Prefer `try_into_typed::<H>()`. Only use when bytes already validated
    /// via another route (e.g. enclosing `MessageBag::try_from` dispatch).
    #[expect(
        unsafe_code,
        reason = "callers prove the header checks of `H` themselves, as the `# Safety` \
                  section lists"
    )]
    const unsafe fn from_backing_unchecked(backing: B) -> Self {
        Self {
            backing,
            _marker: PhantomData,
        }
    }
}

impl<H> Message<H>
where
    H: ConsensusHeader,
{
    /// # Panics
    ///
    /// Panics if `size` is smaller than `size_of::<H>()`.
    #[must_use]
    #[expect(
        unsafe_code,
        reason = "the assert keeps the zeroed buffer at least one header long, which is the \
                  bound that `from_backing_unchecked` needs; the caller stamps the header"
    )]
    pub fn new(size: usize) -> Self {
        assert!(
            size >= size_of::<H>(),
            "size must be at least header size ({})",
            size_of::<H>()
        );

        unsafe {
            Self::from_backing_unchecked(RequestBacking {
                owned: Owned::<MESSAGE_ALIGN>::zeroed(size),
            })
        }
    }

    /// The bytes of the frame.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        <RequestBacking as MutableBacking<H>>::as_slice(&self.backing)
    }

    /// The frame body: the bytes after the header, up to the header's `size`.
    /// Empty for a header-only frame.
    ///
    /// Borrowed from the backing buffer rather than copied out of it. A
    /// `WireDecode` parse takes `&[u8]` and keeps only the fields it decodes, so
    /// copying the body first buys nothing and costs a memcpy per frame on paths
    /// that run per replicated op (`metadata::stm`'s apply, `metadata::stm::authz`).
    ///
    /// # Panics
    /// If `size` does not span the header or overruns the buffer.
    /// [`TryFrom<Owned>`](Message::try_from) rejects both, so every received frame
    /// satisfies this; a buffer from [`Message::new`] must have its header stamped
    /// first.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        &self.as_slice()[size_of::<H>()..self.header().size() as usize]
    }

    /// The bytes of the frame, writable. A header changed here is not
    /// checked again.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        <RequestBacking as MutableBacking<H>>::as_mut_slice(&mut self.backing)
    }

    /// The bytes of the frame, writable, as [`Self::as_mut_slice`] gives them.
    pub fn prefix_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }

    /// # Panics
    ///
    /// Panics if re-validating the copied message unexpectedly fails.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the copy holds the bytes of a frame that already passed the same checks"
    )]
    pub fn deep_copy(&self) -> Self {
        Self::try_from(Owned::<MESSAGE_ALIGN>::copy_from_slice(self.as_slice()))
            .expect("deep copied request message must stay valid")
    }

    /// The buffer of the frame.
    #[must_use]
    pub fn into_owned(self) -> Owned<MESSAGE_ALIGN> {
        self.backing.into_owned()
    }

    /// The frame as a [`Frozen`] buffer, for sharing.
    #[must_use]
    pub fn into_frozen(self) -> Frozen<MESSAGE_ALIGN> {
        self.backing.into_frozen()
    }

    /// Allocation charge after freezing this frame into a retained journal entry.
    /// Returns `None` if its allocation layout cannot be represented.
    #[must_use]
    pub fn retained_allocation_size(&self) -> Option<usize> {
        Frozen::<MESSAGE_ALIGN>::allocation_size(self.backing.owned.backing_capacity())
    }

    /// # Panics
    ///
    /// Panics if `H` and `T` have different sizes, or if the rewritten header
    /// does not validate as `T`.
    #[expect(
        clippy::expect_used,
        reason = "zeroed bytes are a valid bit pattern of every consensus header, and the \
                  closure must leave a valid `T`, as the `# Panics` section says"
    )]
    pub fn transmute_header<T: ConsensusHeader>(self, f: impl FnOnce(H, &mut T)) -> Message<T> {
        assert_eq!(size_of::<H>(), size_of::<T>());

        let old_header = *self.header();
        let mut owned = self.into_owned();
        let slice = &mut owned.as_mut_slice()[..size_of::<T>()];
        slice.fill(0);
        let new_header =
            bytemuck::checked::try_from_bytes_mut(slice).expect("zeroed bytes are valid");
        f(old_header, new_header);

        Message::try_from(owned).expect("transmuted request message must stay valid")
    }
}

impl Message<RequestHeader> {
    /// Retype the client-wire request into the server-internal
    /// [`RoutedRequestHeader`] shape in place, with server routing fields unset.
    ///
    /// The two layouts share every field offset (const-asserted where they
    /// are declared) and routing fields claim the client header's reserved tail,
    /// so the promotion zeroes those bytes instead of rebuilding the
    /// whole 256-byte header. This is the only sanctioned crossing between
    /// the two layouts: transmute-based reads across them would alias
    /// `group` with reserved bytes a client may have sent nonzero.
    ///
    /// # Panics
    ///
    /// Panics if the retyped header fails [`RoutedRequestHeader`] validation;
    /// unreachable when `self` already passed [`RequestHeader`] validation,
    /// which enforces the same field rules.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "a valid request header stays valid as a routed header once the routing \
                  fields are zeroed, since both check the same field rules"
    )]
    pub fn into_routed(self) -> Message<RoutedRequestHeader> {
        let group_offset = offset_of!(RoutedRequestHeader, group);
        let metadata_offset = offset_of!(RoutedRequestHeader, metadata_watermark);
        let mut owned = self.into_owned();
        owned.as_mut_slice()[metadata_offset..group_offset + size_of::<u64>()].fill(0);
        Message::try_from(owned).expect("retyped request message must stay valid")
    }
}

impl<H> Message<H, ResponseBacking>
where
    H: ConsensusHeader,
{
    /// The fragments of the frame, in wire order.
    #[must_use]
    pub fn fragments(&self) -> &[Frozen<MESSAGE_ALIGN>] {
        <ResponseBacking as FragmentedBacking<H>>::fragments(&self.backing)
    }
}

impl<H> Clone for Message<H, RequestBacking>
where
    H: ConsensusHeader,
{
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.clone(),
            _marker: PhantomData,
        }
    }
}

impl<H> Clone for Message<H, ResponseBacking>
where
    H: ConsensusHeader,
{
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.clone(),
            _marker: PhantomData,
        }
    }
}

impl<H> TryFrom<Owned<MESSAGE_ALIGN>> for Message<H>
where
    H: ConsensusHeader,
{
    type Error = ConsensusError;

    #[expect(
        unsafe_code,
        reason = "the buffer holds the header, the header passed the cast and the checks of \
                  `H`, and its size spans the header and fits the buffer"
    )]
    fn try_from(owned: Owned<MESSAGE_ALIGN>) -> Result<Self, Self::Error> {
        let bytes = owned.as_slice();
        if bytes.len() < size_of::<H>() {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        }

        let header = bytemuck::checked::try_from_bytes::<H>(&bytes[..size_of::<H>()])
            .map_err(|_| classify_failed_cast::<H>(bytes))?;
        header.validate()?;

        // `size` is the whole-frame length and must at least span the header, or
        // a consumer slicing `[size_of::<H>()..size]` underflows (start > end).
        // Every consensus header is `HEADER_SIZE`, so this floor also covers a
        // later `try_into_typed` conversion.
        if (header.size() as usize) < size_of::<H>() {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        }

        if bytes.len() < header.size() as usize {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        }

        Ok(unsafe { Self::from_backing_unchecked(RequestBacking { owned }) })
    }
}

impl<H> TryFrom<ResponseFragments> for Message<H, ResponseBacking>
where
    H: ConsensusHeader,
{
    type Error = ConsensusError;

    #[expect(
        unsafe_code,
        reason = "the first fragment holds the header, the header passed the cast and the \
                  checks of `H`, and its size spans the header and fits the fragments"
    )]
    fn try_from(fragments: ResponseFragments) -> Result<Self, Self::Error> {
        let Some(first) = fragments.first() else {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        };

        if first.len() < size_of::<H>() {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        }

        let header = bytemuck::checked::try_from_bytes::<H>(&first.as_slice()[..size_of::<H>()])
            .map_err(|_| classify_failed_cast::<H>(first.as_slice()))?;
        header.validate()?;

        // See `TryFrom<Owned>`: `size` must at least span the header so a
        // `[size_of::<H>()..size]` body slice cannot underflow.
        if (header.size() as usize) < size_of::<H>() {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        }

        let total_len = fragments.iter().map(Frozen::len).sum::<usize>();
        if total_len < header.size() as usize {
            return Err(ConsensusError::InvalidCommand {
                expected: H::COMMAND,
                found: Command::Reserved,
            });
        }

        Ok(unsafe {
            Self::from_backing_unchecked(ResponseBacking {
                fragments,
                write_receipt: None,
            })
        })
    }
}

// `from = false`: a generated `From<Message<H>>` would collide with the
// `TryFrom<Message<T>>` impl below, which validates the frame.
/// A received frame, typed by its command.
///
/// [`MessageBag::try_from`] checks the header of the matching type, and the
/// router dispatches on the variant.
#[derive(Debug)]
#[whichever::dispatch(from = false)]
pub enum MessageBag {
    /// A client request, retyped for routing.
    Request(Message<RoutedRequestHeader>),
    /// The primary replicates an operation.
    Prepare(Message<PrepareHeader>),
    /// A replica acknowledges a prepare.
    PrepareOk(Message<PrepareOkHeader>),
    /// A replica suspects that the primary failed.
    StartViewChange(Message<StartViewChangeHeader>),
    /// A replica votes for a view change, with a suffix of its log headers.
    DoViewChange(Message<DoViewChangeHeader>),
    /// The new primary starts a view.
    StartView(Message<StartViewHeader>),
    /// The primary's batch of commit points, one entry per group.
    Commit(Message<CommitHeader>),
    /// A backup's batch of heartbeat echoes, one entry per group.
    CommitReply(Message<CommitReplyHeader>),
    /// A probe of replication progress, or the reply to one.
    PrepareProgress(Message<PrepareProgressHeader>),
    /// A replica asks the primary of the current view for a `StartView`.
    RequestStartView(Message<RequestStartViewHeader>),
    /// A replica asks a peer to repair a range of journaled prepares.
    RequestPrepares(Message<RequestPreparesHeader>),
    /// A journaled prepare re-sent verbatim for repair (command byte
    /// distinguishes it from a live `Prepare`: repair bypasses the view
    /// fence and never acks). Stays typed as `RepairPrepare` through every
    /// parse -- the router round-trips frames through generic bytes, so a
    /// parse-time byte restore would surface as a live `Prepare` on the
    /// second pass and die on the view fence.
    RepairPrepare(Message<RepairPrepareHeader>),
    /// `RepairDone` / `RangeEvicted` (one layout, two commands).
    RepairRangeReply(Message<RepairRangeReplyHeader>),
    /// A restarted replica asks the primary for a state-transfer target.
    RequestStateTransfer(Message<RequestStateTransferHeader>),
    /// The artifacts that a state transfer fetches, in the body.
    StateTransferTarget(Message<StateTransferTargetHeader>),
    /// A replica pulls one bounded chunk of an artifact.
    RequestStateChunk(Message<RequestStateChunkHeader>),
    /// Artifact bytes ride the body (`size` spans header + payload).
    StateChunk(Message<StateChunkHeader>),
    /// A backup relays a login it authenticated locally to the primary, which
    /// owns the `Register` proposal.
    ForwardRegister(Message<ForwardRegisterHeader>),
    /// The primary's verdict, routed back to the parked login by nonce.
    ForwardRegisterResult(Message<ForwardRegisterResultHeader>),
    /// A backup asks the primary to commit a session teardown.
    ForwardLogout(Message<ForwardLogoutHeader>),
    /// The primary's verdict, routed back to the parked logout by nonce.
    ForwardLogoutResult(Message<ForwardLogoutResultHeader>),
    /// A backup reports session liveness to the metadata primary without a reply.
    ConsumerSessionHeartbeat(Message<ConsumerSessionHeartbeatHeader>),
    /// Readiness exchanges pass through shard 0 before reaching a partition owner.
    PrimaryRebalance(Message<PrimaryRebalanceHeader>),
    /// Metadata asks the partition primary to resolve a segment count before
    /// it commits the truncation.
    SegmentDelete(Message<SegmentDeleteHeader>),
    /// A backup relays a partition completion to the metadata primary without a reply.
    ForwardCompletion(Message<ForwardCompletionHeader>),
    /// A link-local release activation challenge or reply.
    ActivationReadiness(Message<ActivationReadinessHeader>),
}

// `whichever` writes the methods marked `#[dispatch]`: one `match` that makes
// the same call on every variant's message.
#[whichever::dispatch]
impl MessageBag {
    /// Whether [`Self::routing`] sends frames of `command` to the metadata
    /// group, whatever group their header names.
    ///
    /// Any shard can send these frames, so the replica bus cannot pick their
    /// link from the sending shard. It sends them over the link of the shard
    /// range that holds the metadata group. The match names every command,
    /// so a new command must be classified here before it compiles.
    #[must_use]
    pub const fn routes_to_metadata(command: Command) -> bool {
        match command {
            Command::ForwardRegister
            | Command::ForwardRegisterResult
            | Command::ForwardLogout
            | Command::ForwardLogoutResult
            | Command::ConsumerSessionHeartbeat
            | Command::SessionRetirementProgress
            | Command::ActivationReadiness
            | Command::ForwardCompletion
            | Command::PrimaryRebalance
            | Command::SegmentDelete => true,
            Command::Reserved
            | Command::Ping
            | Command::Pong
            | Command::PingClient
            | Command::PongClient
            | Command::Request
            | Command::Prepare
            | Command::PrepareOk
            | Command::Reply
            | Command::Commit
            | Command::CommitReply
            | Command::PrepareProgress
            | Command::StartViewChange
            | Command::DoViewChange
            | Command::StartView
            | Command::Eviction
            | Command::ReplicaHello
            | Command::ReplicaChallenge
            | Command::ReplicaFinish
            | Command::RequestStartView
            | Command::RequestPrepares
            | Command::RepairPrepare
            | Command::RepairDone
            | Command::RangeEvicted
            | Command::RequestStateTransfer
            | Command::StateTransferTarget
            | Command::RequestStateChunk
            | Command::StateChunk => false,
        }
    }

    /// `(operation, group)`: everything the shard router needs to pick a
    /// target, read off the already-typed header without consuming the bag.
    ///
    /// `group` is a plain field on every consensus header rather than a
    /// [`ConsensusHeader`] method, which is why this is a match and not a trait
    /// call. `RepairPrepare` reads through its wrapped prepare.
    ///
    /// One `header()` per arm, bound to a local: each call runs a checked bytemuck
    /// cast over the 256-byte header, and this is the per-frame routing path.
    #[must_use]
    pub fn routing(&self) -> (Operation, u64) {
        match self {
            Self::Request(message) => {
                let header = message.header();
                (header.operation, header.group)
            }
            Self::Prepare(message) => {
                let header = message.header();
                (header.operation, header.group)
            }
            Self::PrepareOk(message) => {
                let header = message.header();
                (header.operation, header.group)
            }
            Self::RepairPrepare(message) => {
                let header = &message.header().0;
                (header.operation, header.group)
            }
            Self::StartViewChange(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::DoViewChange(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::StartView(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            // A batch names one group per entry. The router splits it by
            // entry before it routes, so this frame-level answer is unused.
            Self::Commit(message) => (message.header().operation(), METADATA_GROUP),
            Self::CommitReply(message) => (message.header().operation(), METADATA_GROUP),
            Self::PrepareProgress(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::RequestStartView(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::RequestPrepares(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::RepairRangeReply(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::RequestStateTransfer(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::StateTransferTarget(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::RequestStateChunk(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            Self::StateChunk(message) => {
                let header = message.header();
                (header.operation(), header.group)
            }
            // Register forwarding is a metadata-plane errand, and the metadata
            // consensus group lives on shard 0 on every node; the headers carry
            // no group field because there is nothing else they could address.
            Self::ForwardRegister(message) => (message.header().operation(), METADATA_GROUP),
            Self::ForwardRegisterResult(message) => (message.header().operation(), METADATA_GROUP),
            Self::ForwardLogout(message) => (message.header().operation(), METADATA_GROUP),
            Self::ConsumerSessionHeartbeat(message) => {
                (message.header().operation(), METADATA_GROUP)
            }
            Self::ForwardLogoutResult(message) => (message.header().operation(), METADATA_GROUP),
            Self::ActivationReadiness(_) => (Operation::Reserved, METADATA_GROUP),
            Self::ForwardCompletion(message) => (message.header().operation(), METADATA_GROUP),
            Self::PrimaryRebalance(message) => (message.header().operation(), METADATA_GROUP),
            Self::SegmentDelete(message) => (message.header().operation(), METADATA_GROUP),
        }
    }

    /// The replica a partition-group frame names as its sender: a member index
    /// of that group. `None` for client requests and metadata-only frames.
    #[must_use]
    pub fn partition_source_replica(&self) -> Option<u8> {
        let (_, group) = self.routing();
        self.sender_member().filter(|_| group != METADATA_GROUP)
    }

    /// The member index of its group that a consensus frame names as its
    /// sender. `None` for client requests, batches, repaired prepares and the
    /// frames that name a node id.
    #[must_use]
    pub fn sender_member(&self) -> Option<u8> {
        self.member_frame().map(|generic| generic.header().replica)
    }

    /// The configuration epoch of its group that a consensus frame names as
    /// its sender's. `None` for the frames [`Self::sender_member`] leaves out.
    #[must_use]
    pub fn sender_epoch(&self) -> Option<u64> {
        self.member_frame()
            .map(|generic| generic.header().configuration_epoch)
    }

    const fn member_frame(&self) -> Option<&Message<GenericHeader>> {
        let generic = match self {
            Self::Prepare(message) => message.as_generic(),
            Self::PrepareOk(message) => message.as_generic(),
            Self::StartViewChange(message) => message.as_generic(),
            Self::DoViewChange(message) => message.as_generic(),
            Self::StartView(message) => message.as_generic(),
            Self::PrepareProgress(message) => message.as_generic(),
            Self::RequestStartView(message) => message.as_generic(),
            Self::RequestPrepares(message) => message.as_generic(),
            Self::RepairRangeReply(message) => message.as_generic(),
            Self::RequestStateTransfer(message) => message.as_generic(),
            Self::StateTransferTarget(message) => message.as_generic(),
            Self::RequestStateChunk(message) => message.as_generic(),
            Self::StateChunk(message) => message.as_generic(),
            // A batch holds entries of many groups. The shard checks each entry.
            Self::Commit(_)
            | Self::CommitReply(_)
            | Self::Request(_)
            | Self::RepairPrepare(_)
            | Self::ForwardRegister(_)
            | Self::ForwardRegisterResult(_)
            | Self::ForwardLogout(_)
            | Self::ConsumerSessionHeartbeat(_)
            | Self::ForwardLogoutResult(_)
            | Self::ActivationReadiness(_)
            | Self::ForwardCompletion(_)
            | Self::PrimaryRebalance(_)
            | Self::SegmentDelete(_) => return None,
        };
        Some(generic)
    }

    /// Discard the classification and hand back the underlying frame.
    ///
    /// Type-erasure only: the backing bytes are untouched, so a later
    /// [`MessageBag::try_from`] reclassifies to the same variant. Callers that
    /// need the frame in a generic container (the parked-frame buffer) use this;
    /// the dispatch path keeps the bag so it never re-parses.
    #[must_use]
    #[dispatch(*)]
    pub fn into_generic(self) -> Message<GenericHeader>;

    /// The command of the frame.
    #[must_use]
    #[dispatch(*, via = .header())]
    pub fn command(&self) -> Command;

    /// The length of the frame in bytes, as its header states it.
    #[must_use]
    #[dispatch(*, via = .header())]
    pub fn size(&self) -> u32;

    /// The operation of the frame.
    #[must_use]
    #[dispatch(*, via = .header())]
    pub fn operation(&self) -> Operation;
}

/// Why `H`'s header bytes failed bytemuck's checked cast.
///
/// An operation discriminant this build does not define means the sender runs
/// another release: a newer one adds operations, and an older one can still
/// send a retired one. The frame is wire-valid and the releases must be
/// aligned, a different operator action from the corrupted-header case.
/// bytemuck reports both as one error, so the operation byte is probed here to
/// separate them.
fn classify_failed_cast<H>(bytes: &[u8]) -> ConsensusError
where
    H: ConsensusHeader,
{
    if let Some(offset) = H::OPERATION_OFFSET
        && let Some(&code) = bytes.get(offset)
        && !Operation::is_known_code(code)
        && operation_byte_is_trustworthy::<H>(bytes)
    {
        return ConsensusError::UnsupportedOperation { operation: code };
    }
    ConsensusError::InvalidBitPattern
}

/// Whether the operation byte may be read as the sender's release rather than
/// as damage.
///
/// This classification runs before `verify_frame`, so the byte is still
/// unverified: a flipped bit landing in an undefined discriminant would
/// otherwise be reported as version skew, and for a `PrepareOk` --
/// which echoes an operation this primary minted itself -- corruption is the
/// likelier cause anyway. Sealed headers verify the frame checksum; the
/// Prepare family verifies the identity checksum, which covers the operation
/// byte, recomputed over the raw bytes because the unknown discriminant blocks
/// the typed view.
///
/// A `Request` has neither (its `checksum` crosses the client boundary
/// unsealed), so its byte is taken at face value and the error text claims
/// only *likely* skew.
fn operation_byte_is_trustworthy<H>(bytes: &[u8]) -> bool
where
    H: ConsensusHeader,
{
    if !H::FRAME_SEALED && !H::IDENTITY_CHECKSUMMED {
        return true;
    }
    let Some(header) = bytes
        .get(..HEADER_SIZE)
        .and_then(|slice| <&[u8; HEADER_SIZE]>::try_from(slice).ok())
    else {
        return false;
    };
    let Some(stored) = header
        .get(..size_of::<u128>())
        .and_then(|slice| <[u8; size_of::<u128>()]>::try_from(slice).ok())
    else {
        return false;
    };
    let expected = if H::FRAME_SEALED {
        frame_checksum_bytes(header)
    } else {
        prepare_identity_checksum_bytes(header)
    };
    u128::from_le_bytes(stored) == expected
}

impl<T> TryFrom<Message<T>> for MessageBag
where
    T: ConsensusHeader,
{
    type Error = ConsensusError;

    // Dispatch via `try_into_typed::<H>()`: re-runs per-typed `validate()`.
    // `from_backing_unchecked` trusts the command byte alone, letting
    // invariant violations (Commit size != 256, DoViewChange log_view > view)
    // reach the router.
    fn try_from(value: Message<T>) -> Result<Self, Self::Error> {
        let command = value.as_generic().header().command;

        match command {
            Command::Prepare => Ok(Self::Prepare(value.try_into_typed::<PrepareHeader>()?)),
            Command::Request => Ok(Self::Request(
                value.try_into_typed::<RoutedRequestHeader>()?,
            )),
            Command::PrepareOk => Ok(Self::PrepareOk(value.try_into_typed::<PrepareOkHeader>()?)),
            Command::StartViewChange => Ok(Self::StartViewChange(
                value.try_into_typed::<StartViewChangeHeader>()?,
            )),
            Command::DoViewChange => Ok(Self::DoViewChange(
                value.try_into_typed::<DoViewChangeHeader>()?,
            )),
            Command::StartView => Ok(Self::StartView(value.try_into_typed::<StartViewHeader>()?)),
            Command::Commit => Ok(Self::Commit(value.try_into_typed::<CommitHeader>()?)),
            Command::CommitReply => Ok(Self::CommitReply(
                value.try_into_typed::<CommitReplyHeader>()?,
            )),
            Command::PrepareProgress => Ok(Self::PrepareProgress(
                value.try_into_typed::<PrepareProgressHeader>()?,
            )),
            Command::RequestStartView => Ok(Self::RequestStartView(
                value.try_into_typed::<RequestStartViewHeader>()?,
            )),
            Command::RequestPrepares => Ok(Self::RequestPrepares(
                value.try_into_typed::<RequestPreparesHeader>()?,
            )),
            // Keep the repair command through routing so it reaches repair
            // ingest instead of the live-prepare view fence.
            Command::RepairPrepare => Ok(Self::RepairPrepare(
                value.try_into_typed::<RepairPrepareHeader>()?,
            )),
            Command::RepairDone | Command::RangeEvicted => Ok(Self::RepairRangeReply(
                value.try_into_typed::<RepairRangeReplyHeader>()?,
            )),
            Command::RequestStateTransfer => Ok(Self::RequestStateTransfer(
                value.try_into_typed::<RequestStateTransferHeader>()?,
            )),
            Command::StateTransferTarget => Ok(Self::StateTransferTarget(
                value.try_into_typed::<StateTransferTargetHeader>()?,
            )),
            Command::RequestStateChunk => Ok(Self::RequestStateChunk(
                value.try_into_typed::<RequestStateChunkHeader>()?,
            )),
            Command::StateChunk => Ok(Self::StateChunk(
                value.try_into_typed::<StateChunkHeader>()?,
            )),
            Command::ForwardRegister => Ok(Self::ForwardRegister(
                value.try_into_typed::<ForwardRegisterHeader>()?,
            )),
            Command::ForwardRegisterResult => Ok(Self::ForwardRegisterResult(
                value.try_into_typed::<ForwardRegisterResultHeader>()?,
            )),
            Command::ForwardLogout => Ok(Self::ForwardLogout(
                value.try_into_typed::<ForwardLogoutHeader>()?,
            )),
            Command::ForwardLogoutResult => Ok(Self::ForwardLogoutResult(
                value.try_into_typed::<ForwardLogoutResultHeader>()?,
            )),
            Command::ConsumerSessionHeartbeat | Command::SessionRetirementProgress => {
                Ok(Self::ConsumerSessionHeartbeat(
                    value.try_into_typed::<ConsumerSessionHeartbeatHeader>()?,
                ))
            }
            Command::ActivationReadiness => Ok(Self::ActivationReadiness(
                value.try_into_typed::<ActivationReadinessHeader>()?,
            )),
            Command::ForwardCompletion => Ok(Self::ForwardCompletion(
                value.try_into_typed::<ForwardCompletionHeader>()?,
            )),
            Command::SegmentDelete => Ok(Self::SegmentDelete(
                value.try_into_typed::<SegmentDeleteHeader>()?,
            )),
            Command::PrimaryRebalance => Ok(Self::PrimaryRebalance(
                value.try_into_typed::<PrimaryRebalanceHeader>()?,
            )),
            // Reply / Eviction are server-to-client frames; they do not
            // appear on the inbound dispatch path.
            Command::Reply | Command::Eviction => Err(ConsensusError::ClientBoundCommand(command)),
            other @ (Command::Reserved
            | Command::Ping
            | Command::Pong
            | Command::PingClient
            | Command::PongClient
            | Command::ReplicaHello
            | Command::ReplicaChallenge
            | Command::ReplicaFinish) => Err(ConsensusError::InvalidCommand {
                expected: Command::Reserved,
                found: other,
            }),
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "test frames stay far below `u32::MAX` bytes"
)]
mod tests {
    use super::*;
    use iggy_binary_protocol::{
        ForwardLogoutHeader, ForwardLogoutOutcome, ForwardLogoutResultHeader, HEADER_SIZE,
        Operation, PrimaryRebalanceKind, ReplyHeader, RequestHeader, frame_checksum_bytes,
    };
    use smallvec::smallvec;
    use std::mem::offset_of;

    // Field offsets via `offset_of!`: a field reorder fails to compile here
    // rather than silently corrupting test bytes.
    const SIZE_OFF: usize = std::mem::offset_of!(RoutedRequestHeader, size);
    const COMMAND_OFF: usize = std::mem::offset_of!(RoutedRequestHeader, command);
    const REQUEST_CLIENT_OFF: usize = std::mem::offset_of!(RoutedRequestHeader, client);
    const REQUEST_OPERATION_OFF: usize = std::mem::offset_of!(RoutedRequestHeader, operation);
    const REQUEST_SESSION_OFF: usize = std::mem::offset_of!(RoutedRequestHeader, session);
    const REQUEST_REQUEST_OFF: usize = std::mem::offset_of!(RoutedRequestHeader, request);

    fn header_bytes(command: Command, size: u32) -> Owned<MESSAGE_ALIGN> {
        header_bytes_sized(command, size, 256)
    }

    fn header_bytes_sized(command: Command, size: u32, buffer_len: usize) -> Owned<MESSAGE_ALIGN> {
        let mut o = Owned::<MESSAGE_ALIGN>::zeroed(buffer_len);
        {
            let buf = o.as_mut_slice();
            buf[SIZE_OFF..SIZE_OFF + 4].copy_from_slice(&size.to_le_bytes());
            buf[COMMAND_OFF] = command as u8;
            // Typed headers reject client == 0. `#[repr(C)]` preamble layout
            // is shared, so this offset works across header types.
            buf[REQUEST_CLIENT_OFF..REQUEST_CLIENT_OFF + 16]
                .copy_from_slice(&0xCAFE_u128.to_le_bytes());
            // A zeroed operation is `Reserved`, which validation rejects.
            // `Register` needs session 0 and request 0, which zeroed bytes
            // already satisfy.
            buf[REQUEST_OPERATION_OFF] = Operation::Register as u8;
            seal_header_bytes(buf);
        }
        o
    }

    /// Seal a hand-built frame the way a real sender does.
    ///
    /// Control headers are rejected on the typed parse unless `checksum` covers the
    /// rest of the header, so a fixture that skips this tests the rejection path.
    fn seal_header_bytes(buf: &mut [u8]) {
        let header: &[u8; HEADER_SIZE] = buf[..HEADER_SIZE].try_into().expect("frame is a header");
        let checksum = frame_checksum_bytes(header);
        buf[..size_of::<u128>()].copy_from_slice(&checksum.to_le_bytes());
    }

    /// A `DoViewChange` frame carrying a one-entry suffix, sealed.
    ///
    /// One entry rather than none because a bitset bit is only legal within the
    /// suffix, so an empty frame cannot express the attack this seals against.
    fn sealed_do_view_change() -> Owned<MESSAGE_ALIGN> {
        const DVC_SIZE: usize = HEADER_SIZE * 2;
        let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(DVC_SIZE);
        {
            let buf = owned.as_mut_slice();
            buf[SIZE_OFF..SIZE_OFF + 4].copy_from_slice(&(DVC_SIZE as u32).to_le_bytes());
            buf[COMMAND_OFF] = Command::DoViewChange as u8;
            seal_header_bytes(buf);
        }
        owned
    }

    /// An operation byte from a newer release, on a frame whose seal proves the
    /// byte arrived as the sender wrote it.
    fn sealed_prepare_ok_with_operation(operation: u8) -> Owned<MESSAGE_ALIGN> {
        let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(HEADER_SIZE);
        {
            let buf = owned.as_mut_slice();
            buf[SIZE_OFF..SIZE_OFF + 4].copy_from_slice(&(HEADER_SIZE as u32).to_le_bytes());
            buf[COMMAND_OFF] = Command::PrepareOk as u8;
            buf[offset_of!(PrepareOkHeader, operation)] = operation;
            seal_header_bytes(buf);
        }
        owned
    }

    const OPERATION_FROM_A_NEWER_RELEASE: u8 = 0xEE;

    #[test]
    fn given_a_sealed_frame_when_its_operation_is_unknown_should_report_version_skew() {
        let owned = sealed_prepare_ok_with_operation(OPERATION_FROM_A_NEWER_RELEASE);

        assert!(matches!(
            classify_failed_cast::<PrepareOkHeader>(owned.as_slice()),
            ConsensusError::UnsupportedOperation {
                operation: OPERATION_FROM_A_NEWER_RELEASE
            }
        ));
    }

    // The classification runs before `verify_frame`, so on a sealed header the
    // operation byte is unverified. A flipped bit landing in an undefined
    // discriminant must not be reported as "the sender runs a newer release":
    // that sends an operator upgrading a node over a corrupt link, and a
    // `PrepareOk` echoes an operation this primary minted itself, so corruption
    // is the likelier cause to begin with.
    #[test]
    fn given_a_corrupt_sealed_frame_when_its_operation_is_unknown_should_not_claim_version_skew() {
        let mut owned = sealed_prepare_ok_with_operation(0);
        // Flip the operation byte AFTER sealing, the way damage in flight does.
        owned.as_mut_slice()[offset_of!(PrepareOkHeader, operation)] =
            OPERATION_FROM_A_NEWER_RELEASE;

        assert!(matches!(
            classify_failed_cast::<PrepareOkHeader>(owned.as_slice()),
            ConsensusError::InvalidBitPattern
        ));
    }

    /// A Prepare frame stamped the way a real sender stamps it: `checksum`
    /// carries the prepare identity, which covers the operation byte.
    fn identity_stamped_prepare(command: Command, operation: u8) -> Owned<MESSAGE_ALIGN> {
        let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(HEADER_SIZE);
        {
            let buf = owned.as_mut_slice();
            buf[SIZE_OFF..SIZE_OFF + 4].copy_from_slice(&(HEADER_SIZE as u32).to_le_bytes());
            buf[COMMAND_OFF] = command as u8;
            buf[offset_of!(PrepareHeader, operation)] = operation;
            let header: &[u8; HEADER_SIZE] =
                buf[..HEADER_SIZE].try_into().expect("frame is a header");
            let identity = prepare_identity_checksum_bytes(header);
            buf[..size_of::<u128>()].copy_from_slice(&identity.to_le_bytes());
        }
        owned
    }

    // A prepare's `checksum` carries its identity, which covers the operation
    // byte, so an intact identity authenticates the unknown byte as the
    // sender's release rather than damage.
    #[test]
    fn given_an_identity_stamped_prepare_when_its_operation_is_unknown_should_report_version_skew()
    {
        let owned = identity_stamped_prepare(Command::Prepare, OPERATION_FROM_A_NEWER_RELEASE);

        const { assert!(!PrepareHeader::FRAME_SEALED) };
        assert!(matches!(
            classify_failed_cast::<PrepareHeader>(owned.as_slice()),
            ConsensusError::UnsupportedOperation {
                operation: OPERATION_FROM_A_NEWER_RELEASE
            }
        ));
    }

    // The identity was computed over a DIFFERENT operation byte, so the flip
    // happened after stamping: damage, not a release.
    #[test]
    fn given_a_corrupt_prepare_when_its_operation_is_unknown_should_not_claim_version_skew() {
        let mut owned = identity_stamped_prepare(Command::Prepare, 0);
        owned.as_mut_slice()[offset_of!(PrepareHeader, operation)] = OPERATION_FROM_A_NEWER_RELEASE;

        assert!(matches!(
            classify_failed_cast::<PrepareHeader>(owned.as_slice()),
            ConsensusError::InvalidBitPattern
        ));
    }

    // A client `Request` has neither a frame seal nor a prepare identity, so
    // its operation byte is taken at face value; the error text claims only
    // likely skew for exactly this reason.
    #[test]
    fn given_a_client_request_when_its_operation_is_unknown_should_report_version_skew() {
        let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(HEADER_SIZE);
        {
            let buf = owned.as_mut_slice();
            buf[SIZE_OFF..SIZE_OFF + 4].copy_from_slice(&(HEADER_SIZE as u32).to_le_bytes());
            buf[COMMAND_OFF] = Command::Request as u8;
            buf[offset_of!(RequestHeader, operation)] = OPERATION_FROM_A_NEWER_RELEASE;
        }

        const { assert!(!RequestHeader::FRAME_SEALED && !RequestHeader::IDENTITY_CHECKSUMMED) };
        assert!(matches!(
            classify_failed_cast::<RequestHeader>(owned.as_slice()),
            ConsensusError::UnsupportedOperation {
                operation: OPERATION_FROM_A_NEWER_RELEASE
            }
        ));
    }

    // Transparent over `PrepareHeader`, so a repaired prepare from a newer
    // release must reach the same fence instead of reading as corruption.
    #[test]
    fn given_a_repaired_prepare_when_its_operation_is_unknown_should_report_version_skew() {
        assert_eq!(
            RepairPrepareHeader::OPERATION_OFFSET,
            PrepareHeader::OPERATION_OFFSET,
            "the newtype carries the same operation field"
        );
        const { assert!(RepairPrepareHeader::IDENTITY_CHECKSUMMED) };

        let owned =
            identity_stamped_prepare(Command::RepairPrepare, OPERATION_FROM_A_NEWER_RELEASE);

        assert!(matches!(
            classify_failed_cast::<RepairPrepareHeader>(owned.as_slice()),
            ConsensusError::UnsupportedOperation {
                operation: OPERATION_FROM_A_NEWER_RELEASE
            }
        ));
    }

    #[test]
    fn given_a_sealed_do_view_change_when_dispatching_should_accept() {
        let generic = Message::<GenericHeader>::try_from(sealed_do_view_change())
            .expect("a sealed DoViewChange frames correctly");
        assert!(matches!(
            MessageBag::try_from(generic),
            Ok(MessageBag::DoViewChange(_))
        ));
    }

    #[test]
    fn given_a_flipped_nack_bit_when_dispatching_should_reject_the_frame() {
        // Why the header seal exists. `validate` accepts this frame: the bit sits
        // inside the one-entry suffix, where a legitimate nack lives. Downstream the
        // bitset goes to the merge unchanged and authorises truncating a committed op.
        const NACK_OFF: usize = std::mem::offset_of!(DoViewChangeHeader, nack_bitset);

        let mut owned = sealed_do_view_change();
        owned.as_mut_slice()[NACK_OFF] ^= 0x01;

        let generic =
            Message::<GenericHeader>::try_from(owned).expect("framing does not inspect the bitset");
        assert!(
            matches!(
                MessageBag::try_from(generic),
                Err(ConsensusError::FrameChecksumMismatch { .. })
            ),
            "a manufactured nack must not reach the merge"
        );
    }

    // MessageBag round-trip for the probe + repair command family. Locks
    // RangeEvicted delivery in particular: RepairDone and RangeEvicted share
    // one header layout and BOTH must survive the typed parse -- a strict
    // command match in `try_into_typed` silently dropped every RangeEvicted
    // frame and with it the whole commit-floor path.
    #[test]
    fn probe_and_repair_commands_round_trip_into_bag() {
        for command in [
            Command::RequestStartView,
            Command::RequestPrepares,
            Command::RepairPrepare,
            Command::RepairDone,
            Command::RangeEvicted,
        ] {
            let mut owned = header_bytes(command, 256);
            if command == Command::RequestPrepares {
                // validate() demands a non-empty 1-based range.
                const FROM_OP_OFF: usize =
                    std::mem::offset_of!(iggy_binary_protocol::RequestPreparesHeader, from_op);
                const TO_OP_OFF: usize =
                    std::mem::offset_of!(iggy_binary_protocol::RequestPreparesHeader, to_op);
                let buf = owned.as_mut_slice();
                buf[FROM_OP_OFF..FROM_OP_OFF + 8].copy_from_slice(&1u64.to_le_bytes());
                buf[TO_OP_OFF..TO_OP_OFF + 8].copy_from_slice(&1u64.to_le_bytes());
                // Re-seal: the range was written after `header_bytes` sealed.
                seal_header_bytes(buf);
            }
            let generic = Message::<GenericHeader>::try_from(owned)
                .unwrap_or_else(|e| panic!("{command:?} failed generic framing: {e}"));
            let bag = MessageBag::try_from(generic)
                .unwrap_or_else(|e| panic!("{command:?} failed bag parse: {e}"));
            let routed = matches!(
                (&bag, command),
                (MessageBag::RequestStartView(_), Command::RequestStartView)
                    | (MessageBag::RequestPrepares(_), Command::RequestPrepares)
                    | (MessageBag::RepairPrepare(_), Command::RepairPrepare)
                    | (
                        MessageBag::RepairRangeReply(_),
                        Command::RepairDone | Command::RangeEvicted
                    )
            );
            assert!(routed, "{command:?} parsed into the wrong bag variant");
            assert_eq!(bag.command(), command, "original command byte must survive");
        }
    }

    #[test]
    fn forward_logout_commands_round_trip_into_bag() {
        let forward = Message::<ForwardLogoutHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut ForwardLogoutHeader| {
                header.command = Command::ForwardLogout;
                header.size = HEADER_SIZE as u32;
                header.client = 7;
                header.nonce = 8;
                header.session = 9;
                header.request = 10;
                header.seal();
            },
        );
        let result = Message::<ForwardLogoutResultHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut ForwardLogoutResultHeader| {
                header.command = Command::ForwardLogoutResult;
                header.size = HEADER_SIZE as u32;
                header.client = 7;
                header.nonce = 8;
                header.commit = 11;
                header.outcome = ForwardLogoutOutcome::Ok;
                header.seal();
            },
        );

        let forward = MessageBag::try_from(forward.into_generic()).expect("parse ForwardLogout");
        let result =
            MessageBag::try_from(result.into_generic()).expect("parse ForwardLogoutResult");
        assert!(matches!(forward, MessageBag::ForwardLogout(_)));
        assert!(matches!(result, MessageBag::ForwardLogoutResult(_)));
        assert_eq!(forward.command(), Command::ForwardLogout);
        assert_eq!(result.command(), Command::ForwardLogoutResult);
        assert_eq!(forward.operation(), Operation::Reserved);
        assert_eq!(result.size(), HEADER_SIZE as u32);
        for bag in [forward, result] {
            assert!(MessageBag::routes_to_metadata(bag.command()));
            assert_eq!(bag.routing().1, METADATA_GROUP);
        }
    }

    #[test]
    fn given_a_group_frame_when_classified_should_not_route_to_metadata_by_command() {
        let bag = dispatch(Command::Prepare, HEADER_SIZE as u32).expect("dispatch Prepare");
        assert!(!MessageBag::routes_to_metadata(bag.command()));
        assert_ne!(bag.routing().1, METADATA_GROUP);
    }

    #[test]
    fn given_frames_of_each_plane_when_reading_their_sender_should_name_the_member_only_for_partition_groups()
     {
        let metadata = prepare_ok_of(METADATA_GROUP, 2);
        let partition = prepare_ok_of(17, 1);
        let rebalance = MessageBag::PrimaryRebalance(primary_rebalance_frame(
            PrimaryRebalanceKind::MetadataProbe,
        ));

        assert_eq!(
            (
                metadata.sender_member(),
                metadata.partition_source_replica()
            ),
            (Some(2), None)
        );
        assert_eq!(
            (
                partition.sender_member(),
                partition.partition_source_replica()
            ),
            (Some(1), Some(1))
        );
        assert_eq!(
            (
                rebalance.sender_member(),
                rebalance.partition_source_replica()
            ),
            (None, None),
            "a rebalance frame names a node id"
        );
    }

    fn prepare_ok_of(group: u64, member: u8) -> MessageBag {
        MessageBag::PrepareOk(
            Message::<PrepareOkHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut PrepareOkHeader| {
                    header.command = Command::PrepareOk;
                    header.size = HEADER_SIZE as u32;
                    header.group = group;
                    header.replica = member;
                },
            ),
        )
    }

    fn primary_rebalance_frame(kind: PrimaryRebalanceKind) -> Message<PrimaryRebalanceHeader> {
        Message::<PrimaryRebalanceHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrimaryRebalanceHeader| {
                header.command = Command::PrimaryRebalance;
                header.size = HEADER_SIZE as u32;
                header.cluster = 7;
                header.view = 11;
                header.replica = 2;
                header.nonce = 13;
                header.kind = kind;
                header.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
                if matches!(
                    kind,
                    PrimaryRebalanceKind::PartitionProbe
                        | PrimaryRebalanceKind::PartitionReply
                        | PrimaryRebalanceKind::SourceProbe
                        | PrimaryRebalanceKind::SourceReply
                        | PrimaryRebalanceKind::PrimaryTransfer
                ) {
                    header.namespace = 17;
                    header.created_revision = 19;
                    header.commit = 23;
                    header.partition_view = 5;
                }
                header.ready = u8::from(matches!(
                    kind,
                    PrimaryRebalanceKind::MetadataReply
                        | PrimaryRebalanceKind::PartitionReply
                        | PrimaryRebalanceKind::SourceReply
                ));
                header.target = u8::from(kind == PrimaryRebalanceKind::PrimaryTransfer);
                header.seal();
            },
        )
    }

    #[test]
    fn given_rebalance_phases_when_dispatched_should_route_through_metadata_with_identity_intact() {
        for kind in [
            PrimaryRebalanceKind::MetadataProbe,
            PrimaryRebalanceKind::MetadataReply,
            PrimaryRebalanceKind::PartitionProbe,
            PrimaryRebalanceKind::PartitionReply,
            PrimaryRebalanceKind::SourceProbe,
            PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PrimaryTransfer,
        ] {
            let frame = primary_rebalance_frame(kind);
            let expected = *frame.header();
            let bag = MessageBag::try_from(frame.into_generic()).unwrap();
            assert!(matches!(bag, MessageBag::PrimaryRebalance(_)));
            assert_eq!(bag.routing(), (Operation::Reserved, METADATA_GROUP));
            assert!(MessageBag::routes_to_metadata(bag.command()));
            assert_eq!(bag.command(), Command::PrimaryRebalance);
            assert_eq!(bag.operation(), Operation::Reserved);
            assert_eq!(bag.size(), HEADER_SIZE as u32);
            let decoded = bag
                .into_generic()
                .try_into_typed::<PrimaryRebalanceHeader>()
                .unwrap();
            assert_eq!(*decoded.header(), expected);
            assert_eq!(decoded.body(), b"");
        }
    }

    #[test]
    fn given_invalid_rebalance_fields_when_dispatched_should_reject_before_routing() {
        for (offset, value, bit_pattern) in [
            (offset_of!(PrimaryRebalanceHeader, kind), u8::MAX, true),
            (offset_of!(PrimaryRebalanceHeader, reserved_frame), 1, false),
            (offset_of!(PrimaryRebalanceHeader, reserved), 1, false),
            (offset_of!(PrimaryRebalanceHeader, checksum_body), 1, false),
            (offset_of!(PrimaryRebalanceHeader, release), 1, false),
            (offset_of!(PrimaryRebalanceHeader, nonce), 0, false),
            (offset_of!(PrimaryRebalanceHeader, ready), 1, false),
            (offset_of!(PrimaryRebalanceHeader, namespace), 1, false),
        ] {
            let mut owned =
                primary_rebalance_frame(PrimaryRebalanceKind::MetadataProbe).into_owned();
            owned.as_mut_slice()[offset] = value;
            seal_header_bytes(owned.as_mut_slice());
            let generic = Message::<GenericHeader>::try_from(owned).unwrap();
            let error = MessageBag::try_from(generic).unwrap_err();
            if bit_pattern {
                assert!(matches!(error, ConsensusError::InvalidBitPattern));
            } else {
                assert!(
                    matches!(error, ConsensusError::InvalidField(_)),
                    "{offset}: {error}"
                );
            }
        }

        let mut owned = primary_rebalance_frame(PrimaryRebalanceKind::PartitionReply).into_owned();
        owned.as_mut_slice()[offset_of!(PrimaryRebalanceHeader, nonce)] ^= 1;
        let generic = Message::<GenericHeader>::try_from(owned).unwrap();
        assert!(matches!(
            MessageBag::try_from(generic),
            Err(ConsensusError::FrameChecksumMismatch { .. })
        ));
    }

    #[test]
    fn given_a_rebalance_frame_when_it_advertises_a_body_should_reject_before_routing() {
        let valid = primary_rebalance_frame(PrimaryRebalanceKind::PartitionProbe);
        let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(HEADER_SIZE + 1);
        owned.as_mut_slice()[..HEADER_SIZE].copy_from_slice(valid.as_slice());
        owned.as_mut_slice()[SIZE_OFF..SIZE_OFF + size_of::<u32>()]
            .copy_from_slice(&((HEADER_SIZE + 1) as u32).to_le_bytes());
        seal_header_bytes(owned.as_mut_slice());
        let generic = Message::<GenericHeader>::try_from(owned).unwrap();
        assert!(matches!(
            MessageBag::try_from(generic),
            Err(ConsensusError::InvalidSize {
                expected: 256,
                found: 257
            })
        ));
    }

    // Construction via Message::new (zeroed)

    #[test]
    #[should_panic(expected = "size must be at least header size")]
    fn message_new_smaller_than_header_panics() {
        let _ = Message::<RoutedRequestHeader>::new(100);
    }

    // try_from(Owned): validation gates the unsafe construction

    #[test]
    fn try_from_owned_too_short_returns_err() {
        let owned = Owned::<MESSAGE_ALIGN>::zeroed(100);
        let result = Message::<RoutedRequestHeader>::try_from(owned);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }

    #[test]
    fn try_from_owned_invalid_bit_pattern_returns_err() {
        let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(256);
        owned.as_mut_slice()[COMMAND_OFF] = 99; // outside Command's discriminant range
        let result = Message::<RoutedRequestHeader>::try_from(owned);
        assert!(matches!(result, Err(ConsensusError::InvalidBitPattern)));
    }

    #[test]
    fn try_from_owned_buffer_shorter_than_claimed_size_returns_err() {
        // Header parses cleanly (RoutedRequestHeader::validate doesn't gate on
        // size), but the encoded `size` field claims more bytes than the
        // backing buffer holds. The buffer-bounds check at the bottom of
        // `Message::try_from` must reject. (Both this case and the
        // "buffer shorter than `size_of::<H>`" case currently surface as
        // the same `InvalidCommand` variant; promoting them to distinct
        // `ConsensusError` variants is a separate hardening pass.)
        let owned = header_bytes(Command::Request, 999);
        // header_bytes already produces a 256-byte buffer; size=999 > 256,
        // so try_from rejects via `bytes.len() < header.size()`.
        let result = Message::<RoutedRequestHeader>::try_from(owned);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }

    #[test]
    fn try_from_owned_size_below_header_size_returns_err() {
        // `size` claims a frame smaller than the header. The buffer is full-size,
        // so only the construction-time `size` floor rejects it (the
        // buffer-length check passes). Guards the `[size_of::<H>()..size]`
        // underflow at every downstream call site.
        let owned = header_bytes(
            Command::Request,
            size_of::<RoutedRequestHeader>() as u32 - 1,
        );
        let result = Message::<RoutedRequestHeader>::try_from(owned);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }

    // as_generic: const unsafe pointer cast (#[repr(C)] equivalence)

    #[test]
    fn as_generic_view_reads_command_byte() {
        let owned = header_bytes(Command::Request, 256);
        let typed = Message::<RoutedRequestHeader>::try_from(owned).expect("valid");
        let generic = typed.as_generic();
        assert_eq!(generic.header().command, Command::Request);
        assert_eq!(generic.total_len(), 256);
    }

    // body(): the slice every wire decode reads from

    #[test]
    fn body_is_the_bytes_between_the_header_and_the_frame_size() {
        // A 512-byte allocation holding a 260-byte frame: the accessor follows the
        // header's `size`, never the buffer that happens to hold it.
        const BODY: [u8; 4] = [1, 2, 3, 4];
        let frame_size = size_of::<GenericHeader>() + BODY.len();
        let mut owned = header_bytes_sized(Command::Prepare, frame_size as u32, 512);
        owned.as_mut_slice()[size_of::<GenericHeader>()..frame_size].copy_from_slice(&BODY);

        let message = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        assert_eq!(message.body(), BODY);
    }

    #[test]
    fn body_is_empty_for_a_header_only_frame() {
        // Header-only commands go through the same accessor, so `size` equal to the
        // header must yield an empty slice rather than an inverted-range panic.
        let owned = header_bytes_sized(Command::Prepare, size_of::<GenericHeader>() as u32, 512);
        let message = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        assert_eq!(message.body(), b"");
    }

    // try_as_typed: validation gates the unsafe ptr-cast reborrow

    #[test]
    fn try_as_typed_command_mismatch_returns_err_without_unsafe_cast() {
        // bytes are a valid Prepare; asking for RoutedRequestHeader must fail
        // *before* the unsafe ptr-cast inside try_as_typed.
        let owned = header_bytes(Command::Prepare, 256);
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid");
        let result = generic.try_as_typed::<RoutedRequestHeader>();
        assert!(matches!(
            result,
            Err(ConsensusError::InvalidCommand {
                expected: Command::Request,
                found: Command::Prepare,
            })
        ));
    }

    #[test]
    fn try_as_typed_invalid_validation_returns_err() {
        // `RequestHeader::validate` rejects operation=Register with non-zero
        // session; the routed shape shares the same field rules.
        let mut owned = header_bytes(Command::Request, 256);
        {
            let buf = owned.as_mut_slice();
            buf[REQUEST_OPERATION_OFF] = Operation::Register as u8;
            buf[REQUEST_SESSION_OFF..REQUEST_SESSION_OFF + 8].copy_from_slice(&5u64.to_le_bytes());
        }
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        let result = generic.try_as_typed::<RequestHeader>();
        assert!(matches!(result, Err(ConsensusError::InvalidField(_))));
    }

    // try_into_typed: consuming variant of try_as_typed

    #[test]
    fn try_into_typed_command_mismatch_returns_err() {
        let owned = header_bytes(Command::Prepare, 256);
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid");
        let result = generic.try_into_typed::<RoutedRequestHeader>();
        assert!(matches!(
            result,
            Err(ConsensusError::InvalidCommand {
                expected: Command::Request,
                found: Command::Prepare,
            })
        ));
    }

    // MessageBag dispatch: 7 unsafe `from_backing_unchecked` arms

    fn dispatch(command: Command, size: u32) -> Result<MessageBag, ConsensusError> {
        let owned = header_bytes(command, size);
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        MessageBag::try_from(generic)
    }

    #[test]
    fn messagebag_dispatch_unsupported_command_returns_err() {
        // Ping is a valid Command bit pattern but is not a MessageBag variant.
        let owned = header_bytes(Command::Ping, 256);
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        let result = MessageBag::try_from(generic);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }

    #[test]
    fn messagebag_command_method_round_trips() {
        for cmd in [
            Command::Request,
            Command::Prepare,
            Command::PrepareOk,
            Command::StartViewChange,
            Command::DoViewChange,
            Command::StartView,
        ] {
            let bag = dispatch(cmd, 256).expect("dispatch");
            assert_eq!(bag.command(), cmd, "round-trip for {cmd:?}");
            assert_eq!(bag.size(), 256, "size for {cmd:?}");
        }
    }

    // MessageBag dispatch must enforce per-typed validate()
    // (a batch size that does not match its entry count, Register with
    // session != 0, etc.)

    #[test]
    fn given_batch_size_not_matching_entry_count_when_dispatching_should_refuse_frame() {
        for command in [Command::Commit, Command::CommitReply] {
            // A header-only frame carries a count of zero, as a revision 1
            // Commit does at that offset.
            assert!(matches!(
                dispatch(command, 256),
                Err(ConsensusError::InvalidField(_))
            ));
            let owned = header_bytes_sized(command, 300, 512);
            let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
            assert!(matches!(
                MessageBag::try_from(generic),
                Err(ConsensusError::InvalidField(_))
            ));
        }
    }

    #[test]
    fn client_wire_decode_of_request_with_invalid_register_session_returns_err() {
        // `RequestHeader::validate` rejects Register with non-zero session.
        let mut owned = header_bytes(Command::Request, 256);
        {
            let buf = owned.as_mut_slice();
            buf[REQUEST_OPERATION_OFF] = Operation::Register as u8;
            buf[REQUEST_SESSION_OFF..REQUEST_SESSION_OFF + 8].copy_from_slice(&5u64.to_le_bytes());
        }
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        let result = generic.try_into_typed::<RequestHeader>();
        assert!(matches!(result, Err(ConsensusError::InvalidField(_))));
    }

    // Ingress validation runs on every client frame at the network boundary,
    // reached through `try_into_typed` -> `RequestHeader::validate` before
    // dispatch promotes the frame to `RoutedRequestHeader`. Several dedup and
    // authz conclusions rest on it running, so pin the field rules rather than
    // the plumbing: whatever `request_preflight` and the operation gate see
    // downstream has already passed these.
    #[test]
    fn ingress_validation_enforces_the_request_header_field_rules() {
        // (operation, session, request, must_pass)
        let cases: [(Operation, u64, u64, bool); 8] = [
            // Register carries no session or request of its own.
            (Operation::Register, 0, 0, true),
            (Operation::Register, 1, 0, false),
            (Operation::Register, 0, 1, false),
            // Replicated client ops need both.
            (Operation::CreateStream, 1, 1, true),
            (Operation::CreateStream, 0, 1, false),
            (Operation::CreateStream, 1, 0, false),
            // Sessionless by design: ping must work before authentication.
            (Operation::NonReplicated, 0, 0, true),
            // Never a real client op; refused before the dedup preflight can
            // replay this client's own cached reply back to it.
            (Operation::Reserved, 1, 1, false),
        ];

        for (operation, session, request, must_pass) in cases {
            let mut owned = header_bytes(Command::Request, 256);
            {
                let buf = owned.as_mut_slice();
                buf[REQUEST_OPERATION_OFF] = operation as u8;
                buf[REQUEST_SESSION_OFF..REQUEST_SESSION_OFF + 8]
                    .copy_from_slice(&session.to_le_bytes());
                buf[REQUEST_REQUEST_OFF..REQUEST_REQUEST_OFF + 8]
                    .copy_from_slice(&request.to_le_bytes());
            }
            let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
            let accepted = generic.try_into_typed::<RequestHeader>().is_ok();
            assert_eq!(
                accepted, must_pass,
                "{operation:?} with session={session} request={request}"
            );
        }
    }

    // `client == 0` is reserved for server-originated ops; the table asserts on
    // it, so ingress must reject it before it can reach the preflight.
    #[test]
    fn ingress_validation_rejects_zero_client() {
        let mut owned = header_bytes(Command::Request, 256);
        {
            let buf = owned.as_mut_slice();
            buf[REQUEST_OPERATION_OFF] = Operation::CreateStream as u8;
            buf[REQUEST_CLIENT_OFF..REQUEST_CLIENT_OFF + 16].copy_from_slice(&0u128.to_le_bytes());
            buf[REQUEST_SESSION_OFF..REQUEST_SESSION_OFF + 8].copy_from_slice(&1u64.to_le_bytes());
            buf[REQUEST_REQUEST_OFF..REQUEST_REQUEST_OFF + 8].copy_from_slice(&1u64.to_le_bytes());
        }
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        assert!(matches!(
            generic.try_into_typed::<RequestHeader>(),
            Err(ConsensusError::InvalidField(_))
        ));
    }

    // deep_copy: byte-level independence after clone-like API

    #[test]
    fn request_message_deep_copy_independent() {
        let owned = header_bytes(Command::Request, 256);
        let mut msg = Message::<RoutedRequestHeader>::try_from(owned).expect("valid");
        let copy = msg.deep_copy();
        // Mutate the original's bytes; the deep copy must be untouched.
        msg.as_mut_slice()[200] = 0xab;
        assert_eq!(copy.as_slice()[200], 0);
        assert_eq!(msg.as_slice()[200], 0xab);
    }

    // transmute_header: rewrites the typed header in place

    #[test]
    fn transmute_header_request_to_prepare() {
        let owned = header_bytes(Command::Request, 256);
        let msg = Message::<RoutedRequestHeader>::try_from(owned).expect("valid");
        let prepared: Message<PrepareHeader> =
            msg.transmute_header::<PrepareHeader>(|_old, new| {
                new.command = Command::Prepare;
                new.size = 256;
            });
        assert_eq!(prepared.header().command, Command::Prepare);
    }

    // into_routed: in-place client-wire -> routed retype

    // Promotion must carry the data-bearing reserved prefix verbatim (the
    // non-replicated op code lives in `reserved[0..4]`) and unset only the
    // routing fields, whatever bytes the client sent in that tail.
    #[test]
    fn into_routed_keeps_client_context_and_clears_routing_fields() {
        const RESERVED_OFF: usize = std::mem::offset_of!(RequestHeader, reserved);

        let mut owned = header_bytes(Command::Request, 256);
        {
            let buf = owned.as_mut_slice();
            for (index, byte) in buf[RESERVED_OFF..RESERVED_OFF + 60].iter_mut().enumerate() {
                *byte = u8::try_from(index).expect("60 fits u8") + 1;
            }
        }
        let request = Message::<RequestHeader>::try_from(owned).expect("valid client frame");
        let client_header = *request.header();

        let routed = request.into_routed();
        let header = routed.header();
        assert_eq!(
            header.reserved[..],
            client_header.reserved[..header.reserved.len()],
            "the reserved prefix carries data and must survive promotion"
        );
        assert_eq!(
            header.group, 0,
            "the client-sent reserved tail must not leak into `group`"
        );
        assert_eq!(header.metadata_watermark, 0);
        assert_eq!(
            header.partition_incarnation,
            client_header.partition_incarnation
        );
        assert_eq!(header.owner_generation, client_header.owner_generation);
        assert_eq!(
            header.minimum_metadata_op,
            client_header.minimum_metadata_op
        );
        assert_eq!(header.client, client_header.client);
        assert_eq!(header.operation, client_header.operation);
        assert_eq!(header.session, client_header.session);
        assert_eq!(header.request, client_header.request);
        assert_eq!(header.user_id, client_header.user_id);
    }

    // A peer-wire `Command::Request` decodes as `RoutedRequestHeader`, so its
    // validate must enforce the client-boundary field rules: a forged
    // `client = 0` frame would otherwise reach the client table's hard assert
    // and abort the metadata primary, and a `Reserved` operation would replay
    // that client's cached register reply.
    #[test]
    fn messagebag_dispatch_rejects_request_with_zero_client() {
        let mut owned = header_bytes(Command::Request, 256);
        owned.as_mut_slice()[REQUEST_CLIENT_OFF..REQUEST_CLIENT_OFF + 16]
            .copy_from_slice(&0u128.to_le_bytes());
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        assert!(matches!(
            MessageBag::try_from(generic),
            Err(ConsensusError::InvalidField(_))
        ));
    }

    #[test]
    fn messagebag_dispatch_rejects_request_with_reserved_operation() {
        let mut owned = header_bytes(Command::Request, 256);
        owned.as_mut_slice()[REQUEST_OPERATION_OFF] = Operation::Reserved as u8;
        let generic = Message::<GenericHeader>::try_from(owned).expect("valid generic");
        assert!(matches!(
            MessageBag::try_from(generic),
            Err(ConsensusError::InvalidField(_))
        ));
    }

    // ResponseBacking via SmallVec<Frozen>

    #[test]
    fn response_backing_single_fragment_roundtrip() {
        let owned = header_bytes(Command::Reply, 256);
        let frozen: Frozen<MESSAGE_ALIGN> = owned.into();
        let fragments: ResponseFragments = smallvec![frozen];
        let msg = Message::<ReplyHeader, ResponseBacking>::try_from(fragments).expect("valid");
        assert_eq!(msg.header().command, Command::Reply);
        assert_eq!(msg.fragments().len(), 1);
    }

    #[test]
    fn response_backing_empty_fragments_returns_err() {
        let fragments: ResponseFragments = smallvec![];
        let result = Message::<ReplyHeader, ResponseBacking>::try_from(fragments);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }

    #[test]
    fn response_backing_first_fragment_too_short_returns_err() {
        let owned = Owned::<MESSAGE_ALIGN>::zeroed(100);
        let frozen: Frozen<MESSAGE_ALIGN> = owned.into();
        let fragments: ResponseFragments = smallvec![frozen];
        let result = Message::<ReplyHeader, ResponseBacking>::try_from(fragments);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }

    #[test]
    fn response_backing_size_below_header_size_returns_err() {
        // First fragment is full-size, but its `size` field claims less than
        // the header; the floor must reject before any consumer slices a body.
        let owned = header_bytes(Command::Reply, size_of::<ReplyHeader>() as u32 - 1);
        let frozen: Frozen<MESSAGE_ALIGN> = owned.into();
        let fragments: ResponseFragments = smallvec![frozen];
        let result = Message::<ReplyHeader, ResponseBacking>::try_from(fragments);
        assert!(matches!(result, Err(ConsensusError::InvalidCommand { .. })));
    }
}
