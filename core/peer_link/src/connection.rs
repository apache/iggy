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

use crate::error::{LinkError, SettingsError};
use crate::fetch::FetchedBatch;
use crate::session::{Bound, Registration, Session};
use crate::settings::PeerLinkSettings;
use crate::transport::{ReadHalf, TlsContext, WriteHalf, dial};
use crate::wire::{ReplyHead, eviction_error, payload_frame, request_frame, stamp_header};
use bytes::BytesMut;
use compio::runtime::JoinHandle;
use futures::channel::oneshot;
use iggy_binary_protocol::codes::{BIND_SESSION_CODE, PING_CODE};
use iggy_binary_protocol::consensus::{Command, HEADER_SIZE};
use iggy_binary_protocol::requests::system::bind_session::{BindSessionRequest, SessionIdentity};
use iggy_binary_protocol::responses::messages::fetch_messages::{
    FETCH_SECTION_HEADER_SIZE, FETCH_SECTIONS_COUNT_SIZE, FetchMessagesResponse,
    FetchMessagesSectionHeader,
};
use iggy_binary_protocol::responses::users::login_register::LoginRegisterResponse;
use iggy_binary_protocol::version::IGGY_PROTOCOL_VERSION_MIN;
use iggy_binary_protocol::version::server_protocol;
use iggy_binary_protocol::{
    ClientVersionInfo, PartitionContext, RequestHeader, STATUS_OK, WireDecode, WireName,
};
use iggy_common::{IggyError, decode_session_binding, sign_in_request};
use message_bus::framing::MAX_MESSAGE_SIZE;
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// Name the peer logs for this client. The peer does not act on it.
const CLIENT_NAME: &str = "peer-link";
const REGISTER_REQUEST_ID: u64 = 0;
const REGISTER_RETRY_PAUSE: Duration = Duration::from_millis(50);
const REGISTER_RETRY_PAUSE_MAX: Duration = Duration::from_secs(1);
/// Room in the write queue for the pings and cancellations that do not take a
/// request slot.
const CONTROL_FRAMES: usize = 8;
const BATCHES_CAPACITY_MAX: usize = 64;
const DISCARD_STEP: usize = 64 * 1024;

/// How the reader takes the body of the reply to a request.
#[derive(Debug, Clone, Copy)]
pub enum Expect {
    /// One buffer with the whole frame.
    Frame,
    /// Every batch of a fetch reply in a buffer of its own.
    Fetch { targets: usize, limit: usize },
}

pub enum Reply {
    Frame {
        head: ReplyHead,
        frame: Owned<MESSAGE_ALIGN>,
    },
    Fetch(Vec<FetchedSection>),
}

pub struct FetchedSection {
    pub(crate) header: FetchMessagesSectionHeader,
    pub(crate) batches: Vec<FetchedBatch>,
}

/// One connection to one peer node, shared by every call that goes there.
///
/// A reader task matches replies to callers by request id and a writer task
/// sends the frames in the order the callers queued them. Dropping the
/// connection stops both and closes the socket.
pub struct Connection {
    shared: Rc<Shared>,
    outbound: async_channel::Sender<Vec<u8>>,
    free_slots: async_channel::Receiver<()>,
    returned_slots: async_channel::Sender<()>,
    _reader: JoinHandle<()>,
    _writer: JoinHandle<()>,
}

struct Shared {
    address: SocketAddr,
    session: Rc<RefCell<Session>>,
    bound: Bound,
    pending: RefCell<HashMap<u64, Pending>>,
    closed: RefCell<Option<LinkError>>,
    last_read: Cell<Instant>,
    /// A peer that sent nothing for this long, pings included, is gone.
    silence_limit: Duration,
}

struct Pending {
    expect: Expect,
    reply: oneshot::Sender<Result<Reply, LinkError>>,
}

impl Connection {
    /// Connects, then registers the session of the link or binds the one it
    /// already has, within `settings.connect_timeout`. The wait for the
    /// registration of another connection does not count: that one runs
    /// within its own timeout, and this node may answer in time.
    pub(crate) async fn open(
        address: SocketAddr,
        tls: Option<&TlsContext>,
        settings: &PeerLinkSettings,
        session: Rc<RefCell<Session>>,
    ) -> Result<Self, LinkError> {
        let mut deadline = Instant::now() + settings.connect_timeout;
        let host = settings.host_name(address.ip());
        let (mut read, mut write) = before(deadline, async {
            dial(address, tls, host).await.map_err(|error| {
                debug!(%address, %error, "cannot connect to the peer node");
                LinkError::Unreachable
            })
        })
        .await?;
        let bound = loop {
            let (fence, identity) = {
                let session = session.borrow();
                (session.fence(), session.identity())
            };
            let Some(identity) = identity else {
                let registration = session.borrow_mut().registration();
                match registration {
                    Registration::Run(done) => {
                        let _running = Registering {
                            session: &session,
                            fence,
                            _done: done,
                        };
                        break before(
                            deadline,
                            register(&mut read, &mut write, settings, &session),
                        )
                        .await?;
                    }
                    Registration::Wait(running) => {
                        let waited = Instant::now();
                        // Only ever closed, by the end of the registration.
                        let _: Option<()> = running.recv().await.ok();
                        deadline += waited.elapsed();
                        continue;
                    }
                }
            };
            match before(deadline, bind(&mut read, &mut write, &session)).await {
                Ok(bound) => {
                    session.borrow_mut().note_bound();
                    break bound;
                }
                // The peer no longer knows the session, or holds another one
                // of the client, so the link starts a new one on this
                // connection.
                Err(
                    LinkError::Permission(IggyError::Unauthenticated)
                    | LinkError::NotCommitted
                    | LinkError::Rejected(IggyError::InvalidSession(_)),
                ) => session.borrow_mut().reset(fence, identity.session)?,
                Err(LinkError::Transient(IggyError::TransientNotAccepted))
                    if session.borrow_mut().note_bind_behind() =>
                {
                    session.borrow_mut().reset(fence, identity.session)?;
                }
                Err(error) => return Err(error),
            }
        };
        let shared = Rc::new(Shared {
            address,
            session,
            bound,
            pending: RefCell::new(HashMap::with_capacity(settings.max_in_flight)),
            closed: RefCell::new(None),
            last_read: Cell::new(Instant::now()),
            silence_limit: settings.keepalive_interval * 2 + settings.request_timeout,
        });
        let (outbound, queued) = async_channel::bounded(settings.max_in_flight + CONTROL_FRAMES);
        let (returned_slots, free_slots) = async_channel::bounded(settings.max_in_flight);
        for _ in 0..settings.max_in_flight {
            // The channel holds exactly this many slots.
            let _: Option<()> = returned_slots.try_send(()).ok();
        }
        let reader = compio::runtime::spawn(read_replies(read, Rc::clone(&shared)));
        let writer = compio::runtime::spawn(write_frames(
            write,
            queued,
            Rc::clone(&shared),
            settings.keepalive_interval,
        ));
        Ok(Self {
            shared,
            outbound,
            free_slots,
            returned_slots,
            _reader: reader,
            _writer: writer,
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.shared.closed.borrow().is_some()
    }

    pub(crate) fn close(&self) {
        self.shared.close(&LinkError::ConnectionLost);
        let _: bool = self.outbound.close();
    }

    /// The session this connection is bound to.
    pub(crate) fn bound(&self) -> Bound {
        self.shared.bound
    }

    /// Sends one request and waits for its reply. `frame` starts with room
    /// for the header. A caller that stops waiting frees its slot, and the
    /// reader drops the reply if it still comes.
    ///
    /// `request_id` is the id of a write that the caller may send again in
    /// this session, `None` draws a new one.
    pub(crate) async fn request(
        &self,
        code: u32,
        context: PartitionContext,
        mut frame: BytesMut,
        request_id: Option<u64>,
        expect: Expect,
    ) -> Result<Reply, LinkError> {
        // Closed only with the connection, which the caller borrows.
        self.free_slots
            .recv()
            .await
            .map_err(|_| LinkError::ConnectionLost)?;
        let _slot = Slot(&self.returned_slots);
        if self.is_closed() {
            return Err(LinkError::ConnectionLost);
        }
        let shared = &self.shared;
        let request_id =
            request_id.unwrap_or_else(|| shared.session.borrow_mut().next_request_id());
        // The client and session of this connection's bind, also after the
        // link started a new session: the peer matches a cancel to them.
        let mut header = RequestHeader::for_request(
            code,
            shared.bound.client_id,
            request_id,
            shared.bound.session,
            &frame[HEADER_SIZE..],
        )
        .map_err(LinkError::InvalidRequest)?;
        context.stamp(&mut header);
        stamp_header(&mut frame, &header);
        let (reply, answered) = oneshot::channel();
        let _: Option<Pending> = shared
            .pending
            .borrow_mut()
            .insert(request_id, Pending { expect, reply });
        let _pending = PendingGuard {
            connection: self,
            request_id,
            cancellation: header.deferred_cancellation(),
        };
        // The slots bound the queue, so it is full only when the writer is
        // gone.
        self.outbound
            .try_send(Vec::from(frame))
            .map_err(|_| LinkError::ConnectionLost)?;
        answered.await.unwrap_or(Err(LinkError::ConnectionLost))
    }
}

/// `step` of opening a connection, which fails as unreachable once
/// `deadline` passes.
async fn before<T>(
    deadline: Instant,
    step: impl Future<Output = Result<T, LinkError>>,
) -> Result<T, LinkError> {
    compio::time::timeout(deadline.saturating_duration_since(Instant::now()), step)
        .await
        .unwrap_or(Err(LinkError::Unreachable))
}

/// The registration of the session that one connection runs at `fence`,
/// ended when it is dropped, also with the call that ran it.
struct Registering<'a> {
    session: &'a RefCell<Session>,
    fence: u64,
    _done: async_channel::Sender<()>,
}

impl Drop for Registering<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.session.borrow_mut().end_registration(self.fence) {
            warn!(%error, "cannot start a new peer session");
        }
    }
}

struct Slot<'a>(&'a async_channel::Sender<()>);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let _: Option<()> = self.0.try_send(()).ok();
    }
}

struct PendingGuard<'a> {
    connection: &'a Connection,
    request_id: u64,
    cancellation: Option<RequestHeader>,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        let unanswered = self
            .connection
            .shared
            .pending
            .borrow_mut()
            .remove(&self.request_id)
            .is_some();
        // A fetch the caller left would hold its wait on the peer until the
        // timeout of the request. Best effort: without room in the queue the
        // peer ends the wait on its own.
        if unanswered && let Some(cancellation) = self.cancellation {
            let _: Option<()> = self
                .connection
                .outbound
                .try_send(bytemuck::bytes_of(&cancellation).to_vec())
                .ok();
        }
    }
}

impl Shared {
    fn close(&self, error: &LinkError) {
        let pending = {
            let mut closed = self.closed.borrow_mut();
            if closed.is_some() {
                return;
            }
            *closed = Some(error.clone());
            std::mem::take(&mut *self.pending.borrow_mut())
        };
        debug!(address = %self.address, %error, waiting = pending.len(), "peer connection closed");
        for (_, waiting) in pending {
            let _: Option<()> = waiting.reply.send(Err(error.clone())).ok();
        }
    }

    fn ping(&self) -> Option<Vec<u8>> {
        let mut session = self.session.borrow_mut();
        let request_id = session.next_request_id();
        RequestHeader::for_request(
            PING_CODE,
            self.bound.client_id,
            request_id,
            self.bound.session,
            &[],
        )
        .ok()
        .map(|header| bytemuck::bytes_of(&header).to_vec())
    }
}

async fn write_frames(
    mut write: WriteHalf,
    queued: async_channel::Receiver<Vec<u8>>,
    shared: Rc<Shared>,
    keepalive_interval: Duration,
) {
    loop {
        let frame = match compio::time::timeout(keepalive_interval, queued.recv()).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(_)) => return,
            // The peer stops renewing the session of a connection that
            // stays silent, also while a fetch waits on it.
            Err(_) => match shared.ping() {
                Some(frame) => frame,
                None => continue,
            },
        };
        if shared.closed.borrow().is_some() {
            return;
        }
        // Every ping gets a reply, so an open connection is never this
        // silent. Without the check a fetch would wait out its whole
        // timeout on a peer that vanished.
        if shared.last_read.get().elapsed() > shared.silence_limit {
            debug!(address = %shared.address, "the peer went silent");
            shared.close(&LinkError::ConnectionLost);
            return;
        }
        if let Err(error) = write.write_frame(frame).await {
            debug!(address = %shared.address, %error, "write to the peer failed");
            shared.close(&LinkError::ConnectionLost);
            return;
        }
    }
}

async fn read_replies(mut read: ReadHalf, shared: Rc<Shared>) {
    loop {
        if let Err(error) = read_reply(&mut read, &shared).await {
            shared.close(&error);
            return;
        }
    }
}

async fn read_reply(read: &mut ReadHalf, shared: &Shared) -> Result<(), LinkError> {
    let (head, buffer) = read_header(read).await?;
    shared.last_read.set(Instant::now());
    if head.command == Command::Eviction {
        let error = eviction_error(buffer.as_slice());
        warn!(address = %shared.address, %error, "the peer ended the session");
        shared
            .session
            .borrow_mut()
            .reset(shared.bound.fence, shared.bound.session)?;
        return Err(error.into());
    }
    if let Some(commit) = head.metadata_commit() {
        shared.session.borrow_mut().observe_metadata_commit(commit);
    }
    let pending = shared.pending.borrow_mut().remove(&head.request);
    match pending {
        Some(Pending {
            expect: Expect::Fetch { targets, limit },
            reply,
        }) if head.status == STATUS_OK => {
            let sections = match read_fetch(read, &head, targets, limit).await {
                Ok(sections) => sections,
                Err(error) => {
                    let _: Option<()> = reply.send(Err(error.clone())).ok();
                    return Err(error);
                }
            };
            let _: Option<()> = reply.send(Ok(Reply::Fetch(sections))).ok();
        }
        Some(pending) => {
            if head.size > MAX_MESSAGE_SIZE {
                return Err(LinkError::malformed("reply is larger than a frame may be"));
            }
            let frame = read
                .read_more(buffer, head.body_len())
                .await
                .map_err(|_| LinkError::ConnectionLost)?;
            let _: Option<()> = pending.reply.send(Ok(Reply::Frame { head, frame })).ok();
        }
        // No caller waits for the reply to a ping, nor for one that came
        // after its caller left.
        None => discard(read, buffer, head.body_len()).await?,
    }
    Ok(())
}

/// Reads `remaining` bytes that nobody takes, a bounded piece at a time: the
/// reply to a fetch its caller left can be as large as the fetch allowed.
async fn discard(
    read: &mut ReadHalf,
    mut scratch: Owned<MESSAGE_ALIGN>,
    mut remaining: usize,
) -> Result<(), LinkError> {
    while remaining > 0 {
        let step = remaining.min(DISCARD_STEP);
        scratch.truncate(0);
        scratch = read
            .read_more(scratch, step)
            .await
            .map_err(|_| LinkError::ConnectionLost)?;
        remaining -= step;
    }
    Ok(())
}

async fn read_header(read: &mut ReadHalf) -> Result<(ReplyHead, Owned<MESSAGE_ALIGN>), LinkError> {
    let buffer = read
        .read_more(Owned::with_capacity(HEADER_SIZE), HEADER_SIZE)
        .await
        .map_err(|_| LinkError::ConnectionLost)?;
    let head = ReplyHead::parse(buffer.as_slice())?;
    Ok((head, buffer))
}

/// Reads the body of a fetch reply: the section table, then every batch into
/// a buffer of its own, so a batch can go to a partition without a copy.
async fn read_fetch(
    read: &mut ReadHalf,
    head: &ReplyHead,
    targets: usize,
    limit: usize,
) -> Result<Vec<FetchedSection>, LinkError> {
    let body_len = head.body_len();
    if body_len > limit || body_len < FETCH_SECTIONS_COUNT_SIZE {
        return Err(LinkError::malformed("fetch reply size is out of range"));
    }
    let table = read
        .read_more(
            Owned::with_capacity(FetchMessagesResponse::head_size(targets)),
            FETCH_SECTIONS_COUNT_SIZE,
        )
        .await
        .map_err(|_| LinkError::ConnectionLost)?;
    let mut count = [0_u8; FETCH_SECTIONS_COUNT_SIZE];
    count.copy_from_slice(table.as_slice());
    let count = u32::from_le_bytes(count) as usize;
    let head_len = FetchMessagesResponse::head_size(count);
    if count > targets || head_len > body_len {
        return Err(LinkError::malformed(
            "fetch reply has more sections than it can",
        ));
    }
    let table = read
        .read_more(table, head_len - FETCH_SECTIONS_COUNT_SIZE)
        .await
        .map_err(|_| LinkError::ConnectionLost)?;
    let (entries, _) =
        table.as_slice()[FETCH_SECTIONS_COUNT_SIZE..].as_chunks::<FETCH_SECTION_HEADER_SIZE>();
    let mut headers = Vec::with_capacity(count);
    let mut records_len = 0_usize;
    for entry in entries {
        let (header, _) = FetchMessagesSectionHeader::decode(entry)?;
        if header.status != STATUS_OK && header.records_len != 0 {
            return Err(LinkError::malformed("fetch error section carries records"));
        }
        records_len = records_len.saturating_add(header.records_len as usize);
        headers.push(header);
    }
    if head_len + records_len != body_len {
        return Err(LinkError::malformed("fetch sections do not fill the reply"));
    }
    let mut sections = Vec::with_capacity(count);
    for header in headers {
        let mut batches =
            Vec::with_capacity((header.messages_count as usize).min(BATCHES_CAPACITY_MAX));
        let mut remaining = header.records_len as usize;
        while remaining > 0 {
            let batch = FetchedBatch::read(read, remaining).await?;
            remaining -= batch.bytes().len();
            batches.push(batch);
        }
        sections.push(FetchedSection { header, batches });
    }
    Ok(sections)
}

async fn register(
    read: &mut ReadHalf,
    write: &mut WriteHalf,
    settings: &PeerLinkSettings,
    session: &RefCell<Session>,
) -> Result<Bound, LinkError> {
    let declared = IGGY_PROTOCOL_VERSION_MIN;
    let (fence, client_id, bind_secret, identifier, metadata_watermark) = {
        let session = session.borrow();
        (
            session.fence(),
            session.client_id(),
            session.bind_secret(),
            session.register_identifier(),
            session.metadata_watermark(),
        )
    };
    let (code, payload) =
        sign_in_request(&settings.credentials, version_info(declared)?, bind_secret)
            .map_err(SettingsError::Credentials)?;
    let mut frame = payload_frame(&payload);
    let mut header = RequestHeader::for_request(code, client_id, REGISTER_REQUEST_ID, 0, &payload)
        .map_err(LinkError::InvalidRequest)?;
    header.request_checksum = identifier;
    stamp_header(&mut frame, &header);
    let frame = Vec::from(frame);
    let mut pause = REGISTER_RETRY_PAUSE;
    loop {
        let reply = exchange(read, write, frame.clone(), REGISTER_REQUEST_ID).await;
        match reply {
            Ok(response) => {
                let registered = LoginRegisterResponse::decode_from(&response)?;
                if registered.session == 0 {
                    return Err(LinkError::malformed("the peer registered session zero"));
                }
                let identity = SessionIdentity {
                    client_id,
                    session: registered.session,
                    metadata_watermark,
                };
                let negotiated = negotiate_binding(
                    read,
                    write,
                    session,
                    identity,
                    declared,
                    registered.server_protocol_version,
                )
                .await?;
                return session
                    .borrow_mut()
                    .bind_at(fence, registered.session, registered.user_id, negotiated)
                    .ok_or(LinkError::SessionChanged);
            }
            // Not committed, so the same registration goes again and still
            // registers one session.
            Err(
                LinkError::NotCommitted | LinkError::Transient(IggyError::TransientNotAccepted),
            ) => {
                compio::time::sleep(pause).await;
                pause = (pause * 2).min(REGISTER_RETRY_PAUSE_MAX);
            }
            Err(error) => return Err(error),
        }
    }
}

async fn bind(
    read: &mut ReadHalf,
    write: &mut WriteHalf,
    session: &RefCell<Session>,
) -> Result<Bound, LinkError> {
    let (identity, bound) = {
        let session = session.borrow();
        let (Some(identity), Some(bound)) = (session.identity(), session.bound()) else {
            return Err(LinkError::Permission(IggyError::Unauthenticated));
        };
        (identity, bound)
    };
    let mut declared = bound.protocol;
    let reply = match bind_version(read, write, session, identity, declared).await {
        Err(LinkError::Rejected(IggyError::IncompatibleProtocolVersion(..)))
            if declared != IGGY_PROTOCOL_VERSION_MIN =>
        {
            declared = IGGY_PROTOCOL_VERSION_MIN;
            bind_version(read, write, session, identity, declared).await?
        }
        result => result?,
    };
    let protocol = negotiate_binding(
        read,
        write,
        session,
        identity,
        declared,
        reply.server_protocol_version,
    )
    .await?;
    if session
        .borrow()
        .bound()
        .is_none_or(|current| !current.same_session(bound))
    {
        return Err(LinkError::SessionChanged);
    }
    Ok(Bound { protocol, ..bound })
}

async fn negotiate_binding(
    read: &mut ReadHalf,
    write: &mut WriteHalf,
    session: &RefCell<Session>,
    identity: SessionIdentity,
    declared: u32,
    maximum: u32,
) -> Result<u32, LinkError> {
    let negotiated = server_protocol(maximum);
    if negotiated != declared {
        let _: LoginRegisterResponse =
            bind_version(read, write, session, identity, negotiated).await?;
    }
    Ok(negotiated)
}

async fn bind_version(
    read: &mut ReadHalf,
    write: &mut WriteHalf,
    session: &RefCell<Session>,
    identity: SessionIdentity,
    protocol_version: u32,
) -> Result<LoginRegisterResponse, LinkError> {
    let (bind_secret, request_id) = {
        let mut session = session.borrow_mut();
        if session.client_id() != identity.client_id {
            return Err(LinkError::SessionChanged);
        }
        (session.bind_secret(), session.next_request_id())
    };
    let request = BindSessionRequest {
        version_info: version_info(protocol_version)?,
        identity,
        bind_secret,
    };
    let mut frame = request_frame(&request);
    let header = RequestHeader::for_request(
        BIND_SESSION_CODE,
        identity.client_id,
        request_id,
        identity.session,
        &frame[HEADER_SIZE..],
    )
    .map_err(LinkError::InvalidRequest)?;
    stamp_header(&mut frame, &header);
    let payload = exchange(read, write, Vec::from(frame), request_id).await?;
    Ok(decode_session_binding(&identity, &payload)?)
}

/// One request and its reply on a connection that no task reads yet.
async fn exchange(
    read: &mut ReadHalf,
    write: &mut WriteHalf,
    request_frame: Vec<u8>,
    request_id: u64,
) -> Result<Vec<u8>, LinkError> {
    write
        .write_frame(request_frame)
        .await
        .map_err(|_| LinkError::ConnectionLost)?;
    loop {
        let (head, buffer) = read_header(read).await?;
        if head.command == Command::Eviction {
            return Err(eviction_error(buffer.as_slice()).into());
        }
        if head.size > MAX_MESSAGE_SIZE {
            return Err(LinkError::malformed("reply is larger than a frame may be"));
        }
        let frame = read
            .read_more(buffer, head.body_len())
            .await
            .map_err(|_| LinkError::ConnectionLost)?;
        // A retried registration can still get the reply to an earlier try.
        if head.request == request_id {
            let payload = head.payload(frame.as_slice())?;
            return Ok(frame.as_slice()[payload].to_vec());
        }
    }
}

fn version_info(protocol_version: u32) -> Result<ClientVersionInfo, LinkError> {
    Ok(ClientVersionInfo {
        protocol_version,
        sdk_name: WireName::new(CLIENT_NAME)?,
        sdk_version: WireName::new(env!("CARGO_PKG_VERSION"))?,
    })
}
