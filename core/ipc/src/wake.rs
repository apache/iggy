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

//! Wake services: the events that tell a sleeping side to drain its ports.
//!
//! A sender publishes a chunk first and notifies second. On Linux the
//! listener of an event service is a Unix datagram socket, so an async
//! runtime can wait for it like for any readable fd. A notify to a
//! listener with an unread wake makes no kernel call.

use crate::config::{InvalidServiceName, service_name};
use crate::connect::IPC_MAX_CLIENT_PROCESSES;
use iceoryx2::node::Node;
use iceoryx2::port::listener::{Listener, ListenerCreateError, ListenerWaitError};
use iceoryx2::port::notifier::{Notifier, NotifierCreateError};
use iceoryx2::prelude::{EventId, FileDescriptorBased};
use iceoryx2::service::Service;
use iceoryx2::service::builder::event::{
    Builder, EventCreateError, EventOpenError, EventOpenOrCreateError,
};
use iceoryx2::service::port_factory::event::PortFactory;
use nix::sched::{CloneFlags, unshare};
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::panic;
use std::sync::{Mutex, PoisonError};
use std::thread;
use thiserror::Error;

/// Connections that one shard serves through its wake service.
pub const IPC_MAX_CONNECTIONS_PER_SHARD: usize = 256;

/// The name of the thread of [`WakeListener::new_isolated`], under the 15
/// bytes that Linux keeps.
const ISOLATED_BIND_THREAD_NAME: &str = "iggy-ipc-bind";

/// One listener bind of this process at a time.
///
/// iceoryx2 sets the umask of the whole process to `0177` before the bind
/// of a listener and puts the old value back after it. Two binds at the
/// same time save the value of each other, and then the process keeps
/// `0177` for its whole life.
static LISTENER_BIND: Mutex<()> = Mutex::new(());

/// Port factory of a wake service. [`WakeLimits`] sets its limits.
pub type WakeService<S> = PortFactory<S>;

/// A failure to create or open a wake service, to create one of its ports,
/// or to read its events.
#[derive(Debug, Error)]
pub enum WakeError {
    /// iceoryx2 refuses the service name.
    #[error(transparent)]
    Name(#[from] InvalidServiceName),
    /// iceoryx2 refuses to create the service.
    #[error("cannot create the wake service: {0}")]
    Create(EventCreateError),
    /// iceoryx2 refuses to open the service. A missing service or limits
    /// below the requested limits are such cases.
    #[error("cannot open the wake service: {0}")]
    Open(EventOpenError),
    /// iceoryx2 refuses to open or create the service.
    #[error("cannot open or create the wake service: {0}")]
    OpenOrCreate(EventOpenOrCreateError),
    /// iceoryx2 refuses the listener port. A second listener on one service
    /// is such a case.
    #[error("cannot create the listener: {0}")]
    Listener(ListenerCreateError),
    /// iceoryx2 refuses the notifier port.
    #[error("cannot create the notifier: {0}")]
    Notifier(NotifierCreateError),
    /// The listener cannot read its pending events.
    #[error("cannot read the wake events: {0}")]
    Wait(ListenerWaitError),
    /// The thread of an isolated bind does not start, or the kernel refuses
    /// it a umask of its own. A seccomp profile that blocks `unshare`, such
    /// as the default one of Docker, is such a case.
    #[error("cannot bind the listener on a thread with a umask of its own: {0}")]
    Isolate(io::Error),
}

/// Limits of one wake service. Each service has one listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeLimits {
    notifiers: usize,
    nodes: usize,
    event_ids: usize,
}

impl WakeLimits {
    /// `K/connect/wake`: each client process notifies shard 0 for a
    /// handshake request.
    pub const CONNECT: Self = Self {
        notifiers: IPC_MAX_CLIENT_PROCESSES,
        nodes: IPC_MAX_CLIENT_PROCESSES + 1,
        event_ids: 1,
    };

    /// `K/<boot>/wake/<shard>`: each connection of a shard notifies with
    /// its slot as the event id, so one wake serves all connections. Each
    /// slot can belong to another client process, so the service admits the
    /// node of the shard and one client node for each slot.
    pub const SHARD: Self = Self {
        notifiers: IPC_MAX_CONNECTIONS_PER_SHARD,
        nodes: IPC_MAX_CONNECTIONS_PER_SHARD + 1,
        event_ids: IPC_MAX_CONNECTIONS_PER_SHARD,
    };

    /// `c/<nonce>/wake`: the server notifies the client of one connection.
    pub const CLIENT: Self = Self {
        notifiers: 1,
        nodes: 2,
        event_ids: 1,
    };

    /// # Errors
    ///
    /// Returns an error if the name is invalid or iceoryx2 refuses the service.
    pub fn create<S: Service>(
        &self,
        node: &Node<S>,
        name: &str,
    ) -> Result<WakeService<S>, WakeError> {
        self.builder(node, name)?
            .create()
            .map_err(WakeError::Create)
    }

    /// # Errors
    ///
    /// Returns an error if the name is invalid, the service does not exist,
    /// or its limits are below the limits of `self`.
    pub fn open<S: Service>(
        &self,
        node: &Node<S>,
        name: &str,
    ) -> Result<WakeService<S>, WakeError> {
        self.builder(node, name)?.open().map_err(WakeError::Open)
    }

    /// For the wake service of the connect service, whose name is stable
    /// over server restarts.
    ///
    /// # Errors
    ///
    /// Returns an error if the name is invalid or iceoryx2 refuses the service.
    pub fn open_or_create<S: Service>(
        &self,
        node: &Node<S>,
        name: &str,
    ) -> Result<WakeService<S>, WakeError> {
        self.builder(node, name)?
            .open_or_create()
            .map_err(WakeError::OpenOrCreate)
    }

    fn builder<S: Service>(&self, node: &Node<S>, name: &str) -> Result<Builder<S>, WakeError> {
        Ok(node
            .service_builder(&service_name(name)?)
            .event()
            .max_listeners(1)
            .max_notifiers(self.notifiers)
            .max_nodes(self.nodes)
            .event_id_max_value(self.event_ids - 1)
            // The link has its own close signal and its own timers.
            .disable_deadline()
            .disable_notifier_created_event()
            .disable_notifier_dropped_event()
            .disable_notifier_dead_event())
    }
}

/// The listener of a wake service, as a source that an async runtime can
/// wait on for readability.
#[derive(Debug)]
pub struct WakeListener<S: Service>(Listener<S>);

impl<S: Service> WakeListener<S> {
    /// The umask of the process is `0177` while this call binds the socket
    /// of the listener. A directory that another thread creates in that
    /// time has no search bit, so call this only while no other thread
    /// creates a directory that must stay usable. A library that cannot
    /// know that uses [`Self::new_isolated`].
    ///
    /// # Errors
    ///
    /// Returns an error if iceoryx2 refuses the port. A second listener on
    /// one service is such a case.
    pub fn new(service: &WakeService<S>) -> Result<Self, WakeError> {
        let _turn = LISTENER_BIND.lock().unwrap_or_else(PoisonError::into_inner);
        Self::bind(service)
    }

    /// Binds the socket of the listener on a new thread that has a umask of
    /// its own (`unshare(CLONE_FS)`), so the umask that iceoryx2 sets for the
    /// bind never reaches another thread of the process.
    ///
    /// # Errors
    ///
    /// Returns [`WakeError::Isolate`] if the thread does not start or the
    /// kernel refuses `unshare`. Otherwise returns the errors of
    /// [`Self::new`].
    pub fn new_isolated(service: &WakeService<S>) -> Result<Self, WakeError>
    where
        WakeService<S>: Sync,
        Listener<S>: Send,
    {
        thread::scope(|scope| {
            thread::Builder::new()
                .name(ISOLATED_BIND_THREAD_NAME.to_owned())
                .spawn_scoped(scope, || {
                    // From here on this thread has a umask of its own, so
                    // the bind changes no other thread and needs no turn of
                    // LISTENER_BIND.
                    unshare(CloneFlags::CLONE_FS)
                        .map_err(|errno| WakeError::Isolate(errno.into()))?;
                    Self::bind(service)
                })
                .map_err(WakeError::Isolate)?
                .join()
                .unwrap_or_else(|panicked| panic::resume_unwind(panicked))
        })
    }

    fn bind(service: &WakeService<S>) -> Result<Self, WakeError> {
        service
            .listener_builder()
            .create()
            .map(Self)
            .map_err(WakeError::Listener)
    }

    /// Calls `on_event` with the id of each event that fired since the
    /// last drain, once for each id. It never waits.
    ///
    /// # Errors
    ///
    /// Returns an error if iceoryx2 cannot read the events.
    pub fn drain(&self, mut on_event: impl FnMut(usize)) -> Result<(), WakeError> {
        self.0
            .try_wait(|event| on_event(event.id.as_value()))
            .map(|_| ())
            .map_err(WakeError::Wait)
    }
}

impl<S: Service> AsFd for WakeListener<S>
where
    Listener<S>: FileDescriptorBased,
{
    #[expect(
        unsafe_code,
        reason = "the listener owns the descriptor and keeps it open for its own life, and the \
                  borrow cannot outlive `self`"
    )]
    fn as_fd(&self) -> BorrowedFd<'_> {
        // SAFETY: the listener owns the descriptor and keeps it open for
        // its own life. The borrow cannot outlive `self`.
        unsafe { BorrowedFd::borrow_raw(self.0.file_descriptor().native_handle()) }
    }
}

impl<S: Service> AsRawFd for WakeListener<S>
where
    Listener<S>: FileDescriptorBased,
{
    fn as_raw_fd(&self) -> RawFd {
        self.as_fd().as_raw_fd()
    }
}

/// Creates a notifier that sends `event_id` on each notify.
///
/// # Errors
///
/// Returns an error if iceoryx2 refuses the port.
pub fn notifier<S: Service>(
    service: &WakeService<S>,
    event_id: usize,
) -> Result<Notifier<S>, WakeError> {
    service
        .notifier_builder()
        .default_event_id(EventId::new(event_id))
        .create()
        .map_err(WakeError::Notifier)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::config::{ClientService, ServerService, node, server_config};
    use crate::nodes::remove_prefix_files;
    use iceoryx2::prelude::{FileName, SemanticString};
    use std::collections::BTreeSet;
    use std::fs;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    const THREADS: usize = 8;
    const BINDS_OF_ONE_THREAD: usize = 16;

    /// The umask of this process, read while no listener of it binds.
    fn umask() -> String {
        let _turn = LISTENER_BIND.lock().unwrap_or_else(PoisonError::into_inner);
        umask_now()
    }

    /// The umask that the threads of this process share at this moment.
    /// `/proc/self` names the main thread, which never leaves that umask.
    fn umask_now() -> String {
        fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("Umask:"))
            .unwrap()
            .trim()
            .to_owned()
    }

    #[test]
    fn given_isolated_binds_on_many_threads_should_never_change_the_umask_of_the_process() {
        // The turn keeps out every bind of `new` in this process, so only
        // isolated binds run while the umask is read.
        let _turn = LISTENER_BIND.lock().unwrap_or_else(PoisonError::into_inner);
        let before = umask_now();
        let prefix = format!("iggyt_{}_isolated_", std::process::id());
        let binding = AtomicBool::new(true);

        let (all_bound, seen) = thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let mut seen = BTreeSet::new();
                while binding.load(Ordering::Acquire) {
                    seen.insert(umask_now());
                }
                seen
            });
            let binders: Vec<_> = (0..THREADS)
                .map(|thread| {
                    let prefix = &prefix;
                    scope.spawn(move || {
                        let mut config = server_config();
                        config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
                        let node = node::<ClientService>(&config).unwrap();
                        for bind in 0..BINDS_OF_ONE_THREAD {
                            let service = WakeLimits::CLIENT
                                .create(&node, &format!("wake/{thread}/{bind}"))
                                .unwrap();
                            WakeListener::new_isolated(&service).unwrap();
                        }
                    })
                })
                .collect();
            // A failed bind must not skip the stop of the reader, or the scope
            // waits for it forever.
            let mut all_bound = true;
            for binder in binders {
                all_bound &= binder.join().is_ok();
            }
            binding.store(false, Ordering::Release);
            (all_bound, reader.join())
        });

        remove_prefix_files(&prefix).unwrap();
        assert!(all_bound, "a bind failed, its panic is above");
        assert_eq!(seen.unwrap(), BTreeSet::from([before]));
    }

    #[test]
    fn given_listeners_created_on_many_threads_should_leave_the_umask_of_the_process() {
        let before = umask();
        let prefix = format!("iggyt_{}_wake_", std::process::id());

        thread::scope(|scope| {
            for thread in 0..THREADS {
                let prefix = &prefix;
                scope.spawn(move || {
                    let mut config = server_config();
                    config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
                    let node = node::<ServerService>(&config).unwrap();
                    for bind in 0..BINDS_OF_ONE_THREAD {
                        let service = WakeLimits::CLIENT
                            .create(&node, &format!("wake/{thread}/{bind}"))
                            .unwrap();
                        WakeListener::new(&service).unwrap();
                    }
                });
            }
        });

        remove_prefix_files(&prefix).unwrap();
        assert_eq!(umask(), before);
    }
}
