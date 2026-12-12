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

//! The wait, after a bench client signs in, until it uses the shared memory
//! link, and the check after each measured batch that it used only the link
//! since the wait. The client signs in over TCP and moves in the background,
//! so without the wait a run with `--ipc` measures TCP until the move, or for
//! the whole run when a connection cannot move. A connection whose link
//! closes uses TCP until it moves again, and so does the connection to a
//! replica that the client finds later.

use std::time::Duration;

use bench_report::actor_kind::ActorKind;
use iggy::prelude::locking::{IggyRwLock, IggyRwLockFn};
use iggy::prelude::{ClientWrapper, IggyClient, IggyError};
use tokio::time::{Instant, sleep};
use tracing::error;

/// The longest wait for every client of a run, counted from the first client
/// that waits. On one node a client moves in less than 0.1 s. One attempt of
/// the SDK takes at most 2 s for the answer of the server and 10 s for the
/// bind of the session. A failed attempt tries again only after 30 s, so the
/// wait covers the first attempt only.
pub const IPC_MOVE_TIMEOUT: Duration = Duration::from_secs(20);

/// The pause between two looks at a client.
const IPC_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// The shared memory link of one bench client, from the end of its wait on.
pub struct IpcMonitor {
    client: IggyRwLock<ClientWrapper>,
    /// The TCP links of the client that started before the wait ended.
    starts: u64,
}

/// Returns once `client` uses the shared memory link for its connection to the
/// server on its host.
/// `actor` and `actor_id` name the client in the log.
///
/// # Errors
/// [`IggyError::CannotEstablishConnection`] when that connection still uses
/// TCP at `deadline`.
pub async fn wait_until_client_uses_link(
    client: &IggyClient,
    deadline: Instant,
    actor: ActorKind,
    actor_id: u32,
) -> Result<IpcMonitor, IggyError> {
    let client = client.client();
    let starts = wait_until(deadline, actor, actor_id, || tcp_link_starts(&client)).await?;
    Ok(IpcMonitor { client, starts })
}

impl IpcMonitor {
    /// Fails when the connection on the shared memory link used TCP after the
    /// wait: it uses TCP now, or a TCP link of it started, also when it moved
    /// to a new shared memory link since. `actor` and `actor_id` name
    /// the client in the log.
    ///
    /// # Errors
    /// [`IggyError::CannotEstablishConnection`] when a connection used TCP.
    pub async fn check(&self, actor: ActorKind, actor_id: u32) -> Result<(), IggyError> {
        if tcp_link_starts(&self.client).await == Some(self.starts) {
            return Ok(());
        }
        error!(
            "{actor} #{actor_id} stops the run: the connection of its client on the shared memory link used TCP after the wait for the link, so its last batch can have used TCP."
        );
        Err(IggyError::CannotEstablishConnection)
    }
}

/// The TCP links of `client` that started so far, if `client` uses the shared
/// memory link now. The count comes before the look
/// at the connections, so every start after a wait that ends here shows in a
/// later count.
async fn tcp_link_starts(client: &IggyRwLock<ClientWrapper>) -> Option<u64> {
    match &*client.read().await {
        ClientWrapper::Tcp(tcp) => {
            let starts = tcp.tcp_link_starts();
            tcp.uses_ipc().then_some(starts)
        }
        ClientWrapper::Iggy(_)
        | ClientWrapper::Http(_)
        | ClientWrapper::Quic(_)
        | ClientWrapper::WebSocket(_) => None,
    }
}

/// Asks `tcp_link_starts` every [`IPC_POLL_INTERVAL`] until it answers or
/// `deadline` passes, and returns the answer.
async fn wait_until<F, Fut>(
    deadline: Instant,
    actor: ActorKind,
    actor_id: u32,
    mut tcp_link_starts: F,
) -> Result<u64, IggyError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<u64>>,
{
    loop {
        if let Some(starts) = tcp_link_starts().await {
            return Ok(starts);
        }
        if Instant::now() >= deadline {
            error!(
                "{actor} #{actor_id} stays on TCP: its client does not use the shared memory link within {IPC_MOVE_TIMEOUT:?}. The SDK logs why each connection stays on TCP, as \"Replica N stays on TCP: <reason>\"."
            );
            return Err(IggyError::CannotEstablishConnection);
        }
        sleep(IPC_POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::ready;

    use super::*;

    const ACTOR_ID: u32 = 1;
    const LOOKS_UNTIL_MOVED: u32 = 3;
    const STARTS_BEFORE_THE_MOVE: u64 = 2;

    #[tokio::test(start_paused = true)]
    async fn given_a_client_that_moves_after_some_looks_when_waiting_should_pass_at_that_look_with_its_count()
     {
        let looks = Cell::new(0);
        let started = Instant::now();

        let outcome = wait_until(
            started + IPC_MOVE_TIMEOUT,
            ActorKind::Producer,
            ACTOR_ID,
            || {
                looks.set(looks.get() + 1);
                ready((looks.get() == LOOKS_UNTIL_MOVED).then_some(STARTS_BEFORE_THE_MOVE))
            },
        )
        .await;

        assert!(
            matches!(outcome, Ok(starts) if starts == STARTS_BEFORE_THE_MOVE),
            "{outcome:?}"
        );
        assert_eq!(looks.get(), LOOKS_UNTIL_MOVED);
        assert_eq!(
            started.elapsed(),
            IPC_POLL_INTERVAL * (LOOKS_UNTIL_MOVED - 1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_client_that_never_moves_when_waiting_should_fail_at_the_deadline() {
        let started = Instant::now();

        let outcome = wait_until(
            started + IPC_MOVE_TIMEOUT,
            ActorKind::Consumer,
            ACTOR_ID,
            || ready(None),
        )
        .await;

        assert!(
            matches!(outcome, Err(IggyError::CannotEstablishConnection)),
            "{outcome:?}"
        );
        assert!(started.elapsed() >= IPC_MOVE_TIMEOUT);
        assert!(started.elapsed() < IPC_MOVE_TIMEOUT + IPC_POLL_INTERVAL);
    }
}
