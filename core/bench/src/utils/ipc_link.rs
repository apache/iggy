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
//! link, and the check after each measured batch that it still does. The
//! client signs in over TCP and moves in the background, so without the wait
//! a run with `--ipc` measures TCP until the move, or for the whole run when a
//! connection cannot move. A connection whose link closes goes back to TCP.

use std::time::Duration;

use bench_report::actor_kind::ActorKind;
use iggy::prelude::locking::IggyRwLockFn;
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

/// Returns once every connection of `client` uses the shared memory link.
/// `actor` and `actor_id` name the client in the log.
///
/// # Errors
/// [`IggyError::CannotEstablishConnection`] when a connection still uses TCP
/// at `deadline`.
pub async fn wait_until_client_uses_link(
    client: &IggyClient,
    deadline: Instant,
    actor: ActorKind,
    actor_id: u32,
) -> Result<(), IggyError> {
    wait_until(deadline, actor, actor_id, || client_uses_link(client)).await
}

/// Fails when a connection of `client` left the shared memory link. A link
/// that closes and opens again between two checks stays unseen. `actor` and
/// `actor_id` name the client in the log.
///
/// # Errors
/// [`IggyError::CannotEstablishConnection`] when a connection uses TCP.
pub async fn ensure_client_uses_link(
    client: &IggyClient,
    actor: ActorKind,
    actor_id: u32,
) -> Result<(), IggyError> {
    if client_uses_link(client).await {
        return Ok(());
    }
    error!(
        "{actor} #{actor_id} stops the run: a connection of its client left the shared memory link, so its last batch can have used TCP."
    );
    Err(IggyError::CannotEstablishConnection)
}

async fn client_uses_link(client: &IggyClient) -> bool {
    matches!(&*client.client().read().await, ClientWrapper::Tcp(tcp) if tcp.uses_ipc())
}

/// Asks `uses_link` every [`IPC_POLL_INTERVAL`] until it answers true or
/// `deadline` passes.
async fn wait_until<F, Fut>(
    deadline: Instant,
    actor: ActorKind,
    actor_id: u32,
    mut uses_link: F,
) -> Result<(), IggyError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    loop {
        if uses_link().await {
            return Ok(());
        }
        if Instant::now() >= deadline {
            error!(
                "{actor} #{actor_id} stays on TCP: a connection of its client does not use the shared memory link within {IPC_MOVE_TIMEOUT:?}. The SDK logs why each connection stays on TCP, as \"Replica N stays on TCP: <reason>\"."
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

    #[tokio::test(start_paused = true)]
    async fn given_a_client_that_moves_after_some_looks_when_waiting_should_pass_at_that_look() {
        let looks = Cell::new(0);
        let started = Instant::now();

        let outcome = wait_until(
            started + IPC_MOVE_TIMEOUT,
            ActorKind::Producer,
            ACTOR_ID,
            || {
                looks.set(looks.get() + 1);
                ready(looks.get() == LOOKS_UNTIL_MOVED)
            },
        )
        .await;

        assert!(outcome.is_ok(), "{outcome:?}");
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
            || ready(false),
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
