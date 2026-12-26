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

//! The gate that the Iggy sign-ins of one gateway pass.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep_until};

/// Dials that run at once.
const SIGN_INS: usize = 4;

/// Each slot stays taken this long after its dial started, so at most 80 dials start in a second
/// on one gateway.
const SIGN_IN_SPACING: Duration = Duration::from_millis(50);

/// Lets a few Iggy dials of one gateway run at a time: the bridge's clients and the SASL
/// credential check together. A dial signs in to the first node that answers.
///
/// Each sign-in costs Iggy a password hash on a shard thread and a replicated `Register` on its
/// metadata primary, whose prepare queue holds 32 operations. The bridge's clients sign in at
/// their first call, and those calls come together when the traffic starts. Without one gate, a
/// gateway fills that queue with its own sign-ins and Iggy refuses the rest.
///
/// The gate counts dials, so Iggy can see more sign-ins than 80 in a second from one gateway:
///
/// - One dial can try several nodes, one after the other, until one answers. In a cluster, the
///   credential check asks other nodes when one refuses, until a second one confirms it.
/// - The SDK sends a sign-in again inside its dial when Iggy refused it for a transient reason,
///   such as a full prepare queue. It waits a random time below a ceiling that starts at 50 ms
///   and doubles up to 1 s, so an attempt can follow the one before at once. Each attempt costs
///   another hash.
/// - The SDK signs a client in again by itself once Iggy ended its session, for example after the
///   gateway lost every node for longer than the session timeout, 36 s by default. The gateway does
///   not see that sign-in.
/// - The reach probe of `/ready` dials every known node at once while it has no client, so that a
///   node that does not answer delays no other. It signs in on each node that answers, and keeps
///   one client.
///
/// Every clone shares the slots.
#[derive(Debug, Clone)]
pub struct SignIns {
    slots: Arc<Semaphore>,
}

impl Default for SignIns {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(SIGN_INS)),
        }
    }
}

impl SignIns {
    /// Runs `sign_in` once a slot is free. The slot stays taken until the sign-in ends, and at
    /// least until 50 ms after it started.
    ///
    /// A caller that stops waiting for a slot started nothing. One that stops during `sign_in`
    /// cancels it, as it would without the gate, and its slot still stays taken until 50 ms after
    /// the start: the dial may have reached Iggy.
    pub async fn run<T: Send>(&self, sign_in: impl Future<Output = T> + Send) -> T {
        let slot = Slot {
            // Never closed, so the wait does not fail.
            permit: Arc::clone(&self.slots).acquire_owned().await.ok(),
            free_at: Instant::now() + SIGN_IN_SPACING,
        };
        let signed_in = sign_in.await;
        drop(slot);
        signed_in
    }
}

/// A taken slot. It frees its permit when dropped, but not before `free_at`.
struct Slot {
    permit: Option<OwnedSemaphorePermit>,
    free_at: Instant,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };
        let free_at = self.free_at;
        // Outside a runtime, nothing can wait, and the permit goes at once.
        if Instant::now() < free_at
            && let Ok(runtime) = Handle::try_current()
        {
            drop(runtime.spawn(async move {
                sleep_until(free_at).await;
                drop(permit);
            }));
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use std::future::pending;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::join_all;
    use tokio::task::yield_now;
    use tokio::time::{sleep, timeout};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn given_more_sign_ins_than_slots_when_they_start_together_should_run_four_at_once() {
        let sign_ins = SignIns::default();
        let running = AtomicUsize::new(0);
        let most = AtomicUsize::new(0);

        join_all((0..3 * SIGN_INS).map(|_| {
            sign_ins.run(async {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                sleep(Duration::from_millis(200)).await;
                running.fetch_sub(1, Ordering::SeqCst);
            })
        }))
        .await;

        assert_eq!(most.load(Ordering::SeqCst), SIGN_INS);
    }

    #[tokio::test(start_paused = true)]
    async fn given_quick_sign_ins_should_start_a_fifth_one_spacing_after_the_first() {
        let sign_ins = SignIns::default();
        let start = Instant::now();

        let started =
            join_all((0..=SIGN_INS).map(|_| sign_ins.run(async { Instant::now() }))).await;

        let fifth = started[SIGN_INS] - start;
        assert!(
            fifth >= SIGN_IN_SPACING,
            "the fifth sign-in started after {fifth:?}"
        );
        assert!(
            started[..SIGN_INS].iter().all(|at| *at == start),
            "the first four start at once"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_slow_sign_ins_in_every_slot_should_start_the_next_one_when_they_end() {
        let sign_ins = SignIns::default();
        let start = Instant::now();
        let slow = SIGN_IN_SPACING.saturating_mul(4);

        let (_, next) = tokio::join!(
            join_all((0..SIGN_INS).map(|_| sign_ins.run(sleep(slow)))),
            async {
                // The slow ones take every slot first.
                yield_now().await;
                sign_ins.run(async { Instant::now() }).await
            }
        );

        assert_eq!(next - start, slow);
    }

    #[tokio::test(start_paused = true)]
    async fn given_sign_ins_whose_callers_stop_waiting_should_keep_their_slots_for_the_spacing() {
        let sign_ins = SignIns::default();
        let start = Instant::now();
        let deadline = SIGN_IN_SPACING / 5;

        let cut_short =
            join_all((0..SIGN_INS).map(|_| timeout(deadline, sign_ins.run(pending::<()>())))).await;
        let next = sign_ins.run(async { Instant::now() }).await;

        assert!(cut_short.iter().all(Result::is_err), "each deadline passed");
        assert_eq!(next - start, SIGN_IN_SPACING);
    }
}
