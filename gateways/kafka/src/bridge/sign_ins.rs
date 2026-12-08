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

use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep_until};

/// Sign-ins that run at once.
const SIGN_INS: usize = 4;

/// Each slot stays taken this long after its sign-in started, so at most 80 sign-ins start in a
/// second.
const SIGN_IN_SPACING: Duration = Duration::from_millis(50);

/// Lets a few Iggy sign-ins of one gateway run at a time: the bridge's clients and the SASL
/// credential check together.
///
/// Each sign-in costs Iggy a password hash on a shard thread and a replicated `Register` on its
/// metadata primary, whose prepare queue holds 32 operations. The bridge's clients sign in at
/// their first call, and those calls come together when the traffic starts. The SDK sends a
/// refused sign-in again every 50 ms to 1 s, and each attempt costs another hash. Without one
/// gate, a gateway fills that queue with its own sign-ins and Iggy refuses the rest.
///
/// Two sign-ins do not pass the gate:
///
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
    /// Runs `sign_in` once a slot is free, and keeps the slot until 50 ms after the start.
    ///
    /// A caller that stops waiting for a slot started nothing. One that stops during `sign_in`
    /// cancels it, as it would without the gate.
    pub async fn run<T: Send>(&self, sign_in: impl Future<Output = T> + Send) -> T {
        // Never closed, so the wait does not fail.
        let slot = Arc::clone(&self.slots).acquire_owned().await.ok();
        let free_at = Instant::now() + SIGN_IN_SPACING;
        let signed_in = sign_in.await;
        if let Some(slot) = slot.filter(|_| Instant::now() < free_at) {
            tokio::spawn(async move {
                sleep_until(free_at).await;
                drop(slot);
            });
        }
        signed_in
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::join_all;
    use tokio::time::sleep;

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
    async fn given_a_slow_sign_in_should_free_its_slot_when_it_ends() {
        let sign_ins = SignIns::default();
        let start = Instant::now();

        sign_ins.run(sleep(SIGN_IN_SPACING.saturating_mul(4))).await;
        let next = sign_ins.run(async { Instant::now() }).await;

        assert_eq!(next - start, SIGN_IN_SPACING.saturating_mul(4));
    }
}
