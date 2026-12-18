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

//! Random 63-bit producer ids kept distinct locally across sessions.
//!
//! Producer ids cannot depend on the cluster-local session number because a
//! migrated destination cluster numbers its sessions from its own metadata log
//! start and can hand out a session number already present in imported
//! producer state. Drawing a random nonzero 63-bit id avoids that overlap
//! without a server round trip and stays valid across session renewals.

use iggy_common::IggyError;
use std::collections::HashSet;

const PRODUCER_ID_MASK: u64 = i64::MAX as u64;
const MAX_DRAW_ATTEMPTS: usize = 64;

/// Producer ids already handed out by this client across its sessions.
#[derive(Debug, Default)]
pub struct ProducerIds {
    issued: HashSet<u64>,
}

impl ProducerIds {
    /// Draw a fresh nonzero 63-bit producer id for an authenticated `session`.
    ///
    /// Drawn ids stay recorded across session renewals so this client never
    /// hands out the same id twice even if a local draw clashes.
    pub(crate) fn next(&mut self, session: u64) -> Result<u64, IggyError> {
        self.next_with(session, rand::random)
    }

    fn next_with(&mut self, session: u64, mut draw: impl FnMut() -> u64) -> Result<u64, IggyError> {
        if session == 0 {
            return Err(IggyError::Unauthenticated);
        }
        for _ in 0..MAX_DRAW_ATTEMPTS {
            let candidate = draw() & PRODUCER_ID_MASK;
            if candidate != 0 && self.issued.insert(candidate) {
                return Ok(candidate);
            }
        }
        Err(IggyError::ProducerIdsExhausted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::batch::BatchProducer;

    #[test]
    fn given_a_session_when_handing_out_ids_should_stay_nonzero_and_within_63_bits() {
        let mut ids = ProducerIds::default();
        let drawn: Vec<u64> = (0..1_000).map(|_| ids.next(4711).unwrap()).collect();
        let distinct: HashSet<u64> = drawn.iter().copied().collect();

        assert_eq!(distinct.len(), drawn.len());
        assert!(
            drawn
                .iter()
                .all(|id| *id != 0 && BatchProducer::new(*id, 0, 0).is_some())
        );
    }

    #[test]
    fn given_two_clients_with_the_same_session_when_handing_out_ids_should_never_share_one() {
        let mut first = ProducerIds::default();
        let mut second = ProducerIds::default();
        let first_ids: HashSet<u64> = (0..1_000).map(|_| first.next(4711).unwrap()).collect();
        let second_ids: Vec<u64> = (0..1_000).map(|_| second.next(4711).unwrap()).collect();

        assert!(second_ids.iter().all(|id| !first_ids.contains(id)));
    }

    #[test]
    fn given_a_local_clash_or_zero_when_drawing_ids_should_retry_and_keep_ids_across_sessions() {
        let mut ids = ProducerIds::default();
        let mut draws = [0, 1u64 << 63, (1u64 << 63) | 7, 7, 9].into_iter();
        let mut next = || draws.next().expect("scripted draw");

        assert_eq!(ids.next_with(10, &mut next), Ok(7));
        assert_eq!(
            ids.next_with(25, &mut next),
            Ok(9),
            "a renewed session retries a draw that clashed with an earlier session"
        );
    }

    #[test]
    fn given_a_stuck_generator_when_drawing_ids_should_return_producer_ids_exhausted() {
        let mut ids = ProducerIds::default();

        assert_eq!(ids.next_with(10, || 42), Ok(42));
        assert_eq!(
            ids.next_with(10, || 42),
            Err(IggyError::ProducerIdsExhausted)
        );
        assert_eq!(
            ids.next_with(10, || 0),
            Err(IggyError::ProducerIdsExhausted)
        );
    }

    #[test]
    fn given_an_unauthenticated_session_when_handing_out_an_id_should_fail() {
        let mut ids = ProducerIds::default();

        assert_eq!(ids.next(0), Err(IggyError::Unauthenticated));
    }
}
