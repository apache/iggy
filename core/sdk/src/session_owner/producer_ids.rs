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

//! Random 63-bit producer ids drawn locally for authenticated sessions.
//!
//! Producer ids cannot depend on the cluster-local session number because a
//! migrated destination cluster numbers its sessions from its own metadata log
//! start and can hand out a session number already present in imported
//! producer state. Drawing a random nonzero 63-bit id avoids that overlap
//! without a server round trip and stays valid across session renewals.

use iggy_common::IggyError;

const PRODUCER_ID_MASK: u64 = i64::MAX as u64;
const MAX_DRAW_ATTEMPTS: usize = 64;

/// Draw a fresh nonzero 63-bit producer id for an authenticated `session`.
pub fn next(session: u64) -> Result<u64, IggyError> {
    next_with(session, rand::random)
}

fn next_with(session: u64, mut draw: impl FnMut() -> u64) -> Result<u64, IggyError> {
    if session == 0 {
        return Err(IggyError::Unauthenticated);
    }
    for _ in 0..MAX_DRAW_ATTEMPTS {
        let candidate = draw() & PRODUCER_ID_MASK;
        if candidate != 0 {
            return Ok(candidate);
        }
    }
    Err(IggyError::ProducerIdsExhausted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::batch::BatchProducer;
    use std::collections::HashSet;

    #[test]
    fn given_a_session_when_handing_out_ids_should_stay_nonzero_and_within_63_bits() {
        let drawn: Vec<u64> = (0..1_000).map(|_| next(4711).unwrap()).collect();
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
        let first_ids: HashSet<u64> = (0..1_000).map(|_| next(4711).unwrap()).collect();
        let second_ids: Vec<u64> = (0..1_000).map(|_| next(4711).unwrap()).collect();

        assert!(second_ids.iter().all(|id| !first_ids.contains(id)));
    }

    #[test]
    fn given_zero_or_high_bit_draws_when_drawing_ids_should_retry_and_mask_to_63_bits() {
        let mut draws = [0, 1u64 << 63, (1u64 << 63) | 7, 9].into_iter();
        let mut draw = || draws.next().expect("scripted draw");

        assert_eq!(next_with(10, &mut draw), Ok(7));
        assert_eq!(next_with(25, &mut draw), Ok(9));
    }

    #[test]
    fn given_a_stuck_generator_when_drawing_ids_should_return_producer_ids_exhausted() {
        assert_eq!(next_with(10, || 0), Err(IggyError::ProducerIdsExhausted));
        assert_eq!(
            next_with(10, || 1u64 << 63),
            Err(IggyError::ProducerIdsExhausted)
        );
    }

    #[test]
    fn given_an_unauthenticated_session_when_handing_out_an_id_should_fail() {
        assert_eq!(next(0), Err(IggyError::Unauthenticated));
    }
}
