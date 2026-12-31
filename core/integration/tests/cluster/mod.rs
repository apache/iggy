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

use std::fs;
use std::path::Path;
use std::time::Duration;

use tokio::time::{Instant, sleep};

mod chaos_monkey;
mod client_table_adversarial;
mod client_table_restart;
mod common_move;
mod consumer_offset_quota;
mod crash_durability;
mod crash_offset_reuse;
mod crash_recovery_corruption;
mod failover_client_continuity;
mod fast_primary_rejoin;
mod full_restart_election;
mod geo_mode_faults;
mod geo_origin_recovery;
mod geo_topic;
mod heartbeat_mismatch;
mod idempotent_producer;
mod idle_partition_traffic;
mod membership_admin;
mod metadata_changes;
mod metadata_checkpoint_restart;
mod metadata_membership;
mod metadata_state_transfer;
mod migration;
mod migration_import;
mod migration_source;
mod multi_shard_partition_convergence;
mod parked_frame_redispatch;
mod partition_dedup;
mod partition_move;
mod partition_move_storage;
mod partition_primary_routing;
mod partition_release_recovery;
mod partition_shard_ownership;
mod partition_state_transfer;
mod partition_transfer_views;
mod placement_admin;
mod placement_operations;
mod rack_aware_clients;
mod register_forwarding;
mod release_activation;
mod release_chain;
pub mod release_compatibility;
mod replica_links;
mod replica_raw_request;
mod replica_read_batching;
mod replication_factor;
mod rolling;
mod rolling_sigkill_repro;
mod root_credentials;
mod staggered_bootstrap;
mod storage_preflight;
mod storage_recovery_fence;
mod storage_verification_gate;
mod stream_encryption;
mod stream_key_rotation;
mod tiered_storage_fs;

const STORAGE_REVISION_FILE: &str = "storage.revision";
const STORAGE_REVISION_MAGIC: &[u8; 8] = b"IGGYPSR1";
const STORAGE_REVISION_LEN: usize = 24;
const STORAGE_REVISION_PENDING: u64 = u64::MAX;
const STORAGE_PROOF_TIMEOUT: Duration = Duration::from_secs(60);
const STORAGE_PROOF_POLL: Duration = Duration::from_millis(200);

/// The revision in a node's `storage.revision`, `None` while the file is
/// absent or does not hold a whole record.
fn storage_revision(data_path: &Path) -> Option<u64> {
    let bytes = fs::read(data_path.join(STORAGE_REVISION_FILE)).ok()?;
    if bytes.len() != STORAGE_REVISION_LEN || !bytes.starts_with(STORAGE_REVISION_MAGIC) {
        return None;
    }
    let revision = bytes[8..16].try_into().ok()?;
    Some(u64::from_le_bytes(revision))
}

/// Poll until the node at `data_path` replaced the pending revision with a
/// proven one.
async fn wait_for_proven_storage(data_path: &Path) {
    let deadline = Instant::now() + STORAGE_PROOF_TIMEOUT;
    while storage_revision(data_path).is_none_or(|revision| revision == STORAGE_REVISION_PENDING) {
        assert!(
            Instant::now() < deadline,
            "the node at {} did not prove its storage within {STORAGE_PROOF_TIMEOUT:?}",
            data_path.display()
        );
        sleep(STORAGE_PROOF_POLL).await;
    }
}
