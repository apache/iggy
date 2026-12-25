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

use super::ReconcilerCtx;
use crate::partition_helpers::{StorageDates, record_storage_revision, storage_revision};
use crate::server_error::ServerError;
use crate::storage_identity;
use consensus::{Consensus, MetadataHandle};
use message_bus::MessageBus;
use std::path::Path;

pub(super) async fn finish_storage_revision(
    ctx: &ReconcilerCtx,
) -> Result<Option<StorageDates>, ServerError> {
    if !prove_storage_revision(ctx).await? {
        return Ok(None);
    }
    if let Some(dates) = ctx.storage_dates.get() {
        return Ok(Some(dates));
    }
    let mut dates = StorageDates::read(&ctx.config.get_system_path()).await?;
    dates.incarnation = storage_identity::load(
        Path::new(&ctx.config.get_system_path()),
        ctx.cluster_id,
        ctx.self_replica_id,
    )
    .await?
    .map(|identity| identity.storage_incarnation);
    ctx.storage_dates.set(Some(dates));
    Ok(Some(dates))
}

async fn prove_storage_revision(ctx: &ReconcilerCtx) -> Result<bool, ServerError> {
    let metadata = ctx.shard.plane.metadata();
    let frontier = metadata.applied_frontier();
    if frontier.storage_verified() {
        return Ok(true);
    }
    let Some(consensus) = &metadata.consensus else {
        return Ok(false);
    };
    if !consensus.is_normal()
        || consensus.is_storage_recovering()
        || consensus.is_transferring()
        || consensus.view_log_unproven()
        || consensus.needs_superblock_persist()
    {
        return Ok(false);
    }
    if consensus.is_learner() {
        if consensus
            .adopted_view_head()
            .is_some_and(|(view, head)| view == consensus.view() && consensus.commit_min() >= head)
        {
            frontier.finish_storage_verification(ctx.shard.bus.monotonic_now());
            return Ok(true);
        }
        return Ok(false);
    }
    let system_path = ctx.config.get_system_path();
    let Some(revision) = consensus
        .storage_recovery_head()
        .filter(|head| consensus.commit_min() >= *head)
    else {
        return Ok(false);
    };
    if storage_revision(&system_path).await? != Some(revision) {
        record_storage_revision(&system_path, revision).await?;
    }
    frontier.finish_storage_verification(ctx.shard.bus.monotonic_now());
    Ok(true)
}
