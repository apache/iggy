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

use std::rc::{Rc, Weak};
use std::time::Duration;

use futures::future;
use futures::{StreamExt, TryStreamExt, stream};
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_object_store::{ObjectPrefix, TierJobClass};

use super::{
    HandoverVersions, RemoteSegments, STORED_SEGMENT_CHECKS, SegmentVerification,
    version_pass_budget,
};
use crate::handover::HandoverCutError;
use crate::poll_plan::DiskFault;
use crate::segment_chain::SegmentRecord;

impl HandoverVersions {
    /// Share equal results after both passes have independently checked them.
    /// The caches still invalidate and refresh their entries independently.
    pub fn share_verified_versions(&mut self, other: &Self) {
        let (Some((store, layout, prefix)), Some((other_store, other_layout, other_prefix))) =
            (&self.source, &other.source)
        else {
            return;
        };
        if !Weak::ptr_eq(store, other_store) || layout != other_layout || prefix != other_prefix {
            return;
        }
        for (offset, (record, version)) in &mut self.segments {
            if let Some((other_record, other_version)) = other.segments.get(offset)
                && record == other_record
                && *version == *other_version
            {
                *version = Rc::clone(other_version);
            }
        }
    }

    pub(crate) fn recheck_budget(&self, records: &[SegmentRecord]) -> Duration {
        version_pass_budget(records.iter().map(|record| {
            self.segments
                .get(&record.start_offset)
                .is_some_and(|(_, version)| version.index.is_none())
        }))
    }
}

impl RemoteSegments {
    pub(super) fn scans_log_locally(&self) -> bool {
        !self.objects.verification_read_budget(1).is_zero()
    }

    pub(crate) async fn check_handover(
        &self,
        prefix: ObjectPrefix,
        segments: &[SegmentRecord],
        versions: &mut HandoverVersions,
        for_cut: bool,
    ) -> Option<u64> {
        let source = (Rc::downgrade(&self.objects), self.layout.clone(), prefix);
        if !versions
            .source
            .as_ref()
            .is_some_and(|(objects, layout, old)| {
                Weak::ptr_eq(objects, &source.0) && *layout == source.1 && *old == prefix
            })
        {
            versions.segments.clear();
        }
        versions.source = Some(source);
        let verification = if for_cut {
            SegmentVerification::Offer(None)
        } else {
            SegmentVerification::Transfer
        };
        let mut verified = 0;
        for record in segments {
            if let Some((checked, version)) = versions.segments.get(&record.start_offset)
                && (!self.scans_log_locally()
                    || (version.log.filesystem_revision.is_some()
                        && version
                            .index
                            .as_ref()
                            .is_none_or(|index| index.filesystem_revision.is_some())))
                && checked == record
            {
                // Cut must check these same versions in its final pass.
                if for_cut {
                    verified += 1;
                    continue;
                }
                match self.check_segment_version(prefix, version, true).await {
                    Ok(true) => {
                        verified += 1;
                        continue;
                    }
                    Ok(false) => {}
                    Err(_) => return Some(record.start_offset),
                }
            }
            let _invalidated = versions.segments.remove(&record.start_offset);
            let Some(version) = self
                .checked_segment_objects(prefix, record, verification)
                .await
            else {
                // Keep successful checks even when a later segment is unreadable.
                return Some(record.start_offset);
            };
            // On a filesystem without file identities, remember the HEADs only for this
            // cut's final pass. The next probe must inspect the bytes again.
            if for_cut
                || !self.scans_log_locally()
                || (version.log.filesystem_revision.is_some()
                    && version
                        .index
                        .as_ref()
                        .is_none_or(|index| index.filesystem_revision.is_some()))
            {
                let _old = versions
                    .segments
                    .insert(record.start_offset, (*record, Rc::new(version)));
                verified += 1;
            }
        }
        if verified != versions.segments.len() {
            // The evicted prefix is in start-offset order. Keep unaffected
            // proofs across stalled checks and drop obsolete records here.
            versions.segments.retain(|start, _| {
                segments
                    .binary_search_by_key(start, |record| record.start_offset)
                    .is_ok()
            });
        }
        None
    }

    pub(crate) async fn recheck_handover(
        &self,
        prefix: ObjectPrefix,
        records: &[SegmentRecord],
        versions: &mut HandoverVersions,
        budget: Duration,
    ) -> Result<(), HandoverCutError> {
        let started = self.runtime().now();
        let mut changed = Vec::new();
        let check = async {
            let checked = &versions.segments;
            stream::iter(records)
                .map(|record| async move {
                    let Some((previous, version)) = checked.get(&record.start_offset) else {
                        return Err(HandoverCutError::Retry);
                    };
                    if previous != record {
                        return Ok(Some(record.start_offset));
                    }
                    match self.check_segment_version(prefix, version, true).await {
                        Ok(true) => Ok(None),
                        Ok(false) => Ok(Some(record.start_offset)),
                        Err(DiskFault::Retryable) => Err(HandoverCutError::Retry),
                        Err(_) => Err(HandoverCutError::Blocked(
                            PartitionStoreBlocker::UnreadableSegment {
                                start_offset: record.start_offset,
                            },
                        )),
                    }
                })
                .buffered(STORED_SEGMENT_CHECKS)
                .try_for_each(|offset| {
                    changed.extend(offset);
                    future::ready(Ok(()))
                })
                .await
        };
        let result = self.runtime().timeout(budget, check).await;
        let stable = changed.is_empty();
        // Invalidate all observed replacements in this pass, even if a later
        // HEAD timed out. The next attempt only rescans the changed pairs.
        for offset in changed {
            let _old = versions.segments.remove(&offset);
        }
        result.ok_or(HandoverCutError::Retry)??;
        if stable && self.runtime().now().saturating_duration_since(started) < budget {
            Ok(())
        } else {
            Err(HandoverCutError::Retry)
        }
    }

    pub(super) fn concurrent_segment_checks(&self, class: TierJobClass) -> usize {
        // A filesystem check can occupy a verification slot for a full log
        // scan. Start the next one's deadline only after that check finishes.
        if self.scans_log_locally() {
            1
        } else {
            self.objects
                .job_capacity(class)
                .clamp(1, STORED_SEGMENT_CHECKS)
        }
    }
}
