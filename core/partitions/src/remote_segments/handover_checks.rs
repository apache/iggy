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

use std::collections::HashMap;
use std::rc::{Rc, Weak};
use std::time::Duration;

use futures::future;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_object_store::ObjectPrefix;

use super::{
    HandoverVersions, RemoteSegments, ReplacementVersion, STORED_SEGMENT_CHECKS,
    SegmentVerification,
};
use crate::handover::HandoverCutError;
use crate::poll_plan::DiskFault;
use crate::segment_chain::SegmentRecord;

impl RemoteSegments {
    pub(crate) fn verifies_segment_bodies(&self) -> bool {
        !self.objects.verification_read_budget(1).is_zero()
    }

    pub(crate) async fn check_handover(
        &self,
        prefix: ObjectPrefix,
        segments: &[SegmentRecord],
        versions: &mut HandoverVersions,
        for_cut: bool,
    ) -> Option<u64> {
        if !self.verifies_segment_bodies() {
            return self
                .check_segments(
                    prefix,
                    segments.iter().copied(),
                    SegmentVerification::Handover,
                )
                .filter_map(|(record, held)| future::ready((!held).then_some(record.start_offset)))
                .next()
                .await;
        }

        let source = (Rc::downgrade(&self.objects), self.layout.clone(), prefix);
        let mut previous = if versions
            .source
            .as_ref()
            .is_some_and(|(objects, layout, old)| {
                Weak::ptr_eq(objects, &source.0) && *layout == source.1 && *old == prefix
            }) {
            std::mem::take(&mut versions.segments)
        } else {
            versions.segments.clear();
            HashMap::new()
        };
        versions.source = Some(source);
        for record in segments {
            if let Some((checked, version)) = previous.remove(&record.start_offset)
                && checked == *record
            {
                // A final version pass is mandatory for cut. Checking the
                // same pair here would queue it twice on every retry.
                let matched = if for_cut {
                    Ok(true)
                } else {
                    self.check_segment_version(prefix, &version, true).await
                };
                match matched {
                    Ok(false) => {}
                    matched => {
                        let _old = versions
                            .segments
                            .insert(record.start_offset, (checked, version));
                        if matched.is_err() {
                            // A stalled HEAD did not invalidate later body proofs.
                            versions.segments.extend(previous);
                            return Some(record.start_offset);
                        }
                        continue;
                    }
                }
            }
            let Some((log, index)) = self
                .checked_segment_objects(prefix, record, SegmentVerification::Handover)
                .await
            else {
                // Keep successful checks even when a later segment is unreadable.
                return Some(record.start_offset);
            };
            // A provider without file identities cannot cheaply prove the
            // body still matches its last scan (for example, on non-Unix).
            if log.filesystem_revision.is_some() && index.filesystem_revision.is_some() {
                let version = ReplacementVersion::new(record.start_offset, &log, &index);
                let _old = versions
                    .segments
                    .insert(record.start_offset, (*record, version));
            }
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
        let check = async {
            stream::iter(records)
                .filter_map(|record| future::ready(versions.segments.get(&record.start_offset)))
                .map(|(record, version)| async move {
                    match self.check_segment_version(prefix, version, true).await {
                        Ok(true) => Ok(()),
                        Ok(false) => Err((HandoverCutError::Retry, Some(record.start_offset))),
                        Err(DiskFault::Retryable) => Err((HandoverCutError::Retry, None)),
                        Err(_) => Err((
                            HandoverCutError::Blocked(PartitionStoreBlocker::UnreadableSegment {
                                start_offset: record.start_offset,
                            }),
                            None,
                        )),
                    }
                })
                .buffered(STORED_SEGMENT_CHECKS)
                .try_for_each(|()| future::ready(Ok(())))
                .await
        };
        match self.runtime().timeout(budget, check).await {
            Some(Err((error, changed))) => {
                if let Some(offset) = changed {
                    let _old = versions.segments.remove(&offset);
                }
                Err(error)
            }
            Some(Ok(())) if self.runtime().now().saturating_duration_since(started) < budget => {
                Ok(())
            }
            _ => Err(HandoverCutError::Retry),
        }
    }

    pub(super) fn check_segments(
        &self,
        prefix: ObjectPrefix,
        segments: impl IntoIterator<Item = SegmentRecord>,
        verification: SegmentVerification,
    ) -> impl Stream<Item = (SegmentRecord, bool)> {
        // A filesystem check can occupy a verification slot for a full log
        // scan. Start the next one's deadline only after that check finishes.
        // Metadata-only providers can still check several segments at once.
        let checks = if self.verifies_segment_bodies() {
            1
        } else {
            STORED_SEGMENT_CHECKS
        };
        stream::iter(segments)
            .map(move |record| async move {
                let held = self
                    .checked_segment_objects(prefix, &record, verification)
                    .await
                    .is_some();
                (record, held)
            })
            .buffered(checks)
    }
}
