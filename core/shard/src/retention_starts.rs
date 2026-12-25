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

//! The first offset each voter still retains after its own retention, which
//! it reports to the metadata primary.

use crate::{IggyShard, MetadataSubmit, RestorableMetadataStm, ShardsTable};
use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::stm::migration::MigrationGate;
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::IggyNamespace;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    /// Report the retained start of the partition of `namespace` on this
    /// shard, whose topic has no retention policy left. An earlier policy can
    /// have trimmed it, and a migration needs retention off. The cleaner calls
    /// this on each pass in place of a pass that removes nothing.
    pub fn report_unretained_start(&self, namespace: IggyNamespace) {
        let report = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                self.retention_start_report(namespace, partition)
            })
            .flatten();
        if let Some(report) = report {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
        }
    }

    /// Report this voter's first retained offset to the metadata primary when
    /// local retention has trimmed past the committed deletion floor, so the
    /// primary can raise the floor to the prefix every voter already dropped.
    /// A migration source that retention trimmed equally on all voters then
    /// covers its promised range. Nothing is reported until the physical start
    /// passes the committed floor, and the floor rises only once every voter
    /// has reported, so a source whose copies diverge is still refused.
    ///
    /// The report repeats on every pass while the start stays above the
    /// floor. The metadata primary drops a repeat it already recorded, and
    /// the repeat is what rebuilds its record after a restore. A start that
    /// differs from the one recorded for this voter is reported even at the
    /// floor, which retracts the record.
    pub(crate) fn report_retention_start(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        if let Some(report) = self.retention_start_report(namespace, partition) {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
        }
    }

    /// The retention start to report for `partition`, when its first retained
    /// offset passed the committed floor or differs from the start recorded
    /// for this voter. A fenced partition still belongs to a closed import
    /// until this replica applies the opening for the whole catalog.
    fn retention_start_report(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) -> Option<ReportClusterTransitionRequest> {
        let start_offset = partition.reportable_retention_start()?;
        let consensus = partition.consensus();
        let incarnation = partition.created_revision();
        let configuration_epoch = consensus.configuration_epoch();
        let node = consensus.node_id();
        let reports = self.plane.metadata().mux_stm.streams().read(|inner| {
            if inner.cluster.migration.gate() == MigrationGate::ImportClosed {
                return false;
            }
            let Some(committed) = inner
                .committed_partition(namespace)
                .filter(|committed| committed.created_revision == incarnation)
            else {
                return false;
            };
            start_offset > committed.migration_start_offset()
                || inner
                    .retention_starts
                    .recorded(namespace.inner(), incarnation, configuration_epoch, node)
                    .is_some_and(|recorded| recorded != start_offset)
        });
        reports.then_some(ReportClusterTransitionRequest::RetentionStart {
            namespace: namespace.inner(),
            incarnation,
            configuration_epoch,
            node,
            start_offset,
        })
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Retract the retention start this voter reported for `namespace`, whose
    /// history a state transfer just installed. The installed segments can
    /// start below that start, and peers that report later would otherwise
    /// raise the floor over messages this copy holds. The start of 0 is at or
    /// below every floor, and the metadata primary drops it when it recorded
    /// no start for this voter.
    pub(crate) fn retract_retention_start(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        let consensus = partition.consensus();
        if consensus.is_learner() {
            return;
        }
        self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
            ReportClusterTransitionRequest::RetentionStart {
                namespace: namespace.inner(),
                incarnation: partition.created_revision(),
                configuration_epoch: consensus.configuration_epoch(),
                node: consensus.node_id(),
                start_offset: 0,
            },
        ));
    }
}
