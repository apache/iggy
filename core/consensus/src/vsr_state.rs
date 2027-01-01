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

//! The durable VSR state: the consensus numbers a replica must recover from its
//! own disk after a crash, rather than infer from the WAL or relearn from a
//! peer.
//!
//! The payload `journal::superblock` persists. Consensus owns its meaning and
//! byte layout; the superblock adds framing, versioning, and integrity.
//!
//! Fixed little-endian, so it is byte-identical across replicas and stable
//! across restarts. Field order is load-bearing: reorders and width changes are
//! breaking and must ride a recovery version bump.

use std::fmt;

use iggy_binary_protocol::{CHECKSUM_UNSEALED, PrepareHeader};
use iggy_common::StorageIncarnation;

use crate::{
    ConfigurationEpoch, DVC_HEADERS_MAX, DvcHeaderKind, DvcSuffix, GroupConfiguration, MergedLog,
    RecordedConfiguration, ReplicaSet, dvc_header_kind, dvc_suffix_decode,
};

/// Size of the legacy fixed prefix. New records append a versioned recovery
/// extension, keeping adopted log identity separate from body certification.
/// Old 66/74-byte records upgrade without invented adoption evidence. A binary
/// predating the extension refuses the new record; rollback requires a consistent
/// pre-upgrade backup or a deliberate clean rejoin, never partial-file conversion.
pub const ENCODED_LEN: usize = 74;

const RECOVERY_VERSION: u16 = 2;
/// Written with a configuration or a pending storage recovery, so a healthy
/// static install keeps writing version 2.
const CONFIGURED_RECOVERY_VERSION: u16 = 3;
const RECOVERY_PREFIX_LEN: usize = ENCODED_LEN + 4;
const ADOPTED_VIEW_PRESENT: u16 = 1;
const CONFIGURATION_PRESENT: u16 = 2;
const STORAGE_RECOVERING: u16 = 4;
const ADOPTED_FIELDS_LEN: usize = 40;
/// Epoch, group, partition incarnation, member count and 7 reserved bytes.
const CONFIGURATION_FIELDS_LEN: usize = 32;
/// Node id and storage incarnation of one member.
const CONFIGURATION_MEMBER_LEN: usize = 17;

/// The layout before `offset_reserved` was appended.
///
/// [`VsrState::try_from`] accepts records of this length. Without it every
/// superblock already on disk decodes as [`VsrStateError::WrongLength`], which
/// the metadata plane treats as a durability violation and refuses the whole
/// node's boot on.
///
/// "Already on disk" is not a clustering concern. `PingPongSuperblock::open`
/// runs unconditionally in metadata recovery, so EVERY server writes one of
/// these into `metadata/superblock.a`, clustered or not, on every view change
/// and checkpoint. Every release from `server-0.9.0-edge.2` (the first that
/// carries this module at all) through `edge.6` wrote exactly 66 bytes,
/// single-node deployments that never enabled clustering included.
///
/// The 58-byte layout that preceded it is deliberately NOT accepted: it left
/// trunk before any release carried it -- `server-0.8.2-edge.1` has no
/// `vsr_state.rs`, and `edge.2` already wrote 66 -- so a record that short is
/// corruption, not history.
///
pub const ENCODED_LEN_WITHOUT_RESERVATION: usize = 66;

/// The durable consensus state of one replica for one consensus group.
///
/// A view a replica acted in must survive a crash, or it can re-participate in
/// an old view and split the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VsrState {
    /// The replica may have acknowledged prepares its storage no longer holds,
    /// so a restart resumes storage recovery. Only the metadata plane records
    /// it: a partition copy is fenced again from its own files on every load.
    pub storage_recovering: bool,
    /// Cluster this superblock belongs to. Recovery rejects a mismatch: a copied or
    /// misplaced data directory. Catches misplacement only, never staleness -- an
    /// older backup of this replica's own directory carries the right identity and
    /// passes.
    pub cluster: u128,
    /// Node id of the replica this superblock belongs to. Recovery rejects a
    /// mismatch, with the same misplacement-only scope as `cluster`.
    pub replica_id: u8,
    /// Cluster size at write time. Recovery rejects a mismatch: quorum size and the
    /// `view % replica_count` primary mapping both derive from it, so booting a
    /// resized cluster without reconfiguration splits the log.
    pub replica_count: u8,
    /// Current view.
    pub view: u32,
    /// Latest view in which this replica changed its head (adopted a `StartView`
    /// as a backup, or completed a DVC quorum as primary). `log_view <= view`.
    pub log_view: u32,
    /// Highest op known committed by the cluster at write time.
    ///
    /// A recovery lower bound and nothing more: recovery reports a gap against what the
    /// WAL can prove, but cannot act on one, since closing it needs state transfer.
    /// Kept in the durable record because that is what state transfer will read, and
    /// adding it later would mean a version bump that invalidates every record.
    pub commit_max: u64,
    /// Op of the paired checkpoint (the metadata snapshot's sequence number).
    pub checkpoint_op: u64,
    /// Integrity tag of the paired checkpoint, detecting a torn
    /// snapshot/superblock pairing across a crash.
    pub checkpoint_checksum: u128,
    /// PARTITION plane: the next message offset this replica will mint, or `0`
    /// for a group whose offset space is still empty.
    ///
    /// A durable LOWER BOUND, not a completeness claim: boot takes the max of
    /// this and whatever the recovered segments prove. It exists because
    /// nothing else durably names the frontier once the segments that carried
    /// it are gone -- a state-transfer install of an all-GC'd origin, a crash
    /// inside the install's swap window, and the fence-and-rebuild path all
    /// leave a replica whose counter would otherwise restart at 0 while the
    /// group is at N. That is not a lag: replicas re-stamp `base_offset` from
    /// this counter and recompute `batch_checksum` over it, so the next
    /// replicated prepare would persist different bytes here than on every
    /// peer, silently.
    ///
    /// The metadata plane mints no message offsets and keeps its
    /// [`HistoryCertificate`] here instead: see [`Self::history_certificate`].
    pub offset_frontier: u64,
    /// PARTITION plane: a monotone CEILING on the offsets this replica may
    /// already have minted, claimed ahead of the counter in blocks so an append
    /// pays one superblock write per block instead of one per batch.
    ///
    /// Never folded into [`Self::offset_frontier`]. The frontier is a claim
    /// about DATA, which state transfer's rewind guard refuses to destroy; a
    /// reservation names no bytes, only "an offset up to here may have reached
    /// a client". Comparing an offer against it refuses every legitimate offer
    /// below the lease headroom, and the replica cycles transfer -> refusal ->
    /// backoff forever. Boot seeds the mint counter from both; the rewind guard
    /// reads the frontier alone.
    ///
    /// The metadata plane keeps its [`HistoryCertificate`] here instead: see
    /// [`Self::history_certificate`].
    pub offset_reserved: u64,
    /// Accepted `StartView` identity, independent of the WAL's body certificate.
    pub adopted_view: Option<AdoptedView>,
    /// Recovery must recognize a later writer's roster before boot can reject
    /// its disk under the static roster. This release writes only epoch 0.
    /// The group's ordered configuration, `None` for the epoch 0
    /// configuration that the static roster derives.
    pub configuration: Option<Box<RecordedConfiguration>>,
}

/// The exact log a primary announced, not a claim that its bodies are local.
/// Persisted with the replica's view before it can vote under this log's view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptedView {
    /// View of the `StartView` that announced the log.
    pub view: u32,
    /// Group the log belongs to.
    pub group: u64,
    /// Creation revision of the partition, zero for the metadata group.
    pub partition_incarnation: u64,
    /// Head op of the announced log.
    pub op_head: u64,
    /// Commit point the primary announced.
    pub commit_max: u64,
    /// The announced headers, head first, in the order of a `DoViewChange`
    /// suffix.
    pub headers: Vec<PrepareHeader>,
}

impl AdoptedView {
    /// The announced log as a merge result, with no op committed elsewhere.
    #[must_use]
    pub fn merged_log(&self) -> MergedLog {
        MergedLog {
            op_head: self.op_head,
            commit_max: self.commit_max,
            headers: self.headers.clone(),
            committed_elsewhere: Vec::new(),
        }
    }

    /// An adopted identity may retain a repaired body without certifying the WAL.
    #[must_use]
    pub fn vouches_for(&self, header: &PrepareHeader) -> bool {
        if header.checksum == CHECKSUM_UNSEALED {
            return false;
        }
        self.headers.iter().any(|adopted| {
            if adopted.op != header.op || dvc_header_kind(adopted) != DvcHeaderKind::Valid {
                return false;
            }
            // Retransmission re-stamps the view without changing prepare identity.
            let mut resident = *header;
            resident.view = adopted.view;
            resident == *adopted
        })
    }

    /// Whether the announced log names a sealed prepare other than the
    /// committed `header` at its op, above the commit point it announced.
    /// That view then lost from the op up.
    #[must_use]
    pub fn contradicts(&self, header: &PrepareHeader) -> bool {
        header.op > self.commit_max
            && self.headers.iter().any(|named| {
                named.op == header.op
                    && named.checksum != CHECKSUM_UNSEALED
                    && named.checksum != header.checksum
            })
    }

    /// Validate the same header identities and chain accepted on the wire,
    /// together with their durable owner and advertised frontier.
    ///
    /// # Errors
    /// Refuses evidence that could not describe this replica's accepted view.
    pub fn validate(&self, cluster: u128, view: u32) -> Result<(), VsrStateError> {
        if self.view > view || self.commit_max > self.op_head {
            return Err(VsrStateError::InvalidAdoptedView);
        }
        let _: DvcSuffix =
            dvc_suffix_decode(bytemuck::cast_slice(&self.headers), self.op_head, 0, 0)
                .map_err(|_| VsrStateError::InvalidAdoptedView)?;
        if self.headers.iter().any(|header| {
            dvc_header_kind(header) == DvcHeaderKind::Valid
                && (header.cluster != cluster
                    || header.group != self.group
                    || header.partition_incarnation != self.partition_incarnation)
        }) {
            return Err(VsrStateError::InvalidAdoptedView);
        }
        Ok(())
    }
}

/// METADATA plane: the newest view whose log this replica's WAL durably holds.
///
/// `log_view` names the view a replica adopted, which can run ahead of its WAL: a
/// backup adopts a `StartView` and only then removes divergent entries and refills
/// the view's log. A crash in that window must not let the WAL be advertised under
/// the adopted view, or a `DoViewChange` presents a stale suffix as canonical.
///
/// Advanced only once a view's log is proven against the WAL, and kept through a
/// rewrite. Entries above `op` are this view's history only while no later view was
/// made durable after the binding: see [`HistoryRecovery`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryCertificate {
    /// The view whose log the WAL holds.
    pub view: u32,
    /// The WAL head the certificate is bound to.
    pub op: u64,
    /// The low 32 bits of the checksum of the entry at `op`, zero when no entry is
    /// left above the snapshot floor. The record has room for no more, and they only
    /// guard against a binding the WAL lost to a bug: a rewrite moves the binding
    /// before it removes the entry.
    pub checksum: u32,
}

impl HistoryCertificate {
    /// The certificate of `view` bound to the WAL head `op`, whose entry has
    /// `checksum`. It keeps the low 32 bits of `checksum`.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the record has room for the low 32 bits of the checksum only, see `checksum`"
    )]
    pub const fn new(view: u32, op: u64, checksum: u128) -> Self {
        Self {
            view,
            op,
            checksum: checksum as u32,
        }
    }

    /// Whether `checksum` is the entry the certificate is bound to.
    #[must_use]
    pub const fn binds(&self, checksum: u128) -> bool {
        Self::new(self.view, self.op, checksum).checksum == self.checksum
    }
}

/// What a restarted METADATA replica may claim about the WAL it recovered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryRecovery {
    /// The original prefix is `view` history. Entries from `truncate_from` up have
    /// neither that proof nor a matching adopted identity and must be dropped.
    Certified {
        /// The view the original prefix belongs to.
        view: u32,
        /// The first op to drop, `None` when every entry is proven.
        truncate_from: Option<u64>,
    },
    /// Nothing proves which view the WAL holds: the record predates certificates, or
    /// names an entry the WAL lost. Claim no view, fence the whole suffix, and vote in
    /// no election until a `StartView` gives the log a view to be proven against.
    Unproven,
}

impl HistoryRecovery {
    /// Preserve the resident prefix named by a newer durable adoption. A missing
    /// body is not a conflicting entry; replay still stops before any hole.
    /// `headers` must visit resident entries in ascending op order.
    #[must_use]
    pub fn retain_adopted_suffix(
        self,
        adopted: &AdoptedView,
        headers: impl IntoIterator<Item = PrepareHeader>,
    ) -> Self {
        let Self::Certified {
            view,
            truncate_from: Some(from),
        } = self
        else {
            return self;
        };
        if adopted.view <= view {
            return self;
        }
        let mut truncate_from = Some(from);
        for header in headers.into_iter().filter(|header| header.op >= from) {
            if !adopted.vouches_for(&header) {
                truncate_from = Some(header.op);
                break;
            }
            truncate_from = header.op.checked_add(1);
        }
        Self::Certified {
            view,
            truncate_from,
        }
    }

    /// Decide from the durable record and `headers`, the recovered WAL in
    /// ascending op order.
    ///
    /// Without a record nothing was ever made durable, so no view was adopted and
    /// the WAL is view-0 history. A solo replica's WAL is its log by definition.
    #[must_use]
    pub fn new(
        state: Option<&VsrState>,
        solo: bool,
        headers: impl IntoIterator<Item = PrepareHeader>,
    ) -> Self {
        let Some(state) = state else {
            return Self::Certified {
                view: 0,
                truncate_from: None,
            };
        };
        if solo {
            return Self::Certified {
                view: state.log_view,
                truncate_from: None,
            };
        }
        let Some(certificate) = state
            .history_certificate()
            .filter(|certificate| certificate.view <= state.log_view)
        else {
            return Self::Unproven;
        };
        let mut headers = headers.into_iter();
        // A rewrite or refill for a later view runs only once that view is durable,
        // so while it is not, every entry is still this view's history. A primary
        // of an earlier build could journal its own prepare before that, and only
        // a view that this member leads matches it. A later view alone does not:
        // a repair installs committed entries of a view not entered here (including
        // restamped copies of this replica's own earlier prepares, which keep their
        // original `header.replica`), and a source entry resent to a target names a
        // view of its own configuration.
        if state.view == certificate.view {
            let (recorded_epoch, member, replica_count) = state.configuration.as_deref().map_or(
                (0, Some(state.replica_id), state.replica_count),
                |recorded| {
                    (
                        u64::from(recorded.configuration.epoch()),
                        recorded.configuration.members().member(state.replica_id),
                        recorded.configuration.members().len(),
                    )
                },
            );
            let recorded_view = state.view;
            let checkpoint_op = state.checkpoint_op;
            return Self::Certified {
                view: certificate.view,
                truncate_from: (replica_count > 0)
                    .then_some(member)
                    .flatten()
                    .and_then(|member| {
                        let replica_count = u32::from(replica_count);
                        headers
                            .find(|header| {
                                header.view > recorded_view
                                    && header.replica == member
                                    && header.view % replica_count == u32::from(member)
                                    && header.configuration_epoch == recorded_epoch
                                    && header.op > checkpoint_op
                            })
                            .map(|header| header.op)
                    }),
            };
        }
        let anchored = certificate.op <= state.checkpoint_op;
        if anchored
            || headers
                .any(|header| header.op == certificate.op && certificate.binds(header.checksum))
        {
            return Self::Certified {
                view: certificate.view,
                truncate_from: Some(certificate.op.max(state.checkpoint_op).saturating_add(1)),
            };
        }
        Self::Unproven
    }

    /// The `log_view` the replica restores, and advertises in its `DoViewChange`.
    #[must_use]
    pub const fn log_view(&self) -> u32 {
        match *self {
            Self::Certified { view, .. } => view,
            Self::Unproven => 0,
        }
    }
}

impl VsrState {
    /// The configuration epoch whose views this record holds,
    /// [`ConfigurationEpoch::STATIC`] for a record of a static roster.
    #[must_use]
    pub fn configuration_epoch(&self) -> ConfigurationEpoch {
        self.configuration
            .as_deref()
            .map_or(ConfigurationEpoch::STATIC, |recorded| {
                recorded.configuration.epoch()
            })
    }

    /// Whether the log that this record adopted ends above `head`, so a WAL
    /// whose last op is `head` holds only a prefix of it.
    #[must_use]
    pub fn adopted_log_ends_above(&self, head: u64) -> bool {
        self.adopted_view
            .as_ref()
            .is_some_and(|adopted| adopted.op_head > head)
    }

    /// Views are ordered only within the configuration epoch that recorded them.
    #[must_use]
    pub fn durable_view_for_epoch(&self, resolved_epoch: ConfigurationEpoch) -> Option<(u32, u32)> {
        (self.configuration_epoch() == resolved_epoch).then_some((self.view, self.log_view))
    }

    /// METADATA plane: the history certificate this record carries, `None` for a
    /// record written before certificates existed.
    ///
    /// Packed into the two offset words, which the metadata plane otherwise leaves
    /// zero: `offset_frontier` holds the bound op, `offset_reserved` the view plus one
    /// in its high half and the bound checksum in its low half. The plus one keeps a
    /// certificate for view 0 apart from an old record's zero.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`offset_reserved` packs the view plus one and the checksum, 32 bits each"
    )]
    pub const fn history_certificate(&self) -> Option<HistoryCertificate> {
        let view = (self.offset_reserved >> 32) as u32;
        if view == 0 {
            return None;
        }
        Some(HistoryCertificate {
            view: view - 1,
            op: self.offset_frontier,
            checksum: self.offset_reserved as u32,
        })
    }

    /// METADATA plane: store `certificate` as [`Self::history_certificate`] reads it.
    /// A view with no room for the plus one is stored as no certificate.
    #[must_use]
    pub const fn with_history_certificate(
        mut self,
        certificate: Option<HistoryCertificate>,
    ) -> Self {
        let (op, packed) = match certificate {
            Some(certificate) => match certificate.view.checked_add(1) {
                Some(view) => (
                    certificate.op,
                    ((view as u64) << 32) | certificate.checksum as u64,
                ),
                None => (0, 0),
            },
            None => (0, 0),
        };
        self.offset_frontier = op;
        self.offset_reserved = packed;
        self
    }

    /// Refuse evidence copied from another group or partition incarnation.
    ///
    /// # Errors
    /// Returns an identity error without installing any recovered state.
    pub fn validate_group(&self, group: u64, incarnation: u64) -> Result<(), VsrStateError> {
        if self.adopted_view.as_ref().is_some_and(|adopted| {
            adopted.group != group || adopted.partition_incarnation != incarnation
        }) {
            return Err(VsrStateError::AdoptedGroupMismatch);
        }
        Ok(())
    }

    /// Encode the legacy prefix and versioned extensions atomically.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = vec![0u8; RECOVERY_PREFIX_LEN];
        out[0..16].copy_from_slice(&self.cluster.to_le_bytes());
        out[16] = self.replica_id;
        out[17] = self.replica_count;
        out[18..22].copy_from_slice(&self.view.to_le_bytes());
        out[22..26].copy_from_slice(&self.log_view.to_le_bytes());
        out[26..34].copy_from_slice(&self.commit_max.to_le_bytes());
        out[34..42].copy_from_slice(&self.checkpoint_op.to_le_bytes());
        out[42..58].copy_from_slice(&self.checkpoint_checksum.to_le_bytes());
        out[58..66].copy_from_slice(&self.offset_frontier.to_le_bytes());
        out[66..74].copy_from_slice(&self.offset_reserved.to_le_bytes());
        let version = if self.configuration.is_some() || self.storage_recovering {
            CONFIGURED_RECOVERY_VERSION
        } else {
            RECOVERY_VERSION
        };
        let configuration_flag = u16::from(self.configuration.is_some()) * CONFIGURATION_PRESENT;
        let recovery_flag = u16::from(self.storage_recovering) * STORAGE_RECOVERING;
        let adopted_flag = if self.adopted_view.is_some() {
            ADOPTED_VIEW_PRESENT
        } else {
            0
        };
        out[74..76].copy_from_slice(&version.to_le_bytes());
        out[76..78]
            .copy_from_slice(&(configuration_flag | adopted_flag | recovery_flag).to_le_bytes());
        if let Some(recorded) = &self.configuration {
            let configuration = &recorded.configuration;
            let members = configuration.members();
            out.extend_from_slice(&u64::from(configuration.epoch()).to_le_bytes());
            out.extend_from_slice(&recorded.group.to_le_bytes());
            out.extend_from_slice(&recorded.partition_incarnation.to_le_bytes());
            out.push(members.len());
            out.extend_from_slice(&[0; 7]);
            for (node, incarnation) in members.nodes().iter().zip(configuration.incarnations()) {
                out.push(*node);
                out.extend_from_slice(&u128::from(*incarnation).to_le_bytes());
            }
        }
        if let Some(adopted) = &self.adopted_view {
            out.extend_from_slice(&adopted.view.to_le_bytes());
            out.extend_from_slice(&adopted.group.to_le_bytes());
            out.extend_from_slice(&adopted.partition_incarnation.to_le_bytes());
            out.extend_from_slice(&adopted.op_head.to_le_bytes());
            out.extend_from_slice(&adopted.commit_max.to_le_bytes());
            let count = u32::try_from(adopted.headers.len()).unwrap_or(u32::MAX);
            out.extend_from_slice(&count.to_le_bytes());
            out.extend_from_slice(bytemuck::cast_slice(&adopted.headers));
        }
        out
    }
}

impl TryFrom<&[u8]> for VsrState {
    type Error = VsrStateError;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        // Length-tolerant for ONE legacy layout, the pre-`offset_reserved` record
        // every tagged release wrote. The one length check then puts every field
        // slice below in bounds by construction, so the `try_into`s cannot fail.
        //
        // `offset_reserved` is filled from `offset_frontier`, not zeroed. The two
        // agree on a record written before the reservation existed: the frontier
        // is what that build's data proved, and the write side clamps the
        // reservation up to it anyway, so this is the same value a first write
        // under this build would record. A 0 would instead claim "nothing
        // reserved" for offsets the frontier says exist.
        //
        // It cannot recover what the old build never wrote down -- offsets acked
        // out of RAM above the frontier are gone with the process either way --
        // but refusing the record recovers nothing and costs the node its boot.
        let mut padded = [0u8; ENCODED_LEN];
        let (configuration, adopted_view, storage_recovering) = if bytes.len()
            >= RECOVERY_PREFIX_LEN
        {
            let version = u16::from_le_bytes([bytes[74], bytes[75]]);
            let flags = u16::from_le_bytes([bytes[76], bytes[77]]);
            match version {
                RECOVERY_VERSION if flags & !ADOPTED_VIEW_PRESENT != 0 => {
                    return Err(VsrStateError::InvalidAdoptedView);
                }
                CONFIGURED_RECOVERY_VERSION
                    if flags
                        & !(ADOPTED_VIEW_PRESENT | CONFIGURATION_PRESENT | STORAGE_RECOVERING)
                        != 0
                        || flags & (CONFIGURATION_PRESENT | STORAGE_RECOVERING) == 0 =>
                {
                    return Err(VsrStateError::InvalidConfiguration);
                }
                RECOVERY_VERSION | CONFIGURED_RECOVERY_VERSION => {}
                version => return Err(VsrStateError::UnsupportedVersion { version }),
            }
            let payload = &bytes[RECOVERY_PREFIX_LEN..];
            let (configuration, rest) = if flags & CONFIGURATION_PRESENT == 0 {
                (None, payload)
            } else {
                let (configuration, rest) = decode_configuration(payload)?;
                (Some(Box::new(configuration)), rest)
            };
            let adopted = if flags & ADOPTED_VIEW_PRESENT != 0 {
                Some(decode_adopted_view(rest)?)
            } else if rest.is_empty() {
                None
            } else if version == RECOVERY_VERSION {
                return Err(VsrStateError::InvalidAdoptedView);
            } else {
                return Err(VsrStateError::InvalidConfiguration);
            };
            (configuration, adopted, flags & STORAGE_RECOVERING != 0)
        } else {
            (None, None, false)
        };
        match bytes.len() {
            length if length >= RECOVERY_PREFIX_LEN => {
                padded.copy_from_slice(&bytes[..ENCODED_LEN]);
            }
            ENCODED_LEN => padded.copy_from_slice(bytes),
            ENCODED_LEN_WITHOUT_RESERVATION => {
                padded[..ENCODED_LEN_WITHOUT_RESERVATION].copy_from_slice(bytes);
                padded[ENCODED_LEN_WITHOUT_RESERVATION..ENCODED_LEN]
                    .copy_from_slice(&bytes[58..66]);
            }
            actual => {
                return Err(VsrStateError::WrongLength {
                    expected: ENCODED_LEN,
                    actual,
                });
            }
        }
        let record = &padded;
        let state = Self {
            cluster: u128::from_le_bytes(field(record, 0)),
            replica_id: record[16],
            replica_count: record[17],
            view: u32::from_le_bytes(field(record, 18)),
            log_view: u32::from_le_bytes(field(record, 22)),
            commit_max: u64::from_le_bytes(field(record, 26)),
            checkpoint_op: u64::from_le_bytes(field(record, 34)),
            checkpoint_checksum: u128::from_le_bytes(field(record, 42)),
            offset_frontier: u64::from_le_bytes(field(record, 58)),
            offset_reserved: u64::from_le_bytes(field(record, 66)),
            adopted_view,
            configuration,
            storage_recovering,
        };
        // A record violating `log_view <= view` decodes into a replica that looks
        // healthy locally while `DoViewChangeHeader::validate` makes every peer drop
        // its DVCs, so it can never conclude a view change. Length validation alone
        // would let corruption inside the checksummed region through as a live
        // consensus state.
        if state.log_view > state.view {
            return Err(VsrStateError::LogViewAheadOfView {
                view: state.view,
                log_view: state.log_view,
            });
        }
        if let Some(adopted) = &state.adopted_view {
            adopted.validate(state.cluster, state.view)?;
        }
        // A learner records a configuration that does not list it, so whether
        // the local node is a voter is left to `RecordedConfiguration::check_restored`.
        if let Some(recorded) = &state.configuration {
            let members = recorded.configuration.members();
            if members.len() != state.replica_count
                || state.adopted_view.as_ref().is_some_and(|adopted| {
                    adopted.group != recorded.group
                        || adopted.partition_incarnation != recorded.partition_incarnation
                })
            {
                return Err(VsrStateError::InvalidConfiguration);
            }
        }
        Ok(state)
    }
}

/// Decode the adopted-view extension, which must fill `bytes` exactly.
fn decode_adopted_view(bytes: &[u8]) -> Result<AdoptedView, VsrStateError> {
    if bytes.len() < ADOPTED_FIELDS_LEN {
        return Err(VsrStateError::InvalidAdoptedView);
    }
    let (fields, encoded_headers) = bytes.split_at(ADOPTED_FIELDS_LEN);
    let count = u32::from_le_bytes(field(fields, 36)) as usize;
    if count > DVC_HEADERS_MAX || encoded_headers.len() != count * size_of::<PrepareHeader>() {
        return Err(VsrStateError::InvalidAdoptedView);
    }
    let mut headers = Vec::with_capacity(count);
    for chunk in encoded_headers
        .as_chunks::<{ size_of::<PrepareHeader>() }>()
        .0
    {
        headers.push(
            bytemuck::checked::try_pod_read_unaligned(chunk)
                .map_err(|_| VsrStateError::InvalidAdoptedView)?,
        );
    }
    Ok(AdoptedView {
        view: u32::from_le_bytes(field(fields, 0)),
        group: u64::from_le_bytes(field(fields, 4)),
        partition_incarnation: u64::from_le_bytes(field(fields, 12)),
        op_head: u64::from_le_bytes(field(fields, 20)),
        commit_max: u64::from_le_bytes(field(fields, 28)),
        headers,
    })
}

/// Decode the configuration section at the start of `bytes`, returning what
/// follows it.
fn decode_configuration(bytes: &[u8]) -> Result<(RecordedConfiguration, &[u8]), VsrStateError> {
    if bytes.len() < CONFIGURATION_FIELDS_LEN {
        return Err(VsrStateError::InvalidConfiguration);
    }
    let (fields, rest) = bytes.split_at(CONFIGURATION_FIELDS_LEN);
    let count = usize::from(fields[24]);
    if fields[25..].iter().any(|reserved| *reserved != 0)
        || count > crate::REPLICAS_MAX
        || rest.len() < count * CONFIGURATION_MEMBER_LEN
    {
        return Err(VsrStateError::InvalidConfiguration);
    }
    let (encoded_members, rest) = rest.split_at(count * CONFIGURATION_MEMBER_LEN);
    let mut nodes = Vec::with_capacity(count);
    let mut incarnations = Vec::with_capacity(count);
    for member in encoded_members.as_chunks::<CONFIGURATION_MEMBER_LEN>().0 {
        nodes.push(member[0]);
        incarnations.push(StorageIncarnation::from(u128::from_le_bytes(field(
            member, 1,
        ))));
    }
    let epoch = ConfigurationEpoch::from(u64::from_le_bytes(field(fields, 0)));
    // The static epoch is never recorded, so a record naming it is corrupt.
    if epoch == ConfigurationEpoch::STATIC {
        return Err(VsrStateError::InvalidConfiguration);
    }
    let members = ReplicaSet::new(&nodes).map_err(|_| VsrStateError::InvalidConfiguration)?;
    let configuration = GroupConfiguration::new(epoch, members, &incarnations)
        .map_err(|_| VsrStateError::InvalidConfiguration)?;
    Ok((
        RecordedConfiguration {
            group: u64::from_le_bytes(field(fields, 8)),
            partition_incarnation: u64::from_le_bytes(field(fields, 16)),
            configuration,
        },
        rest,
    ))
}

/// Copy a fixed-width field out of the length-validated record. Always in bounds
/// after the fixed prefix or extension length checks above.
fn field<const N: usize>(bytes: &[u8], start: usize) -> [u8; N] {
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes[start..start + N]);
    out
}

/// Failure decoding a [`VsrState`] from bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VsrStateError {
    /// The record did not match any supported fixed or extended layout.
    WrongLength {
        /// Length of the current fixed layout, in bytes.
        expected: usize,
        /// Length of the record, in bytes.
        actual: usize,
    },
    /// The record violates `log_view <= view`, so it cannot be a state any replica
    /// reached.
    LogViewAheadOfView {
        /// The recorded view.
        view: u32,
        /// The recorded `log_view`.
        log_view: u32,
    },
    /// The recovery section has a version this build cannot read.
    UnsupportedVersion {
        /// The recorded version.
        version: u16,
    },
    /// The adopted view evidence is malformed, or cannot describe the
    /// recorded view.
    InvalidAdoptedView,
    /// The adopted view belongs to another group or partition incarnation.
    AdoptedGroupMismatch,
    /// The configuration section is malformed or contradicts the record.
    InvalidConfiguration,
}

impl fmt::Display for VsrStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { version } => {
                write!(f, "unsupported VsrState recovery version {version}")
            }
            Self::InvalidAdoptedView => write!(f, "invalid durable adopted-view evidence"),
            Self::InvalidConfiguration => write!(f, "invalid durable group configuration"),
            Self::AdoptedGroupMismatch => write!(
                f,
                "durable adopted view belongs to another group or incarnation"
            ),
            Self::WrongLength { expected, actual } => {
                write!(
                    f,
                    "VsrState needs {expected} bytes (or {ENCODED_LEN_WITHOUT_RESERVATION}, \
                     the layout before the offset reservation), got {actual}"
                )
            }
            Self::LogViewAheadOfView { view, log_view } => write!(
                f,
                "VsrState log_view {log_view} exceeds view {view}, which no replica can reach"
            ),
        }
    }
}

impl std::error::Error for VsrStateError {}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
mod tests {
    use super::*;
    use crate::dvc_blank;

    #[test]
    fn given_distinct_fields_when_to_bytes_should_pin_offsets_and_round_trip() {
        // Guards the on-disk layout: a reorder or width change trips this, forcing a
        // deliberate superblock version bump. Distinct per-field values make a swap
        // between two same-width fields observable.
        let state = VsrState {
            cluster: 1,
            replica_id: 2,
            replica_count: 5,
            // Distinct per-field values make a swap between two same-width fields
            // observable, and `view > log_view` keeps the record decodable.
            view: 4,
            log_view: 3,
            commit_max: 6,
            checkpoint_op: 7,
            checkpoint_checksum: 8,
            offset_frontier: 9,
            offset_reserved: 10,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        };
        let bytes = state.to_bytes();
        assert_eq!(bytes.len(), RECOVERY_PREFIX_LEN);
        assert_eq!(bytes[0], 1, "cluster low byte");
        assert_eq!(bytes[16], 2, "replica_id");
        assert_eq!(bytes[17], 5, "replica_count");
        assert_eq!(bytes[18], 4, "view low byte");
        assert_eq!(bytes[22], 3, "log_view low byte");
        assert_eq!(bytes[26], 6, "commit_max low byte");
        assert_eq!(bytes[34], 7, "checkpoint_op low byte");
        assert_eq!(bytes[42], 8, "checkpoint_checksum low byte");
        assert_eq!(bytes[58], 9, "offset_frontier low byte");
        assert_eq!(bytes[66], 10, "offset_reserved low byte");

        assert_eq!(VsrState::try_from(&bytes[..]).unwrap(), state);
        assert!(VsrState::try_from(&bytes[..ENCODED_LEN - 1]).is_err());
    }

    #[test]
    fn given_a_static_configuration_when_encoding_should_keep_the_version_2_bytes() {
        let mut state = metadata_record(9, 8, 3);
        state.adopted_view = adopted_record().adopted_view;
        for state in [metadata_record(9, 8, 3), state] {
            let mut expected = Vec::new();
            expected.extend_from_slice(&state.cluster.to_le_bytes());
            expected.extend_from_slice(&[state.replica_id, state.replica_count]);
            expected.extend_from_slice(&state.view.to_le_bytes());
            expected.extend_from_slice(&state.log_view.to_le_bytes());
            expected.extend_from_slice(&state.commit_max.to_le_bytes());
            expected.extend_from_slice(&state.checkpoint_op.to_le_bytes());
            expected.extend_from_slice(&state.checkpoint_checksum.to_le_bytes());
            expected.extend_from_slice(&state.offset_frontier.to_le_bytes());
            expected.extend_from_slice(&state.offset_reserved.to_le_bytes());
            expected.extend_from_slice(&2u16.to_le_bytes());
            match &state.adopted_view {
                None => expected.extend_from_slice(&0u16.to_le_bytes()),
                Some(adopted) => {
                    expected.extend_from_slice(&1u16.to_le_bytes());
                    expected.extend_from_slice(&adopted.view.to_le_bytes());
                    expected.extend_from_slice(&adopted.group.to_le_bytes());
                    expected.extend_from_slice(&adopted.partition_incarnation.to_le_bytes());
                    expected.extend_from_slice(&adopted.op_head.to_le_bytes());
                    expected.extend_from_slice(&adopted.commit_max.to_le_bytes());
                    let count = u32::try_from(adopted.headers.len()).expect("fits");
                    expected.extend_from_slice(&count.to_le_bytes());
                    expected.extend_from_slice(bytemuck::cast_slice(&adopted.headers));
                }
            }

            assert_eq!(state.to_bytes(), expected);
        }
    }

    #[test]
    fn given_a_pending_storage_recovery_when_encoding_should_pin_version_3_and_round_trip() {
        for (healthy, flags) in [(metadata_record(9, 8, 3), 4u16), (adopted_record(), 5u16)] {
            let mut expected = healthy.to_bytes();
            expected[74..76].copy_from_slice(&3u16.to_le_bytes());
            expected[76..78].copy_from_slice(&flags.to_le_bytes());
            let recovering = VsrState {
                storage_recovering: true,
                ..healthy
            };

            assert_eq!(recovering.to_bytes(), expected);
            assert_eq!(VsrState::try_from(expected.as_slice()), Ok(recovering));
        }
    }

    /// A superblock written before `offset_reserved` existed must still decode:
    /// every release from `server-0.9.0-edge.2` to `edge.6` wrote that layout on
    /// both planes -- the metadata one unconditionally, so single-node
    /// deployments that never enabled clustering have one -- and the metadata
    /// plane refuses the whole node's boot on a record it cannot decode.
    #[test]
    fn given_pre_reservation_record_when_decoded_should_fill_from_the_frontier() {
        let full = VsrState {
            cluster: 3,
            replica_id: 1,
            replica_count: 3,
            view: 9,
            log_view: 8,
            commit_max: 41,
            checkpoint_op: 7,
            checkpoint_checksum: 5,
            offset_frontier: 77,
            offset_reserved: 88,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        }
        .to_bytes();

        let legacy = &full[..ENCODED_LEN_WITHOUT_RESERVATION];
        let decoded = VsrState::try_from(legacy).expect("a pre-reservation record must decode");
        assert_eq!(decoded.offset_frontier, 77);
        assert_eq!(
            decoded.offset_reserved, 77,
            "the reservation fills from the frontier, not from zero: a 0 would claim \
             nothing was reserved for offsets the frontier says exist"
        );
        assert_eq!(decoded.view, 9);
        assert_eq!(decoded.log_view, 8);
        assert_eq!(decoded.commit_max, 41);
        assert_eq!(decoded.checkpoint_op, 7);
        assert_eq!(decoded.checkpoint_checksum, 5);

        // Anything that is neither layout is still refused, the 58-byte
        // pre-frontier layout included: `server-0.8.2-edge.1` has no
        // `vsr_state.rs` and `edge.2` already wrote 66, so no release ever put a
        // 58-byte record on a disk and one that short is corruption, not
        // history.
        for short in [40, 58] {
            assert!(
                matches!(
                    VsrState::try_from(&full[..short]),
                    Err(VsrStateError::WrongLength { .. })
                ),
                "a {short}-byte record must not decode"
            );
        }
    }

    /// A zero frontier is the shape a record written before either offset field
    /// existed decodes into, and the fill must not turn that into a claim.
    #[test]
    fn given_pre_reservation_record_with_no_frontier_when_decoded_should_reserve_nothing() {
        let full = VsrState {
            cluster: 3,
            replica_id: 1,
            replica_count: 3,
            view: 2,
            log_view: 2,
            commit_max: 0,
            checkpoint_op: 0,
            checkpoint_checksum: 0,
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        }
        .to_bytes();

        let decoded = VsrState::try_from(&full[..ENCODED_LEN_WITHOUT_RESERVATION])
            .expect("a pre-reservation record must decode");
        assert_eq!(decoded.offset_frontier, 0);
        assert_eq!(decoded.offset_reserved, 0);
    }

    #[test]
    fn given_log_view_past_view_when_decoded_should_reject() {
        // Corruption inside the checksummed region can produce a length-valid record
        // that violates `log_view <= view`. Decoding it yields a replica that looks
        // healthy locally while every peer drops its DoViewChange messages
        // (`DoViewChangeHeader::validate`), so it can never conclude a view change.
        let mut bytes = VsrState {
            cluster: 1,
            replica_id: 0,
            replica_count: 3,
            view: 4,
            log_view: 4,
            commit_max: 0,
            checkpoint_op: 0,
            checkpoint_checksum: 0,
            // Distinct and nonzero: with 0 here a transposed write over the
            // trailing field would still satisfy every assertion below.
            offset_frontier: 9,
            offset_reserved: 11,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        }
        .to_bytes();
        assert_eq!(bytes[58], 9, "offset_frontier must occupy bytes 58..66");
        assert_eq!(bytes[66], 11, "offset_reserved must occupy bytes 66..74");
        bytes[22] = 5; // log_view = 5, view stays 4

        let error = VsrState::try_from(&bytes[..]).expect_err("log_view past view");
        assert_eq!(
            error,
            VsrStateError::LogViewAheadOfView {
                view: 4,
                log_view: 5
            }
        );
        assert!(
            error.to_string().contains("log_view 5 exceeds view 4"),
            "{error}"
        );
    }

    fn metadata_record(view: u32, log_view: u32, checkpoint_op: u64) -> VsrState {
        VsrState {
            cluster: 1,
            replica_id: 1,
            replica_count: 3,
            view,
            log_view,
            commit_max: 0,
            checkpoint_op,
            checkpoint_checksum: 0,
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        }
    }

    #[test]
    fn given_a_history_certificate_when_recorded_should_round_trip_and_tell_view_zero_from_none() {
        const CHECKSUM: u128 = u128::MAX - 3;
        for certificate in [
            HistoryCertificate::new(0, 0, 0),
            HistoryCertificate::new(7, 41, CHECKSUM),
        ] {
            let state = metadata_record(9, 8, 3).with_history_certificate(Some(certificate));
            let decoded = VsrState::try_from(&state.to_bytes()[..]).unwrap();
            assert_eq!(decoded, state);
            assert_eq!(decoded.history_certificate(), Some(certificate));
        }
        let certificate = HistoryCertificate::new(7, 41, CHECKSUM);
        assert!(certificate.binds(CHECKSUM));
        assert!(!certificate.binds(CHECKSUM ^ 1));

        // Records written before certificates: zero words, or the shorter layout
        // whose reservation fills from a zero frontier.
        let legacy = metadata_record(9, 8, 3);
        assert_eq!(legacy.history_certificate(), None);
        let short = &legacy.to_bytes()[..ENCODED_LEN_WITHOUT_RESERVATION];
        assert_eq!(
            VsrState::try_from(short).unwrap().history_certificate(),
            None
        );
        assert_eq!(legacy.clone().with_history_certificate(None), legacy);
    }

    #[test]
    fn given_recovered_records_when_deciding_history_should_trust_only_a_bound_certificate() {
        const WAL_HEAD: u64 = 12;
        const BINDING: u64 = 10;
        const OLD_VIEW: u32 = 5;
        const ADOPTED_VIEW: u32 = 6;
        const LED_VIEW: u32 = 7;
        // The replica of every record here.
        const OWN: u8 = 1;
        const PEER: u8 = 0;
        // Low bits set, so a binding that kept only the op would not match.
        const CHECKSUM_LOW_BITS: u128 = 0x00C0_FFEE;
        let checksum_of = |op: u64| u128::from(op) << 64 | CHECKSUM_LOW_BITS;
        let journal_with_head = |view: u32, replica: u8| {
            (1..=WAL_HEAD).map(move |op| PrepareHeader {
                op,
                checksum: checksum_of(op),
                view: if op < WAL_HEAD { OLD_VIEW } else { view },
                replica,
                ..PrepareHeader::default()
            })
        };
        let bound = |op: u64| HistoryCertificate::new(OLD_VIEW, op, checksum_of(op));
        let decide = |state: Option<VsrState>, solo: bool| {
            HistoryRecovery::new(state.as_ref(), solo, journal_with_head(OLD_VIEW, OWN))
        };
        let certified = |view: u32, truncate_from: Option<u64>| HistoryRecovery::Certified {
            view,
            truncate_from,
        };

        // Nothing was ever recorded, so nothing was adopted.
        assert_eq!(decide(None, false), certified(0, None));
        // A solo replica's WAL is its log.
        let legacy = metadata_record(ADOPTED_VIEW, ADOPTED_VIEW, 0);
        assert_eq!(
            decide(Some(legacy.clone()), true),
            certified(ADOPTED_VIEW, None)
        );
        // An earlier build recorded the adopted view with no proof of its log.
        assert_eq!(decide(Some(legacy), false), HistoryRecovery::Unproven);
        assert_eq!(HistoryRecovery::Unproven.log_view(), 0);

        let record = |view, log_view, checkpoint_op, certificate| {
            metadata_record(view, log_view, checkpoint_op)
                .with_history_certificate(Some(certificate))
        };
        // No later view was recorded, so every entry is the certified view's,
        // above the binding too.
        let same_view = record(OLD_VIEW, OLD_VIEW, 0, bound(BINDING));
        assert_eq!(
            decide(Some(same_view.clone()), false),
            certified(OLD_VIEW, None)
        );
        // Unless this replica prepared an entry of a later view that it leads:
        // it led that view before the record held it. A restamped copy of its
        // own earlier prepare in a peer's view keeps `header.replica == OWN`,
        // so a view this replica does not lead must stay.
        let own_led_head = || journal_with_head(LED_VIEW, OWN);
        assert_eq!(
            HistoryRecovery::new(Some(&same_view), false, own_led_head()),
            certified(OLD_VIEW, Some(WAL_HEAD))
        );
        assert_eq!(
            HistoryRecovery::new(
                Some(&same_view),
                false,
                journal_with_head(ADOPTED_VIEW, OWN)
            ),
            certified(OLD_VIEW, None)
        );
        // A repair installed the entry of a peer, and a checkpoint covers its op.
        assert_eq!(
            HistoryRecovery::new(Some(&same_view), false, journal_with_head(LED_VIEW, PEER)),
            certified(OLD_VIEW, None)
        );
        let covered = record(OLD_VIEW, OLD_VIEW, WAL_HEAD, bound(BINDING));
        assert_eq!(
            HistoryRecovery::new(Some(&covered), false, own_led_head()),
            certified(OLD_VIEW, None)
        );
        // The later view of an entry from the configuration before says nothing.
        let entered = VsrState {
            configuration: configured_record(&[0, 1, 2]).configuration,
            ..same_view
        };
        assert_eq!(
            HistoryRecovery::new(Some(&entered), false, own_led_head()),
            certified(OLD_VIEW, None)
        );
        // A later view was recorded, during its view change or after adopting
        // it: entries above the binding were journaled for it and are dropped.
        for log_view in [OLD_VIEW, ADOPTED_VIEW] {
            let adopted = record(ADOPTED_VIEW, log_view, 0, bound(BINDING));
            let decided = decide(Some(adopted), false);
            assert_eq!(decided, certified(OLD_VIEW, Some(BINDING + 1)));
            assert_eq!(decided.log_view(), OLD_VIEW);
        }
        // A checkpoint published over the binding anchors it, even once its drain
        // removed the bound entry.
        let drained = HistoryCertificate::new(OLD_VIEW, BINDING - 2, 1);
        let checkpointed = record(ADOPTED_VIEW, ADOPTED_VIEW, BINDING, drained);
        assert_eq!(
            decide(Some(checkpointed), false),
            certified(OLD_VIEW, Some(BINDING + 1))
        );
        // A binding the WAL no longer holds proves nothing.
        for lost in [
            bound(WAL_HEAD + 1),
            HistoryCertificate::new(OLD_VIEW, BINDING, 1),
        ] {
            let unbound = record(ADOPTED_VIEW, ADOPTED_VIEW, 0, lost);
            assert_eq!(decide(Some(unbound), false), HistoryRecovery::Unproven);
        }
        // Certified past the recorded log_view: corruption.
        let ahead = record(ADOPTED_VIEW, OLD_VIEW - 1, 0, bound(BINDING));
        assert_eq!(decide(Some(ahead), false), HistoryRecovery::Unproven);
    }
    #[test]
    fn given_adopted_headers_when_persisted_should_round_trip_independently_of_body_proof() {
        let state = adopted_record();
        let bytes = state.to_bytes();
        assert_eq!(VsrState::try_from(bytes.as_slice()).unwrap(), state);
        let legacy = VsrState::try_from(&bytes[..ENCODED_LEN]).unwrap();
        assert!(legacy.adopted_view.is_none());
        assert_eq!(legacy.history_certificate(), state.history_certificate());
        assert_eq!(state.adopted_view.as_ref().unwrap().view, state.view);
        assert!(state.history_certificate().unwrap().view < state.view);
        assert!(state.validate_group(7, 9).is_ok());
        assert_eq!(
            state.validate_group(8, 9),
            Err(VsrStateError::AdoptedGroupMismatch)
        );
        assert_eq!(
            state.validate_group(7, 10),
            Err(VsrStateError::AdoptedGroupMismatch)
        );
    }

    #[test]
    fn given_an_adopted_view_of_every_addressable_header_when_persisted_should_round_trip() {
        let full_width = u64::try_from(DVC_HEADERS_MAX).expect("fits");
        let mut state = adopted_record();
        let adopted = state.adopted_view.as_mut().expect("adopted view");
        adopted.op_head = full_width;
        adopted.headers = (0..full_width)
            .map(|back| dvc_blank(full_width - back))
            .collect();
        assert_eq!(VsrState::try_from(state.to_bytes().as_slice()), Ok(state));
    }

    #[test]
    fn given_malformed_adopted_evidence_when_decoding_should_refuse_before_recovery() {
        let original = adopted_record();
        for corrupt in 0..7 {
            let mut state = original.clone();
            let adopted = state.adopted_view.as_mut().unwrap();
            match corrupt {
                0 => adopted.view = state.view + 1,
                1 => adopted.commit_max = adopted.op_head + 1,
                2 => adopted.op_head += 1,
                3 => adopted.headers[0].checksum ^= 1,
                4 => adopted.headers[0].reserved[0] = 1,
                5 => {
                    adopted.headers[0].parent ^= 1;
                    adopted.headers[0].checksum = adopted.headers[0].identity_checksum();
                }
                6 => adopted.group += 1,
                _ => unreachable!(),
            }
            assert_eq!(
                VsrState::try_from(state.to_bytes().as_slice()),
                Err(VsrStateError::InvalidAdoptedView),
                "case {corrupt}"
            );
        }
        let mut bytes = original.to_bytes();
        bytes[RECOVERY_PREFIX_LEN + ADOPTED_FIELDS_LEN - 4
            ..RECOVERY_PREFIX_LEN + ADOPTED_FIELDS_LEN]
            .copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            VsrState::try_from(bytes.as_slice()),
            Err(VsrStateError::InvalidAdoptedView)
        );
        let mut bytes = original.to_bytes();
        bytes.pop();
        assert_eq!(
            VsrState::try_from(bytes.as_slice()),
            Err(VsrStateError::InvalidAdoptedView)
        );
        let mut bytes = original.to_bytes();
        bytes[ENCODED_LEN..ENCODED_LEN + 2]
            .copy_from_slice(&(CONFIGURED_RECOVERY_VERSION + 1).to_le_bytes());
        assert_eq!(
            VsrState::try_from(bytes.as_slice()),
            Err(VsrStateError::UnsupportedVersion {
                version: CONFIGURED_RECOVERY_VERSION + 1
            })
        );
        // Version 2 carries no section but the adopted view.
        for flag in [CONFIGURATION_PRESENT, STORAGE_RECOVERING, 8] {
            let mut bytes = metadata_record(9, 8, 3).to_bytes();
            bytes[76..78].copy_from_slice(&flag.to_le_bytes());
            assert_eq!(
                VsrState::try_from(bytes.as_slice()),
                Err(VsrStateError::InvalidAdoptedView),
                "version 2 with flag {flag}"
            );
        }
    }

    #[test]
    fn given_an_unsealed_adopted_header_when_recovering_should_truncate_its_unproven_body() {
        let mut state = adopted_record();
        let adopted = state.adopted_view.as_mut().unwrap();
        let oldest = adopted.headers.last_mut().unwrap();
        oldest.checksum = iggy_binary_protocol::CHECKSUM_UNSEALED;
        let first_unproven = oldest.op;
        let original = HistoryRecovery::Certified {
            view: state.history_certificate().unwrap().view,
            truncate_from: Some(first_unproven),
        };
        let adopted = state.adopted_view.as_ref().unwrap();
        let recovered =
            original.retain_adopted_suffix(adopted, adopted.headers.iter().rev().copied());
        assert_eq!(
            recovered, original,
            "an unsealed header cannot vouch for a repaired body even when its bytes match"
        );
    }

    #[test]
    fn given_a_configuration_when_encoding_should_pin_offsets_and_round_trip() {
        let state = configured_record(&[3, 1, 2]);
        let bytes = state.to_bytes();
        assert_eq!(
            bytes.len(),
            RECOVERY_PREFIX_LEN + CONFIGURATION_FIELDS_LEN + 3 * 17
        );
        assert_eq!(&bytes[74..76], &CONFIGURED_RECOVERY_VERSION.to_le_bytes());
        assert_eq!(&bytes[76..78], &CONFIGURATION_PRESENT.to_le_bytes());
        assert_eq!(bytes[78], 5, "configuration_epoch low byte");
        assert_eq!(bytes[86], 7, "group low byte");
        assert_eq!(bytes[94], 9, "partition_incarnation low byte");
        assert_eq!(bytes[102], 3, "member_count");
        assert_eq!(&bytes[103..110], &[0; 7], "reserved");
        assert_eq!(bytes[110], 3, "first member node");
        assert_eq!(bytes[111], 103, "first member storage incarnation low byte");
        assert_eq!(bytes[127], 1, "second member node");
        assert_eq!(VsrState::try_from(bytes.as_slice()), Ok(state.clone()));

        let mut both = state;
        both.view = 14;
        both.adopted_view = adopted_record().adopted_view;
        let bytes = both.to_bytes();
        assert_eq!(
            &bytes[76..78],
            &(CONFIGURATION_PRESENT | ADOPTED_VIEW_PRESENT).to_le_bytes()
        );
        assert_eq!(VsrState::try_from(bytes.as_slice()), Ok(both));

        let every_node = configured_record(&(0..32).collect::<Vec<u8>>());
        assert_eq!(
            VsrState::try_from(every_node.to_bytes().as_slice()),
            Ok(every_node)
        );

        let largest = 32 + 32 * CONFIGURATION_MEMBER_LEN;
        assert!(
            RECOVERY_PREFIX_LEN
                + largest
                + ADOPTED_FIELDS_LEN
                + DVC_HEADERS_MAX * size_of::<PrepareHeader>()
                <= 64 * 1024,
            "the largest record stays under the superblock payload cap"
        );
    }

    #[test]
    fn given_a_malformed_configuration_when_decoding_should_refuse_before_recovery() {
        let original = configured_record(&[3, 1, 2]);
        let encoded = original.to_bytes();
        let refused = |bytes: &[u8], case: &str| {
            assert_eq!(
                VsrState::try_from(bytes),
                Err(VsrStateError::InvalidConfiguration),
                "{case}"
            );
        };
        let patch = |offset: usize, value: &[u8]| {
            let mut bytes = encoded.clone();
            bytes[offset..offset + value.len()].copy_from_slice(value);
            bytes
        };
        refused(
            &patch(76, &(CONFIGURATION_PRESENT | 8).to_le_bytes()),
            "unknown flag bit",
        );
        refused(
            &patch(76, &0u16.to_le_bytes()),
            "version 3 without a configuration",
        );
        refused(&patch(103, &[1]), "nonzero reserved byte");
        refused(&patch(78, &0u64.to_le_bytes()), "static epoch recorded");
        refused(&patch(78, &u64::MAX.to_le_bytes()), "exhausted epoch");
        refused(&patch(102, &[0]), "no members");
        refused(&patch(102, &[2]), "count below the members written");
        refused(&patch(127, &[3]), "duplicate member");
        refused(&patch(127, &[32]), "node id of 32");
        refused(&patch(111, &[0; 16]), "unbound member at a later epoch");
        refused(&patch(17, &[2]), "group size differs from the member count");
        let mut longer = encoded.clone();
        longer.push(0);
        refused(&longer, "trailing byte");
        refused(&encoded[..encoded.len() - 1], "missing byte");
        refused(
            &encoded[..RECOVERY_PREFIX_LEN + CONFIGURATION_FIELDS_LEN - 1],
            "configuration fields cut short",
        );

        let mut bare = metadata_record(9, 8, 3).to_bytes();
        bare[74..76].copy_from_slice(&CONFIGURED_RECOVERY_VERSION.to_le_bytes());
        refused(
            &bare,
            "version 3 without a configuration or a storage recovery",
        );
        bare[76..78].copy_from_slice(&STORAGE_RECOVERING.to_le_bytes());
        assert!(VsrState::try_from(bare.as_slice()).is_ok());

        let mut foreign = original;
        foreign.view = 14;
        foreign.adopted_view = adopted_record().adopted_view;
        if let Some(recorded) = foreign.configuration.as_mut() {
            recorded.group += 1;
        }
        refused(
            &foreign.to_bytes(),
            "configuration of another group than the adopted view",
        );
    }

    fn configured_record(nodes: &[u8]) -> VsrState {
        let incarnations: Vec<_> = nodes
            .iter()
            .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
            .collect();
        let mut state = metadata_record(9, 8, 3);
        state.replica_id = nodes[1];
        state.replica_count = u8::try_from(nodes.len()).expect("fits");
        state.configuration = Some(Box::new(RecordedConfiguration {
            group: 7,
            partition_incarnation: 9,
            configuration: GroupConfiguration::new(
                ConfigurationEpoch::from(5),
                ReplicaSet::new(nodes).expect("members"),
                &incarnations,
            )
            .expect("configuration"),
        }));
        state
    }

    fn adopted_record() -> VsrState {
        let mut older = PrepareHeader {
            command: iggy_binary_protocol::Command::Prepare,
            operation: iggy_binary_protocol::Operation::CreateStream,
            cluster: 1,
            group: 7,
            partition_incarnation: 9,
            op: 25,
            commit: 24,
            timestamp: 25,
            ..PrepareHeader::default()
        };
        older.checksum = older.identity_checksum();
        let mut newer = PrepareHeader {
            op: 26,
            timestamp: 26,
            parent: older.checksum,
            ..older
        };
        newer.checksum = newer.identity_checksum();
        let mut state = metadata_record(14, 10, 0)
            .with_history_certificate(Some(HistoryCertificate::new(10, 24, 1)));
        state.adopted_view = Some(AdoptedView {
            view: 14,
            group: 7,
            partition_incarnation: 9,
            op_head: 26,
            commit_max: 25,
            headers: vec![newer, older],
        });
        state
    }

    #[test]
    fn given_a_dynamic_configuration_when_recovering_history_should_match_member_index() {
        const OLD_VIEW: u32 = 5;
        const ADOPTED_VIEW: u32 = 6;
        const WAL_HEAD: u64 = 4;
        let state = VsrState {
            replica_id: 2,
            view: OLD_VIEW,
            log_view: OLD_VIEW,
            checkpoint_op: 0,
            ..configured_record(&[2, 5, 7])
        }
        .with_history_certificate(Some(HistoryCertificate::new(OLD_VIEW, 3, 3)));
        let epoch = u64::from(
            state
                .configuration
                .as_ref()
                .expect("dynamic")
                .configuration
                .epoch(),
        );
        let headers = |view: u32, replica: u8| {
            (1..=WAL_HEAD).map(move |op| PrepareHeader {
                op,
                checksum: u128::from(op),
                view: if op < WAL_HEAD { OLD_VIEW } else { view },
                replica,
                configuration_epoch: epoch,
                ..PrepareHeader::default()
            })
        };
        assert_eq!(
            HistoryRecovery::new(Some(&state), false, headers(ADOPTED_VIEW, 0)),
            HistoryRecovery::Certified {
                view: OLD_VIEW,
                truncate_from: Some(WAL_HEAD),
            },
            "member 0 is node 2 itself and leads view {ADOPTED_VIEW}"
        );
        assert_eq!(
            HistoryRecovery::new(Some(&state), false, headers(ADOPTED_VIEW + 1, 0)),
            HistoryRecovery::Certified {
                view: OLD_VIEW,
                truncate_from: None,
            },
            "restamped copy of member 0's prepare in peer-led view must stay"
        );
        assert_eq!(
            HistoryRecovery::new(Some(&state), false, headers(ADOPTED_VIEW, 1)),
            HistoryRecovery::Certified {
                view: OLD_VIEW,
                truncate_from: None,
            },
            "member 1 is peer node 5"
        );
        assert_eq!(
            HistoryRecovery::new(Some(&state), false, headers(ADOPTED_VIEW, 2)),
            HistoryRecovery::Certified {
                view: OLD_VIEW,
                truncate_from: None,
            },
            "member 2 is peer node 7, even though its index equals node 2's id"
        );
    }
}
