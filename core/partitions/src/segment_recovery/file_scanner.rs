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

use super::MAX_RECOVERABLE_BATCH_BYTES;
use super::ProbeBudget;
use super::SCAN_WINDOW_CAPACITY;
use super::ScanScratch;

use compio::buf::IntoInner;
use compio::buf::IoBuf;
use compio::fs;
use compio::io::AsyncReadAtExt;
use server_common::send_messages::BatchHeader;
use server_common::send_messages::COMMAND_HEADER_SIZE;
use server_common::send_messages::decode_batch_slice;
use server_common::yield_to_reactor;
use std::io;

/// Verdict of the damage probe over the residue past the walked prefix.
/// `NoSurvivor` is the only verdict that permits truncation; running out of
/// budget is deliberately NOT folded into it, so a residue that is expensive
/// to scan refuses (keeping the bytes) instead of earning the destructive
/// outcome.
pub(super) enum ProbeOutcome {
    /// A complete, checksum-verifying batch starts at this position.
    Survivor { position: u64 },
    /// The whole residue was scanned and nothing in it verifies.
    NoSurvivor,
    /// The scan budget ran out before the residue was classified.
    BudgetExhausted,
}

/// Buffered reads over one segment file for the recovery walks, the index
/// anchor search, and the damage probe. Parsing and checksumming happen
/// against an in-memory
/// window so neither pays a syscall per batch -- the probe advances its
/// candidate one byte at a time, and per-candidate preads would turn one
/// damaged multi-GiB segment into a boot-length stall.
///
/// Window refills use async reads so online partition recovery can share a
/// shard with request handling, including when the runtime has no blocking pool.
pub(super) struct FileScanner<'scan> {
    file: &'scan fs::File,
    file_len: u64,
    window: &'scan mut Vec<u8>,
    window_start: u64,
    spill: &'scan mut Vec<u8>,
    pub(super) budget: &'scan mut ProbeBudget,
    refilled: bool,
}

impl<'scan> FileScanner<'scan> {
    pub(super) fn new(
        file: &'scan fs::File,
        file_len: u64,
        scratch: &'scan mut ScanScratch,
    ) -> Self {
        let ScanScratch {
            window,
            spill,
            probe_budget,
        } = scratch;
        window.clear();
        Self {
            file,
            file_len,
            window,
            window_start: 0,
            spill,
            budget: probe_budget,
            refilled: false,
        }
    }

    /// True when the scanner hit disk since the last call. The async scan
    /// loops yield once per window of CPU work, including when reads complete
    /// immediately, so recovery cannot monopolize the shard.
    pub(super) fn take_refilled(&mut self) -> bool {
        std::mem::take(&mut self.refilled)
    }

    /// Bytes `[position, position + len)`, or `None` when they run past the
    /// end of the file.
    pub(super) async fn slice_at(
        &mut self,
        position: u64,
        len: usize,
    ) -> io::Result<Option<&[u8]>> {
        let Some(end) = position.checked_add(len as u64) else {
            return Ok(None);
        };
        if end > self.file_len {
            return Ok(None);
        }
        if len > SCAN_WINDOW_CAPACITY {
            // A batch larger than the window: one direct read, no windowing.
            // Callers only pass lengths from headers that already passed the
            // plausibility cap, which is what bounds this resize.
            self.spill.resize(len, 0);
            read_scan_window(self.file, self.spill, position).await?;
            self.refilled = true;
            return Ok(Some(&self.spill[..]));
        }
        let window_end = self.window_start + self.window.len() as u64;
        if position < self.window_start || end > window_end {
            // A forward move anchors the window at `position`, so the walks
            // and the probe stream ahead through it. A backward move (the
            // index anchor search stepping down its entries) anchors the
            // window to END at `end` instead, so the entries below it land in
            // the same window and the refills stay linear in the file rather
            // than costing one window per entry.
            let window_start = if position < self.window_start {
                end.saturating_sub(SCAN_WINDOW_CAPACITY as u64)
            } else {
                position
            };
            let fill =
                usize::try_from((self.file_len - window_start).min(SCAN_WINDOW_CAPACITY as u64))
                    .unwrap_or(SCAN_WINDOW_CAPACITY);
            self.window.resize(fill, 0);
            read_scan_window(self.file, self.window, window_start).await?;
            self.window_start = window_start;
            self.refilled = true;
        }
        // In-window by the branch above, and the window is capacity-bounded,
        // so the try_from cannot fail.
        let start = usize::try_from(position - self.window_start).unwrap_or(0);
        Ok(Some(&self.window[start..start + len]))
    }

    /// The batch command header at `position`, or `None` when it does not fit
    /// the file, does not decode (torn header, garbage bytes), or claims a
    /// size no legal batch can reach. The size check runs BEFORE any caller
    /// slices the claimed extent: an oversized claim cannot be a real batch,
    /// so treating the header as undecodable is verdict-identical to reading
    /// the claimed bytes and failing the verify, and it keeps one bit-flipped
    /// length field from driving a claimed-size allocation and read.
    pub(super) async fn peek_header(&mut self, position: u64) -> io::Result<Option<BatchHeader>> {
        let Some(bytes) = self.slice_at(position, COMMAND_HEADER_SIZE).await? else {
            return Ok(None);
        };
        Ok(BatchHeader::decode(bytes)
            .ok()
            .filter(|header| header.total_size() as u64 <= MAX_RECOVERABLE_BATCH_BYTES))
    }

    /// Probes the residue for the first complete, checksum-verifying batch
    /// starting after `damage_position`.
    ///
    /// Batch starts are byte-aligned (appends write exact-sized records with
    /// no padding) and the damaged region's own lengths cannot be trusted, so
    /// every byte offset is a candidate. Candidates are scanned inside the
    /// loaded window and the window advances sequentially -- refilled at the
    /// first candidate whose header no longer fits, re-reading at most one
    /// header of overlap -- so each residue byte is read O(1) times instead
    /// of once per candidate. The header decode pre-filters candidates
    /// cheaply (204 reserved bytes must be zero), and offset sanity plus
    /// length bounds run before a verify is paid, so the checksum only runs
    /// on byte positions that already look like a plausible chain
    /// continuation.
    ///
    /// Each candidate examined is charged one unit against the shared
    /// enumeration budget -- examining is flat-cost (zeros bail on the
    /// undersized length, garbage on the first nonzero reserved byte), so
    /// with that budget sized per residue byte an honest front-to-back scan
    /// always fits, at any residue width. Each slice handed to a verify is
    /// charged its byte length against the shared verification budget BEFORE
    /// it is read: candidates advance one byte at a time, so claimed slices
    /// overlap and neither the window advance nor the plausibility cap
    /// bounds their total. Window refills are charged against neither; they
    /// advance strictly forward and are linear in the residue on their own.
    /// Exhaustion of either budget returns
    /// [`ProbeOutcome::BudgetExhausted`], never `NoSurvivor`.
    pub(super) async fn probe_for_survivor(
        &mut self,
        damage_position: u64,
        chain_end_offset: Option<u64>,
        start_offset: u64,
    ) -> io::Result<ProbeOutcome> {
        let header_len = COMMAND_HEADER_SIZE as u64;
        // The bytes AT the damage already failed to decode or verify, so the
        // first candidate starts one past them.
        let mut candidate = damage_position.saturating_add(1);
        while candidate.saturating_add(header_len) <= self.file_len {
            self.fill_window_at(candidate).await?;
            let window_end = self.window_start + self.window.len() as u64;
            while candidate.saturating_add(header_len) <= window_end {
                if !self.budget.charge_candidate() {
                    return Ok(ProbeOutcome::BudgetExhausted);
                }
                // In-window by the loop bound, and the window is
                // capacity-bounded, so the try_from cannot fail.
                let at = usize::try_from(candidate - self.window_start).unwrap_or(0);
                if let Ok(header) = BatchHeader::decode(&self.window[at..at + COMMAND_HEADER_SIZE])
                {
                    let advances_chain = chain_end_offset
                        .map_or(header.base_offset >= start_offset, |chain_end| {
                            header.base_offset > chain_end
                        });
                    let total_size = header.total_size();
                    // The plausibility cap, not just the file length: with no
                    // width gate on the residue, this is what keeps one
                    // corrupted-upward length claim from driving a
                    // claimed-size spill allocation and read.
                    let fits = total_size as u64 <= MAX_RECOVERABLE_BATCH_BYTES
                        && candidate.saturating_add(total_size as u64) <= self.file_len;
                    if advances_chain && fits && header.message_count > 0 {
                        if !self.budget.charge_verify(total_size as u64) {
                            return Ok(ProbeOutcome::BudgetExhausted);
                        }
                        let batch = self.verify_slice(candidate, total_size).await?;
                        if decode_batch_slice(batch).is_ok() {
                            return Ok(ProbeOutcome::Survivor {
                                position: candidate,
                            });
                        }
                        // Yield per spill read, not only per window: N spill
                        // verifies inside one window would otherwise land in
                        // one un-preemptible synchronous stretch. `take_refilled`
                        // is a take, so this and the outer per-window yield
                        // can never double-fire on the same read.
                        if self.take_refilled() {
                            yield_to_reactor().await;
                        }
                    }
                }
                candidate += 1;
            }
            if self.take_refilled() {
                yield_to_reactor().await;
            }
        }
        Ok(ProbeOutcome::NoSurvivor)
    }

    /// Anchors the window at `position` unless the header there already sits
    /// inside it. The probe's outer loop refills through this, so its
    /// windows advance strictly forward.
    async fn fill_window_at(&mut self, position: u64) -> io::Result<()> {
        let window_end = self.window_start + self.window.len() as u64;
        if position >= self.window_start
            && position.saturating_add(COMMAND_HEADER_SIZE as u64) <= window_end
        {
            return Ok(());
        }
        let fill = usize::try_from((self.file_len - position).min(SCAN_WINDOW_CAPACITY as u64))
            .unwrap_or(SCAN_WINDOW_CAPACITY);
        self.window.resize(fill, 0);
        read_scan_window(self.file, self.window, position).await?;
        self.window_start = position;
        self.refilled = true;
        Ok(())
    }

    /// Bytes `[position, position + len)` for one probe verification without
    /// moving the scan window: an in-window slice costs no read, anything
    /// else is one direct read into the spill buffer. The caller bounds
    /// `len` against the file and the plausibility cap before calling, which
    /// is what bounds the spill's growth.
    async fn verify_slice(&mut self, position: u64, len: usize) -> io::Result<&[u8]> {
        let window_end = self.window_start + self.window.len() as u64;
        let end = position.saturating_add(len as u64);
        if position >= self.window_start && end <= window_end {
            // In-window by the branch above, and the window is
            // capacity-bounded, so the try_from cannot fail.
            let at = usize::try_from(position - self.window_start).unwrap_or(0);
            return Ok(&self.window[at..at + len]);
        }
        self.spill.resize(len, 0);
        read_scan_window(self.file, self.spill, position).await?;
        self.refilled = true;
        Ok(&self.spill[..])
    }
}

pub(super) fn push_index_entry(
    rebuilt_index: &mut Vec<u8>,
    offset: u64,
    timestamp: u64,
    position: u64,
) {
    rebuilt_index.extend_from_slice(&offset.to_le_bytes());
    rebuilt_index.extend_from_slice(&timestamp.to_le_bytes());
    rebuilt_index.extend_from_slice(&position.to_le_bytes());
}

pub(super) async fn read_scan_window(
    file: &fs::File,
    window: &mut Vec<u8>,
    position: u64,
) -> io::Result<()> {
    let length = window.len();
    let (result, bytes) = file
        .read_exact_at(std::mem::take(window).slice(..length), position)
        .await
        .into();
    *window = bytes.into_inner();
    result
}

pub(super) fn read_u64_le(bytes: &[u8], at: usize) -> u64 {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(raw)
}
