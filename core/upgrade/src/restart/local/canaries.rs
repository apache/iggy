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

use super::{
    Canary, CanaryLedger, ClusterEndpoint, Digest, Ledger, LedgerCheck, LedgerEntry,
    LocalRestartExecutor, NodeSlot, Observation,
};
use crate::journal::MAX_FRAME_BYTES;
use iggy::prelude::{
    Client, Consumer, Identifier, IdentityInfo, IggyError, MessageClient, PollOptions,
    PollingStrategy, TcpClient, TcpClientConfig, TcpClientReconnectionConfig, UserClient,
};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

const POLL_PAGE: u32 = 1000;

#[derive(Default)]
pub(super) struct Observations {
    pub(super) ready: BTreeSet<NodeSlot>,
    pub(super) existing: BTreeSet<NodeSlot>,
    pub(super) sample: Ledger,
    bytes: EncodedSize,
    histories: BTreeMap<NodeSlot, Vec<Boundary>>,
    clients: BTreeMap<NodeSlot, TcpClient>,
}

#[derive(Clone, Copy, Default)]
struct Boundary {
    count: usize,
    last: Option<LedgerEntry>,
}

#[derive(Default)]
struct EncodedSize(usize);

impl Write for EncodedSize {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(input.len());
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
enum ReadError {
    #[error(transparent)]
    Client(#[from] IggyError),
    #[error(transparent)]
    Codec(#[from] serde_json::Error),
    #[error("the canary sample exceeds 8 MiB")]
    Oversized,
    #[error("the history of {0} differs from the observed prefix")]
    HistoryChanged(Canary),
}

impl EncodedSize {
    fn add(&mut self, value: &impl serde::Serialize) -> Result<(), ReadError> {
        serde_json::to_writer(&mut *self, value)?;
        if self.0 > MAX_FRAME_BYTES / 2 {
            return Err(ReadError::Oversized);
        }
        Ok(())
    }
}

impl Boundary {
    fn observe(
        &mut self,
        entry: LedgerEntry,
        partition: &mut CanaryLedger,
        expected: Option<&CanaryLedger>,
        budget: &mut EncodedSize,
    ) -> Result<(), ReadError> {
        let prefix = expected.unwrap_or(partition);
        if self.last.is_some_and(|last| entry.offset <= last.offset)
            || prefix
                .entries
                .get(self.count)
                .is_some_and(|known| *known != entry)
        {
            return Err(ReadError::HistoryChanged(partition.canary.clone()));
        }
        // Keep one bounded sample. Verification streams the prefix and only counts later writes.
        if expected.is_none() && self.count == partition.entries.len() {
            budget.0 = budget.0.saturating_add(usize::from(self.count > 0));
            budget.add(&entry)?;
            partition.entries.push(entry);
        }
        self.count += 1;
        self.last = Some(entry);
        Ok(())
    }
}

impl Observations {
    pub(super) async fn disconnect(self, timeout: Duration) {
        for client in self.clients.into_values() {
            match tokio::time::timeout(timeout, client.disconnect()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::debug!("The canary client did not disconnect cleanly: {error}");
                }
                Err(_) => tracing::debug!("The canary client timed out on disconnect"),
            }
        }
    }

    fn reset(&mut self) {
        self.sample.partitions.clear();
        self.histories.clear();
        self.bytes = EncodedSize::default();
    }

    fn complete(&self, check: LedgerCheck<'_>) -> Result<usize, Observation> {
        let mut additional = 0;
        for (index, partition) in self.sample.partitions.iter().enumerate() {
            let count = self
                .histories
                .values()
                .filter_map(|histories| histories.get(index))
                .map(|cursor| cursor.count)
                .max()
                .unwrap_or_default();
            let expected = match check {
                LedgerCheck::Stable => partition,
                LedgerCheck::Exact(cutoff) | LedgerCheck::Prefix(cutoff, _) => cutoff
                    .partitions
                    .get(index)
                    .ok_or_else(|| Observation::Fatal("missing canary cutoff".into()))?,
            };
            if expected.canary != partition.canary
                || count < expected.entries.len()
                || (!matches!(check, LedgerCheck::Prefix(..)) && count != expected.entries.len())
            {
                return Err(Observation::Pending(format!(
                    "{} served {count} messages, expected {}",
                    partition.canary,
                    expected.entries.len()
                )));
            }
            additional += count - expected.entries.len();
        }
        Ok(additional)
    }
}

impl LocalRestartExecutor {
    pub(super) async fn read_ledger(
        &self,
        canaries: &[Canary],
        observed: &mut Observations,
        check: LedgerCheck<'_>,
    ) -> Result<usize, Observation> {
        if observed.sample.partitions.is_empty() {
            observed.sample.partitions = canaries
                .iter()
                .map(|canary| CanaryLedger {
                    canary: canary.clone(),
                    entries: Vec::new(),
                })
                .collect();
            observed
                .bytes
                .add(&observed.sample)
                .map_err(|error| Observation::Fatal(error.to_string()))?;
        }
        let expected = match check {
            LedgerCheck::Stable => None,
            LedgerCheck::Exact(ledger) | LedgerCheck::Prefix(ledger, _) => {
                if ledger
                    .partitions
                    .iter()
                    .map(|partition| &partition.canary)
                    .ne(canaries)
                {
                    return Err(Observation::Fatal(
                        "the requested canaries differ from the recorded cutoff".into(),
                    ));
                }
                Some(ledger)
            }
        };
        let mut failures = Vec::new();
        for endpoint in &self.settings.endpoints {
            if let Err(error) = self.read_from(endpoint, observed, expected).await {
                let _failed = observed.clients.remove(&endpoint.slot);
                let _stale = observed.histories.remove(&endpoint.slot);
                match error {
                    ReadError::Client(error) => {
                        failures.push(format!("{}: {error}", endpoint.slot));
                    }
                    ReadError::HistoryChanged(_) => {
                        observed.reset();
                        return Err(Observation::Pending(error.to_string()));
                    }
                    ReadError::Codec(_) | ReadError::Oversized => {
                        return Err(Observation::Fatal(error.to_string()));
                    }
                }
            }
        }
        if observed.histories.is_empty() {
            observed.reset();
            return Err(Observation::Pending(format!(
                "cannot sample canaries: {}",
                failures.join(", ")
            )));
        }
        let result = observed.complete(check);
        if result.is_err() && expected.is_none() {
            observed.reset();
        }
        result
    }

    async fn canary_call<T>(
        &self,
        call: impl Future<Output = Result<T, IggyError>>,
    ) -> Result<T, IggyError> {
        tokio::time::timeout(self.settings.call_timeout, call)
            .await
            .map_err(|_| IggyError::TaskTimeout)?
    }

    async fn read_from(
        &self,
        endpoint: &ClusterEndpoint,
        observed: &mut Observations,
        expected: Option<&Ledger>,
    ) -> Result<(), ReadError> {
        let client = match observed.clients.entry(endpoint.slot) {
            Entry::Occupied(occupied) => occupied.into_mut(),
            Entry::Vacant(vacant) => {
                let client = TcpClient::create(Arc::new(TcpClientConfig {
                    server_address: endpoint.tcp.clone(),
                    reconnection: TcpClientReconnectionConfig {
                        enabled: false,
                        ..TcpClientReconnectionConfig::default()
                    },
                    ..TcpClientConfig::default()
                }))?;
                self.canary_call(client.connect()).await?;
                let _: IdentityInfo = self
                    .canary_call(client.login_user(
                        &self.settings.credentials.username,
                        self.settings.credentials.password(),
                    ))
                    .await?;
                vacant.insert(client)
            }
        };
        let partitions = &mut observed.sample.partitions;
        let histories = observed
            .histories
            .entry(endpoint.slot)
            .or_insert_with(|| vec![Boundary::default(); partitions.len()]);
        for (index, (partition, cursor)) in partitions.iter_mut().zip(histories).enumerate() {
            let canary = &partition.canary;
            let number = canary.partition;
            let prefix = expected.and_then(|ledger| ledger.partitions.get(index));
            let stream = Identifier::named(&canary.stream)?;
            let topic = Identifier::named(&canary.topic)?;
            // Reread the boundary of this endpoint's history before extending it.
            let mut boundary = cursor.last;
            loop {
                let next = match (boundary, cursor.last) {
                    (Some(last), _) => last.offset,
                    (None, Some(last)) => last
                        .offset
                        .checked_add(1)
                        .ok_or(IggyError::InvalidIdentifier)?,
                    (None, None) => 0,
                };
                let polled = self
                    .canary_call(client.poll_messages(
                        &stream,
                        &topic,
                        number,
                        &Consumer::default(),
                        &PollingStrategy::offset(next),
                        PollOptions {
                            count: POLL_PAGE,
                            ..PollOptions::default()
                        },
                    ))
                    .await?;
                let mut page = polled.messages.iter().map(|message| {
                    let mut hasher = blake3::Hasher::new();
                    let length = u64::try_from(message.payload.len()).unwrap_or(u64::MAX);
                    let _: &mut blake3::Hasher = hasher.update(&length.to_le_bytes());
                    let _: &mut blake3::Hasher = hasher.update(&message.payload);
                    if let Some(headers) = &message.user_headers {
                        let _: &mut blake3::Hasher = hasher.update(headers);
                    }
                    LedgerEntry {
                        offset: message.header.offset,
                        digest: Digest(*hasher.finalize().as_bytes()),
                    }
                });
                if let Some(last) = boundary.take()
                    && page.next() != Some(last)
                {
                    return Err(ReadError::HistoryChanged(partition.canary.clone()));
                }
                if page.len() == 0 {
                    break;
                }
                for entry in page {
                    cursor.observe(entry, partition, prefix, &mut observed.bytes)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partition() -> CanaryLedger {
        CanaryLedger {
            canary: Canary {
                stream: "stream".to_owned(),
                topic: "topic".to_owned(),
                partition: 0,
            },
            entries: Vec::new(),
        }
    }

    fn entry(offset: u64) -> LedgerEntry {
        LedgerEntry {
            offset,
            digest: Digest::of(&offset.to_le_bytes()),
        }
    }

    #[test]
    fn given_multiple_endpoints_when_sampling_should_charge_one_shared_history() {
        let mut sample = partition();
        let mut first = Boundary::default();
        let mut second = Boundary::default();
        let mut budget = EncodedSize::default();
        budget.add(&sample).unwrap();
        for cursor in [&mut first, &mut second] {
            for offset in 0..10 {
                cursor
                    .observe(entry(offset), &mut sample, None, &mut budget)
                    .unwrap();
            }
        }
        assert_eq!(sample.entries.len(), 10);
        assert_eq!(budget.0, serde_json::to_vec(&sample).unwrap().len());
        budget.0 = MAX_FRAME_BYTES / 2;
        assert!(matches!(
            first.observe(entry(10), &mut sample, None, &mut budget),
            Err(ReadError::Oversized)
        ));
        assert_eq!(sample.entries.len(), 10);
    }

    #[test]
    fn given_a_known_cutoff_when_checking_a_live_set_should_stream_the_prefix_and_count_extensions()
    {
        let mut expected = partition();
        expected.entries.push(entry(0));
        let mut sample = partition();
        let mut budget = EncodedSize::default();
        let mut seen = Boundary::default();
        assert!(matches!(
            seen.observe(entry(1), &mut sample, Some(&expected), &mut budget),
            Err(ReadError::HistoryChanged(_))
        ));
        for offset in 0..100_000 {
            seen.observe(entry(offset), &mut sample, Some(&expected), &mut budget)
                .unwrap();
        }
        assert_eq!(seen.count, 100_000);
        assert_eq!(sample.entries, Vec::new());
        assert_eq!(budget.0, 0);
    }
}
