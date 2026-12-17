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
    LocalRestartExecutor, NodeSlot, Observation, RestartError, unavailable,
};
use crate::cluster_control::{ClusterControl, SdkClusterControl};
use crate::journal::MAX_FRAME_BYTES;
use iggy::prelude::{
    Client, Consumer, Identifier, IdentityInfo, IggyError, IggyExpiry, MessageClient, PollOptions,
    PollingStrategy, TcpClient, TcpClientConfig, TcpClientReconnectionConfig, TopicClient,
    UserClient,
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
    histories: Vec<Boundary>,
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
    #[error("canary {0} must use a topic whose messages never expire")]
    Expiring(Canary),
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
            let count = self.histories[index].count;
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

fn check_expiry(canary: &Canary, expiry: IggyExpiry) -> Result<(), ReadError> {
    if expiry == IggyExpiry::NeverExpire {
        Ok(())
    } else {
        Err(ReadError::Expiring(canary.clone()))
    }
}

impl LocalRestartExecutor {
    /// Verify that retention cannot remove a canary during a stopped upgrade.
    ///
    /// # Errors
    /// Refuses unobservable or expiring topics before accepting a restart.
    pub async fn validate_canaries(&self, canaries: &[Canary]) -> Result<(), RestartError> {
        if canaries.is_empty() {
            return Ok(());
        }
        let control = SdkClusterControl::new(
            self.settings.endpoints.clone(),
            self.settings.credentials.clone(),
            self.settings.call_timeout,
        )?;
        let primary = control.members().await?.observer;
        let endpoint = self
            .settings
            .endpoints
            .iter()
            .find(|endpoint| endpoint.slot == primary)
            .ok_or(RestartError::InvalidPlan(
                "missing metadata primary endpoint",
            ))?;
        let client = control.session(endpoint).await?;
        for canary in canaries {
            self.check_topic(&client, canary)
                .await
                .map_err(|error| unavailable(format!("cannot verify canary {canary}: {error}")))?;
        }
        Ok(())
    }

    async fn check_topic(&self, client: &TcpClient, canary: &Canary) -> Result<(), ReadError> {
        let stream = Identifier::named(&canary.stream)?;
        let topic = Identifier::named(&canary.topic)?;
        let details = self
            .canary_call(client.get_topic(&stream, &topic))
            .await?
            .ok_or(IggyError::InvalidIdentifier)?;
        check_expiry(canary, details.resolved_options().message_expiry)
    }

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
                observed.histories.clear();
                match error {
                    ReadError::Client(error) => {
                        failures.push(format!("{}: {error}", endpoint.slot));
                    }
                    ReadError::HistoryChanged(_) => {
                        observed.reset();
                        return Err(Observation::Pending(error.to_string()));
                    }
                    ReadError::Codec(_) | ReadError::Oversized | ReadError::Expiring(_) => {
                        return Err(Observation::Fatal(error.to_string()));
                    }
                }
            } else {
                let result = observed.complete(check);
                if result.is_err() && expected.is_none() {
                    observed.reset();
                }
                return result;
            }
        }
        observed.reset();
        Err(Observation::Pending(format!(
            "cannot sample canaries: {}",
            failures.join(", ")
        )))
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
        let histories = &mut observed.histories;
        histories.resize(partitions.len(), Boundary::default());
        for (index, (partition, cursor)) in partitions.iter_mut().zip(histories).enumerate() {
            let canary = &partition.canary;
            if expected.is_none() {
                self.check_topic(client, canary).await?;
            }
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

    #[test]
    fn given_a_canary_when_checking_expiry_should_require_a_permanent_history() {
        let canary = partition().canary;
        check_expiry(&canary, IggyExpiry::NeverExpire).unwrap();
        for expiry in [IggyExpiry::from(1_000_000_u64), IggyExpiry::ServerDefault] {
            assert!(
                matches!(check_expiry(&canary, expiry), Err(ReadError::Expiring(found)) if found == canary)
            );
        }
    }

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

    #[test]
    fn given_a_midpage_retry_when_resampling_should_recheck_the_retained_prefix() {
        let mut observed = Observations::default();
        observed.sample.partitions.push(partition());
        observed.bytes.add(&observed.sample).unwrap();
        let sample = &mut observed.sample.partitions[0];
        let mut interrupted = Boundary::default();
        let end = u64::from(POLL_PAGE) + 10;
        for offset in 0..end {
            interrupted
                .observe(entry(offset), sample, None, &mut observed.bytes)
                .unwrap();
        }
        let bytes = observed.bytes.0;
        let mut rerouted = Boundary::default();
        for offset in 0..end - 1 {
            rerouted
                .observe(entry(offset), sample, None, &mut observed.bytes)
                .unwrap();
        }
        observed.histories.push(rerouted);
        assert!(matches!(
            observed.complete(LedgerCheck::Stable),
            Err(Observation::Pending(_))
        ));
        let mut changed = entry(end - 1);
        changed.digest = Digest::of(b"changed");
        assert!(matches!(
            rerouted.observe(
                changed,
                &mut observed.sample.partitions[0],
                None,
                &mut observed.bytes
            ),
            Err(ReadError::HistoryChanged(_))
        ));
        rerouted
            .observe(
                entry(end - 1),
                &mut observed.sample.partitions[0],
                None,
                &mut observed.bytes,
            )
            .unwrap();
        assert_eq!(observed.bytes.0, bytes);
        assert_eq!(
            observed.bytes.0,
            serde_json::to_vec(&observed.sample).unwrap().len()
        );
        observed.histories[0] = rerouted;
        let cutoff = observed.sample.clone();
        assert!(matches!(
            observed.complete(LedgerCheck::Exact(&cutoff)),
            Ok(0)
        ));
        observed.histories[0]
            .observe(
                entry(end),
                &mut observed.sample.partitions[0],
                Some(&cutoff.partitions[0]),
                &mut observed.bytes,
            )
            .unwrap();
        assert!(matches!(
            observed.complete(LedgerCheck::Exact(&cutoff)),
            Err(Observation::Pending(_))
        ));
        assert!(matches!(
            observed.complete(LedgerCheck::Prefix(&cutoff, &BTreeMap::new())),
            Ok(1)
        ));
        assert_eq!(observed.bytes.0, bytes);
        assert_eq!(observed.sample, cutoff);
        observed.reset();
        assert_eq!(observed.bytes.0, 0);
        assert_eq!(observed.sample, Ledger::default());
        assert_eq!(observed.histories.len(), 0);
    }
}
