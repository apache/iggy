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

use super::*;

/// A message as read at one offset. Only whether the payload matched its id
/// is kept, so the observed log stays small at high rates.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct LogEntry {
    pub(super) offset: u64,
    id: u128,
    payload_ok: bool,
}

impl LogEntry {
    pub(super) fn new(message: &IggyMessage, payload_bytes: usize) -> Self {
        let id = message.header.id;
        Self {
            offset: message.header.offset,
            id,
            payload_ok: MessageKey::try_from(id)
                .is_ok_and(|key| key.payload_matches(&message.payload, payload_bytes)),
        }
    }
}

/// Reads what the partition primaries retain of each partition. The read
/// from offset 0 starts at the oldest message that expiry left. An empty poll
/// at an offset the nodes still list is retried before it ends the read, and
/// those retries are counted per partition.
async fn read_log(
    client: &IggyClient,
    target: &Target,
    partitions: u32,
    views: Option<&[PartitionView]>,
    payload_bytes: usize,
) -> Result<(Vec<Vec<LogEntry>>, Vec<u32>), Failure> {
    let consumer = Consumer::new(
        Identifier::numeric(VERIFIER_CONSUMER_ID).expect("valid verifier consumer id"),
    );
    let mut log = Vec::with_capacity(partitions as usize);
    let mut empty_polls = Vec::with_capacity(partitions as usize);
    for partition in 0..partitions {
        let listed_end = views
            .and_then(|views| views.get(partition as usize))
            .filter(|view| view.messages_count > 0)
            .map(|view| view.current_offset);
        let mut entries: Vec<LogEntry> = Vec::new();
        let mut retries = 0;
        loop {
            let next = entries.last().map_or(0, |entry| entry.offset + 1);
            let polled = call(client.poll_messages(
                &target.stream,
                &target.topic,
                partition,
                &consumer,
                &PollingStrategy::offset(next),
                PollOptions {
                    count: VERIFY_BATCH,
                    ..PollOptions::default()
                },
            ))
            .await?;
            if polled.messages.is_empty() {
                if listed_end.is_some_and(|end| next <= end) && retries < SETTLE_RETRIES {
                    retries += 1;
                    sleep(SETTLE_PAUSE).await;
                    continue;
                }
                break;
            }
            // A reply that does not move forward ends the read. The offset
            // check reports what it returned.
            let progressed = polled
                .messages
                .last()
                .is_some_and(|message| message.header.offset >= next);
            entries.extend(
                polled
                    .messages
                    .iter()
                    .map(|message| LogEntry::new(message, payload_bytes)),
            );
            if !progressed {
                break;
            }
        }
        log.push(entries);
        empty_polls.push(retries);
    }
    Ok((log, empty_polls))
}

/// Reads both topics from their partition primaries. What they retain joins
/// each topic's observed log, which is then checked against what the
/// producers sent and what every reader received. The replicas themselves
/// are compared at rest, after the stop.
pub(super) async fn verify_logs(
    reader: &IggyClient,
    view: Option<&NodeView>,
    config: &ChaosConfig,
    outcomes: &mut Outcomes,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> [LogStats; 2] {
    let partitions = view.and_then(|view| view.partitions.as_deref());
    let history = view.and_then(|view| view.history.as_deref());
    let empty_polls = read_retained(
        reader,
        &Target::new(),
        partitions,
        config,
        &mut outcomes.log,
        violations,
        report,
    )
    .await;
    let history_empty_polls = read_retained(
        reader,
        &Target::history(),
        history,
        config,
        &mut outcomes.history_log,
        violations,
        report,
    )
    .await;
    if let Some(partitions) = partitions
        && partitions
            .iter()
            .all(|partition| partition.messages_count == partition.current_offset + 1)
    {
        violations.push(format!(
            "expiry deleted no segment of {TOPIC_NAME}, so the run did not test expiry"
        ));
    }
    let mut stats = check_log(
        TOPIC_NAME,
        &outcomes.log,
        &outcomes.producers,
        &outcomes.readers,
        partitions,
        config,
        violations,
    );
    stats.empty_polls_mid_log = empty_polls;
    let mut history_stats = check_log(
        HISTORY_TOPIC_NAME,
        &outcomes.history_log,
        &outcomes.history_producers,
        &[],
        history,
        config,
        violations,
    );
    history_stats.empty_polls_mid_log = history_empty_polls;
    [stats, history_stats]
}

/// Reads what the partition primaries retain of one topic. It joins the
/// topic's observed log. Returns how many empty polls below a listed end the
/// read retried.
async fn read_retained(
    reader: &IggyClient,
    target: &Target,
    partitions: Option<&[PartitionView]>,
    config: &ChaosConfig,
    log: &mut ObservedLog,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> u64 {
    let topic = target.name;
    let read = read_log(
        reader,
        target,
        config.partitions,
        partitions,
        config.payload_bytes,
    )
    .await;
    let (retained, empty_polls) = match read {
        Ok(read) => read,
        Err(failure) => {
            violations.push(format!("cannot read {topic}: {failure}"));
            return 0;
        }
    };
    let mut empty_polls_total = 0;
    for (partition, (entries, empty_polls)) in retained.iter().zip(&empty_polls).enumerate() {
        empty_polls_total += u64::from(*empty_polls);
        report
            .record(
                "retained_range",
                &json!({
                    "topic": topic, "partition": partition,
                    "messages_count": entries.len(),
                    "first_offset": entries.first().map(|entry| entry.offset),
                    "last_offset": entries.last().map(|entry| entry.offset),
                    "empty_polls_mid_log": empty_polls,
                }),
            )
            .expect("write retained range");
    }
    if empty_polls_total > 0 {
        report
            .record(
                "check",
                &json!({
                    "name": "settled_reads",
                    "outcome": "failed",
                    "topic": topic,
                    "empty_polls_mid_log": empty_polls,
                }),
            )
            .expect("write settled-read anomaly");
    }
    if let Some(partitions) = partitions {
        check_retained(topic, &retained, partitions, violations);
    }
    for (partition, entries) in (0u32..).zip(retained) {
        for entry in entries {
            log.observe("the final read", partition, entry);
        }
    }
    empty_polls_total
}

/// After expiry a node keeps the messages from its oldest retained one
/// through the end of the partition, without a gap, as many as it reports.
fn check_retained(
    topic: &str,
    log: &[Vec<LogEntry>],
    partitions: &[PartitionView],
    violations: &mut Vec<String>,
) {
    for (partition, (entries, view)) in (0u32..).zip(log.iter().zip(partitions)) {
        let first = (view.current_offset + 1).saturating_sub(view.messages_count);
        if !entries
            .iter()
            .map(|entry| entry.offset)
            .eq(first..=view.current_offset)
        {
            violations.push(format!(
                "{topic} partition {partition}: the nodes retain {} messages from offset {:?}, \
                 but report {} messages up to offset {}",
                entries.len(),
                entries.first().map(|entry| entry.offset),
                view.messages_count,
                view.current_offset
            ));
        }
    }
}

pub(super) struct LogStats {
    pub(super) topic: &'static str,
    pub(super) messages: usize,
    pub(super) duplicates: usize,
    /// Empty polls below a listed end that the final reads retried.
    pub(super) empty_polls_mid_log: u64,
}

fn check_log(
    topic: &'static str,
    log: &ObservedLog,
    producers: &[ProducerOutcome],
    readers: &[Arc<Reader>],
    partitions: Option<&[PartitionView]>,
    config: &ChaosConfig,
    violations: &mut Vec<String>,
) -> LogStats {
    report(
        violations,
        &format!("{topic}: reads contradict the topic or an earlier read of the same offset"),
        &log.conflicts,
    );

    let mut occurrences: HashMap<u128, usize> = HashMap::new();
    let mut last_first_seq: HashMap<u32, u64> = HashMap::new();
    let mut unread = Vec::new();
    let mut broken = Vec::new();
    for (partition, entries) in (0u32..).zip(&log.partitions) {
        let end = partitions
            .and_then(|views| views.get(partition as usize))
            .map(|view| view.current_offset);
        let mut next = 0;
        for (&offset, entry) in entries {
            if offset > next {
                unread.push(format!(
                    "partition {partition}: offsets {next}..={}",
                    offset - 1
                ));
            }
            next = offset + 1;
            if end.is_some_and(|end| offset > end) {
                broken.push(format!(
                    "partition {partition}: offset {offset} lies past the end of the partition"
                ));
            }
            let occurrence = occurrences.entry(entry.id).or_default();
            *occurrence += 1;
            if let Err(problem) = check_entry(
                entry,
                partition,
                *occurrence,
                producers,
                &mut last_first_seq,
                config,
            ) {
                broken.push(problem);
            }
        }
        if let Some(end) = end
            && next <= end
        {
            unread.push(format!("partition {partition}: offsets {next}..={end}"));
        }
    }
    report(
        violations,
        &format!("{topic}: offset ranges that no reader and no node returned"),
        &unread,
    );
    report(
        violations,
        &format!("{topic}: log entries break the producer contract"),
        &broken,
    );

    // A batch lands whole, so every message of a batch has as many copies as
    // the others.
    let partial = partial_batches(producers, &occurrences, config.batch);
    report(
        violations,
        &format!("{topic}: batches landed only in part"),
        &partial,
    );

    let missing: Vec<String> = producers
        .iter()
        .flat_map(ProducerOutcome::acked_keys)
        .filter(|key| !occurrences.contains_key(&u128::from(*key)))
        .map(|key| key.to_string())
        .collect();
    report(
        violations,
        &format!("{topic}: acknowledged messages are missing"),
        &missing,
    );

    let misplaced: Vec<String> = misplaced_confirmations(log, producers, config.batch);
    report(
        violations,
        &format!("{topic}: acknowledgements point at the wrong offsets"),
        &misplaced,
    );

    report_undelivered(topic, producers, readers, violations);
    let messages: usize = occurrences.values().sum();
    LogStats {
        topic,
        messages,
        duplicates: messages - occurrences.len(),
        empty_polls_mid_log: 0,
    }
}

/// The batches whose messages landed a different number of times.
fn partial_batches(
    producers: &[ProducerOutcome],
    occurrences: &HashMap<u128, usize>,
    batch_size: u32,
) -> Vec<String> {
    let mut partial = Vec::new();
    for producer in producers {
        for batch in 0..producer.sent_batches() {
            let copies: Vec<usize> = batch_keys(producer.producer, batch, batch_size)
                .map(|key| {
                    occurrences
                        .get(&u128::from(key))
                        .copied()
                        .unwrap_or_default()
                })
                .collect();
            if copies.iter().min() != copies.iter().max() {
                partial.push(format!(
                    "producer {} batch {batch}: copies per message {copies:?}",
                    producer.producer
                ));
            }
        }
    }
    partial
}

/// The confirmations whose batch the log holds elsewhere or not at all.
fn misplaced_confirmations(
    log: &ObservedLog,
    producers: &[ProducerOutcome],
    batch_size: u32,
) -> Vec<String> {
    producers
        .iter()
        .flat_map(|producer| {
            producer
                .confirmations
                .iter()
                .filter(|confirmation| {
                    !confirmation_matches(log, producer.producer, confirmation, batch_size)
                })
                .map(|confirmation| {
                    format!(
                        "producer {} batch {} acked at partition {} offset {}",
                        producer.producer,
                        confirmation.batch,
                        confirmation.partition,
                        confirmation.base_offset
                    )
                })
        })
        .collect()
}

/// Reports every acknowledged message that a reader of its partition never received.
fn report_undelivered(
    topic: &str,
    producers: &[ProducerOutcome],
    readers: &[Arc<Reader>],
    violations: &mut Vec<String>,
) {
    for reader in readers {
        let received = reader.received.lock().expect("received ids lock");
        let undelivered: Vec<String> = producers
            .iter()
            .filter(|producer| reader.reads(producer.partition))
            .flat_map(ProducerOutcome::acked_keys)
            .filter(|key| !received.ids.contains(&u128::from(*key)))
            .map(|key| key.to_string())
            .collect();
        report(
            violations,
            &format!(
                "{topic}: acknowledged messages never reached {}",
                reader.name
            ),
            &undelivered,
        );
    }
}

/// One entry against its producer's record. It must come from a batch that
/// was sent, sit in its producer's partition and carry the payload its id
/// implies. It may appear again only if its batch had a failed attempt, at
/// most once per attempt, and first occurrences must follow the producer's
/// sequence order.
fn check_entry(
    entry: &LogEntry,
    partition: u32,
    occurrence: usize,
    producers: &[ProducerOutcome],
    last_first_seq: &mut HashMap<u32, u64>,
    config: &ChaosConfig,
) -> Result<(), String> {
    let key = MessageKey::try_from(entry.id)
        .map_err(|id| format!("partition {partition}: unknown message id {id:#x}"))?;
    let producer = producers
        .iter()
        .find(|producer| producer.producer == key.producer)
        .ok_or_else(|| format!("partition {partition}: {key} has no producer"))?;
    let Some(&attempts) = usize::try_from(key.batch(config.batch))
        .ok()
        .and_then(|batch| producer.attempts.get(batch))
    else {
        return Err(format!("partition {partition}: {key} was never sent"));
    };
    if partition != producer.partition {
        return Err(format!(
            "{key} sits in partition {partition}, its producer sends to {}",
            producer.partition
        ));
    }
    if !entry.payload_ok {
        return Err(format!("partition {partition}: {key} has a wrong payload"));
    }
    if occurrence > attempts {
        return Err(format!(
            "partition {partition}: {key} appears {occurrence} times, but its batch had \
             {attempts} send attempt(s)"
        ));
    }
    if occurrence > 1 {
        return Ok(());
    }
    match last_first_seq.insert(key.producer, key.seq) {
        Some(previous) if key.seq < previous => Err(format!(
            "partition {partition}: {key} comes after seq {previous} of the same producer"
        )),
        _ => Ok(()),
    }
}

/// An acknowledgement names where its batch landed, so the batch's messages
/// must sit at consecutive offsets from there.
fn confirmation_matches(
    log: &ObservedLog,
    producer: u32,
    confirmation: &Confirmation,
    batch_size: u32,
) -> bool {
    (confirmation.base_offset..)
        .zip(batch_keys(producer, confirmation.batch, batch_size))
        .all(|(offset, key)| entry_id(log, confirmation.partition, offset) == Some(u128::from(key)))
}

fn entry_id(log: &ObservedLog, partition: u32, offset: u64) -> Option<u128> {
    log.partitions
        .get(partition as usize)?
        .get(&offset)
        .map(|entry| entry.id)
}

/// One violation per kind of problem, with the first few examples, so a
/// systematic failure does not bury the rest.
pub(super) fn report(violations: &mut Vec<String>, what: &str, problems: &[String]) {
    if problems.is_empty() {
        return;
    }
    let examples: Vec<&str> = problems
        .iter()
        .take(REPORTED_EXAMPLES)
        .map(String::as_str)
        .collect();
    violations.push(format!(
        "{} {what}, first: {}",
        problems.len(),
        examples.join("; ")
    ));
}

/// Fails the run when a producer that was told to resend never did, or when
/// the logs hold fewer duplicates than resent messages, which would mean the
/// checks miss copies.
pub(super) fn check_resends(
    config: &ChaosConfig,
    outcomes: &Outcomes,
    stats: &[LogStats],
    violations: &mut Vec<String>,
) {
    if config.resend_rate == 0.0 {
        return;
    }
    let resent_batches: u64 = outcomes
        .producers
        .iter()
        .chain(&outcomes.history_producers)
        .map(|producer| producer.resent_batches)
        .sum();
    if resent_batches == 0 {
        violations.push(format!(
            "no batch was resent at {RESEND_RATE_ENV}={}, so the resend check tested nothing",
            config.resend_rate
        ));
        return;
    }
    let resent_messages = resent_batches * u64::from(config.batch);
    let duplicates: usize = stats.iter().map(|stats| stats.duplicates).sum();
    if (duplicates as u64) < resent_messages {
        violations.push(format!(
            "{resent_messages} messages were resent but the logs hold only {duplicates} duplicates"
        ));
    }
}

/// The latency of acknowledged batches that started inside the measure
/// window, pooled over the main topic's producers, and the longest stretch of
/// the window in which none of them got an acknowledgement. A p99 under the
/// limit can hide a stall that only a few batches waited through; the gap
/// cannot.
pub(super) fn check_measure_window(
    config: &ChaosConfig,
    outcomes: &Outcomes,
    faults: &FaultStats,
    violations: &mut Vec<String>,
    report: &mut Report,
) {
    if config.measure.is_zero() {
        return;
    }
    let mut samples: Vec<Duration> = outcomes
        .producers
        .iter()
        .flat_map(|producer| producer.measured_latencies.iter().copied())
        .collect();
    samples.sort_unstable();
    let p99 = percentile(&samples, 0.99);
    let max = samples.last().copied();
    let over_limit = samples
        .iter()
        .filter(|latency| **latency > config.p99_limit)
        .count();
    let longest_ack_gap = faults
        .measure_window
        .map(|(window_start, window_end)| longest_ack_gap_in(outcomes, window_start, window_end));
    let ack_gap_limit = ack_gap_limit_for(config);
    let millis = |latency: Duration| latency.as_secs_f64() * 1000.0;
    #[expect(
        clippy::cast_precision_loss,
        reason = "the batch rate is a report figure, and the cast rounds the count by less than one part in 2^52"
    )]
    report
        .record(
            "measure",
            &json!({
                "window_secs": config.measure.as_secs(),
                "batches": samples.len(),
                "batches_per_second": samples.len() as f64 / config.measure.as_secs_f64(),
                "latency_ms": {
                    "p50": percentile(&samples, 0.5).map(millis),
                    "p90": percentile(&samples, 0.9).map(millis),
                    "p99": p99.map(millis),
                    "max": max.map(millis),
                },
                "max_ms": max.map(millis),
                "over_limit": over_limit,
                "longest_ack_gap_ms": longest_ack_gap.map(millis),
                "ack_gap_limit_ms": millis(ack_gap_limit),
                "p99_limit_ms": config.p99_limit.as_millis(),
            }),
        )
        .expect("write measure window result");
    match p99 {
        None => violations.push(format!(
            "the {}s measure window saw no acknowledged batch",
            config.measure.as_secs()
        )),
        Some(p99) if p99 > config.p99_limit => violations.push(format!(
            "acknowledged-batch p99 of {:.0} ms in the measure window is above {} ms \
             ({} batches)",
            millis(p99),
            config.p99_limit.as_millis(),
            samples.len()
        )),
        Some(_) => {}
    }
    if let Some(gap) = longest_ack_gap.filter(|gap| *gap > ack_gap_limit) {
        violations.push(format!(
            "no batch was acknowledged for {:.0} ms inside the measure window, above the {:.0} ms \
             limit",
            millis(gap),
            millis(ack_gap_limit)
        ));
    }
}

/// The latency at `quantile` of the sorted `samples`, by nearest rank.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    reason = "`quantile` is 0.5, 0.9 or 0.99, so the rank is a whole number from 0 to about the sample count, and `get` checks it against the samples"
)]
fn percentile(samples: &[Duration], quantile: f64) -> Option<Duration> {
    let rank = ((samples.len().checked_sub(1)? as f64) * quantile).round() as usize;
    samples.get(rank).copied()
}

/// The longest stretch from `window_start` to `window_end` in which no main
/// topic producer got an acknowledgement.
fn longest_ack_gap_in(outcomes: &Outcomes, window_start: Instant, window_end: Instant) -> Duration {
    let mut acks: Vec<Instant> = outcomes
        .producers
        .iter()
        .flat_map(|producer| producer.measured_acks.iter().copied())
        .filter(|ack| (window_start..=window_end).contains(ack))
        .collect();
    acks.sort_unstable();
    std::iter::once(window_start)
        .chain(acks)
        .chain(std::iter::once(window_end))
        .collect::<Vec<_>>()
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap_or_default()
}

/// At a low rate the producers' own schedule leaves gaps longer than the
/// latency limit, so the gap limit allows two batch intervals.
#[expect(
    clippy::cast_precision_loss,
    reason = "the batch interval is a pacing estimate, and the cast rounds `rate` by less than one part in 2^52"
)]
fn ack_gap_limit_for(config: &ChaosConfig) -> Duration {
    if config.rate > 0 {
        let batch_interval = Duration::from_secs_f64(
            f64::from(config.batch) * f64::from(config.producers) / config.rate as f64,
        );
        config.p99_limit.max(2 * batch_interval)
    } else {
        config.p99_limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_producer(producer: u32, partition: u32, attempts: Vec<usize>) -> ProducerOutcome {
        let now = Instant::now();
        ProducerOutcome {
            producer,
            partition,
            batch_size: 2,
            acked_batches: attempts.len() as u64,
            resent_batches: 0,
            attempts,
            confirmations: Vec::new(),
            longest_wait: Duration::ZERO,
            measured_latencies: Vec::new(),
            measured_acks: Vec::new(),
            target_rate: None,
            sending_since: now,
            sending: Duration::ZERO,
            errors: ErrorTally::new(now),
        }
    }

    #[test]
    fn given_valid_and_duplicate_entries_when_checking_entry_should_detect_extra_copy_and_malformed_id()
     {
        let mut config = ChaosConfig::from_env();
        config.batch = 2;
        let producers = [test_producer(0, 0, vec![1])];
        let mut last_seq = HashMap::new();
        let key = MessageKey {
            producer: 0,
            seq: 0,
        };
        let entry = LogEntry {
            offset: 0,
            id: u128::from(key),
            payload_ok: true,
        };
        assert!(check_entry(&entry, 0, 1, &producers, &mut last_seq, &config).is_ok());
        let duplicate = check_entry(&entry, 0, 2, &producers, &mut last_seq, &config);
        assert!(
            duplicate
                .as_ref()
                .is_err_and(|err| err.contains("appears 2 times")),
            "unexpected duplicate verdict: {duplicate:?}"
        );
        let malformed = LogEntry {
            offset: 1,
            id: 0,
            payload_ok: false,
        };
        let bad = check_entry(&malformed, 0, 1, &producers, &mut last_seq, &config);
        assert!(
            bad.as_ref()
                .is_err_and(|err| err.contains("unknown message id")),
            "unexpected malformed verdict: {bad:?}"
        );
        let huge_seq = LogEntry {
            offset: 2,
            id: u128::from(MessageKey {
                producer: 0,
                seq: u64::MAX,
            }),
            payload_ok: true,
        };
        let unsent = check_entry(&huge_seq, 0, 1, &producers, &mut last_seq, &config);
        assert!(
            unsent
                .as_ref()
                .is_err_and(|err| err.contains("was never sent")),
            "unexpected huge-seq verdict: {unsent:?}"
        );
    }
}
