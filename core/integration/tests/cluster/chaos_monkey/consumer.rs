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

pub(super) struct ConsumerOutcome {
    pub(super) name: String,
    pub(super) deliveries: usize,
    /// `None` for a task that never joins or leaves by itself: a standalone
    /// consumer, or the group's `IggyConsumer`, whose SDK does it.
    pub(super) churn: Option<Churn>,
    pub(super) errors: ErrorTally,
}

pub(super) struct Churn {
    pub(super) joins: u64,
    pub(super) leaves: u64,
}

impl ConsumerOutcome {
    fn new(name: String, started: Instant) -> Self {
        Self {
            name,
            deliveries: 0,
            churn: None,
            errors: ErrorTally::new(started),
        }
    }

    /// Low-level consumers record a message before they commit it, and the
    /// `IggyConsumer` commits only what it handed over, so a lost commit can
    /// only cause a redelivery, never a gap.
    fn record<'a>(
        &mut self,
        reader: &Reader,
        partition: u32,
        messages: impl IntoIterator<Item = &'a IggyMessage>,
        context: &TaskContext,
    ) {
        let mut received = reader.received.lock().expect("received ids lock");
        let mut log = context.log.lock().expect("observed log lock");
        for message in messages {
            self.deliveries += 1;
            received.deliveries += 1;
            received.ids.insert(message.header.id);
            log.observe(
                &self.name,
                partition,
                LogEntry::new(message, context.config.payload_bytes),
            );
        }
    }
}

/// Polls the reader's next batch and stores its last offset. The group
/// reader polls through the member's `GroupPoller`.
async fn poll_and_commit(
    client: &IggyClient,
    reader: &Reader,
    group_poller: Option<&mut GroupPoller>,
    outcome: &mut ConsumerOutcome,
    context: &TaskContext,
) -> Result<(), Failure> {
    let target = &context.target;
    let strategy = PollingStrategy::next();
    let options = PollOptions {
        count: POLL_BATCH,
        ..PollOptions::default()
    };
    let polled = match reader.partition {
        Some(partition) => {
            call(client.poll_messages(
                &target.stream,
                &target.topic,
                partition,
                &reader.consumer,
                &strategy,
                options,
            ))
            .await?
        }
        None => {
            let poller = group_poller.expect("a group member polls through its GroupPoller");
            call(poller.poll(client, &target.stream, &target.topic, &strategy, options)).await?
        }
    };
    outcome.errors.succeeded();
    let Some(last) = polled.messages.last().map(|message| message.header.offset) else {
        sleep(POLL_PAUSE).await;
        return Ok(());
    };
    outcome.record(reader, polled.partition_id, &polled.messages, context);
    let stored = call(client.store_consumer_offset(
        &reader.consumer,
        &target.stream,
        &target.topic,
        Some(polled.partition_id),
        last,
    ))
    .await;
    if let Err(failure) = stored {
        outcome.errors.record(&failure);
    }
    Ok(())
}

/// Joins the group, polls and commits for a random while, leaves, pauses and
/// joins again. In the drain phase it stays joined until told to stop.
pub(super) async fn run_member(
    client: IggyClient,
    member: u32,
    mut rng: StdRng,
    group: Arc<Reader>,
    phase: watch::Receiver<ConsumerPhase>,
    context: TaskContext,
) -> ConsumerOutcome {
    let target = &context.target;
    let mut outcome = ConsumerOutcome::new(format!("member {member}"), context.started);
    let mut churn = Churn {
        joins: 0,
        leaves: 0,
    };
    while *phase.borrow() != ConsumerPhase::Stop {
        let joined =
            call(client.join_consumer_group(&target.stream, &target.topic, &target.group)).await;
        if let Err(failure) = joined {
            outcome.errors.record(&failure);
            sleep(RETRY_PAUSE).await;
            continue;
        }
        churn.joins += 1;
        let mut poller = GroupPoller::new(target.group.clone());
        let session_end =
            Instant::now() + Duration::from_millis(rng.random_range(MEMBER_SESSION_MS));
        loop {
            let current = *phase.borrow();
            if current == ConsumerPhase::Stop
                || (current == ConsumerPhase::Consume && Instant::now() >= session_end)
            {
                break;
            }
            if let Err(failure) =
                poll_and_commit(&client, &group, Some(&mut poller), &mut outcome, &context).await
            {
                let lost_membership = matches!(
                    failure,
                    Failure::Iggy(IggyError::ConsumerGroupMemberNotFound(..))
                );
                outcome.errors.record(&failure);
                if lost_membership {
                    break;
                }
                sleep(RETRY_PAUSE).await;
            }
        }
        match call(client.leave_consumer_group(&target.stream, &target.topic, &target.group)).await
        {
            Ok(()) => churn.leaves += 1,
            Err(failure) => outcome.errors.record(&failure),
        }
        if *phase.borrow() == ConsumerPhase::Consume {
            sleep(Duration::from_millis(rng.random_range(MEMBER_PAUSE_MS))).await;
        }
    }
    outcome.churn = Some(churn);
    outcome
}

/// Reads one partition from the consumer's own stored offset until told to
/// stop.
pub(super) async fn run_consumer(
    client: IggyClient,
    reader: Arc<Reader>,
    phase: watch::Receiver<ConsumerPhase>,
    context: TaskContext,
) -> ConsumerOutcome {
    let mut outcome = ConsumerOutcome::new(reader.name.clone(), context.started);
    while *phase.borrow() != ConsumerPhase::Stop {
        if let Err(failure) = poll_and_commit(&client, &reader, None, &mut outcome, &context).await
        {
            outcome.errors.record(&failure);
            sleep(RETRY_PAUSE).await;
        }
    }
    outcome
}

pub(super) async fn start_iggy_consumer(builder: IggyConsumerBuilder) -> IggyConsumer {
    let commit_interval =
        NonZeroIggyDuration::new(ICONSUMER_COMMIT_INTERVAL).expect("non-zero commit interval");
    let mut consumer = builder
        // Commits only what was handed over. `OnRead` commits with the read
        // and can skip a batch whose reply was lost, which would break the
        // no-loss check.
        .poll_options(PollOptions {
            count: POLL_BATCH,
            commit: CommitPolicy::Auto(AutoCommit {
                interval: Some(commit_interval),
                every: Some(CommitEvery::Batch),
                after: CommitAfter::Delivery,
            }),
            ..PollOptions::wait(IggyDuration::from(POLL_PAUSE))
        })
        .build();
    consumer.init().await.expect("init the IggyConsumer");
    consumer
}

/// The group's `IggyConsumer` joins once and relies on the SDK to rejoin
/// after every reconnect. The standalone one reads its partition.
pub(super) async fn run_iggy_consumer(
    // Dropping the client aborts its heartbeat, and the session then expires.
    _client: IggyClient,
    mut consumer: IggyConsumer,
    name: String,
    reader: Arc<Reader>,
    mut phase: watch::Receiver<ConsumerPhase>,
    context: TaskContext,
) -> ConsumerOutcome {
    let mut outcome = ConsumerOutcome::new(name, context.started);
    loop {
        tokio::select! {
            changed = phase.changed() => {
                if changed.is_err() || *phase.borrow() == ConsumerPhase::Stop {
                    break;
                }
            }
            next = consumer.next() => match next {
                Some(Ok(received)) => {
                    outcome.errors.succeeded();
                    outcome.record(
                        &reader,
                        received.partition_id,
                        [&received.message],
                        &context,
                    );
                }
                Some(Err(error)) => outcome.errors.record(&Failure::Iggy(error.into())),
                None => break,
            },
        }
    }
    if let Err(error) = consumer.shutdown().await {
        outcome.errors.record(&Failure::Iggy(error));
    }
    outcome
}

pub(super) struct SamplerOutcome {
    pub(super) samples: u64,
    pub(super) errors: ErrorTally,
    pub(super) violations: Vec<String>,
}

/// Reads the group once a second. A committed assignment never gives one
/// partition to two members, even mid-handoff: a partition moves from its
/// source to its target in one step.
pub(super) async fn sample_group(
    client: IggyClient,
    phase: watch::Receiver<ConsumerPhase>,
    context: TaskContext,
) -> SamplerOutcome {
    let TaskContext {
        target,
        started,
        config,
        ..
    } = context;
    let mut outcome = SamplerOutcome {
        samples: 0,
        errors: ErrorTally::new(started),
        violations: Vec::new(),
    };
    while *phase.borrow() != ConsumerPhase::Stop {
        match call(client.get_consumer_group(&target.stream, &target.topic, &target.group)).await {
            Ok(Some(group)) => {
                outcome.samples += 1;
                if let Err(problem) = check_assignment(&group, config.partitions) {
                    outcome
                        .violations
                        .push(format!("{} {problem}", stamp(started)));
                }
            }
            Ok(None) => outcome.violations.push(format!(
                "{} consumer group {GROUP_NAME} is gone",
                stamp(started)
            )),
            Err(failure) => outcome.errors.record(&failure),
        }
        sleep(GROUP_SAMPLE_INTERVAL).await;
    }
    outcome
}

fn check_assignment(group: &ConsumerGroupDetails, partitions: u32) -> Result<(), String> {
    let mut owners = HashMap::new();
    for member in &group.members {
        for &partition in &member.partitions {
            if partition >= partitions {
                return Err(format!(
                    "member {} holds partition {partition} of a {partitions}-partition topic",
                    member.id
                ));
            }
            if let Some(other) = owners.insert(partition, member.id) {
                return Err(format!(
                    "partition {partition} is held by members {other} and {}",
                    member.id
                ));
            }
        }
    }
    Ok(())
}
