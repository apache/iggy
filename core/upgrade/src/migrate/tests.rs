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
use iggy::prelude::{Durability, IggyExpiry, MaxTopicSize, ResourceOptions, TopicResolvedOptions};

#[test]
fn given_no_certificate_when_selecting_target_should_refuse() {
    assert!(MigrationEffect::SelectTarget.admit(&[]).is_err());
}

#[test]
fn given_a_selected_source_when_granting_should_refuse() {
    let source = MigrationStepState {
        intent: MigrationIntent {
            deadline_us: None,
            generation: PlanGeneration(1),
            step: StepNumber(7),
            request: RequestKey(1),
            expected_revision: None,
            effect: MigrationEffect::SelectSource,
        },
        outcome: Some(MigrationOutcome::Source),
        dispatched: true,
    };
    assert!(MigrationEffect::Grant.admit(&[source]).is_err());
}

#[test]
fn given_one_tiered_topic_among_local_topics_when_planning_should_name_it_before_reserving() {
    let mut local = TopicResolvedOptions::from(&ResourceOptions::default());
    local.runtime.durability = Durability::Persisted;
    local.runtime.consumer_offset_durability = Durability::Persisted;
    live::check_topic(2, 7, &local).expect("local topic");
    local.tiered_storage = true;
    assert!(matches!(
        live::check_topic(2, 9, &local),
        Err(MigrationError::Tiered {
            stream: 2,
            topic: 9
        })
    ));
}

#[test]
fn given_a_retention_policy_when_planning_should_refuse_before_copy() {
    let mut topic = TopicResolvedOptions::from(&ResourceOptions::default());
    topic.max_topic_size = MaxTopicSize::from(1024);
    assert!(matches!(
        live::check_topic(0, 0, &topic),
        Err(MigrationError::Retention { .. })
    ));
    topic.max_topic_size = MaxTopicSize::Unlimited;
    topic.message_expiry = IggyExpiry::from(60);
    assert!(matches!(
        live::check_topic(0, 0, &topic),
        Err(MigrationError::Retention { .. })
    ));
}

#[test]
fn given_a_pending_capture_when_admitting_should_only_abort_a_confirmed_operation() {
    let intent = MigrationIntent {
        deadline_us: None,
        generation: PlanGeneration(1),
        step: StepNumber(2),
        request: RequestKey(2),
        expected_revision: Some(1),
        effect: MigrationEffect::Capture,
    };
    let mut history = [
        MigrationStepState {
            intent: MigrationIntent {
                deadline_us: None,
                generation: PlanGeneration(1),
                step: StepNumber(1),
                request: RequestKey(1),
                expected_revision: None,
                effect: MigrationEffect::Reserve,
            },
            outcome: Some(MigrationOutcome::Reserved),
            dispatched: true,
        },
        MigrationStepState {
            intent: intent.clone(),
            outcome: None,
            dispatched: true,
        },
    ];
    for outcome in [
        None,
        Some(MigrationOutcome::NotStarted),
        Some(MigrationOutcome::Capturing(1)),
        Some(MigrationOutcome::CaptureAborting(1)),
    ] {
        let captured = matches!(
            outcome,
            Some(MigrationOutcome::Capturing(_) | MigrationOutcome::CaptureAborting(_))
        );
        let exporting = matches!(outcome, Some(MigrationOutcome::Capturing(_)));
        history[1].outcome = outcome;
        assert_eq!(history[1].intent, intent);
        assert!(MigrationEffect::Capture.admit(&history).is_err());
        assert_eq!(MigrationEffect::Abort.admit(&history).is_ok(), captured);
        assert_eq!(MigrationEffect::Export.admit(&history).is_ok(), exporting);
        assert!(MigrationEffect::SelectSource.admit(&history).is_err());
        assert!(MigrationEffect::SelectTarget.admit(&history).is_err());
        assert!(MigrationEffect::Grant.admit(&history).is_err());
    }
}
