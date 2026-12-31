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

//! Composes against the scripted provider, on the virtual clock.

use iggy_object_store::{TierExecutor, TierJobClass, TierJobRequest, TierScope};
use metadata::AppliedFrontier;

use super::parts::{
    in_parts, large, layout, parts_counted, parts_policy, parts_provider, parts_store,
    parts_store_with, parts_writer,
};
use super::*;
use crate::tier_service::store::compose::REFUSAL_RETRY;
use crate::tier_service::{ClassLimits, TierService, TierServiceConfig};

const TO: &str = "peers/dc-a/merged.log";

/// How long an attempt at a compose of a few bytes under [`parts_policy`]
/// runs: the request timeout, and the second that its bytes round up to.
const ATTEMPT: Duration = Duration::from_secs(31);

/// `count` objects of 1 KiB in the store of `provider`, and their bytes back
/// to back.
fn sources(provider: &ScriptedStore, count: u8) -> (Vec<ComposeSource>, Vec<u8>) {
    let mut joined = Vec::new();
    let sources = (1..=count)
        .map(|fill| {
            let bytes = vec![fill; 1024];
            joined.extend_from_slice(&bytes);
            let source = ComposeSource {
                key: format!("peers/dc-a/{fill}.log"),
                size: bytes.len() as u64,
                crc32c: crc32c::crc32c(&bytes),
            };
            futures::executor::block_on(provider.objects.put(
                &source.key,
                PutBody::from_bytes(bytes),
                &PutOptions::default(),
            ))
            .unwrap();
            source
        })
        .collect();
    (sources, joined)
}

/// Composes `sources`, which hold `joined` back to back, into [`TO`].
async fn compose(
    store: &Store,
    sources: &[ComposeSource],
    joined: &[u8],
) -> Result<(), ObjectStoreError> {
    let len = joined.len() as u64;
    let crc32c = crc32c::crc32c(joined);
    store.compose(sources, TO, len, crc32c, &|| Ok(())).await
}

/// The requests of `provider`: uploads begun, part copies sent,
/// completions, aborts and releases.
fn requests(provider: &ScriptedStore) -> [usize; 5] {
    [
        provider.begun.get(),
        provider.part_attempts.get(),
        provider.completions.get(),
        provider.aborts.get(),
        provider.releases.get(),
    ]
}

fn denied() -> ObjectStoreError {
    ObjectStoreError::Auth("403 AccessDenied".to_owned())
}

#[test]
fn given_sources_when_composing_should_join_them_in_order_through_one_upload_and_release_it() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 5);
    // The first part ends last.
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .push_back(Script::commit_after(Duration::from_secs(1)));
    put_by_another_writer(&store, TO, &object(9), UserMetadata::new());

    bus.run(compose(&store, &sources, &joined)).unwrap();

    assert_eq!(stored(&store, TO), joined, "it replaces what the key held");
    assert_eq!(requests(store.provider()), [1, 5, 1, 0, 1]);
    assert_eq!(store.provider().most_parts_running.get(), 3);
    assert_eq!(store.parts_in_flight(), 0);
    assert_eq!(
        parts_counted(&store),
        (0, 0, 0, 0, 0),
        "the counters of the uploads of this node leave it out"
    );
}

#[test]
fn given_sources_that_cannot_be_joined_when_composing_should_send_nothing() {
    let (bus, store) = parts_store();
    let (two, joined) = sources(store.provider(), 2);

    let (len, crc32c) = (joined.len() as u64, crc32c::crc32c(&joined));
    let mut wrapping = two.clone();
    (wrapping[0].size, wrapping[1].size) = (u64::MAX, 1);
    let mut invalid = two.clone();
    invalid[1].key = "../other".to_owned();

    for (sources, len, crc32c) in [(&two, 1, crc32c), (&two, len, 7), (&wrapping, 0, crc32c)] {
        let mismatch = bus.run(store.compose(sources, TO, len, crc32c, &|| Ok(())));
        assert!(
            matches!(mismatch, Err(ObjectStoreError::ChecksumMismatch { ref key }) if key == TO),
            "{mismatch:?}"
        );
    }
    let refused = bus.run(store.compose(&invalid, TO, len, crc32c, &|| Ok(())));
    store.provider().limits.set(None);
    let unsupported = bus.run(store.compose(&two, TO, len, 7, &|| Ok(())));

    assert!(
        matches!(refused, Err(ObjectStoreError::InvalidKey { .. })),
        "{refused:?}"
    );
    assert!(
        matches!(unsupported, Err(ObjectStoreError::Unsupported(_))),
        "{unsupported:?}"
    );
    assert_eq!(requests(store.provider()), [0; 5]);
}

#[test]
fn given_a_transient_failure_when_composing_should_abort_the_upload_and_begin_another() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 2);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::Refuse(|| {
            ObjectStoreError::Throttled("503 SlowDown".to_owned())
        })));
    store
        .provider()
        .complete_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::LoseAnswer(lost)));

    bus.run(compose(&store, &sources, &joined)).unwrap();

    assert_eq!(stored(&store, TO), joined);
    let [begun, _, completions, aborts, releases] = requests(store.provider());
    assert_eq!([begun, completions, aborts, releases], [3, 2, 2, 1]);
    assert!(store.provider().uploads.borrow().is_empty());
}

#[test]
fn given_a_refusal_or_a_mismatch_when_composing_should_abort_the_upload_and_not_retry() {
    let mismatch: fn() -> ObjectStoreError = || ObjectStoreError::ChecksumMismatch {
        key: "peers/dc-a/1.log".to_owned(),
    };
    for error in [denied as fn() -> ObjectStoreError, mismatch] {
        let (bus, store) = parts_store();
        let (sources, joined) = sources(store.provider(), 1);
        store
            .provider()
            .part_scripts
            .borrow_mut()
            .push_back(Script::of(Outcome::Refuse(error)));

        let refused = bus.run(compose(&store, &sources, &joined)).unwrap_err();

        assert_eq!(refused.to_string(), error().to_string());
        assert_eq!(requests(store.provider()), [1, 1, 0, 1, 0]);
    }
}

/// Each compose would copy every part and abort before it falls back.
#[test]
fn given_a_store_that_does_not_complete_composes_when_composing_again_should_ask_it_only_later() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 2);
    let unsupported = || {
        Script::of(Outcome::Refuse(|| {
            ObjectStoreError::Unsupported("this request".to_owned())
        }))
    };
    let provider = store.provider();
    provider.part_scripts.borrow_mut().push_back(unsupported());
    let about_a_source = bus.run(compose(&store, &sources, &joined));
    assert!(
        matches!(about_a_source, Err(ObjectStoreError::Unsupported(_))),
        "{about_a_source:?}"
    );
    let asked = requests(provider);
    provider
        .complete_scripts
        .borrow_mut()
        .push_back(unsupported());

    let refused = bus.run(compose(&store, &sources, &joined));

    let sent = requests(store.provider());
    assert!(
        matches!(refused, Err(ObjectStoreError::Unsupported(_))),
        "{refused:?}"
    );
    assert_eq!(sent[0], asked[0] + 1, "the refusal of a source is not kept");
    bus.run_for(REFUSAL_RETRY / 2);
    let again = bus.run(compose(&store, &sources, &joined));
    assert!(
        matches!(again, Err(ObjectStoreError::Unsupported(_))),
        "{again:?}"
    );
    assert_eq!(requests(store.provider()), sent);

    bus.run_for(REFUSAL_RETRY / 2);
    bus.run(compose(&store, &sources, &joined)).unwrap();
}

/// The part copies run side by side, and the source that does not match
/// never will.
#[test]
fn given_a_mismatch_beside_a_transient_failure_when_composing_should_return_the_mismatch() {
    let mismatch: fn() -> ObjectStoreError = || ObjectStoreError::ChecksumMismatch {
        key: "peers/dc-a/2.log".to_owned(),
    };
    for errors in [[lost, mismatch], [mismatch, lost]] {
        let (bus, store) = parts_store();
        let (sources, joined) = sources(store.provider(), 2);
        let scripts = [FAST, FAST * 2]
            .into_iter()
            .zip(errors)
            .map(|(answer_after, error)| Script {
                answer_after,
                ..Script::of(Outcome::Refuse(error))
            });
        store.provider().part_scripts.borrow_mut().extend(scripts);

        let refused = bus.run(compose(&store, &sources, &joined)).unwrap_err();

        assert!(
            matches!(refused, ObjectStoreError::ChecksumMismatch { .. }),
            "{refused:?}"
        );
        assert_eq!(requests(store.provider()), [1, 2, 0, 1, 0]);
    }
}

/// The store keeps the parts of an upload, and bills them, until the upload
/// ends.
#[test]
fn given_part_copies_that_never_answer_when_composing_should_abort_each_upload_before_the_next() {
    for abort_hangs in [false, true] {
        let (bus, store) = parts_store();
        let (sources, joined) = sources(store.provider(), 2);
        store
            .provider()
            .part_scripts
            .borrow_mut()
            .extend([Script::of(Outcome::Hang); 8]);
        store.provider().abort_hangs.set(abort_hangs);

        let failed = bus.run(compose(&store, &sources, &joined));

        assert!(
            matches!(failed, Err(ObjectStoreError::Transport(_))),
            "{failed:?}"
        );
        assert_eq!(requests(store.provider()), [4, 8, 0, 4, 0]);
        assert!(store.provider().uploads.borrow().is_empty());
        assert_eq!(store.parts_in_flight(), 0);
        let backoff = Duration::from_millis(100 + 200 + 400);
        let aborts = if abort_hangs {
            policy().request_timeout * 4
        } else {
            Duration::ZERO
        };
        assert_eq!(bus.now(), ATTEMPT * 4 + aborts + backoff);
    }
}

#[test]
fn given_a_part_copy_that_fails_beside_others_when_composing_should_await_them_and_send_no_more() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 5);
    let slowest = Duration::from_millis(300);
    store.provider().part_scripts.borrow_mut().extend([
        Script {
            answer_after: Duration::from_millis(100),
            ..Script::of(Outcome::Refuse(denied))
        },
        Script::commit_after(slowest),
        Script::commit_after(Duration::from_millis(200)),
    ]);

    let refused = bus.run(compose(&store, &sources, &joined));

    assert!(
        matches!(refused, Err(ObjectStoreError::Auth(_))),
        "{refused:?}"
    );
    assert_eq!(requests(store.provider()), [1, 3, 0, 1, 0]);
    assert_eq!(bus.now(), slowest);
    bus.run_for(slowest);
    assert_eq!(
        store.provider().orphaned_parts.get(),
        0,
        "no part lands after the abort"
    );
    assert_eq!(store.parts_in_flight(), 0);
}

/// The copies that would run beside the first one have their slots when it
/// fails, and are not sent yet.
#[test]
fn given_a_part_copy_that_fails_at_once_when_composing_should_not_send_those_beside_it() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 3);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::Refuse(denied)));

    let refused = bus.run(compose(&store, &sources, &joined));

    assert!(
        matches!(refused, Err(ObjectStoreError::Auth(_))),
        "{refused:?}"
    );
    assert_eq!(requests(store.provider()), [1, 1, 0, 1, 0]);
}

/// A timeout is transient, so it would hide that no retry can end this
/// failure.
#[test]
fn given_a_failed_part_copy_beside_one_that_never_answers_when_composing_should_return_the_failure()
{
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 2);
    store.provider().part_scripts.borrow_mut().extend([
        Script {
            answer_after: FAST,
            ..Script::of(Outcome::Refuse(denied))
        },
        Script::of(Outcome::Hang),
    ]);

    let refused = bus.run(compose(&store, &sources, &joined));

    assert!(
        matches!(refused, Err(ObjectStoreError::Auth(_))),
        "{refused:?}"
    );
    assert_eq!(bus.now(), ATTEMPT);
    assert_eq!(requests(store.provider()), [1, 2, 0, 1, 0]);
}

/// A request timeout that an operator set higher than the deadline of the
/// uploads in parts must not keep one alive when the sweep takes it.
/// Each part copy stays within its own timeout, and all of them together
/// run past it.
#[test]
fn given_one_part_slot_when_composing_slow_parts_should_time_each_request_on_its_own() {
    let (bus, store) = parts_store_with(StoreCallPolicy {
        parts: PartsPolicy {
            in_flight: 1,
            ..parts_policy().parts
        },
        ..parts_policy()
    });
    let (sources, joined) = sources(store.provider(), 4);
    let slow = Script::commit_after(Duration::from_secs(20));
    store.provider().part_scripts.borrow_mut().extend([slow; 4]);
    store
        .provider()
        .complete_scripts
        .borrow_mut()
        .push_back(slow);

    bus.run(compose(&store, &sources, &joined)).unwrap();

    assert_eq!(bus.now(), Duration::from_secs(20) * 5);
    assert_eq!(requests(store.provider()), [1, 4, 1, 0, 1]);
    assert_eq!(stored(&store, TO), joined);
}

#[test]
fn given_a_completion_that_never_answers_when_composing_should_abort_the_upload_and_begin_another()
{
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 1);
    store
        .provider()
        .complete_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::Hang));

    bus.run(compose(&store, &sources, &joined)).unwrap();

    assert_eq!(bus.now(), ATTEMPT + Duration::from_millis(100));
    assert_eq!(requests(store.provider()), [2, 2, 2, 1, 1]);
}

#[test]
fn given_part_copies_that_run_past_the_deadline_together_when_composing_should_abort_the_upload() {
    const DEADLINE: Duration = Duration::from_secs(50);
    let (bus, store) = parts_store_with(StoreCallPolicy {
        max_attempts: 1,
        parts: PartsPolicy {
            in_flight: 1,
            deadline: Some(DEADLINE),
            ..parts_policy().parts
        },
        ..parts_policy()
    });
    let (sources, joined) = sources(store.provider(), 4);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .extend([Script::commit_after(Duration::from_secs(20)); 4]);

    let late = bus.run(compose(&store, &sources, &joined));

    assert!(
        matches!(late, Err(ObjectStoreError::Transport(_))),
        "{late:?}"
    );
    assert_eq!(bus.now(), DEADLINE);
    assert_eq!(requests(store.provider()), [1, 3, 0, 1, 0]);
}

#[test]
fn given_a_deadline_below_the_request_timeout_when_composing_should_abort_each_upload_by_then() {
    const DEADLINE: Duration = Duration::from_mins(30);
    let bus = VirtualBus::default();
    let policy = StoreCallPolicy {
        request_timeout: Duration::from_hours(2),
        parts: PartsPolicy {
            deadline: Some(DEADLINE),
            ..parts_policy().parts
        },
        ..parts_policy()
    };
    let provider = parts_provider(&bus);
    let store = TierStore::new(provider, bus.clone(), policy, parts_writer());
    let (sources, joined) = sources(store.provider(), 1);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .extend([Script::of(Outcome::Hang); 4]);
    store.provider().begin_delay.set(Duration::from_mins(1));

    let failed = bus.run(compose(&store, &sources, &joined));

    assert!(
        matches!(failed, Err(ObjectStoreError::Transport(_))),
        "{failed:?}"
    );
    let [begun, _, _, aborts, _] = requests(store.provider());
    assert_eq!([begun, aborts], [4, 4]);
    let backoff = Duration::from_millis(100 + 200 + 400);
    assert_eq!(bus.now(), DEADLINE * 4 + backoff, "the begin counts too");
}

#[test]
fn given_an_upload_that_the_store_lost_when_completing_should_begin_another() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 2);
    store
        .provider()
        .complete_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::Refuse(|| ObjectStoreError::NotFound {
            key: TO.to_owned(),
        })));

    bus.run(compose(&store, &sources, &joined)).unwrap();

    assert_eq!(stored(&store, TO), joined);
    assert_eq!(requests(store.provider()), [2, 4, 2, 1, 1]);
}

#[test]
fn given_a_source_that_is_gone_when_composing_should_name_it_and_not_retry() {
    let (bus, store) = parts_store();
    let (mut sources, joined) = sources(store.provider(), 1);
    "peers/dc-a/gone.log".clone_into(&mut sources[0].key);

    let refused = bus.run(compose(&store, &sources, &joined));

    assert!(
        matches!(refused, Err(ObjectStoreError::NotFound { ref key }) if *key == sources[0].key),
        "{refused:?}"
    );
    assert_eq!(requests(store.provider()), [1, 1, 0, 1, 0]);
}

/// A pass that halts while a compose runs sends none of its later requests,
/// and still removes the upload that the compose began.
#[test]
fn given_a_gate_that_closes_when_composing_should_send_no_later_request_and_abort_the_upload() {
    // The begin, the copy of each of two parts and the completion.
    for admitted in 0..4 {
        let bus = VirtualBus::default();
        let policy = StoreCallPolicy {
            parts: PartsPolicy {
                in_flight: 1,
                ..parts_policy().parts
            },
            ..parts_policy()
        };
        let store = TierStore::new(parts_provider(&bus), bus.clone(), policy, parts_writer());
        let (sources, joined) = sources(store.provider(), 2);
        let asked = Cell::new(0);
        let admits = || {
            asked.set(asked.get() + 1);
            if asked.get() > admitted {
                return Err(ObjectStoreError::Unavailable("the pass halted".to_owned()));
            }
            Ok(())
        };

        let len = joined.len() as u64;
        let refused = bus.run(store.compose(&sources, TO, len, crc32c::crc32c(&joined), &admits));

        assert!(
            matches!(&refused, Err(ObjectStoreError::Unavailable(reason)) if reason == "the pass halted"),
            "{refused:?}"
        );
        assert_eq!(asked.get(), admitted + 1, "no retry asks again");
        let [begun, copies, completions, aborts, releases] = requests(store.provider());
        assert_eq!(begun + copies + completions, admitted);
        assert_eq!([aborts, releases], [begun, 0]);
        assert!(store.provider().uploads.borrow().is_empty());
    }
}

#[test]
fn given_a_gate_that_closes_between_attempts_when_composing_should_not_begin_another_upload() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 1);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::Refuse(lost)));
    let closed = || store.provider().aborts.get() > 0;
    let admits = || {
        if closed() {
            return Err(ObjectStoreError::Unavailable("the pass halted".to_owned()));
        }
        Ok(())
    };

    let len = joined.len() as u64;
    let refused = bus.run(store.compose(&sources, TO, len, crc32c::crc32c(&joined), &admits));

    assert!(
        matches!(&refused, Err(ObjectStoreError::Unavailable(reason)) if reason == "the pass halted"),
        "{refused:?}"
    );
    assert_eq!(requests(store.provider()), [1, 1, 0, 1, 0]);
}

/// The compose holds its job and the store writes of the node while it
/// waits.
#[test]
fn given_a_gate_that_closes_while_a_retry_waits_when_composing_should_end_the_wait() {
    let bus = VirtualBus::default();
    let policy = StoreCallPolicy {
        retry_delay: Duration::from_secs(5),
        ..parts_policy()
    };
    let store = TierStore::new(parts_provider(&bus), bus.clone(), policy, parts_writer());
    let (sources, joined) = sources(store.provider(), 1);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .push_back(Script::of(Outcome::Refuse(lost)));
    let halts_at = Duration::from_millis(120);
    let admits = || {
        if bus.now() >= halts_at {
            return Err(ObjectStoreError::Unavailable("the pass halted".to_owned()));
        }
        Ok(())
    };

    let len = joined.len() as u64;
    let refused = bus.run(store.compose(&sources, TO, len, crc32c::crc32c(&joined), &admits));

    assert!(
        matches!(&refused, Err(ObjectStoreError::Unavailable(reason)) if reason == "the pass halted"),
        "{refused:?}"
    );
    assert!(bus.now() < halts_at * 2, "{:?}", bus.now());
    assert_eq!(requests(store.provider()), [1, 1, 0, 1, 0]);
}

/// The job of a cancelled scope drops its compose, so no request follows.
#[test]
fn given_a_compose_dropped_midway_should_free_its_slots_and_leave_what_the_sweep_removes() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 2);
    let slow = Script::commit_after(Duration::from_secs(5));
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .extend([slow, slow]);
    let composing = compose(&store, &sources, &joined).boxed_local();

    let raced = bus.run(future::select(composing, bus.sleep(Duration::from_secs(1))));
    let future::Either::Right(((), composing)) = raced else {
        panic!("the compose ended before the timer");
    };
    drop(composing);
    let grace = Duration::from_hours(1);
    bus.run_for(grace);

    assert_eq!(store.parts_in_flight(), 0);
    assert_eq!(requests(store.provider()), [1, 2, 0, 0, 0]);
    let swept = bus
        .run(store.sweep_uploads(&layout(), grace, None, Duration::MAX))
        .unwrap();
    assert_eq!((swept.removed, swept.kept), (1, 0));
    assert!(store.provider().uploads.borrow().is_empty());
}

#[test]
fn given_one_copy_job_and_one_part_slot_when_composing_should_send_one_part_copy_at_a_time() {
    let bus = VirtualBus::default();
    let provider = parts_provider(&bus);
    provider
        .part_scripts
        .borrow_mut()
        .extend([Script::commit_after(FAST); 8]);
    let (sources, joined) = sources(&provider, 4);
    let config = TierServiceConfig {
        peer_copy: ClassLimits {
            jobs: 1,
            bytes: None,
        },
        calls: StoreCallPolicy {
            parts: PartsPolicy {
                in_flight: 1,
                ..parts_policy().parts
            },
            ..parts_policy()
        },
        ..TierServiceConfig::default()
    };
    let service = TierService::with_writer(provider, bus.clone(), &config, parts_writer());
    let scope = TierScope::new();
    let submit = || {
        let (sources, joined) = (sources.clone(), joined.clone());
        service.submit(
            TierJobRequest::new(TierJobClass::PeerCopy, scope.token()),
            move |store| async move { compose(&store, &sources, &joined).await },
        )
    };

    let (first, second) = bus.run(future::join(submit(), submit()));

    first.unwrap().unwrap();
    second.unwrap().unwrap();
    let provider = service.store().provider();
    assert_eq!(provider.most_parts_running.get(), 1);
    assert_eq!(requests(provider), [2, 8, 2, 0, 2]);
}

#[test]
fn given_a_put_in_parts_beside_a_compose_should_share_the_slots_and_each_send_one_part_at_least() {
    let (bus, store) = parts_store();
    let (sources, joined) = sources(store.provider(), 4);
    let bytes = large(4);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .extend([Script::commit_after(FAST); 8]);
    let options = in_parts(&bytes);

    let (put, composed) = bus.run(future::join(
        store.put("a/b", body(&bytes), &options),
        compose(&store, &sources, &joined),
    ));

    put.unwrap();
    composed.unwrap();
    // Three slots for the put, and one part copy outside them.
    assert_eq!(store.provider().most_parts_running.get(), 4);
    assert_eq!(stored(&store, "a/b"), bytes);
    assert_eq!(stored(&store, TO), joined);
}

#[test]
fn given_fenced_store_writes_when_composing_should_wait_for_the_compose_in_flight_and_send_no_other()
 {
    let frontier = Arc::new(AppliedFrontier::default());
    let bus = VirtualBus::default();
    let writer = StoreWriter {
        frontier: Some(Arc::clone(&frontier)),
        ..parts_writer()
    };
    let store = TierStore::new(parts_provider(&bus), bus.clone(), parts_policy(), writer);
    let (sources, joined) = sources(store.provider(), 1);
    store
        .provider()
        .part_scripts
        .borrow_mut()
        .push_back(Script::commit_after(FAST));

    let in_flight = compose(&store, &sources, &joined).boxed_local();
    let raced = bus.run(future::select(in_flight, bus.sleep(FAST / 2)));
    let future::Either::Right(((), in_flight)) = raced else {
        panic!("the compose ended before the timer");
    };
    assert!(
        !frontier.fence_store_mutations_for_tests(true),
        "the compose in flight is a store write"
    );
    bus.run(in_flight).unwrap();
    assert!(frontier.fence_store_mutations_for_tests(true));

    let refused = bus.run(compose(&store, &sources, &joined)).unwrap_err();

    assert!(
        matches!(refused, ObjectStoreError::NotSent(_)),
        "{refused:?}"
    );
    assert_eq!(
        requests(store.provider()),
        [1, 1, 1, 0, 1],
        "the fenced compose sent nothing"
    );
}
