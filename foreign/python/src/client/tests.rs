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
use std::sync::mpsc;
use std::thread;

#[test]
fn given_root_policy_refusal_when_mapping_should_preserve_code_and_kind() {
    Python::initialize();
    Python::attach(|py| {
        let error = to_runtime_error(IggyError::CannotModifyRootUser);
        assert!(error.is_instance_of::<OptionError>(py));
        let value = error.value(py);
        assert_eq!(
            value.getattr("code").unwrap().extract::<u32>().unwrap(),
            4108
        );
        assert_eq!(
            value.getattr("kind").unwrap().extract::<String>().unwrap(),
            "cannot_modify_root_user"
        );
    });
}

#[test]
fn given_replication_factor_refusal_when_mapping_should_raise_option_error_on_every_transport() {
    Python::initialize();
    Python::attach(|py| {
        let binary = to_runtime_error(IggyError::InvalidReplicationFactor);
        let http = to_runtime_error(IggyError::HttpResponseError(
            400,
            r#"{"id":2018,"code":"invalid_replication_factor","reason":"Invalid replication factor","field":null}"#
                .to_owned(),
        ));
        for error in [binary, http] {
            assert!(error.is_instance_of::<OptionError>(py));
            let value = error.value(py);
            assert_eq!(
                value.getattr("code").unwrap().extract::<u32>().unwrap(),
                2018
            );
            assert_eq!(
                value.getattr("kind").unwrap().extract::<String>().unwrap(),
                "invalid_replication_factor"
            );
        }
    });
}

#[test]
fn pending_operation_errors_preserve_exact_identity_and_kind() {
    Python::initialize();
    Python::attach(|py| {
        for operation_id in [(1u64 << 53) + 17, u64::MAX] {
            for (error, kind, partition_id) in [
                (
                    IggyError::OperationUncertain(operation_id),
                    "uncertain",
                    None,
                ),
                (IggyError::LaneBlocked(operation_id), "lane_blocked", None),
                (
                    IggyError::FetchProgressUncertain(operation_id),
                    "fetch_progress_uncertain",
                    None,
                ),
                (
                    IggyError::PartitionLaneBlocked(u32::MAX, operation_id),
                    "lane_blocked",
                    Some(u32::MAX),
                ),
                (
                    IggyError::OperationNotRetained(operation_id),
                    "not_retained",
                    None,
                ),
            ] {
                let code = error.as_code();
                let error = to_runtime_error(error);
                assert!(error.is_instance_of::<PendingOperationError>(py));
                assert!(error.is_instance_of::<PyIggyError>(py));
                assert!(error.is_instance_of::<PyRuntimeError>(py));
                let value = error.value(py);
                assert_eq!(
                    value
                        .getattr("operation_id")
                        .unwrap()
                        .extract::<u64>()
                        .unwrap(),
                    operation_id
                );
                assert_eq!(
                    value.getattr("code").unwrap().extract::<u32>().unwrap(),
                    code
                );
                assert_eq!(
                    value.getattr("kind").unwrap().extract::<String>().unwrap(),
                    kind
                );
                assert_eq!(
                    value
                        .getattr("partition_id")
                        .unwrap()
                        .extract::<Option<u32>>()
                        .unwrap(),
                    partition_id
                );
                assert!(value.setattr("operation_id", 0).is_err());
                assert!(value.setattr("partition_id", 0).is_err());
            }
        }
    });
}

#[test]
fn given_decode_diagnostics_when_mapping_read_error_should_preserve_original_bytes_and_offset() {
    Python::initialize();
    Python::attach(|py| {
        for offset in [None, Some(10)] {
            for record in [None, Some(Bytes::from_static(&[0, 255, 17, 128]))] {
                let mut read_error = RustReadError::new(Some(7), IggyError::CannotReadMessage);
                read_error.skip = Some(RustPollingStrategy::offset(11));
                read_error.offset = offset;
                read_error.record = record.clone();
                let error = to_read_error(read_error);
                let value = error.value(py);
                assert_eq!(
                    value
                        .getattr("offset")
                        .unwrap()
                        .extract::<Option<u64>>()
                        .unwrap(),
                    offset
                );
                let bytes = value.getattr("record").unwrap();
                match &record {
                    Some(record) => {
                        assert!(bytes.is_instance_of::<PyBytes>());
                        assert_eq!(bytes.extract::<Vec<u8>>().unwrap(), record.to_vec());
                    }
                    None => assert!(bytes.is_none()),
                }
                assert!(value.setattr("offset", 0).is_err());
                assert!(value.setattr("record", py.None()).is_err());
            }
        }
    });
}

#[test]
fn given_read_error_when_mapping_should_keep_partition_skip_and_cause() {
    const PARTITION_ID: u32 = 7;
    const OPERATION_ID: u64 = 42;
    const SKIP_OFFSET: u64 = 11;
    Python::initialize();
    Python::attach(|py| {
        let cause = IggyError::FetchProgressUncertain(OPERATION_ID);
        let code = cause.as_code();
        let mut read_error = RustReadError::new(Some(PARTITION_ID), cause);
        read_error.skip = Some(RustPollingStrategy::offset(SKIP_OFFSET));
        let message = read_error.to_string();

        let error = to_read_error(read_error);

        assert!(error.is_instance_of::<ReadError>(py));
        assert!(error.is_instance_of::<PyIggyError>(py));
        assert!(error.is_instance_of::<PyRuntimeError>(py));
        let value = error.value(py);
        assert_eq!(
            value.getattr("code").unwrap().extract::<u32>().unwrap(),
            code
        );
        assert_eq!(
            value
                .getattr("partition_id")
                .unwrap()
                .extract::<Option<u32>>()
                .unwrap(),
            Some(PARTITION_ID)
        );
        assert_eq!(value.str().unwrap().to_str().unwrap(), message);
        let skip = value.getattr("skip").unwrap();
        assert_eq!(
            skip.extract::<PollingStrategy>().unwrap().inner,
            RustPollingStrategy::offset(SKIP_OFFSET)
        );
        let cause = value.getattr("error").unwrap();
        assert!(cause.is_instance_of::<PendingOperationError>());
        assert_eq!(
            cause
                .getattr("operation_id")
                .unwrap()
                .extract::<u64>()
                .unwrap(),
            OPERATION_ID
        );
        assert_eq!(
            cause.getattr("code").unwrap().extract::<u32>().unwrap(),
            code
        );
    });
}

#[test]
fn given_read_error_of_a_lasting_refusal_when_mapping_should_flag_only_the_stop() {
    Python::initialize();
    Python::attach(|py| {
        for (partition_id, error, flagged) in [
            (Some(1), IggyError::Unauthorized, true),
            (None, IggyError::Unauthorized, false),
            (Some(1), IggyError::HistoryUnavailable, false),
        ] {
            let error = to_read_error(RustReadError::new(partition_id, error));

            let value = error.value(py);
            assert_eq!(
                value
                    .getattr("is_lasting_refusal")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap(),
                flagged
            );
            assert!(value.setattr("is_lasting_refusal", false).is_err());
        }
    });
}

#[test]
fn given_tiered_read_failure_when_mapping_should_keep_its_code_and_flag_the_stop() {
    const TIERED_READ_FAILED_CODE: u32 = 96;
    const PARTITION_ID: u32 = 1;
    Python::initialize();
    Python::attach(|py| {
        let raised = to_runtime_error(IggyError::TieredReadFailed);
        assert!(raised.is_instance_of::<PyIggyError>(py));
        assert!(!raised.is_instance_of::<OptionError>(py));
        assert!(!raised.is_instance_of::<PendingOperationError>(py));
        assert_eq!(
            raised
                .value(py)
                .getattr("code")
                .unwrap()
                .extract::<u32>()
                .unwrap(),
            TIERED_READ_FAILED_CODE
        );

        let read = to_read_error(RustReadError::new(
            Some(PARTITION_ID),
            IggyError::TieredReadFailed,
        ));

        assert!(read.is_instance_of::<ReadError>(py));
        let value = read.value(py);
        assert_eq!(
            value.getattr("code").unwrap().extract::<u32>().unwrap(),
            TIERED_READ_FAILED_CODE
        );
        assert!(
            value
                .getattr("is_lasting_refusal")
                .unwrap()
                .extract::<bool>()
                .unwrap(),
            "the first tiered read failure stops its partition"
        );
        let cause = value.getattr("error").unwrap();
        assert_eq!(
            cause.getattr("code").unwrap().extract::<u32>().unwrap(),
            TIERED_READ_FAILED_CODE
        );
    });
}

#[test]
fn given_reply_too_large_when_mapping_should_keep_its_code() {
    const REPLY_TOO_LARGE_CODE: u32 = 97;
    Python::initialize();
    Python::attach(|py| {
        let raised = to_runtime_error(IggyError::ReplyTooLarge);
        assert!(raised.is_instance_of::<PyIggyError>(py));
        assert!(!raised.is_instance_of::<OptionError>(py));
        assert!(!raised.is_instance_of::<PendingOperationError>(py));
        assert_eq!(
            raised
                .value(py)
                .getattr("code")
                .unwrap()
                .extract::<u32>()
                .unwrap(),
            REPLY_TOO_LARGE_CODE
        );
    });
}

// The Rust SDK returns 1021 without a retry, so the binding only has to keep its code.
#[test]
fn given_shadow_stream_refusal_when_mapping_should_keep_its_code_and_message() {
    const SHADOW_STREAM_READ_ONLY_CODE: u32 = 1021;
    Python::initialize();
    Python::attach(|py| {
        let raised = to_runtime_error(IggyError::ShadowStreamReadOnly);
        assert!(raised.is_instance_of::<PyIggyError>(py));
        assert!(!raised.is_instance_of::<OptionError>(py));
        assert!(!raised.is_instance_of::<PendingOperationError>(py));
        let value = raised.value(py);
        assert_eq!(
            value.getattr("code").unwrap().extract::<u32>().unwrap(),
            SHADOW_STREAM_READ_ONLY_CODE
        );
        assert_eq!(
            value.str().unwrap().to_str().unwrap(),
            IggyError::ShadowStreamReadOnly.to_string()
        );
    });
}

#[test]
fn given_read_error_of_the_whole_reader_when_mapping_should_have_no_partition_or_skip() {
    Python::initialize();
    Python::attach(|py| {
        let error = to_read_error(RustReadError::new(None, IggyError::Disconnected));

        let value = error.value(py);
        assert!(value.getattr("partition_id").unwrap().is_none());
        assert!(value.getattr("skip").unwrap().is_none());
        assert!(value.getattr("lost").unwrap().is_none());
        let cause = value.getattr("error").unwrap();
        assert!(cause.is_instance_of::<PyIggyError>());
        assert!(!cause.is_instance_of::<PendingOperationError>());
    });
}

#[test]
fn given_a_revoked_read_when_mapping_the_error_should_expose_the_first_missing_offset() {
    Python::initialize();
    Python::attach(|py| {
        let mut read = RustReadError::new(Some(7), IggyError::FetchProgressUncertain(42));
        read.revoked = true;
        read.first_missing = Some(0);
        let error = to_read_error(read);
        let value = error.value(py);
        assert!(value.getattr("revoked").unwrap().is_truthy().unwrap());
        assert_eq!(
            value
                .getattr("first_missing")
                .unwrap()
                .extract::<u64>()
                .unwrap(),
            0
        );
        assert!(value.getattr("lost").unwrap().is_none());
    });
}

#[test]
fn given_a_lost_range_when_mapping_read_error_should_expose_its_first_and_last_offset() {
    const PARTITION_ID: u32 = 7;
    const OPERATION_ID: u64 = 42;
    const FIRST: u64 = 4;
    const LAST: u64 = 9;
    Python::initialize();
    Python::attach(|py| {
        let mut read_error = RustReadError::new(
            Some(PARTITION_ID),
            IggyError::FetchProgressUncertain(OPERATION_ID),
        );
        read_error.lost = Some(FIRST..=LAST);

        let error = to_read_error(read_error);

        let value = error.value(py);
        assert!(value.getattr("skip").unwrap().is_none());
        assert_eq!(
            value
                .getattr("lost")
                .unwrap()
                .extract::<Option<(u64, u64)>>()
                .unwrap(),
            Some((FIRST, LAST))
        );
        assert!(value.setattr("lost", py.None()).is_err());
    });
}

#[test]
fn given_the_gil_held_by_another_thread_when_mapping_errors_should_not_wait_for_it() {
    const BUILD_TIME_LIMIT: Duration = Duration::from_secs(5);
    const OPERATION_ID: u64 = 42;
    Python::initialize();
    Python::attach(|py| {
        let (built, received) = mpsc::channel();
        // The GIL stays with this thread until the errors arrive, as on a busy event loop.
        thread::spawn(move || {
            let errors = (
                to_runtime_error(IggyError::FetchProgressUncertain(OPERATION_ID)),
                to_runtime_error(IggyError::InvalidOptionValue("count".to_owned())),
                to_read_error(RustReadError::new(None, IggyError::Disconnected)),
            );
            let _ = built.send(errors);
        });

        let (pending, option, read) = received
            .recv_timeout(BUILD_TIME_LIMIT)
            .expect("errors are built without the GIL");

        assert!(pending.is_instance_of::<PendingOperationError>(py));
        assert_eq!(
            pending
                .value(py)
                .getattr("operation_id")
                .unwrap()
                .extract::<u64>()
                .unwrap(),
            OPERATION_ID
        );
        assert!(option.is_instance_of::<OptionError>(py));
        assert!(read.is_instance_of::<ReadError>(py));
    });
}

#[test]
fn business_rejection_keeps_original_error_without_retained_identity() {
    Python::initialize();
    Python::attach(|py| {
        let rejection = IggyError::UserAlreadyExists;
        let code = rejection.as_code();
        let message = rejection.to_string();
        let error = to_runtime_error(rejection);
        assert!(error.is_instance_of::<PyIggyError>(py));
        assert!(error.is_instance_of::<PyRuntimeError>(py));
        assert!(!error.is_instance_of::<PendingOperationError>(py));
        let value = error.value(py);
        assert_eq!(
            value.getattr("code").unwrap().extract::<u32>().unwrap(),
            code
        );
        assert_eq!(value.str().unwrap().to_str().unwrap(), message);
    });
}
