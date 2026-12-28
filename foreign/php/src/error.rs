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

use std::ptr;

use ext_php_rs::{
    class::RegisteredClass,
    convert::IntoZval,
    error::Error,
    exception::PhpException,
    ffi::zend_call_known_function,
    php_class, php_impl,
    types::{ZendObject, Zval},
    zend::{ClassEntry, ExecutorGlobals, ce},
};
use iggy::prelude::{GeoReadError, IggyError, ReadError};
use serde_json::Value;

use crate::geo_consumer::GeoOrigin;
use crate::receive_message::PollingStrategy;

#[php_class]
#[php(name = "Iggy\\Exception\\IggyException")]
#[php(extends(ce = ce::exception, stub = "\\Exception"))]
#[derive(Default)]
pub struct IggyException;

#[php_class]
#[php(name = "Iggy\\Exception\\ConnectionException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct ConnectionException;

#[php_class]
#[php(name = "Iggy\\Exception\\AuthenticationException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct AuthenticationException;

#[php_class]
#[php(name = "Iggy\\Exception\\NotFoundException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct NotFoundException;

#[php_class]
#[php(name = "Iggy\\Exception\\TransientException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct TransientException;

#[php_class]
#[php(name = "Iggy\\Exception\\PendingOperationException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct PendingOperationException {
    operation_id: String,
    kind: String,
    partition_id: Option<u32>,
}
#[php_impl]
impl PendingOperationException {
    /// Exact unsigned 64-bit operation ID, represented as a decimal string.
    #[php(getter, change_case = "snake_case")]
    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }

    #[php(getter)]
    pub fn kind(&self) -> &str {
        &self.kind
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn partition_id(&self) -> Option<u32> {
        self.partition_id
    }
}

impl PendingOperationException {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only these SDK errors carry the data exposed by this binding"
    )]
    fn from_error(error: &IggyError) -> Option<Self> {
        let (operation_id, kind, partition_id) = match error {
            IggyError::OperationUncertain(operation_id) => (*operation_id, "uncertain", None),
            IggyError::FetchProgressUncertain(operation_id) => {
                (*operation_id, "fetch_progress_uncertain", None)
            }
            IggyError::LaneBlocked(operation_id) => (*operation_id, "lane_blocked", None),
            IggyError::PartitionLaneBlocked(partition_id, operation_id) => {
                (*operation_id, "lane_blocked", Some(*partition_id))
            }
            IggyError::OperationNotRetained(operation_id) => (*operation_id, "not_retained", None),
            _ => return None,
        };
        Some(Self {
            operation_id: operation_id.to_string(),
            kind: kind.to_owned(),
            partition_id,
        })
    }
}

/// A failed read of a `PartitionReader` or a Consumer. The reader stays usable and retries by
/// itself.
///
/// The code is the code of the error, and the previous exception is the error itself, typed as
/// any other call would throw it, for example a `PendingOperationException`.
#[php_class]
#[php(name = "Iggy\\Exception\\ReadException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct ReadException {
    partition_id: Option<u32>,
    revoked: bool,
    first_missing: Option<u64>,
    skip: Option<PollingStrategy>,
    lasting_refusal: bool,
    lost: Option<(u64, u64)>,
}

#[php_impl]
impl ReadException {
    /// The partition of the error, or null for an error of the whole reader.
    #[php(getter, change_case = "snake_case")]
    pub const fn partition_id(&self) -> Option<u32> {
        self.partition_id
    }

    /// True if the unresolved read belongs to an assignment that ended. Resume consumption
    /// without abandoning or seeking, even if the partition has returned.
    #[php(getter)]
    pub const fn revoked(&self) -> bool {
        self.revoked
    }

    /// The first potentially missing offset when a partition left or stopped before recovery, or
    /// null if unknown.
    #[php(getter, change_case = "snake_case")]
    pub const fn first_missing(&self) -> Option<u64> {
        self.first_missing
    }

    /// For a message that does not decode: the continuation after it. The reader reads the
    /// message again until a seek of its partition to this continuation skips it. Null for
    /// every other error.
    #[php(getter)]
    pub fn skip(&self) -> Option<PollingStrategy> {
        self.skip.clone()
    }

    /// Whether the reader stopped the partition after six refusals in a row that a retry does
    /// not change, such as Unauthorized (41), or after one `TieredReadFailed` (96). A seek of the
    /// partition reads it again.
    #[php(getter, change_case = "snake_case")]
    pub const fn is_lasting_refusal(&self) -> bool {
        self.lasting_refusal
    }

    /// For a gap of offsets this reader skipped after a lost read and could not deliver: the
    /// first and last skipped offset, as [first, last]. That gap can include offsets committed by
    /// the lost read that retention or a refusal prevented reading again, as well as offsets
    /// another consumer group member processed after an owner change. The code is then
    /// `FetchProgressUncertain` (14010). Null for every other error. This error stops nothing and
    /// needs no seek. A batch that the reader holds after the range comes next, and a seek before
    /// the application takes it drops it. If the reader stopped the partition, the error that
    /// stopped it comes after that batch.
    #[php(getter)]
    pub fn lost(&self) -> Option<Vec<u64>> {
        self.lost.map(|(first, last)| vec![first, last])
    }
}

impl From<&ReadError> for ReadException {
    fn from(error: &ReadError) -> Self {
        Self {
            partition_id: error.partition_id,
            revoked: error.revoked,
            first_missing: error.first_missing,
            skip: error.skip.map(PollingStrategy::from),
            lasting_refusal: error.is_lasting_refusal(),
            lost: error.lost.as_ref().map(|lost| (*lost.start(), *lost.end())),
        }
    }
}

/// A failed read of one topic of a `GeoConsumer`, or of its search for shadow topics. The
/// consumer stays usable and the other topics read on.
///
/// The code and the previous exception are those of a `ReadException`.
#[php_class]
#[php(name = "Iggy\\Exception\\GeoReadException")]
#[php(extends(IggyException))]
#[derive(Default)]
pub struct GeoReadException {
    // ext-php-rs binds the properties of a class to its own Rust type, so this class cannot
    // extend `ReadException` and reads its properties from here.
    read: ReadException,
    origin: Option<GeoOrigin>,
    stream: Option<String>,
}

#[php_impl]
impl GeoReadException {
    /// The origin of the topic of the error, for `GeoConsumer::seek()`. Null for an error of the
    /// consumer itself, such as a listing of the streams that failed.
    #[php(getter)]
    pub fn origin(&self) -> Option<GeoOrigin> {
        self.origin.clone()
    }

    /// The stream of that topic, which can be a shadow stream. Null when `origin` is null.
    #[php(getter)]
    pub fn stream(&self) -> Option<String> {
        self.stream.clone()
    }

    /// The partition of the error in the topic of `origin`, or null for an error of the whole
    /// topic or of the consumer.
    #[php(getter, change_case = "snake_case")]
    pub const fn partition_id(&self) -> Option<u32> {
        self.read.partition_id()
    }

    /// As `revoked` of a `ReadException`.
    #[php(getter)]
    pub const fn revoked(&self) -> bool {
        self.read.revoked()
    }

    /// As `first_missing` of a `ReadException`.
    #[php(getter, change_case = "snake_case")]
    pub const fn first_missing(&self) -> Option<u64> {
        self.read.first_missing()
    }

    /// As `skip` of a `ReadException`.
    #[php(getter)]
    pub fn skip(&self) -> Option<PollingStrategy> {
        self.read.skip()
    }

    /// As `is_lasting_refusal` of a `ReadException`.
    #[php(getter, change_case = "snake_case")]
    pub const fn is_lasting_refusal(&self) -> bool {
        self.read.is_lasting_refusal()
    }

    /// As `lost` of a `ReadException`.
    #[php(getter)]
    pub fn lost(&self) -> Option<Vec<u64>> {
        self.read.lost()
    }
}

impl From<GeoReadError> for GeoReadException {
    fn from(error: GeoReadError) -> Self {
        Self {
            read: ReadException::from(&error.error),
            origin: error.origin.map(|inner| GeoOrigin { inner }),
            stream: error.stream,
        }
    }
}

pub trait IntoPhpException {
    fn into_php_exception(self) -> PhpException;
}

pub fn to_php_exception(error: impl IntoPhpException) -> PhpException {
    error.into_php_exception()
}

impl IntoPhpException for IggyError {
    fn into_php_exception(self) -> PhpException {
        if let Some(refusal) = HttpOptionRefusal::from_error(&self) {
            return refusal.into_php_exception();
        }
        let message = self.to_string();
        let code = self.as_code().cast_signed();

        match PendingOperationException::from_error(&self) {
            Some(exception) => thrown(exception_object(exception, &message, code, None)),
            None => PhpException::new(message, code, exception_class(&self)),
        }
    }
}

impl IntoPhpException for ReadError {
    fn into_php_exception(self) -> PhpException {
        let message = self.to_string();
        let code = self.error.as_code().cast_signed();
        let exception = ReadException::from(&self);

        thrown(
            error_object(&self.error)
                .and_then(|error| exception_object(exception, &message, code, Some(error))),
        )
    }
}

impl IntoPhpException for GeoReadError {
    fn into_php_exception(self) -> PhpException {
        let message = self.to_string();
        let code = self.error.error.as_code().cast_signed();
        let previous = error_object(&self.error.error);
        let exception = GeoReadException::from(self);

        thrown(previous.and_then(|error| exception_object(exception, &message, code, Some(error))))
    }
}

impl IntoPhpException for Error {
    fn into_php_exception(self) -> PhpException {
        // A callback exception stays pending in the engine (ExceptionPending), and
        // throwing while one is pending is a no-op, so PHP receives the original.
        PhpException::from_class::<IggyException>(self.to_string())
    }
}

impl IntoPhpException for String {
    fn into_php_exception(self) -> PhpException {
        PhpException::from_class::<IggyException>(self)
    }
}

impl IntoPhpException for &str {
    fn into_php_exception(self) -> PhpException {
        PhpException::from_class::<IggyException>(self.to_string())
    }
}

/// An option refusal read from the JSON error body of the HTTP API, so that HTTP throws it with
/// the code a binary transport throws.
struct HttpOptionRefusal {
    error: IggyError,
    reason: String,
}

impl HttpOptionRefusal {
    fn from_error(error: &IggyError) -> Option<Self> {
        let IggyError::HttpResponseError(_, body) = error else {
            return None;
        };
        let body: Value = serde_json::from_str(body).ok()?;
        let id = u32::try_from(body.get("id")?.as_u64()?).ok()?;
        let refused = IggyError::from_code(id);
        let is_option_refusal = matches!(
            refused,
            IggyError::UnsupportedOptionKey(_)
                | IggyError::InvalidOptionValue(_)
                | IggyError::OptionsBlockTooLarge(_)
                | IggyError::OptionNotUpdatable(_)
                | IggyError::OptionNotResettable(_)
                | IggyError::ReadOnlyOption(_)
                | IggyError::StreamEncryptionUnavailable
                | IggyError::UnsupportedCriticalOption(_)
                | IggyError::CannotModifyRootUser
                | IggyError::InvalidReplicationFactor
        );
        if !is_option_refusal {
            return None;
        }
        let reason = body.get("reason")?.as_str()?.to_owned();
        Some(Self {
            error: refused,
            reason,
        })
    }
}

impl IntoPhpException for HttpOptionRefusal {
    fn into_php_exception(self) -> PhpException {
        let code = self.error.as_code().cast_signed();
        PhpException::new(self.reason, code, exception_class(&self.error))
    }
}

fn thrown(object: Result<Zval, Error>) -> PhpException {
    match object {
        Ok(object) => PhpException::from_message(String::new()).with_object(object),
        Err(error) => error.into_php_exception(),
    }
}

/// An exception object that carries Rust fields or a previous exception, which the generated
/// constructor of its class cannot set.
#[expect(
    unsafe_code,
    reason = "Zend receives a live exception object and arguments for the duration of the call"
)]
fn exception_object(
    exception: impl IntoZval,
    message: &str,
    code: i32,
    previous: Option<Zval>,
) -> Result<Zval, Error> {
    let mut object = exception.into_zval(false)?;
    let mut arguments = vec![message.into_zval(false)?, code.into_zval(false)?];
    arguments.extend(previous);
    let mut result = Zval::new();
    let receiver = object.object_mut().ok_or(Error::Object)?;

    // SAFETY: The initialized object extends Exception, and the argument and result
    // zvals remain live for the call. Its native constructor initializes inherited
    // fields that the generated Rust constructor leaves untouched.
    unsafe {
        zend_call_known_function(
            ce::exception().constructor,
            receiver,
            receiver.ce,
            &raw mut result,
            arguments.len().try_into()?,
            arguments.as_mut_ptr(),
            ptr::null_mut(),
        );
    }
    if let Some(class) = ExecutorGlobals::pending_exception_class() {
        return Err(Error::ExceptionPending { class });
    }
    Ok(object)
}

/// The exception object that a call failing with `error` throws.
fn error_object(error: &IggyError) -> Result<Zval, Error> {
    let message = error.to_string();
    let code = error.as_code().cast_signed();

    PendingOperationException::from_error(error).map_or_else(
        || {
            exception_object(
                ZendObject::new(exception_class(error)),
                &message,
                code,
                None,
            )
        },
        |exception| exception_object(exception, &message, code, None),
    )
}

fn exception_class(error: &IggyError) -> &'static ClassEntry {
    match PhpExceptionKind::from(error) {
        PhpExceptionKind::Connection => ConnectionException::get_metadata().ce(),
        PhpExceptionKind::Authentication => AuthenticationException::get_metadata().ce(),
        PhpExceptionKind::NotFound => NotFoundException::get_metadata().ce(),
        PhpExceptionKind::Transient => TransientException::get_metadata().ce(),
        PhpExceptionKind::Base => IggyException::get_metadata().ce(),
    }
}

enum PhpExceptionKind {
    Base,
    Connection,
    Authentication,
    NotFound,
    Transient,
}

impl From<&IggyError> for PhpExceptionKind {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only these SDK errors carry the data exposed by this binding"
    )]
    fn from(error: &IggyError) -> Self {
        match error {
            IggyError::Disconnected
            | IggyError::CannotEstablishConnection
            | IggyError::StaleClient
            | IggyError::TcpError
            | IggyError::QuicError
            | IggyError::InvalidServerAddress
            | IggyError::InvalidClientAddress
            | IggyError::InvalidIpAddress(_, _)
            | IggyError::HttpError(_)
            | IggyError::InvalidApiUrl(_)
            | IggyError::NotConnected
            | IggyError::ClientShutdown
            | IggyError::InvalidTlsDomain
            | IggyError::InvalidTlsCertificatePath
            | IggyError::InvalidTlsCertificate
            | IggyError::FailedToAddCertificate
            | IggyError::ConnectionClosed
            | IggyError::CannotCloseWebSocketConnection(_)
            | IggyError::CannotCreateEndpoint
            | IggyError::CannotParseUrl
            | IggyError::WebSocketError
            | IggyError::WebSocketConnectionError
            | IggyError::WebSocketCloseError
            | IggyError::WebSocketReceiveError
            | IggyError::WebSocketSendError
            | IggyError::InvalidConnectionString
            | IggyError::CannotBindToSocket(_) => Self::Connection,
            IggyError::Unauthenticated
            | IggyError::Unauthorized
            | IggyError::InvalidCredentials
            | IggyError::InvalidUsername
            | IggyError::InvalidPassword
            | IggyError::InvalidUserStatus
            | IggyError::CannotModifyRootUser
            | IggyError::UserInactive
            | IggyError::InvalidPersonalAccessToken
            | IggyError::PersonalAccessTokenExpired(_, _)
            | IggyError::JwtMissing
            | IggyError::AccessTokenMissing
            | IggyError::InvalidAccessToken => Self::Authentication,
            IggyError::StateFileNotFound
            | IggyError::ResourceNotFound(_)
            | IggyError::ClientNotFound(_)
            | IggyError::StreamIdNotFound(_)
            | IggyError::StreamNameNotFound(_)
            | IggyError::StreamDirectoryNotFound(_)
            | IggyError::TopicIdNotFound(_, _)
            | IggyError::TopicNameNotFound(_, _)
            | IggyError::TopicDirectoryNotFound(_)
            | IggyError::PartitionNotFound(_, _, _)
            | IggyError::ConsumerOffsetNotFound(_)
            | IggyError::NotResolvedConsumer(_)
            | IggyError::SegmentNotFound
            | IggyError::ConsumerGroupIdNotFound(_, _)
            | IggyError::ConsumerGroupNameNotFound(_, _)
            | IggyError::ConsumerGroupMemberNotFound(_, _, _)
            | IggyError::ShardNotFound(_, _, _) => Self::NotFound,
            IggyError::HttpResponseError(408 | 429 | 500..=599, _)
            | IggyError::EmptyResponse
            | IggyError::CannotSendMessagesDueToClientDisconnection
            | IggyError::BackgroundSendError
            | IggyError::BackgroundSendTimeout
            | IggyError::BackgroundSendBufferFull
            | IggyError::BackgroundWorkerDisconnected
            | IggyError::BackgroundSendBufferOverflow
            | IggyError::ProducerSendFailed { .. }
            | IggyError::TaskTimeout
            | IggyError::ShardCommunicationError => Self::Transient,
            _ => Self::Base,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy::prelude::PollingStrategy as RustPollingStrategy;
    use serde_json::json;

    /// `error` as the HTTP client returns it, rendered into the JSON error body.
    fn http_error(status: u16, error: &IggyError) -> IggyError {
        let body = json!({
            "id": error.as_code(),
            "code": error.as_string(),
            "reason": error.to_string(),
            "field": null,
        });
        IggyError::HttpResponseError(status, body.to_string())
    }

    #[test]
    fn given_an_option_refusal_over_http_when_converting_should_take_its_code_and_reason() {
        let refused = IggyError::InvalidOptionValue("tombstone_grace".to_owned());

        let refusal = HttpOptionRefusal::from_error(&http_error(400, &refused))
            .expect("an option refusal in the body");

        assert_eq!(refusal.error.as_code(), refused.as_code());
        assert_eq!(refusal.reason, refused.to_string());
        let root =
            HttpOptionRefusal::from_error(&http_error(400, &IggyError::CannotModifyRootUser))
                .expect("a root refusal in the body");
        assert!(matches!(
            PhpExceptionKind::from(&root.error),
            PhpExceptionKind::Authentication
        ));
    }

    #[test]
    fn given_another_http_error_when_converting_should_keep_the_http_error() {
        for error in [
            http_error(400, &IggyError::InvalidCommand),
            http_error(400, &IggyError::FeatureUnavailable),
            IggyError::HttpResponseError(400, "not json".to_owned()),
            IggyError::HttpResponseError(400, json!({ "id": 4042 }).to_string()),
            IggyError::HttpResponseError(400, json!({ "id": -1, "reason": "x" }).to_string()),
            IggyError::InvalidOptionValue(String::new()),
        ] {
            assert!(HttpOptionRefusal::from_error(&error).is_none(), "{error:?}");
        }
    }

    #[test]
    fn pending_operation_errors_preserve_exact_identity_and_kind() {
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
                let exception = PendingOperationException::from_error(&error).unwrap();
                assert_eq!(exception.operation_id(), operation_id.to_string());
                assert_eq!(exception.kind(), kind);
                assert_eq!(exception.partition_id(), partition_id);
            }
        }
        assert!(PendingOperationException::from_error(&IggyError::InvalidCommand).is_none());
    }

    #[test]
    fn given_tiered_read_failure_when_classifying_should_keep_its_code_and_not_be_transient() {
        let error = IggyError::TieredReadFailed;
        assert_eq!(error.as_code(), 96);
        assert_eq!(error.as_string(), "tiered_read_failed");
        assert!(matches!(
            PhpExceptionKind::from(&error),
            PhpExceptionKind::Base
        ));

        let read = ReadError::new(Some(1), error);
        assert_eq!(read.error.as_code(), 96);
        assert!(
            read.is_lasting_refusal(),
            "the first tiered read failure stops its partition"
        );
    }

    #[test]
    fn given_reply_too_large_when_classifying_should_keep_its_code_and_not_be_transient() {
        let error = IggyError::ReplyTooLarge;
        assert_eq!(error.as_code(), 97);
        assert_eq!(error.as_string(), "reply_too_large");
        assert!(matches!(
            PhpExceptionKind::from(&error),
            PhpExceptionKind::Base
        ));
    }

    // The Rust SDK returns 1021 without a retry, so the binding only has to keep its code and
    // keep it out of the transient class that invites one.
    #[test]
    fn given_shadow_stream_refusal_when_classifying_should_keep_its_code_and_not_be_transient() {
        let error = IggyError::ShadowStreamReadOnly;
        assert_eq!(error.as_code(), 1021);
        assert_eq!(error.as_string(), "shadow_stream_read_only");
        assert!(matches!(
            PhpExceptionKind::from(&error),
            PhpExceptionKind::Base
        ));
        assert!(PendingOperationException::from_error(&error).is_none());
    }

    #[test]
    fn given_a_revoked_read_when_mapping_the_error_should_expose_the_first_missing_offset() {
        let mut read = ReadError::new(Some(7), IggyError::FetchProgressUncertain(42));
        read.revoked = true;
        read.first_missing = Some(0);
        let exception = ReadException::from(&read);
        assert!(exception.revoked());
        assert_eq!(exception.first_missing(), Some(0));
        assert_eq!(exception.lost(), None);
    }

    #[test]
    fn given_a_lost_range_when_mapping_read_error_should_expose_its_first_and_last_offset() {
        const PARTITION_ID: u32 = 7;
        const OPERATION_ID: u64 = 42;
        const FIRST: u64 = 4;
        const LAST: u64 = 9;
        let mut error = ReadError::new(
            Some(PARTITION_ID),
            IggyError::FetchProgressUncertain(OPERATION_ID),
        );
        error.lost = Some(FIRST..=LAST);

        let exception = ReadException::from(&error);

        assert_eq!(exception.partition_id(), Some(PARTITION_ID));
        assert!(exception.skip().is_none());
        assert_eq!(exception.lost(), Some(vec![FIRST, LAST]));
        let mut undecoded = ReadError::new(Some(PARTITION_ID), IggyError::CannotReadMessage);
        undecoded.skip = Some(RustPollingStrategy::offset(LAST + 1));
        let other = ReadException::from(&undecoded);
        assert!(other.skip().is_some());
        assert_eq!(other.lost(), None, "only a lost range carries offsets");
    }
}
