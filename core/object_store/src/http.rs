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

//! The HTTP client that every remote provider and credential source uses.

use std::cell::RefCell;
use std::error::Error;
use std::fmt::Write as _;
use std::io;
use std::ops::Range;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use http::header::CONTENT_RANGE;
use http::{HeaderMap, StatusCode};
use send_wrapper::SendWrapper;

use crate::error::ObjectStoreError;
use crate::resolver::ShardResolver;
use crate::store::ObjectRange;

/// Both providers accept signed 64-bit offsets in the `Range` header.
pub const MAX_RANGE_OFFSET: u64 = i64::MAX.unsigned_abs();

/// Some compatible endpoints return the whole object even for a subrange.
const MAX_IGNORED_RANGE_BYTES: u64 = 64 * 1024;
/// Limit XML or JSON diagnostics independently of the requested data range.
const MAX_RANGE_ERROR_BYTES: u64 = 64 * 1024;

/// A client for a shard: host lookups off the shard thread, no redirects,
/// and the system's certificate authorities only for `https`.
///
/// A redirect would resend a body that is already sent, under a signature
/// or a token meant for another host.
pub fn client(scheme: &str) -> Result<cyper::Client, ObjectStoreError> {
    // Without cyper's `http2` feature the client offers only `http/1.1` in
    // ALPN and never sends a request on a connection that has one in flight.
    // So a second attempt at a slow put always goes out on another
    // connection than the first one, which is what lets it pass a stalled
    // connection.
    let builder = cyper::Client::builder()
        .custom_resolver(ShardResolver::default())
        .redirect(cyper::redirect::Policy::none());
    let builder = if scheme == "https" {
        builder.use_rustls_default()
    } else {
        // Without a config, the client loads the system's certificate
        // authorities when it is built, and fails on a host without them,
        // although it never dials https.
        builder.use_rustls(Arc::new(plain_http_tls_config()?))
    };
    builder.build().map_err(transport)
}

/// `pieces` as a request body. A failure of a piece is left in `failure`,
/// so the put returns the body's own error, not the one that the client
/// makes of it.
pub fn streamed(
    pieces: impl Stream<Item = io::Result<Bytes>> + 'static,
    failure: Rc<RefCell<Option<io::Error>>>,
) -> cyper::Body {
    let pieces = pieces.map(move |piece| {
        piece.map_err(|error| {
            let kind = error.kind();
            *failure.borrow_mut() = Some(error);
            cyper::Error::System(io::Error::from(kind))
        })
    });
    // The client polls the body on the shard thread that sends it.
    cyper::Body::stream(SendWrapper::new(pieces))
}

/// Read one byte range and return the whole object size alongside the provider version.
pub async fn ranged_response(
    response: cyper::Response,
    key: &str,
    range: Range<u64>,
    etag: String,
) -> Result<ObjectRange, ObjectStoreError> {
    let status = response.status();
    let declared = response.content_length();
    let size = match status {
        StatusCode::PARTIAL_CONTENT => content_range_size(response.headers(), &range)?,
        StatusCode::OK if !response.headers().contains_key(CONTENT_RANGE) => {
            declared.ok_or_else(|| {
                ObjectStoreError::Malformed("a full response without Content-Length".to_owned())
            })?
        }
        _ => {
            return Err(ObjectStoreError::Malformed(format!(
                "unexpected response to a ranged GET: {status}"
            )));
        }
    };
    if range.start >= size {
        return Err(ObjectStoreError::InvalidRange {
            key: key.to_owned(),
            start: range.start,
            end: range.end,
        });
    }

    let end = range.end.min(size);
    let expected = end - range.start;
    let needs_slice = status == StatusCode::OK && expected != size;
    if needs_slice && size > MAX_IGNORED_RANGE_BYTES {
        return Err(ObjectStoreError::Malformed(format!(
            "a ranged GET was ignored for a {size}-byte object"
        )));
    }
    let body_len = if needs_slice { size } else { expected };
    if let Some(len) = declared
        && len != body_len
    {
        return Err(ObjectStoreError::Malformed(format!(
            "a ranged GET expected {body_len} bytes, got Content-Length {len}"
        )));
    }
    let body = bounded_body(response.bytes_stream(), declared, body_len).await?;
    if body.len() as u64 != body_len {
        return Err(ObjectStoreError::Malformed(format!(
            "a ranged GET expected {body_len} bytes, received {}",
            body.len()
        )));
    }
    let bytes = if needs_slice {
        // Do not retain the entire compatibility response in a small cached range.
        let (Ok(start), Ok(end)) = (usize::try_from(range.start), usize::try_from(end)) else {
            return Err(ObjectStoreError::Malformed(format!(
                "range {range:?} exceeds address space"
            )));
        };
        Bytes::copy_from_slice(&body[start..end])
    } else {
        body
    };
    Ok(ObjectRange { bytes, etag, size })
}

fn content_range_size(headers: &HeaderMap, range: &Range<u64>) -> Result<u64, ObjectStoreError> {
    let mut values = headers.get_all(CONTENT_RANGE).into_iter();
    let text = values
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ObjectStoreError::Malformed("missing or non-ASCII Content-Range".to_owned())
        })?;
    let malformed = || ObjectStoreError::Malformed(format!("Content-Range {text:?} for {range:?}"));
    let (unit, content) = text.split_once(' ').ok_or_else(malformed)?;
    let (interval, total) = content.split_once('/').ok_or_else(malformed)?;
    let (first, last) = interval.split_once('-').ok_or_else(malformed)?;
    let number = |field: &str| {
        if !field.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(malformed());
        }
        field.parse::<u64>().map_err(|_| malformed())
    };
    let first = number(first)?;
    let last = number(last)?;
    let size = number(total)?;
    if values.next().is_some()
        || !unit.eq_ignore_ascii_case("bytes")
        || first != range.start
        || first > last
        || last > MAX_RANGE_OFFSET
        || last.checked_add(1) != Some(range.end.min(size))
    {
        return Err(malformed());
    }
    Ok(size)
}

/// A failed range request is classified by its HTTP status if its diagnostic
/// body cannot be read or exceeds the limit.
pub async fn range_error_body(response: cyper::Response) -> Bytes {
    let declared = response.content_length();
    bounded_body(response.bytes_stream(), declared, MAX_RANGE_ERROR_BYTES)
        .await
        .unwrap_or_default()
}

/// Collect at most `limit` bytes, including when the peer omits `Content-Length`.
async fn bounded_body(
    mut stream: impl Stream<Item = cyper::Result<Bytes>> + Unpin,
    declared: Option<u64>,
    limit: u64,
) -> Result<Bytes, ObjectStoreError> {
    let too_large = || ObjectStoreError::Malformed(format!("response body exceeds {limit} bytes"));
    if declared.is_some_and(|len| len > limit) {
        return Err(too_large());
    }
    let mut remaining = limit;
    let mut first = None;
    let mut joined = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(transport)?;
        if chunk.is_empty() {
            continue;
        }
        remaining = remaining
            .checked_sub(chunk.len() as u64)
            .ok_or_else(too_large)?;
        if let Some(start) = first.take() {
            joined = BytesMut::from(start);
        } else if joined.is_empty() {
            first = Some(chunk);
            continue;
        }
        joined.extend_from_slice(&chunk);
    }
    Ok(first.unwrap_or_else(|| joined.freeze()))
}

/// `call`, which fails as [`ObjectStoreError::Transport`] when it gets no
/// answer within `timeout`. `what` names it in the error. For the requests
/// of a call that sends many and must not stall on one, such as a sweep:
/// the caller of [`crate::ObjectStore`] bounds each call, not its requests.
pub async fn within<T>(
    timeout: Duration,
    what: &str,
    call: impl Future<Output = Result<T, ObjectStoreError>>,
) -> Result<T, ObjectStoreError> {
    compio::time::timeout(timeout, call)
        .await
        .unwrap_or_else(|_| {
            Err(ObjectStoreError::Transport(format!(
                "{what} got no answer within {timeout:?}"
            )))
        })
}

/// The error of a request that the client failed. A failure to connect, in
/// the name lookup, the TCP connect or the TLS handshake, comes before any
/// byte of the request is written, so the request was never sent.
#[expect(
    clippy::needless_pass_by_value,
    reason = "callers pass it to map_err, which hands the error over by value"
)]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the variants of cyper::Error depend on the features that the workspace enables, \
              and every one but a failed connect is a transport error"
)]
pub fn transport(error: cyper::Error) -> ObjectStoreError {
    match &error {
        cyper::Error::HyperClient(client) if client.is_connect() => {
            ObjectStoreError::NotSent(with_sources(&error))
        }
        _ => ObjectStoreError::Transport(error.to_string()),
    }
}

/// `error` and the errors it wraps, which name what failed to connect.
fn with_sources(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        // Writing to a String cannot fail.
        let _: Option<()> = write!(text, ": {cause}").ok();
        source = cause.source();
    }
    text
}

/// A TLS config that trusts no authority, for a client that dials only plain
/// http.
fn plain_http_tls_config() -> Result<rustls::ClientConfig, ObjectStoreError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| ObjectStoreError::Transport(error.to_string()))?
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth())
}

/// Endpoints for the tests of the providers that tell a request that never
/// left from one whose answer was lost, and that drop a request.
#[cfg(test)]
#[expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]
pub mod test_endpoints {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    use compio::runtime::Runtime;

    use crate::contract::shard_runtime;

    /// How long a runtime goes on after its last request.
    const CLOSING_TIME: Duration = Duration::from_millis(20);

    thread_local! {
        static RUNTIME: TestRuntime = TestRuntime(shard_runtime());
    }

    /// The runtime of the test on this thread, which ends with the thread.
    struct TestRuntime(Runtime);

    impl Drop for TestRuntime {
        // The ring shuts a socket down by its number. A shutdown left behind
        // by its runtime hits the next socket of the process with that number.
        fn drop(&mut self) {
            self.0.block_on(compio::time::sleep(CLOSING_TIME));
        }
    }

    /// The output of `call`, run on the one runtime of the test.
    pub fn run<T>(call: impl Future<Output = T>) -> T {
        RUNTIME.with(|runtime| runtime.0.block_on(call))
    }

    /// An `http` endpoint on this host where nothing listens, so a connect
    /// is refused.
    pub fn refusing() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    }

    /// Serve one verbatim response, including its HTTP framing.
    pub fn replying(reply: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            if let Ok((mut connection, _)) = listener.accept() {
                read_request(&mut connection, false);
                let _ = connection.write_all(reply.as_bytes());
            }
        });
        endpoint
    }

    /// An `http` endpoint that takes one request whole, body included, and
    /// closes the connection without an answer.
    pub fn hanging_up() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            if let Ok((mut connection, _)) = listener.accept() {
                read_request(&mut connection, true);
            }
        });
        endpoint
    }

    /// An endpoint that takes one request and never answers it. With
    /// `take_body` it reads the whole body first, and otherwise it stops
    /// reading after the head, as a store that stalls does.
    pub struct Silent {
        pub endpoint: String,
        look: mpsc::Sender<Duration>,
        closed: mpsc::Receiver<bool>,
    }

    impl Silent {
        pub fn start(take_body: bool) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let (look, looked) = mpsc::channel::<Duration>();
            let (report, closed) = mpsc::channel();
            std::thread::spawn(move || {
                let Ok((mut connection, _)) = listener.accept() else {
                    return;
                };
                read_request(&mut connection, take_body);
                let Ok(wait) = looked.recv() else {
                    return;
                };
                let _ = report.send(reaches_end(&mut connection, wait));
            });
            Self {
                endpoint,
                look,
                closed,
            }
        }

        /// Whether the client closed the connection: the endpoint reads what
        /// is left of it, and waits up to `wait` for its end. The client's
        /// runtime keeps running meanwhile, so it can flush and close.
        pub async fn client_closed(&self, wait: Duration) -> bool {
            self.look.send(wait).unwrap();
            for _ in 0..wait.as_millis().saturating_mul(4) / 10 {
                if let Ok(closed) = self.closed.try_recv() {
                    return closed;
                }
                compio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        }
    }

    /// One request that a [`Recorder`] took.
    #[derive(Debug, Clone)]
    pub struct Recorded {
        pub method: String,
        pub target: String,
        /// By lowercase name.
        pub headers: BTreeMap<String, String>,
        pub body: Vec<u8>,
    }

    /// The status, the extra headers and the body of an answer.
    pub type Answer = (u16, Vec<(&'static str, String)>, Vec<u8>);

    /// An HTTP server that keeps every request and answers each with what
    /// `answer` makes of it, one connection at a time.
    pub struct Recorder {
        pub endpoint: String,
        requests: Arc<Mutex<Vec<Recorded>>>,
    }

    impl Recorder {
        pub fn start(answer: fn(&Recorded) -> Answer) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let requests: Arc<Mutex<Vec<Recorded>>> = Arc::default();
            let kept = Arc::clone(&requests);
            std::thread::spawn(move || {
                for connection in listener.incoming() {
                    let Ok(mut connection) = connection else {
                        return;
                    };
                    let Some(request) = read_whole(&mut connection) else {
                        continue;
                    };
                    let (status, headers, body) = answer(&request);
                    kept.lock().unwrap().push(request);
                    let mut reply = format!(
                        "HTTP/1.1 {status} Fake\r\ncontent-length: {}\r\nconnection: close\r\n",
                        body.len()
                    );
                    for (name, value) in headers {
                        let _ = write!(reply, "{name}: {value}\r\n");
                    }
                    reply.push_str("\r\n");
                    let _ = connection.write_all(reply.as_bytes());
                    let _ = connection.write_all(&body);
                }
            });
            Self { endpoint, requests }
        }

        pub fn requests(&self) -> Vec<Recorded> {
            self.requests.lock().unwrap().clone()
        }
    }

    /// One whole request from `connection`, `None` when it ends first.
    fn read_whole(connection: &mut TcpStream) -> Option<Recorded> {
        let mut received = Vec::new();
        let mut buffer = [0_u8; 8192];
        let end = loop {
            if let Some(end) = received.windows(4).position(|window| window == b"\r\n\r\n") {
                break end;
            }
            match connection.read(&mut buffer) {
                Ok(0) | Err(_) => return None,
                Ok(read) => received.extend_from_slice(&buffer[..read]),
            }
        };
        let head = String::from_utf8_lossy(&received[..end]).into_owned();
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().unwrap_or_default().split(' ');
        let method = request_line.next().unwrap_or_default().to_owned();
        let target = request_line.next().unwrap_or_default().to_owned();
        let headers: BTreeMap<String, String> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned()))
            .collect();
        let declared: usize = headers
            .get("content-length")
            .and_then(|length| length.parse().ok())
            .unwrap_or(0);
        let mut body = received[end + 4..].to_vec();
        while body.len() < declared {
            match connection.read(&mut buffer) {
                Ok(0) | Err(_) => return None,
                Ok(read) => body.extend_from_slice(&buffer[..read]),
            }
        }
        Some(Recorded {
            method,
            target,
            headers,
            body,
        })
    }

    /// Reads the head of one request, and with `take_body` its declared body.
    fn read_request(connection: &mut TcpStream, take_body: bool) {
        let mut received = Vec::new();
        let mut buffer = [0_u8; 8192];
        loop {
            if let Some(end) = received.windows(4).position(|window| window == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&received[..end]).to_ascii_lowercase();
                let declared: usize = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .and_then(|length| length.trim().parse().ok())
                    .unwrap_or(0);
                if !take_body || received.len() >= end + 4 + declared {
                    return;
                }
            }
            match connection.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(read) => received.extend_from_slice(&buffer[..read]),
            }
        }
    }

    /// Whether `connection` ends within `wait` of its last byte.
    fn reaches_end(connection: &mut TcpStream, wait: Duration) -> bool {
        connection.set_read_timeout(Some(wait)).unwrap();
        let mut buffer = vec![0_u8; 1 << 20];
        loop {
            match connection.read(&mut buffer) {
                Ok(0) => return true,
                Ok(_) => {}
                Err(error) => return error.kind() == std::io::ErrorKind::ConnectionReset,
            }
        }
    }
}

#[cfg(test)]
mod range_tests {
    use futures::{executor::block_on, stream};
    use http::HeaderValue;

    use super::*;
    use crate::http::test_endpoints::{replying, run};

    fn read(reply: String, range: Range<u64>) -> Result<ObjectRange, ObjectStoreError> {
        let endpoint = replying(reply);
        run(async {
            let response = client("http")
                .unwrap()
                .get(endpoint.as_str())
                .unwrap()
                .send()
                .await
                .unwrap();
            ranged_response(response, "a/b", range, "v1".to_owned()).await
        })
    }

    #[test]
    fn given_one_nonempty_chunk_when_the_stream_ends_should_return_its_original_bytes() {
        let chunk = Bytes::from_static(b"range");
        let stream = stream::iter([Ok(Bytes::new()), Ok(chunk.clone()), Ok(Bytes::new())]);
        let body = block_on(bounded_body(stream, None, 5)).unwrap();
        assert_eq!(body, chunk);
        assert_eq!(body.as_ptr(), chunk.as_ptr());
    }

    #[test]
    fn given_a_full_chunk_when_the_stream_continues_should_reject_excess_bytes_or_errors() {
        let chunk = Bytes::from_static(b"range");
        let excess = stream::iter([Ok(chunk.clone()), Ok(Bytes::from_static(b"!"))]);
        assert!(matches!(
            block_on(bounded_body(excess, None, 5)),
            Err(ObjectStoreError::Malformed(_))
        ));
        let broken = stream::iter([
            Ok(chunk),
            Err(cyper::Error::System(io::ErrorKind::UnexpectedEof.into())),
        ]);
        assert!(matches!(
            block_on(bounded_body(broken, Some(5), 5)),
            Err(ObjectStoreError::Transport(_))
        ));
    }

    #[test]
    fn given_a_partial_response_when_checking_its_header_should_match_the_requested_interval() {
        let request = 250..300;
        let mut headers = HeaderMap::new();
        assert!(content_range_size(&headers, &request).is_err());
        for value in [
            "bytes 249-254/256",
            "bytes 250-254/256",
            "bytes 250-256/256",
            "bytes */256",
            "items 250-255/256",
            "bytes 250-255/*",
            "bytes +250-255/256",
            "bytes 250-255/18446744073709551616",
        ] {
            let _previous = headers.insert(CONTENT_RANGE, HeaderValue::from_static(value));
            assert!(content_range_size(&headers, &request).is_err(), "{value}");
        }
        let _previous =
            headers.insert(CONTENT_RANGE, HeaderValue::from_static("bytes 250-255/256"));
        assert_eq!(content_range_size(&headers, &request).unwrap(), 256);
        assert!(headers.append(CONTENT_RANGE, HeaderValue::from_static("bytes 250-255/256")));
        assert!(content_range_size(&headers, &request).is_err());
    }

    #[test]
    fn given_an_ignored_range_when_reading_should_slice_only_small_objects() {
        let prefix = "HTTP/1.1 200 OK\r\nContent-Length: ";
        let small = format!("{prefix}5\r\n\r\nhello");
        let middle = read(small, 2..5).unwrap();
        assert_eq!((middle.bytes.as_ref(), middle.size), (&b"llo"[..], 5));
        let size = MAX_IGNORED_RANGE_BYTES + 1;
        let head = format!("{prefix}{size}\r\n\r\n");
        // No body was sent: waiting for it would produce a transport error.
        assert!(matches!(
            read(head.clone(), 2..5),
            Err(ObjectStoreError::Malformed(_))
        ));
        let body = "x".repeat(usize::try_from(size).unwrap());
        let whole = read(head + &body, 0..u64::MAX).unwrap();
        assert_eq!(whole.bytes.as_ref(), body.as_bytes());
        assert!(matches!(
            read(format!("{prefix}0\r\n\r\n"), 0..1),
            Err(ObjectStoreError::InvalidRange { .. })
        ));
    }

    #[test]
    fn given_a_partial_response_when_reading_should_require_exactly_the_range_bytes() {
        let head = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-4/5\r\n";
        let chunked = format!("{head}Transfer-Encoding: chunked\r\n\r\n");
        let tail = read(format!("{chunked}1\r\nl\r\n2\r\nlo\r\n0\r\n\r\n"), 2..8).unwrap();
        assert_eq!((tail.bytes.as_ref(), tail.size), (&b"llo"[..], 5));
        for reply in [
            format!("{head}Content-Length: 4\r\n\r\n"),
            format!("{chunked}2\r\nll\r\n0\r\n\r\n"),
            // No terminating chunk: reject the excess as soon as it arrives.
            format!("{chunked}2\r\nll\r\n2\r\nox\r\n"),
        ] {
            assert!(matches!(
                read(reply, 2..8),
                Err(ObjectStoreError::Malformed(_))
            ));
        }
    }
}
