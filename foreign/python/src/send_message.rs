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

use std::sync::Arc;

use bytes::Bytes;
use iggy::prelude::{
    IggyMessage as RustIggyMessage, IggyMessageHeader, IggyTimestamp, MAX_PAYLOAD_SIZE,
    SendMessagesConfirmationResponse as RustSendMessagesConfirmationResponse,
    SendMessagesResponse as RustSendMessagesResponse,
};
use pyo3::exceptions::{PyMemoryError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PySequence, PyString};
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::user_headers::py_user_headers_to_rust;

/// A Python class representing a message to be sent.
#[pyclass(frozen)]
#[gen_stub_pyclass]
pub struct SendMessage {
    inner: Message,
}

struct Batch {
    payloads: Bytes,
    timestamp: u64,
}

enum Message {
    Plain {
        payload: Bytes,
        id: u128,
        length: u32,
        timestamp: u64,
    },
    Batch {
        batch: Arc<Batch>,
        offset: usize,
        length: u32,
    },
    Prepared(Box<RustIggyMessage>),
}

impl SendMessage {
    pub(crate) fn clone_from_rust(message: &RustIggyMessage) -> Self {
        let mut inner = clone_rust_message(message);
        inner.payload = Bytes::copy_from_slice(&message.payload);
        Self {
            inner: Message::Prepared(Box::new(inner)),
        }
    }

    pub(crate) fn to_rust(&self) -> RustIggyMessage {
        match &self.inner {
            Message::Plain {
                payload,
                id,
                length,
                timestamp,
            } => plain(payload.clone(), *length, *id, *timestamp),
            Message::Batch {
                batch,
                offset,
                length,
            } => {
                let payload = if batch.payloads.len() == *length as usize {
                    batch.payloads.clone()
                } else {
                    Bytes::copy_from_slice(&batch.payloads[*offset..*offset + *length as usize])
                };
                plain(payload, *length, 0, batch.timestamp)
            }
            Message::Prepared(message) => clone_rust_message(message),
        }
    }
}

fn plain(payload: Bytes, payload_length: u32, id: u128, origin_timestamp: u64) -> RustIggyMessage {
    RustIggyMessage {
        header: IggyMessageHeader {
            id,
            origin_timestamp,
            payload_length,
            ..IggyMessageHeader::default()
        },
        payload,
        user_headers: None,
    }
}

/// Captures a send without retaining uncharged bytes from a larger batch.
pub fn extract_messages(messages: &Bound<'_, PyList>) -> PyResult<Vec<RustIggyMessage>> {
    let mut out = Vec::with_capacity(messages.len());
    let mut current = None;
    let mut start = 0;
    let mut bytes = 0;
    for item in messages.iter() {
        let message = item.cast::<SendMessage>()?.get();
        if let Message::Batch {
            batch,
            offset,
            length,
        } = &message.inner
        {
            if current
                .as_ref()
                .is_none_or(|active| !Arc::ptr_eq(active, batch))
            {
                detach_partial(&mut out[start..], current.as_deref(), bytes);
                current = Some(Arc::clone(batch));
                start = out.len();
                bytes = 0;
            }
            bytes += *length as usize;
            let payload = batch.payloads.slice(*offset..*offset + *length as usize);
            out.push(plain(payload, *length, 0, batch.timestamp));
        } else {
            if current.is_some() {
                detach_partial(&mut out[start..], current.take().as_deref(), bytes);
            }
            out.push(message.to_rust());
        }
    }
    detach_partial(&mut out[start..], current.as_deref(), bytes);
    Ok(out)
}

fn detach_partial(messages: &mut [RustIggyMessage], batch: Option<&Batch>, bytes: usize) {
    if batch.is_some_and(|batch| bytes < batch.payloads.len()) {
        for message in messages {
            message.payload = Bytes::copy_from_slice(&message.payload);
        }
    }
}

fn clone_rust_message(message: &RustIggyMessage) -> RustIggyMessage {
    RustIggyMessage {
        header: IggyMessageHeader {
            checksum: message.header.checksum,
            id: message.header.id,
            offset: message.header.offset,
            timestamp: message.header.timestamp,
            origin_timestamp: message.header.origin_timestamp,
            user_headers_length: message.header.user_headers_length,
            payload_length: message.header.payload_length,
            reserved: message.header.reserved,
        },
        payload: message.payload.clone(),
        user_headers: message.user_headers.clone(),
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl SendMessage {
    /// Constructs a new `SendMessage` instance from a string or bytes.
    /// This method allows for the creation of a `SendMessage` instance
    /// directly from Python using the provided string or bytes data.
    #[new]
    #[pyo3(signature = (data, user_headers=None, id=None))]
    pub fn new(
        py: Python,
        #[gen_stub(override_type(type_repr = "builtins.str | builtins.bytes"))] data: &Bound<
            '_,
            PyAny,
        >,
        #[gen_stub(override_type(type_repr = "dict | None"))] user_headers: Option<
            &Bound<'_, PyAny>,
        >,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] id: Option<u128>,
    ) -> PyResult<Self> {
        // Check `bytes` first without raising a trial TypeError, and copy directly from the
        // Python buffer into `Bytes` without an intermediate `Vec<u8>` or `String`.
        let data = if let Ok(bytes) = data.cast::<PyBytes>() {
            bytes.as_bytes()
        } else if let Ok(text) = data.cast::<PyString>() {
            text.to_str()?.as_bytes()
        } else {
            return Err(PyTypeError::new_err("'data' must be str or bytes"));
        };

        let Some(headers) = user_headers else {
            let length = payload_length(data)?;
            return Ok(Self {
                inner: Message::Plain {
                    payload: Bytes::copy_from_slice(data),
                    length,
                    id: id.unwrap_or(0),
                    timestamp: IggyTimestamp::now().as_micros(),
                },
            });
        };
        let inner = RustIggyMessage::builder()
            .maybe_id(id)
            .payload(Bytes::copy_from_slice(data))
            .user_headers(py_user_headers_to_rust(py, headers)?)
            .build()
            .map_err(to_value_error)?;
        Ok(Self {
            inner: Message::Prepared(Box::new(inner)),
        })
    }

    /// Constructs a list of `SendMessage` instances from a sequence of `bytes` or `str`
    /// payloads in a single call, sharing one contiguous backing allocation and one timestamp.
    /// Keeping one message keeps the entire batch allocation alive. Sending only part of the
    /// batch copies the selected payloads so the queue retains only the bytes it counts.
    #[staticmethod]
    #[gen_stub(override_return_type(type_repr = "list[SendMessage]"))]
    pub fn batch<'py>(
        py: Python<'py>,
        #[gen_stub(override_type(
            type_repr = "collections.abc.Sequence[builtins.str | builtins.bytes]",
            imports = ("collections.abc")
        ))]
        payloads: &Bound<'py, PySequence>,
    ) -> PyResult<Bound<'py, PyList>> {
        if payloads.is_instance_of::<PyBytes>() || payloads.is_instance_of::<PyString>() {
            return Err(PyTypeError::new_err(
                "'payloads' must be a sequence of str or bytes, not str or bytes",
            ));
        }
        let count = payloads.len()?;
        if count == 0 {
            return Ok(PyList::empty(py));
        }

        let mut slices = Vec::new();
        slices
            .try_reserve_exact(count)
            .map_err(|error| PyMemoryError::new_err(error.to_string()))?;
        let items = payloads.to_tuple()?;
        let mut total = 0usize;
        for item in items.as_slice() {
            let bytes = if let Ok(bytes) = item.cast::<PyBytes>() {
                bytes.as_bytes()
            } else if let Ok(text) = item.cast::<PyString>() {
                text.to_str()?.as_bytes()
            } else {
                return Err(PyTypeError::new_err("each payload must be str or bytes"));
            };
            let length = payload_length(bytes)?;
            total = total
                .checked_add(bytes.len())
                .ok_or_else(|| PyMemoryError::new_err("message batch is too large"))?;
            slices.push((bytes, length));
        }
        let mut backing = Vec::new();
        backing
            .try_reserve_exact(total)
            .map_err(|error| PyMemoryError::new_err(error.to_string()))?;
        for (bytes, _) in &slices {
            backing.extend_from_slice(bytes);
        }
        let batch = Arc::new(Batch {
            payloads: Bytes::from(backing),
            timestamp: IggyTimestamp::now().as_micros(),
        });
        let mut offset = 0;
        let messages = slices.into_iter().map(|(bytes, length)| {
            let inner = Message::Batch {
                batch: Arc::clone(&batch),
                offset,
                length,
            };
            offset += bytes.len();
            Self { inner }
        });
        PyList::new(py, messages)
    }
}

fn payload_length(data: &[u8]) -> PyResult<u32> {
    u32::try_from(data.len())
        .ok()
        .filter(|&length| length <= MAX_PAYLOAD_SIZE)
        .ok_or_else(|| PyValueError::new_err("Too big message payload"))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Result::map_err passes the conversion error by value"
)]
fn to_value_error(error: impl ToString) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// A Python class representing the commit confirmation for one partition
/// written by a send.
#[pyclass]
#[gen_stub_pyclass]
pub struct SendMessagesConfirmation {
    pub(crate) inner: RustSendMessagesConfirmationResponse,
}

impl From<&RustSendMessagesConfirmationResponse> for SendMessagesConfirmation {
    fn from(confirmation: &RustSendMessagesConfirmationResponse) -> Self {
        Self {
            inner: confirmation.clone(),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl SendMessagesConfirmation {
    /// Gets the unique identifier (numeric) of the stream the batch was written to.
    #[getter]
    pub const fn stream_id(&self) -> u32 {
        self.inner.stream_id
    }

    /// Gets the unique identifier (numeric) of the topic the batch was written to.
    #[getter]
    pub const fn topic_id(&self) -> u32 {
        self.inner.topic_id
    }

    /// Gets the identifier of the partition the batch was written to.
    #[getter]
    pub const fn partition_id(&self) -> u32 {
        self.inner.partition_id
    }

    /// Gets the offset assigned to the first message of the batch in this partition.
    ///
    /// The offset locates the batch, it does not identify it. An application
    /// resend creates another request and can duplicate the messages.
    ///
    /// Confirmation follows VSR quorum commit. A topic with persisted message
    /// durability also waits for recoverable stable-storage copies on the quorum.
    #[getter]
    pub const fn base_offset(&self) -> u64 {
        self.inner.base_offset
    }
}

/// A Python class representing the outcome of a successful send.
#[pyclass]
#[gen_stub_pyclass]
pub struct SendMessagesResponse {
    pub(crate) inner: RustSendMessagesResponse,
}

impl From<RustSendMessagesResponse> for SendMessagesResponse {
    fn from(response: RustSendMessagesResponse) -> Self {
        Self { inner: response }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl SendMessagesResponse {
    /// Gets the commit confirmations, one per partition the batch was written to.
    ///
    /// The list is empty when the server reports no offsets, so check whether
    /// it is empty before indexing into it.
    ///
    /// A reported `base_offset` never implies uniqueness: an application resend
    /// can commit the same messages at another offset. Confirmation follows the
    /// topic's policy: quorum commit, plus stable storage and crash-safe retry
    /// receipts for persisted topics.
    #[getter]
    pub fn confirmations(&self) -> Vec<SendMessagesConfirmation> {
        self.inner
            .confirmations
            .iter()
            .map(SendMessagesConfirmation::from)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_shared_batch_when_sending_part_should_release_the_other_payloads() {
        Python::initialize();
        Python::attach(|py| {
            let input = PyList::new(py, ["small", "much larger", "last"]).unwrap();
            let batch = SendMessage::batch(py, input.as_sequence()).unwrap();
            let all = extract_messages(&batch).unwrap();
            let first = &all[0].payload;
            let single = batch.get_item(0).unwrap();
            let message = single.cast::<SendMessage>().unwrap().get();
            let Message::Batch { batch: backing, .. } = &message.inner else {
                unreachable!()
            };
            assert_eq!(first.as_ptr(), backing.payloads.as_ptr());
            assert_eq!(
                all[1].payload.as_ptr(),
                backing.payloads[first.len()..].as_ptr()
            );
            let one = message.to_rust();
            assert_eq!(one.payload, *first);
            assert_ne!(one.payload.as_ptr(), first.as_ptr());
            let subset = extract_messages(&batch.get_slice(1, 3)).unwrap();
            for (sent, original) in subset.iter().zip(&all[1..]) {
                assert_eq!(sent, original);
                assert_ne!(sent.payload.as_ptr(), original.payload.as_ptr());
            }
            let retry = SendMessage::clone_from_rust(&all[0]).to_rust();
            assert_eq!(retry, all[0]);
            assert_ne!(retry.payload.as_ptr(), first.as_ptr());
        });
    }
}
