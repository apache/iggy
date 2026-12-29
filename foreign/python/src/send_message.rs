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
#[pyclass(frozen, from_py_object)]
#[gen_stub_pyclass]
pub struct SendMessage {
    pub(crate) inner: RustIggyMessage,
}

impl Clone for SendMessage {
    fn clone(&self) -> Self {
        Self::clone_from_rust(&self.inner)
    }
}

impl SendMessage {
    fn plain(payload: Bytes, payload_length: u32, id: u128, origin_timestamp: u64) -> Self {
        Self {
            inner: RustIggyMessage {
                header: IggyMessageHeader {
                    id,
                    origin_timestamp,
                    payload_length,
                    ..IggyMessageHeader::default()
                },
                payload,
                user_headers: None,
            },
        }
    }

    pub(crate) fn clone_from_rust(message: &RustIggyMessage) -> Self {
        Self {
            inner: clone_rust_message(message),
        }
    }

    pub(crate) fn to_rust(&self) -> RustIggyMessage {
        clone_rust_message(&self.inner)
    }
}

/// Extracts a Python list of `SendMessage` instances into a single pre-sized Rust vector without
/// intermediate wrapper copies, Python refcount churn, or runtime borrow flags.
pub fn extract_messages(messages: &Bound<'_, PyList>) -> PyResult<Vec<RustIggyMessage>> {
    let mut out = Vec::with_capacity(messages.len());
    for item in messages.iter() {
        let message = item.cast::<SendMessage>()?;
        out.push(message.get().to_rust());
    }
    Ok(out)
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
            return Ok(Self::plain(
                Bytes::copy_from_slice(data),
                length,
                id.unwrap_or(0),
                IggyTimestamp::now().as_micros(),
            ));
        };
        let inner = RustIggyMessage::builder()
            .maybe_id(id)
            .payload(Bytes::copy_from_slice(data))
            .user_headers(py_user_headers_to_rust(py, headers)?)
            .build()
            .map_err(to_value_error)?;
        Ok(Self { inner })
    }

    /// Constructs a list of `SendMessage` instances from a sequence of `bytes` or `str`
    /// payloads in a single call, sharing one contiguous backing allocation and one timestamp.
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
        let mut frozen = Bytes::from(backing);
        let origin_timestamp = IggyTimestamp::now().as_micros();
        let messages = slices.into_iter().map(|(bytes, payload_length)| {
            Self::plain(
                frozen.split_to(bytes.len()),
                payload_length,
                0,
                origin_timestamp,
            )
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
