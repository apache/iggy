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

mod commit_outcome;
mod deferred_poll_options;
mod fetched_section;
mod iggy_message;
mod index;
mod index_view;
mod indexes;
/// Byte ranges of the messages in a batch buffer.
pub mod message_boundaries;
mod message_header;
mod message_header_view;
mod message_header_view_mut;
mod message_view;
mod messages_batch;
/// How a producer picks the partition of a message.
pub mod partitioning;
/// The wire codes of the partitioning kinds.
pub mod partitioning_kind;
mod poll_metadata;
mod poll_options;
/// Messages that a poll returned, and their decoding.
pub mod polled_messages;
/// The wire codes of the polling kinds.
pub mod polling_kind;
/// Where a poll starts reading.
pub mod polling_strategy;
mod user_headers;

/// Size in bytes of one index entry, `[offset:u32][position:u32][timestamp:u64]`.
pub const INDEX_SIZE: usize = 16;

pub use commit_outcome::CommitErrorScope;
pub use deferred_poll_options::{DEFAULT_POLL_MAX_BYTES, DeferredPollOptions};
pub use fetched_section::FetchedSection;

pub use crate::http::messages::poll_messages::PollMessages;
pub use crate::http::messages::send_messages::{
    SendMessages, SendMessagesConfirmation, SendMessagesConfirmations,
};
pub use iggy_message::{IggyMessage, MAX_PAYLOAD_SIZE, MAX_USER_HEADERS_SIZE};
pub use index::IggyIndex;
pub use index_view::IggyIndexView;
pub use indexes::IggyIndexes;
pub use message_boundaries::IggyMessageBoundaries;
pub use message_header::{
    IGGY_MESSAGE_CHECKSUM_OFFSET_RANGE, IGGY_MESSAGE_HEADER_RANGE, IGGY_MESSAGE_HEADER_SIZE,
    IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE, IGGY_MESSAGE_ID_OFFSET_RANGE,
    IGGY_MESSAGE_OFFSET_OFFSET_RANGE, IGGY_MESSAGE_ORIGIN_TIMESTAMP_OFFSET_RANGE,
    IGGY_MESSAGE_PAYLOAD_LENGTH_OFFSET_RANGE, IGGY_MESSAGE_TIMESTAMP_OFFSET_RANGE,
    IggyMessageHeader,
};
pub use message_header_view::IggyMessageHeaderView;
pub use message_header_view_mut::IggyMessageHeaderViewMut;
pub use message_view::{IggyMessageView, IggyMessageViewIterator};
pub use messages_batch::IggyMessagesBatch;
pub use partitioning::Partitioning;
pub use partitioning_kind::PartitioningKind;
pub use poll_metadata::IggyPollMetadata;
pub use poll_options::{AutoCommit, CommitAfter, CommitEvery, CommitPolicy, PollOptions};
pub use polled_messages::{DecodeError, PolledMessages, UndecodedRecord, record_at};
pub use polling_kind::PollingKind;
pub use polling_strategy::PollingStrategy;
#[expect(
    clippy::redundant_pub_crate,
    reason = "a glob re-export in lib.rs would make the item public"
)]
pub(crate) use user_headers::RawHeaderEntry;
pub use user_headers::{
    HeaderEntry, HeaderField, HeaderFieldMarker, HeaderKey, HeaderKind, HeaderValue, KeyMarker,
    UserHeaders, ValueMarker, deserialize_headers, serialize_headers,
};
