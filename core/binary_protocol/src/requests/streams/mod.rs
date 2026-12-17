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

/// `CreateStream`, code 202.
pub mod create_stream;
/// `DeleteStream`, code 203.
pub mod delete_stream;
/// `GetStream`, code 200.
pub mod get_stream;
/// `GetStreams`, code 201: one page of the streams.
pub mod get_streams;
/// `RewrapStreamKeys`, operation 75: new wrap sets for encrypted streams after a key-encryption
/// key rotation. No client sends it.
pub mod rewrap_stream_keys;
/// `UpdateStreamResolved`, operation 72: an `UpdateResource` on a stream after prepare. No client
/// sends it.
pub mod update_stream_resolved;

pub use create_stream::CreateStreamRequest;
pub use delete_stream::DeleteStreamRequest;
pub use get_stream::GetStreamRequest;
pub use get_streams::GetStreamsRequest;
pub use rewrap_stream_keys::{
    MAX_WRAP_SET_ENVELOPES, RewrapStreamKeyEntry, RewrapStreamKeysRequest,
    WRAPPED_STREAM_KEY_LENGTH,
};
pub use update_stream_resolved::UpdateStreamResolvedRequest;
