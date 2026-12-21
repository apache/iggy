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

//! Server-side copies: the provider copies an object of another bucket into
//! the store's own bucket, and no byte of it passes through this node.

/// The bucket that a server-side copy reads, as the store of another
/// cluster addresses it. The key of the object is the one that store
/// builds, prefix included.
///
/// A store copies only from a source of its own provider, and only from one
/// that its own endpoint reaches: the destination's credentials sign the
/// request, so they must be allowed to read the source bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopySource {
    /// An S3 bucket.
    S3 {
        /// The base URL that the source's own store sends its requests to,
        /// such as `https://s3.us-east-1.amazonaws.com`.
        endpoint: String,
        /// The name of the source bucket.
        bucket: String,
    },
    /// A Google Cloud Storage bucket.
    Gcs {
        /// The base URL of the JSON API that the source's own store uses.
        endpoint: String,
        /// The name of the source bucket.
        bucket: String,
    },
}

/// What a server-side copy stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopiedObject {
    /// The CRC32C of the stored object as the store computed it, `None` when
    /// the store reports none.
    pub crc32c: Option<u32>,
}

/// One object of this store that a compose joins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposeSource {
    /// The key of the object in this store.
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
    /// The CRC32C of its bytes.
    pub crc32c: u32,
}
