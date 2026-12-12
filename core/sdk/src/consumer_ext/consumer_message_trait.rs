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

use crate::consumer_ext::MessageConsumer;
use crate::prelude::ReadError;
use async_trait::async_trait;
use tokio::sync::oneshot;

/// Reads an [`IggyConsumer`] in a loop and hands every message to a [`MessageConsumer`].
///
/// [`IggyConsumer`] implements this trait, and the trait is in the prelude, so
/// [`consume_messages()`](Self::consume_messages) is available on any consumer you build. It
/// replaces the `while let` loop you would otherwise write around
/// [`StreamExt::next`](futures_util::StreamExt::next).
///
/// The [module example](crate::consumer_ext#examples) reads a topic until Ctrl-C, and shuts the
/// consumer down also after an error.
///
/// [`IggyConsumer`]: crate::prelude::IggyConsumer
#[async_trait]
pub trait IggyConsumerMessageExt<'a> {
    /// Reads messages until a shutdown signal arrives, and hands each one to `message_consumer`.
    ///
    /// # Errors
    ///
    /// Returns the [`ReadError`] that ended the loop. It names its partition, if it has one.
    async fn consume_messages<P>(
        &mut self,
        message_consumer: &'a P,
        shutdown_rx: oneshot::Receiver<()>,
    ) -> Result<(), ReadError>
    where
        P: MessageConsumer + Sync;
}
