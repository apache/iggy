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

use iggy_common::{
    Identifier, IggyError, IggyMessage, Partitioning, SendMessagesConfirmationResponse,
};
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;
use tracing::error;

/// Messages and recovery information for a failed background write.
///
/// A [`background()`] producer returns from [`send()`] once it queues the batch. If the write
/// fails and the producer has stopped retrying it, [`BackgroundConfig::error_callback`] receives
/// the unconfirmed messages. The default [`LogErrorCallback`] logs the failure and drops them.
/// A custom [`ErrorCallback`] can retain the messages, store them in a dead-letter queue or
/// alert an operator.
///
/// [`stream`](Self::stream) and [`topic`](Self::topic) identify the destination.
/// [`partitioning`](Self::partitioning) records the per-send override. `None` means the producer
/// used its configured or default partitioning.
///
/// # Merged requests
///
/// When a merged write ends with [`PartitionSendError::Failed`](super::producer::PartitionSendError::Failed),
/// the producer reports unconfirmed messages in submission order. Each callback receives
/// one consecutive group of messages with the same partitioning override.
///
/// For example, if a request containing keys `A`, `B`, `A` fails with all messages unconfirmed,
/// the producer invokes the callback three times in that order. Only the first call includes any
/// [`confirmations`](Self::committed) for earlier chunks.
///
/// After [`PartitionSendError::Missing`](super::producer::PartitionSendError::Missing), the producer
/// can reroute the sends independently. A later send can fail while an earlier send is still
/// waiting for a new target, so callbacks can arrive out of submission order.
///
/// # Uncertain outcomes
///
/// Check [`cause`](Self::cause) before resending [`messages`](Self::messages). Encryption or
/// partitioning can fail before the producer sends a request. A server can also commit a write
/// before its response is lost, and an HTTP confirmation can fail to decode after a successful
/// status. Resending unconfirmed messages can therefore create duplicates.
///
/// Until shutdown, the producer retries writes that a partition refused temporarily and replays
/// binary writes with an unknown outcome. Other refusals reach the callback at once. A replay
/// ends early if the server permanently refuses it or the session holding the request is lost.
///
/// When the cause is [`IggyError::OperationUncertain`], all calls for the failed request share
/// one operation ID. If [`Client::resolve_operation`] on the producer's client returns `Ok(())`,
/// every message in that request committed. The client retains a bounded history of resolved
/// outcomes, so you can also retrieve a result that another call resolved first.
///
/// While the client retains the operation, later sends to its partition can fail with
/// [`IggyError::LaneBlocked`]. Resolve the operation, or call [`Client::abandon_operation`] to
/// accept the unknown outcome and free the partition. Abandoning affects every call for the
/// request. Later attempts to resolve it return [`IggyError::OperationNotRetained`] unless the
/// client retained a proven outcome, including one from a replay already in progress.
///
/// # Encryption
///
/// If the producer uses an encryptor, [`messages`](Self::messages) contains encrypted messages.
/// Sending them through the same producer would encrypt them again.
///
/// [`background()`]: crate::clients::producer_builder::IggyProducerBuilder::background
/// [`send()`]: crate::clients::producer::IggyProducer::send
/// [`BackgroundConfig::error_callback`]: crate::clients::producer_config::BackgroundConfig::error_callback
/// [`Client::abandon_operation`]: iggy_common::Client::abandon_operation
/// [`Client::resolve_operation`]: iggy_common::Client::resolve_operation
#[derive(Debug)]
pub struct ErrorCtx {
    /// Error that ended the send. No further automatic retry will be attempted.
    pub cause: Box<IggyError>,
    /// Stream identifier used by the failed request.
    pub stream: Arc<Identifier>,
    /// Stream name configured when the producer was built.
    ///
    /// For a failure from
    /// [`IggyProducer::send_to`](crate::clients::producer::IggyProducer::send_to), this may not name
    /// [`Self::stream`].
    pub stream_name: String,
    /// Topic identifier used by the failed request.
    pub topic: Arc<Identifier>,
    /// Topic name configured when the producer was built.
    ///
    /// For a failure from
    /// [`IggyProducer::send_to`](crate::clients::producer::IggyProducer::send_to), this may not name
    /// [`Self::topic`].
    pub topic_name: String,
    /// Partitioning override for every message in this call, or `None` for the producer default.
    pub partitioning: Option<Arc<Partitioning>>,
    /// Unconfirmed messages in this call. See [`ErrorCtx`] before resending them.
    pub messages: Arc<Vec<IggyMessage>>,
    /// Confirmations for earlier chunks. Only the first callback for a failure includes them.
    pub committed: Arc<Vec<SendMessagesConfirmationResponse>>,
}

/// Handles unconfirmed messages from a failed background write.
///
/// Configure the callback through [`BackgroundConfig::error_callback`]. A failed request can
/// trigger multiple calls. See [`ErrorCtx`] for grouping, ordering and recovery guarantees.
///
/// # Implementing it
///
/// - [`call()`](Self::call) returns a boxed future that the error task awaits, so the callback may do
///   asynchronous I/O.
/// - It runs on its own task rather than on a shard worker, so awaiting it does not stall batching.
///   Calls are serialized. One failure is handled at a time, and the unbounded error channel can
///   grow while a callback is slow.
/// - A panic inside it, whether in [`call()`](Self::call) itself or in the returned future, is
///   caught and logged, and the next failure is still delivered.
/// - `Send + Sync + Debug + 'static` is required because the dispatcher's task owns the callback for
///   the producer's lifetime and [`BackgroundConfig`] implements [`Debug`].
///
/// # Example
///
/// Forward each failed batch to a separate task instead of dropping it. The callback only enqueues
/// the context, so a slow store does not hold up later callbacks:
///
/// ```no_run
/// use iggy::clients::producer_error_callback::{ErrorCallback, ErrorCtx};
/// use iggy::prelude::*;
/// use std::pin::Pin;
/// use std::sync::Arc;
/// use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
/// use tracing::warn;
///
/// #[derive(Debug)]
/// struct FailedMessages {
///     failures: UnboundedSender<ErrorCtx>,
/// }
///
/// impl ErrorCallback for FailedMessages {
///     fn call(&self, ctx: ErrorCtx) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
///         let failures = self.failures.clone();
///         Box::pin(async move {
///             let num_messages = ctx.messages.len();
///             if failures.send(ctx).is_err() {
///                 warn!(num_messages, "Failed messages task is gone, dropping messages");
///             }
///         })
///     }
/// }
///
/// // Replace this warning with durable storage or another application-specific policy.
/// async fn drain(mut failures: UnboundedReceiver<ErrorCtx>) {
///     while let Some(ctx) = failures.recv().await {
///         warn!(
///             cause = %ctx.cause,
///             stream_name = ctx.stream_name,
///             topic_name = ctx.topic_name,
///             num_messages = ctx.messages.len(),
///             "Received failed batch",
///         );
///     }
/// }
///
/// # async fn example() {
/// let (failures, receiver) = tokio::sync::mpsc::unbounded_channel();
/// tokio::spawn(drain(receiver));
///
/// let config = BackgroundConfig::builder()
///     .error_callback(Arc::new(Box::new(FailedMessages { failures })))
///     .build();
/// # }
/// ```
///
/// [`BackgroundConfig`]: crate::clients::producer_config::BackgroundConfig
/// [`BackgroundConfig::error_callback`]: crate::clients::producer_config::BackgroundConfig::error_callback
pub trait ErrorCallback: Send + Sync + Debug + 'static {
    /// Handles the unconfirmed messages in `ctx`. The dispatcher awaits the returned future
    /// before invoking the callback again.
    fn call(&self, ctx: ErrorCtx) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
}

/// Default [`ErrorCallback`] implementation that logs the error using `tracing::error!`.
///
/// Logs include stream, topic, optional partitioning, number of messages, how many earlier chunks
/// returned confirmations, and the cause.
///
/// The messages themselves are dropped with the context, so a background producer that keeps this
/// callback has no way to recover them. Implement [`ErrorCallback`] to hold on to them.
#[derive(Debug, Default)]
pub struct LogErrorCallback;

impl ErrorCallback for LogErrorCallback {
    fn call(&self, ctx: ErrorCtx) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(async move {
            let partitioning = ctx
                .partitioning
                .as_ref()
                .map_or_else(|| "None".to_string(), |p| format!("{p:?}"));

            error!(
                cause = %ctx.cause,
                stream = %ctx.stream,
                stream_name = ctx.stream_name,
                topic = %ctx.topic,
                topic_name = ctx.topic_name,
                partitioning = %partitioning,
                num_messages = ctx.messages.len(),
                committed_confirmations = ctx.committed.len(),
                "Failed to send messages in background task",
            );
        })
    }
}
