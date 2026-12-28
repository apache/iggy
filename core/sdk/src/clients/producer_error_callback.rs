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

/// Everything known about a background write that did not return a usable confirmation.
///
/// A [`background()`] producer returns from [`send()`] once the batch is queued. The write happens
/// later on one of the dispatcher's worker [`Shard`]s, when there is no caller waiting for its
/// result. The worker therefore sends an `ErrorCtx` to the dedicated error task, which invokes the
/// [`ErrorCallback`] configured in [`BackgroundConfig::error_callback`].
///
/// # What to do with it
///
/// [`messages`](Self::messages) is the unconfirmed tail of the send. No further automatic retry will
/// be attempted. A worker sends a refused write again and replays a write with an unknown outcome
/// until the producer shuts down, so a refusal or an unknown outcome normally reaches the callback
/// only from a write that failed after shutdown started. Two cases end an unknown outcome earlier
/// with [`IggyError::OperationUncertain`]: the server refuses the replay for good, or the session
/// that holds the request is lost. Depending on [`cause`](Self::cause), the retry
/// budget may be exhausted, the failure may be deliberately non-retriable, or encryption or partitioning may have failed before a request
/// was sent. The tail is not proof that nothing committed. A request can commit before its response
/// is lost, and [`uncertain`](Self::uncertain) gives how many messages at the start of `messages`
/// have an unknown commit outcome. When [`uncertain`](Self::uncertain) is `0`, no message in
/// `messages` has an unknown commit outcome (for example, a batch that never left the client,
/// including behind an [`IggyError::LaneBlocked`] blocker carrying the blocking operation id, or
/// a request the server definitively refused without committing it). Resending messages covered by
/// [`uncertain`](Self::uncertain) is therefore an at-least-once operation and can create
/// duplicates. Over HTTP, an unreadable or invalid confirmation body after HTTP 201 still means
/// the server committed the batch, so the send succeeds without offsets and skips this callback.
/// Encryption mutates messages before the write, so this tail contains encrypted messages when the
/// producer uses an encryptor. Passing them back through the same producer would encrypt them again.
///
/// When the cause is [`IggyError::OperationUncertain`], `messages` were one request that may have
/// committed. [`Client::resolve_operation`] on the producer's client returns its proved outcome,
/// also after the worker's next batch resolved it first, because the client keeps proved outcomes.
/// `Ok(())` means that every message of `messages` committed, so none of them needs a resend.
///
/// [`stream`](Self::stream) and [`topic`](Self::topic) identify the destination.
/// [`partitioning`](Self::partitioning) contains only the per-send override passed to the dispatcher.
/// `None` means the producer's configured or default partitioning was used, not that the request had
/// no partitioning. A callback can retain the context, persist it in a dead-letter store, alert an
/// operator, or retry it when duplicate delivery is acceptable. The default [`LogErrorCallback`]
/// only logs the failure and then drops the context.
///
/// [`background()`]: crate::clients::producer_builder::IggyProducerBuilder::background
/// [`send()`]: crate::clients::producer::IggyProducer::send
/// [`BackgroundConfig::error_callback`]: crate::clients::producer_config::BackgroundConfig::error_callback
/// [`Client::resolve_operation`]: iggy_common::Client::resolve_operation
/// [`Shard`]: crate::clients::producer_sharding::Shard
#[derive(Debug)]
#[non_exhaustive]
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
    /// Per-send partitioning override, or `None` when the producer configuration was used.
    pub partitioning: Option<Arc<Partitioning>>,
    /// Unconfirmed tail of the send, see [`ErrorCtx`] for what resending it means.
    pub messages: Arc<Vec<IggyMessage>>,
    /// How many messages at the start of [`Self::messages`] have an unknown commit outcome: those
    /// carried by an [`IggyError::OperationUncertain`] or [`IggyError::TransientNotCommitted`]
    /// cause, or by an [`IggyError::LaneBlocked`] cause when another operation blocked an
    /// idempotent retry after an earlier attempt lost its reply. Zero when no message in
    /// [`Self::messages`] has an unknown commit outcome, including batches failed behind a
    /// [`IggyError::LaneBlocked`] blocker or definitively refused by the server.
    pub uncertain: usize,
    /// Confirmations returned for chunks before the failure.
    pub committed: Arc<Vec<SendMessagesConfirmationResponse>>,
}

impl ErrorCtx {
    /// Creates a callback context for a failed send. Replace struct literals with this constructor and set the public fields that differ from the defaults. The default has no partitioning override, uncertain messages or earlier confirmations.
    #[must_use]
    pub fn new(
        cause: IggyError,
        stream: Identifier,
        topic: Identifier,
        messages: Vec<IggyMessage>,
    ) -> Self {
        Self {
            cause: Box::new(cause),
            stream_name: stream.as_cow_str().into_owned(),
            stream: Arc::new(stream),
            topic_name: topic.as_cow_str().into_owned(),
            topic: Arc::new(topic),
            partitioning: None,
            messages: Arc::new(messages),
            uncertain: 0,
            committed: Arc::default(),
        }
    }
}

/// Handles a background write failure after the queueing caller has returned.
///
/// A [`background()`](crate::clients::producer_builder::IggyProducerBuilder::background) producer
/// acknowledges a send once it is queued, so a later write failure cannot be returned by
/// [`IggyProducer::send`]. The dispatcher owns one implementation of this trait, set with
/// [`BackgroundConfig::error_callback`], and invokes it with an [`ErrorCtx`] whenever a worker's
/// backend returns [`IggyError::ProducerSendFailed`]. Other error variants from a custom backend are
/// logged by the worker without invoking this callback.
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
/// [`IggyProducer::send`]: crate::clients::producer::IggyProducer::send
pub trait ErrorCallback: Send + Sync + Debug + 'static {
    /// Handles one failed request described by `ctx`.
    ///
    /// The dispatcher's error task calls this once per failed request and awaits the returned future
    /// before taking the next failure from the queue.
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
                uncertain_messages = ctx.uncertain,
                committed_confirmations = ctx.committed.len(),
                "Failed to send messages in background task",
            );
        })
    }
}
