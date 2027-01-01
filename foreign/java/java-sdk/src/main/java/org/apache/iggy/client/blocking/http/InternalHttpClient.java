/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.client.blocking.http;

import org.apache.hc.client5.http.classic.ExecChain;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.ChainElement;
import org.apache.hc.client5.http.impl.DefaultRequestRetryStrategy;
import org.apache.hc.client5.http.impl.DefaultSchemePortResolver;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.DefaultRoutePlanner;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.routing.HttpRoutePlanner;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpRequest;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.Method;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.impl.io.HttpRequestExecutor;
import org.apache.hc.core5.http.io.HttpClientConnection;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.http.io.HttpResponseInformationCallback;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.support.ClassicRequestBuilder;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.io.ModalCloseable;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.hc.core5.ssl.SSLContextBuilder;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyEmptyResponseException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyException;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.exception.IggyTlsException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.CommandCode;
import org.apache.iggy.system.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

final class InternalHttpClient implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(InternalHttpClient.class);

    private static final String AUTHORIZATION = "Authorization";
    private static final String UNCERTAIN_ATTEMPT = "iggy.uncertain-attempt";
    private static final String WRITE_RETRY = "iggy.write-retry";
    private static final String RESPONSE_STATUS = "iggy.response-status";
    private static final String ATTEMPTED = "iggy.attempted";
    private static final String AUTO_COMMIT = "auto_commit";
    private static final String SNAPSHOT_RESPONSE = "iggy.snapshot-response";
    private static final ContentType SNAPSHOT_TYPE = ContentType.create("application/zip");
    private static final int MAX_SNAPSHOT_BYTES = 64 * 1024 * 1024;
    private static final int MAX_ERROR_BYTES = 64 * 1024;
    private static final ObjectReader SEGMENT_DELETE_ERRORS = ObjectMapperFactory.getInstance()
            .reader(
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<IggyErrorCode> SETTLED_REFUSALS = EnumSet.of(
            IggyErrorCode.HISTORY_UNAVAILABLE,
            IggyErrorCode.LIFECYCLE_BUSY,
            IggyErrorCode.UNAUTHORIZED,
            IggyErrorCode.UNAUTHENTICATED,
            IggyErrorCode.FREE_SPACE_RESERVE_REACHED);

    /** How long a send refused below the free-space reserve is sent again when the client has no request timeout. */
    private static final Duration DEFAULT_FREE_SPACE_RETRY_BUDGET = Duration.ofSeconds(30);

    private static final long FREE_SPACE_FIRST_PAUSE_MILLIS = 50;
    private static final long FREE_SPACE_MAX_PAUSE_MILLIS = 1000;

    /** The code of the server's refusal below the free-space reserve, as the server spells it. */
    private static final String FREE_SPACE_REFUSAL_CODE = "free_space_reserve_reached";

    /** The largest body of a 507 that a write reads. The server's refusal is a short object. */
    private static final int MAX_REFUSAL_BODY_BYTES = 4096;

    /**
     * Deferred requests occupy their connection for the whole readiness wait, so
     * they get their own pool and can never starve control traffic. The bound
     * matches the binary client's deferred lease count.
     */
    private static final int MAX_DEFERRED_CONNECTIONS = 64;

    /** Mirrors the binary client's pending-poll admission cap. */
    private static final int MAX_PENDING_DEFERRED_REQUESTS = 4096;

    private static final int BODY_CHUNK_BYTES = 8 * 1024;

    /** How often a deferred exchange checks whether its caller was interrupted. */
    private static final long INTERRUPT_CHECK_MILLIS = 50;

    /**
     * The library's own planner follows the proxy settings of the JVM. A proxy set for other traffic would then
     * receive the credentials of the login.
     */
    private static final HttpRoutePlanner DIRECT_ROUTES = new DefaultRoutePlanner(DefaultSchemePortResolver.INSTANCE);

    private final String url;
    private final ObjectMapper objectMapper = ObjectMapperFactory.getInstance();
    private final CloseableHttpClient httpClient;
    private final RequestConfig noRedirects;
    private final CloseableHttpClient deferredHttpClient;
    private final ScheduledThreadPoolExecutor deadlines = createDeadlineTimer();
    private final AtomicInteger pendingDeferred = new AtomicInteger();
    // The committing polls whose outcome is unknown, each with the partition that it blocks.
    private final Map<Long, ProgressKey> progressBlocks = new ConcurrentHashMap<>();
    private final AtomicLong lostPolls = new AtomicLong();
    // One lane per partition as calls spell it, which a progress poll holds from before its send to its end.
    private final Map<ProgressKey, ProgressLane> progressLanes = new HashMap<>();
    private final long freeSpaceRetryBudgetNanos;
    private Optional<String> token = Optional.empty();

    InternalHttpClient(
            String url,
            Optional<Duration> connectionTimeout,
            Optional<Duration> requestTimeout,
            Optional<File> tlsCertificate) {
        UrlValidator.validateHttpUrl(url);
        this.url = url;
        var requestConfig = RequestConfig.custom();
        requestTimeout.ifPresent(timeout -> requestConfig.setResponseTimeout(Timeout.of(timeout)));
        this.httpClient = createHttpClient(connectionTimeout, requestConfig.build(), tlsCertificate);
        this.noRedirects = requestConfig.setRedirectsEnabled(false).build();
        this.deferredHttpClient = createDeferredHttpClient(connectionTimeout, tlsCertificate);
        // A timeout of zero disables it, as in Apache HttpClient.
        this.freeSpaceRetryBudgetNanos = requestTimeout
                .filter(timeout -> !timeout.isZero())
                .orElse(DEFAULT_FREE_SPACE_RETRY_BUDGET)
                .toNanos();
    }

    private static CloseableHttpClient createHttpClient(
            Optional<Duration> connectionTimeout, RequestConfig requestConfig, Optional<File> tlsCertificate) {
        var connectionConfigBuilder = ConnectionConfig.custom();
        connectionTimeout.ifPresent(timeout -> connectionConfigBuilder.setConnectTimeout(Timeout.of(timeout)));

        var connectionManagerBuilder = PoolingHttpClientConnectionManagerBuilder.create()
                .setDefaultConnectionConfig(connectionConfigBuilder.build());

        applyTlsCertificate(connectionManagerBuilder, tlsCertificate);

        return HttpClients.custom()
                .setConnectionManager(connectionManagerBuilder.build())
                .setDefaultRequestConfig(requestConfig)
                .setRequestExecutor(new AttemptRecordingExecutor())
                .setRoutePlanner(DIRECT_ROUTES)
                .setRequestRetryStrategy(new UncertainAttempts())
                .addExecInterceptorAfter(
                        ChainElement.RETRY.name(), SNAPSHOT_RESPONSE, InternalHttpClient::boundSnapshot)
                .build();
    }

    /**
     * A deferred poll declares its own total budget. The library's timeouts
     * restart for every wait, so a read that starts near the deadline would
     * outlive it. A timer cancels the exchange at the deadline instead, or as
     * soon as the caller is interrupted. The cancel ends the connection lease,
     * the connect, the wait for headers and any body read. Automatic retries are
     * off: the server answers both {@code TRANSIENT_NOT_ACCEPTED} and the ambiguous
     * {@code TRANSIENT_NOT_COMMITTED} with HTTP 503, and a proxy can answer it
     * too, so only a parsed server code may authorize a replay.
     *
     * @param request       the prepared deferred request
     * @param clazz         the success body type
     * @param deadlineNanos absolute {@link System#nanoTime()} deadline for the whole exchange
     * @param maxBodyBytes  the largest encoded body this client will accumulate
     * @param <T>           the success body type
     * @return the decoded body
     */
    <T> T executeDeferred(ClassicHttpRequest request, Class<T> clazz, long deadlineNanos, long maxBodyBytes) {
        if (pendingDeferred.incrementAndGet() > MAX_PENDING_DEFERRED_REQUESTS) {
            pendingDeferred.decrementAndGet();
            throw deferredFailure(false, new IggyClientException("Too many pending deferred HTTP polls"));
        }
        ScheduledFuture<?> abort = null;
        ScheduledFuture<?> interruptWatch = null;
        var context = HttpClientContext.create();
        try {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                throw new IggyTimeoutException("Deferred poll exceeded its request timeout");
            }
            HttpUriRequestBase exchange = cancellable(request);
            abort = deadlines.schedule(exchange::cancel, remainingNanos, TimeUnit.NANOSECONDS);
            interruptWatch = cancelOnInterrupt(exchange, Thread.currentThread());
            // Rounded up to whole milliseconds, so neither fires before the deadline and reports it as a
            // connection failure. Their defaults would end a long readiness wait early.
            Timeout budget = Timeout.ofMilliseconds(TimeUnit.NANOSECONDS.toMillis(remainingNanos) + 1);
            context.setRequestConfig(RequestConfig.custom()
                    .setConnectionRequestTimeout(budget)
                    .setResponseTimeout(budget)
                    .build());
            return deferredHttpClient.execute(exchange, context, response -> {
                byte[] body;
                try {
                    body = readBounded(response.getEntity(), deadlineNanos, maxBodyBytes);
                } catch (IOException | RuntimeException unread) {
                    // A graceful close reads the rest of the body first, and a slow peer would hold the
                    // caller past its deadline. An immediate close discards the connection unread.
                    ((ModalCloseable) response).close(CloseMode.IMMEDIATE);
                    throw unread;
                }
                if (!isSuccessful(response.getCode())) {
                    throw errorResponse(response.getCode(), body);
                }
                return objectMapper.readValue(body, clazz);
            });
        } catch (IOException | CancellationException | IggyTimeoutException failure) {
            boolean attempted = Boolean.TRUE.equals(context.getAttribute(ATTEMPTED));
            if (attempted && Method.POST.isSame(request.getMethod())) {
                // A poll that stores its offset is a POST, and the server can have stored before the answer was lost.
                var unknownProgress = new IggyServerException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN.getCode());
                unknownProgress.initCause(failure);
                throw unknownProgress;
            }
            throw deferredFailure(attempted, failure);
        } finally {
            cancelTimer(abort);
            cancelTimer(interruptWatch);
            pendingDeferred.decrementAndGet();
        }
    }

    /** A blocking socket read ignores an interrupt, so the timer cancels the exchange for its caller. */
    private ScheduledFuture<?> cancelOnInterrupt(HttpUriRequestBase exchange, Thread caller) {
        return deadlines.scheduleWithFixedDelay(
                () -> {
                    if (caller.isInterrupted()) {
                        exchange.cancel();
                    }
                },
                INTERRUPT_CHECK_MILLIS,
                INTERRUPT_CHECK_MILLIS,
                TimeUnit.MILLISECONDS);
    }

    private static void cancelTimer(ScheduledFuture<?> timer) {
        if (timer != null) {
            timer.cancel(false);
        }
    }

    /**
     * Refuses a progress poll or an offset store of a partition that a committing poll with an unknown outcome
     * blocks.
     */
    void checkProgress(ProgressKey key) {
        progressBlocks.entrySet().stream()
                .filter(block -> block.getValue().covers(key))
                .findFirst()
                .ifPresent(block -> {
                    throw new IggyOperationException(
                            IggyErrorCode.PARTITION_LANE_BLOCKED, block.getKey(), key.partition());
                });
    }

    /** Blocks {@code key} after a committing poll whose outcome is unknown, until the caller abandons it. */
    IggyOperationException loseProgress(ProgressKey key, Throwable cause) {
        long operation = lostPolls.incrementAndGet();
        progressBlocks.put(operation, key);
        var lost = new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, operation);
        lost.initCause(cause);
        return lost;
    }

    void abandon(long operation) {
        if (progressBlocks.remove(operation) == null) {
            throw new IggyOperationException(IggyErrorCode.OPERATION_NOT_RETAINED, operation);
        }
    }

    /**
     * Waits until {@code deadlineNanos} for the lane of the partition of {@code key}, so the block check and the arm
     * of one progress poll have no other progress poll of the partition in between.
     */
    ProgressLane enterProgressLane(ProgressKey key, long deadlineNanos) {
        ProgressLane lane;
        synchronized (progressLanes) {
            lane = progressLanes.computeIfAbsent(key.lane(), ProgressLane::new);
            lane.holders++;
        }
        boolean entered = false;
        try {
            entered = lane.gate.tryLock(Math.max(0, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        if (!entered) {
            release(lane);
            throw deferredFailure(false, new IggyTimeoutException("Another poll of the partition held its lane"));
        }
        return lane;
    }

    void leaveProgressLane(ProgressLane lane) {
        lane.gate.unlock();
        release(lane);
    }

    private void release(ProgressLane lane) {
        synchronized (progressLanes) {
            if (--lane.holders == 0) {
                progressLanes.remove(lane.key, lane);
            }
        }
    }

    static IggyServerException deferredFailure(boolean possiblySent, Throwable failure) {
        var error = new IggyServerException(
                (possiblySent ? IggyErrorCode.TRANSIENT_NOT_COMMITTED : IggyErrorCode.TRANSIENT_NOT_ACCEPTED)
                        .getCode());
        error.initCause(failure);
        return error;
    }

    /** The client only lets a request that implements its cancellation contract be aborted mid-exchange. */
    private static HttpUriRequestBase cancellable(ClassicHttpRequest request) {
        HttpUriRequestBase cancellable;
        try {
            cancellable = new HttpUriRequestBase(request.getMethod(), request.getUri());
        } catch (URISyntaxException invalid) {
            throw new IggyInvalidArgumentException("Invalid deferred poll URI " + request.getRequestUri(), invalid);
        }
        cancellable.setHeaders(request.getHeaders());
        return cancellable;
    }

    /**
     * Reads the whole body under the caller's deadline. The deadline timer
     * aborts a read that blocks, and the check between reads refuses a body
     * that is still arriving after it. On failure the stream stays open, since
     * closing it would read the rest of the body: the caller discards the
     * connection instead.
     */
    private static byte[] readBounded(HttpEntity entity, long deadlineNanos, long maxBodyBytes) throws IOException {
        if (entity == null) {
            return new byte[0];
        }
        if (entity.getContentLength() > maxBodyBytes) {
            throw oversized(entity.getContentLength(), maxBodyBytes);
        }
        var body = new ByteArrayOutputStream();
        byte[] chunk = new byte[BODY_CHUNK_BYTES];
        InputStream content = entity.getContent();
        int read;
        while ((read = content.read(chunk)) >= 0) {
            if (Thread.interrupted()) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while reading a deferred poll response");
            }
            if (deadlineNanos - System.nanoTime() <= 0) {
                throw new IggyTimeoutException("Deferred poll exceeded its request timeout while reading");
            }
            if (body.size() + read > maxBodyBytes) {
                throw oversized((long) body.size() + read, maxBodyBytes);
            }
            body.write(chunk, 0, read);
        }
        return body.toByteArray();
    }

    private static IggyMalformedResponseException oversized(long size, long limit) {
        return new IggyMalformedResponseException(
                "Deferred poll response body of " + size + " bytes exceeds the limit of " + limit);
    }

    /** A proxy or a failing peer can answer with a body that is no Iggy error, such as an HTML 503 page. */
    private IggyException errorResponse(int status, byte[] body) {
        JsonNode error;
        try {
            // An id that appears twice would leave the client to act on one of them.
            error = objectMapper
                    .reader()
                    .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                    .readTree(body);
        } catch (JacksonException parseFailure) {
            return new IggyMalformedResponseException(missingError(status), parseFailure);
        }
        return errorResponse(status, error);
    }

    private static IggyException errorResponse(int status, JsonNode error) {
        if (!(error instanceof ObjectNode)) {
            return new IggyMalformedResponseException(missingError(status));
        }
        String code = textOrNull(error, "code");
        // fromString also maps the numeric id and the enum name to this error. The server sends neither, and only its
        // refusal proves that the partition committed nothing of a write answered with a 507.
        if (status == HttpStatus.SC_INSUFFICIENT_STORAGE
                && IggyErrorCode.fromString(code) == IggyErrorCode.FREE_SPACE_RESERVE_REACHED
                && !FREE_SPACE_REFUSAL_CODE.equals(code)) {
            return new IggyMalformedResponseException(
                    "HTTP 507 response carries the code " + code + ", which the server does not send");
        }
        return IggyServerException.fromHttpResponse(
                // The server sends a numeric id.
                error.path("id").isIntegralNumber() ? textOrNull(error, "id") : null,
                code,
                textOrNull(error, "reason"),
                textOrNull(error, "field"));
    }

    private static String missingError(int status) {
        return "HTTP " + status + " response carries no Iggy error";
    }

    private static String textOrNull(JsonNode node, String field) {
        return node.has(field) ? node.get(field).asString() : null;
    }

    @Override
    public void close() throws IOException {
        deadlines.shutdownNow();
        httpClient.close();
        deferredHttpClient.close();
    }

    private static void applyTlsCertificate(
            PoolingHttpClientConnectionManagerBuilder connectionManagerBuilder, Optional<File> tlsCertificate) {
        tlsCertificate.ifPresent(cert -> {
            try {
                var sslContext =
                        SSLContextBuilder.create().loadTrustMaterial(cert, null).build();
                connectionManagerBuilder.setTlsSocketStrategy(new DefaultClientTlsStrategy(sslContext));
            } catch (GeneralSecurityException | IOException e) {
                throw new IggyTlsException("Failed to configure TLS certificate", e);
            }
        });
    }

    void setToken(Optional<String> token) {
        this.token = token;
    }

    boolean hasToken() {
        return token.isPresent();
    }

    <T> T execute(ClassicHttpRequest request, Class<T> clazz) {
        return execute(request, objectMapper.constructType(clazz));
    }

    <T> T execute(ClassicHttpRequest request, TypeReference<T> typeReference) {
        return execute(request, objectMapper.constructType(typeReference));
    }

    private <T> T execute(ClassicHttpRequest request, JavaType type) {
        return executeRequest(request, response -> handleTypedResponse(response, type));
    }

    void execute(ClassicHttpRequest request) {
        executeRequest(request, response -> {
            handleErrorResponse(response);
            return "";
        });
    }

    enum WriteRetry {
        NEVER,
        ON_429_OR_503
    }

    /** A lost reply leaves both deletes uncertain. Repeating a segment delete can remove the next sealed segments. */
    void executeUnrepeatable(ClassicHttpRequest request, WriteRetry retry) {
        var context = HttpClientContext.create();
        context.setAttribute(WRITE_RETRY, retry);
        if (retry == WriteRetry.NEVER) {
            context.setRequestConfig(noRedirects);
        }
        executeOnce(request, context, retryDeadlineNanos(), response -> {
            int status = response.getCode();
            try {
                if (retry == WriteRetry.NEVER && !isSuccessful(status)) {
                    throw segmentDeleteError(response);
                }
                handleErrorResponse(response);
                return "";
            } catch (IggyException failure) {
                if (status == HttpStatus.SC_SERVICE_UNAVAILABLE) {
                    throw retry == WriteRetry.NEVER ? segmentDeleteUnavailable(failure) : failure;
                }
                throw status >= HttpStatus.SC_SERVER_ERROR ? deferredFailure(true, failure) : failure;
            }
        });
    }

    private static IggyException segmentDeleteError(ClassicHttpResponse response) throws IOException {
        try {
            var body = readErrorBody(response.getEntity(), MAX_ERROR_BYTES, "Segment delete");
            return errorResponse(response.getCode(), SEGMENT_DELETE_ERRORS.readTree(body));
        } catch (JacksonException invalid) {
            return new IggyMalformedResponseException(missingError(response.getCode()), invalid);
        } catch (IOException | IggyMalformedResponseException unread) {
            ((ModalCloseable) response).close(CloseMode.IMMEDIATE);
            throw unread;
        }
    }

    private static IggyException segmentDeleteUnavailable(IggyException failure) {
        if (failure instanceof IggyServerException error) {
            var code = error.getErrorCode();
            if (code == IggyErrorCode.TRANSIENT_NOT_COMMITTED) {
                return error;
            }
            // Refusals such as server_busy carry the admission result in the numeric id.
            var id = error.getErrorId().map(IggyErrorCode::fromString).orElse(code);
            if (id == IggyErrorCode.TRANSIENT_NOT_ACCEPTED) {
                return code == id ? error : deferredFailure(false, error);
            }
        }
        return deferredFailure(true, failure);
    }

    public <T> Optional<T> executeWithOptionalResponse(ClassicHttpRequest request, Class<T> clazz) {
        return executeWithOptionalResponse(request, objectMapper.constructType(clazz));
    }

    private <T> Optional<T> executeWithOptionalResponse(ClassicHttpRequest request, JavaType type) {
        return executeRequest(request, response -> {
            if (response.getCode() == 404) {
                return Optional.empty();
            }
            return Optional.of(handleTypedResponse(response, type));
        });
    }

    String executeWithStringResponse(ClassicHttpRequest request) {
        return executeWithStringResponse(request, retryDeadlineNanos());
    }

    /** Starts no resend of a 507 past {@code deadlineNanos}, so the requests of one call can share a budget. */
    String executeWithStringResponse(ClassicHttpRequest request, long deadlineNanos) {
        return executeRequest(request, deadlineNanos, response -> {
            handleErrorResponse(response);
            return new String(response.getEntity().getContent().readAllBytes());
        });
    }

    Snapshot executeSnapshot(ClassicHttpRequest request) {
        return executeSnapshot(request, MAX_SNAPSHOT_BYTES);
    }

    Snapshot executeSnapshot(ClassicHttpRequest request, int maxBodyBytes) {
        var context = HttpClientContext.create();
        var snapshot = new SnapshotResponse(maxBodyBytes);
        context.setAttribute(SNAPSHOT_RESPONSE, snapshot);
        try {
            // The snapshot POST is a read, even when an earlier attempt received a 503.
            return httpClient.execute(request, context, response -> {
                if (response.getCode() != HttpStatus.SC_OK) {
                    throw errorResponse(response.getCode(), snapshot.errorBody);
                }
                return snapshot.archive;
            });
        } catch (IOException e) {
            throw new IggyConnectionException("HTTP request failed", e);
        }
    }

    private static ClassicHttpResponse boundSnapshot(ClassicHttpRequest request, ExecChain.Scope scope, ExecChain chain)
            throws IOException, HttpException {
        var snapshot = (SnapshotResponse) scope.clientContext.getAttribute(SNAPSHOT_RESPONSE);
        if (snapshot == null) {
            return chain.proceed(request, scope);
        }

        // The retry and redirect handlers close intermediate responses before the final handler runs.
        snapshot.errorBody = null;
        var response = chain.proceed(request, scope);
        try {
            snapshot.read(response);
            response.setEntity(null);
        } catch (IOException | RuntimeException | Error unread) {
            ((ModalCloseable) response).close(CloseMode.IMMEDIATE);
            throw unread;
        }
        return response;
    }

    /** When the budget for the resends of a 507 ends, for a request that starts now. */
    long retryDeadlineNanos() {
        return System.nanoTime() + freeSpaceRetryBudgetNanos;
    }

    private static CloseableHttpClient createDeferredHttpClient(
            Optional<Duration> connectionTimeout, Optional<File> tlsCertificate) {
        var connectionConfigBuilder = ConnectionConfig.custom();
        connectionTimeout.ifPresent(timeout -> connectionConfigBuilder.setConnectTimeout(Timeout.of(timeout)));
        var connectionManagerBuilder = PoolingHttpClientConnectionManagerBuilder.create()
                .setDefaultConnectionConfig(connectionConfigBuilder.build())
                .setMaxConnTotal(MAX_DEFERRED_CONNECTIONS)
                .setMaxConnPerRoute(MAX_DEFERRED_CONNECTIONS);
        applyTlsCertificate(connectionManagerBuilder, tlsCertificate);
        return HttpClients.custom()
                .setConnectionManager(connectionManagerBuilder.build())
                .setRequestExecutor(new AttemptRecordingExecutor())
                .setRoutePlanner(DIRECT_ROUTES)
                .disableAutomaticRetries()
                .evictIdleConnections(TimeValue.ofSeconds(30))
                .build();
    }

    private static ScheduledThreadPoolExecutor createDeadlineTimer() {
        var timer = new ScheduledThreadPoolExecutor(1, task -> {
            var thread = new Thread(task, "iggy-http-deferred-deadline");
            thread.setDaemon(true);
            return thread;
        });
        // Most polls end before their deadline, and a cancelled task would otherwise stay queued until then.
        timer.setRemoveOnCancelPolicy(true);
        return timer;
    }

    private <T> T executeRequest(ClassicHttpRequest request, HttpClientResponseHandler<T> responseHandler) {
        return executeRequest(request, retryDeadlineNanos(), responseHandler);
    }

    /**
     * Sends a request. A 507 that carries {@code FREE_SPACE_RESERVE_REACHED} proves that the partition committed
     * nothing, so the request is sent again as a new one after a pause that doubles up to one second, until a
     * retry would start past {@code deadlineNanos}.
     */
    private <T> T executeRequest(
            ClassicHttpRequest request, long deadlineNanos, HttpClientResponseHandler<T> responseHandler) {
        long pauseMillis = FREE_SPACE_FIRST_PAUSE_MILLIS;
        while (true) {
            try {
                return executeOnce(request, HttpClientContext.create(), deadlineNanos, responseHandler);
            } catch (IggyServerException refusal) {
                if (refusal.getErrorCode() != IggyErrorCode.FREE_SPACE_RESERVE_REACHED
                        || !pauseBefore(deadlineNanos, pauseMillis)) {
                    throw refusal;
                }
                pauseMillis = Math.min(pauseMillis * 2, FREE_SPACE_MAX_PAUSE_MILLIS);
            }
        }
    }

    /**
     * Sends a request once, with the resends of the retry strategy. A write answered with a 507, or with an error
     * that a send is repeated after, reports an unknown outcome unless the answer is the server's refusal, because a
     * proxy can send it after the server stored the write. The body of a 507 to a write must arrive whole by
     * {@code deadlineNanos}.
     */
    private <T> T executeOnce(
            ClassicHttpRequest request,
            HttpClientContext context,
            long deadlineNanos,
            HttpClientResponseHandler<T> responseHandler) {
        try {
            return httpClient.execute(request, context, response -> {
                context.setAttribute(RESPONSE_STATUS, response.getCode());
                if (writeAnsweredWith507(request, context)) {
                    bufferRefusal(response, deadlineNanos);
                }
                return responseHandler.handleResponse(response);
            });
        } catch (IggyServerException refusal) {
            throw verifyRefusal(request, context, settle(request, context, refusal));
        } catch (IggyMalformedResponseException unreadable) {
            throw writeAnsweredWith507(request, context) ? unknownOutcome(unreadable) : unreadable;
        } catch (IOException e) {
            boolean unrepeatable = committingPoll(request) || context.getAttribute(WRITE_RETRY) != null;
            if (unrepeatable && Boolean.TRUE.equals(context.getAttribute(ATTEMPTED))) {
                throw deferredFailure(true, e);
            }
            throw new IggyConnectionException("HTTP request failed", e);
        }
    }

    /**
     * Keeps the body of a 507 to a write for the response handler. The server's refusal is a short object, so a longer
     * body proves nothing. A timer closes the connection at {@code deadlineNanos}, so a body that is still arriving
     * cannot hold the write past its retry budget. Either way the write reports an unknown outcome.
     */
    private void bufferRefusal(ClassicHttpResponse response, long deadlineNanos) {
        HttpEntity entity = response.getEntity();
        if (entity == null) {
            return;
        }
        ScheduledFuture<?> abort = null;
        try {
            abort = deadlines.schedule(
                    () -> ((ModalCloseable) response).close(CloseMode.IMMEDIATE),
                    deadlineNanos - System.nanoTime(),
                    TimeUnit.NANOSECONDS);
            byte[] body = entity.getContent().readNBytes(MAX_REFUSAL_BODY_BYTES + 1);
            if (body.length > MAX_REFUSAL_BODY_BYTES) {
                throw new IOException("The body exceeds " + MAX_REFUSAL_BODY_BYTES + " bytes");
            }
            response.setEntity(new ByteArrayEntity(body, null));
        } catch (IOException | RejectedExecutionException unread) {
            // A graceful close reads the rest of the body first. The timer refuses the task once the client closes.
            ((ModalCloseable) response).close(CloseMode.IMMEDIATE);
            throw unknownOutcome("the body of an HTTP 507 was not read whole", unread);
        } finally {
            cancelTimer(abort);
        }
    }

    /** Only the status and the id that the server sends an error with prove that the answer is its refusal. */
    private static IggyServerException verifyRefusal(
            ClassicHttpRequest request, HttpContext context, IggyServerException refusal) {
        boolean verified = switch (refusal.getErrorCode()) {
            case FREE_SPACE_RESERVE_REACHED -> insufficientStorage(context) && hasMatchingId(refusal);
            case HISTORY_UNAVAILABLE -> hasStatus(context, HttpStatus.SC_BAD_REQUEST) && hasMatchingId(refusal);
            case TRANSIENT_NOT_COMMITTED -> true;
            default -> !insufficientStorage(context);
        };
        if (verified || !mayCommit(request)) {
            return refusal;
        }
        String id = refusal.getErrorId().map(errorId -> "id " + errorId).orElse("no numeric id");
        return unknownOutcome(
                "HTTP " + context.getAttribute(RESPONSE_STATUS) + " with error " + refusal.getErrorCode() + " and " + id
                        + " is not a refusal of the server",
                refusal);
    }

    private static boolean hasMatchingId(IggyServerException refusal) {
        return refusal.getErrorId()
                .filter(Integer.toString(refusal.getRawErrorCode())::equals)
                .isPresent();
    }

    /**
     * Waits {@code pauseMillis}, unless the wait would end past the deadline or the thread is interrupted, and
     * returns whether a resend can still start before the deadline.
     */
    private static boolean pauseBefore(long deadlineNanos, long pauseMillis) {
        if (System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(pauseMillis) >= deadlineNanos) {
            return false;
        }
        try {
            Thread.sleep(pauseMillis);
            // The sleep can end late, and no resend starts past the deadline.
            return deadlineNanos - System.nanoTime() > 0;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Whether a write got an HTTP 507, which only its body tells apart from a proxy's answer. */
    private static boolean writeAnsweredWith507(HttpRequest request, HttpContext context) {
        return mayCommit(request) && insufficientStorage(context);
    }

    private static boolean insufficientStorage(HttpContext context) {
        return hasStatus(context, HttpStatus.SC_INSUFFICIENT_STORAGE);
    }

    private static boolean hasStatus(HttpContext context, int status) {
        return Integer.valueOf(status).equals(context.getAttribute(RESPONSE_STATUS));
    }

    private static IggyServerException unknownOutcome(IggyException cause) {
        return unknownOutcome("", cause);
    }

    private static IggyServerException unknownOutcome(String reason, Throwable cause) {
        var code = IggyErrorCode.TRANSIENT_NOT_COMMITTED;
        var unknownOutcome = new IggyServerException(code, code.getCode(), reason, Optional.empty(), Optional.empty());
        unknownOutcome.initCause(cause);
        return unknownOutcome;
    }

    /**
     * HTTP has no request dedup: an automatic resend is a new request, so its refusal cannot tell
     * whether an earlier attempt committed. Such a refusal reports an unknown outcome, which
     * nothing refreshes or repeats.
     */
    private static IggyServerException settle(
            ClassicHttpRequest request, HttpContext context, IggyServerException refusal) {
        boolean uncertain = mayCommit(request) && Boolean.TRUE.equals(context.getAttribute(UNCERTAIN_ATTEMPT));
        if (!uncertain || !SETTLED_REFUSALS.contains(refusal.getErrorCode())) {
            return refusal;
        }
        return unknownOutcome(refusal);
    }

    /** Reads commit nothing, so only a write or a committing poll can leave an uncertain outcome behind. */
    private static boolean mayCommit(HttpRequest request) {
        return !Method.GET.isSame(request.getMethod()) || committingPoll(request);
    }

    /** The server stores the offset of a poll with auto-commit when it reads, so such a GET is a write. */
    private static boolean committingPoll(HttpRequest request) {
        if (!Method.GET.isSame(request.getMethod())) {
            return false;
        }
        try {
            return new URIBuilder(request.getUri())
                    .getQueryParams().stream()
                            .anyMatch(parameter -> AUTO_COMMIT.equals(parameter.getName())
                                    && Boolean.parseBoolean(parameter.getValue()));
        } catch (URISyntaxException unreadable) {
            return true;
        }
    }

    ClassicHttpRequest prepareGetRequest(String path, NameValuePair... params) {
        return ClassicRequestBuilder.get(url + path)
                .setHeader(AUTHORIZATION, getBearerToken())
                .addParameters(params)
                .build();
    }

    /** A POST whose parameters ride in the query, as the GET of the same route has them, with an empty body. */
    ClassicHttpRequest preparePostQueryRequest(String path, NameValuePair... params) {
        URI uri;
        try {
            uri = new URIBuilder(url + path)
                    .addParameters(
                            Arrays.stream(params).filter(Objects::nonNull).toList())
                    .build();
        } catch (URISyntaxException invalid) {
            throw new IggyInvalidArgumentException("Invalid request URI " + url + path, invalid);
        }
        return ClassicRequestBuilder.post(uri)
                .setHeader(AUTHORIZATION, getBearerToken())
                .build();
    }

    ClassicHttpRequest preparePostRequest(String path, Object body) {
        var builder = ClassicRequestBuilder.post(url + path).setHeader(AUTHORIZATION, getBearerToken());
        return addRequestBody(builder, body);
    }

    ClassicHttpRequest preparePutRequest(String path, Object body) {
        var builder = ClassicRequestBuilder.put(url + path).setHeader(AUTHORIZATION, getBearerToken());
        return addRequestBody(builder, body);
    }

    ClassicHttpRequest prepareDeleteRequest(String path, NameValuePair... params) {
        return ClassicRequestBuilder.delete(url + path)
                .setHeader(AUTHORIZATION, getBearerToken())
                .addParameters(params)
                .build();
    }

    private ClassicHttpRequest addRequestBody(ClassicRequestBuilder requestBuilder, Object body) {
        var encodedBody = objectMapper.writeValueAsString(body);
        log.debug("Request body: {} bytes", encodedBody.length());
        return requestBuilder
                .setHeader("Content-Type", "application/json")
                .setEntity(encodedBody)
                .build();
    }

    private <T> T handleTypedResponse(ClassicHttpResponse response, JavaType type) throws IOException {
        handleErrorResponse(response);
        return objectMapper.readValue(response.getEntity().getContent(), type);
    }

    private void handleErrorResponse(ClassicHttpResponse response) throws IOException {
        if (!isSuccessful(response.getCode())) {
            HttpEntity entity = response.getEntity();
            throw errorResponse(
                    response.getCode(),
                    entity == null ? new byte[0] : entity.getContent().readAllBytes());
        }
    }

    private String getBearerToken() {
        return token.map(t -> "Bearer " + t).orElse("");
    }

    private static boolean isSuccessful(int statusCode) {
        return statusCode >= 200 && statusCode < 300;
    }

    private static byte[] readErrorBody(HttpEntity entity, int limit, String operation) throws IOException {
        if (entity == null) {
            return new byte[0];
        }
        if (entity.getContentLength() <= limit) {
            var content = entity.getContent();
            var body = content.readNBytes(limit + 1);
            if (body.length <= limit) {
                content.close();
                return body;
            }
        }
        throw new IggyMalformedResponseException(
                operation + " error response exceeds the limit of " + limit + " bytes");
    }

    private static final class SnapshotResponse {
        private final int maxBodyBytes;
        private Snapshot archive;
        private byte[] errorBody;

        SnapshotResponse(int maxBodyBytes) {
            this.maxBodyBytes = maxBodyBytes;
        }

        void read(ClassicHttpResponse response) throws IOException {
            int status = response.getCode();
            var entity = response.getEntity();
            if (!isSuccessful(status)) {
                errorBody = readErrorBody(entity, Math.min(maxBodyBytes, MAX_ERROR_BYTES), "Snapshot");
                return;
            }
            if (status != HttpStatus.SC_OK) {
                throw new IggyMalformedResponseException("Expected HTTP 200 for a snapshot, got " + status);
            }
            if (entity == null || entity.getContentLength() == 0) {
                throw new IggyEmptyResponseException(CommandCode.System.GET_SNAPSHOT.toString());
            }
            var contentType = entity.getContentType();
            if (!SNAPSHOT_TYPE.isSameMimeType(ContentType.parseLenient(contentType))) {
                throw new IggyMalformedResponseException("Expected an application/zip snapshot response, got "
                        + Objects.toString(contentType, "missing Content-Type"));
            }
            var content = entity.getContent();
            archive = new Snapshot(content, entity.getContentLength(), maxBodyBytes);
            content.close();
        }
    }

    private static final class AttemptRecordingExecutor extends HttpRequestExecutor {
        @Override
        public ClassicHttpResponse execute(
                ClassicHttpRequest request,
                HttpClientConnection connection,
                HttpResponseInformationCallback callback,
                HttpContext context)
                throws IOException, HttpException {
            // The lease and connection already exist. A failed header write may still reach the server.
            context.setAttribute(ATTEMPTED, Boolean.TRUE);
            return super.execute(request, connection, callback, context);
        }
    }

    /** Each resend marks the request uncertain unless the server provably never took the previous attempt. */
    private static final class UncertainAttempts extends DefaultRequestRetryStrategy {

        UncertainAttempts() {
            super(1, TimeValue.ZERO_MILLISECONDS, TimeValue.ofSeconds(1));
        }

        @Override
        protected boolean isIdempotent(HttpRequest request) {
            return super.isIdempotent(request) && !committingPoll(request);
        }

        @Override
        public Optional<TimeValue> retryRequest(
                HttpRequest request, HttpResponse response, int execCount, HttpContext context) {
            if (context.getAttribute(WRITE_RETRY) == WriteRetry.NEVER) {
                return Optional.empty();
            }
            var pause = super.retryRequest(request, response, execCount, context);
            // Only an admission refusal proves the attempt was not taken. A 503 can mean either.
            if (pause.isPresent() && response.getCode() != HttpStatus.SC_TOO_MANY_REQUESTS) {
                context.setAttribute(UNCERTAIN_ATTEMPT, Boolean.TRUE);
            }
            return pause;
        }

        @Override
        public Optional<TimeValue> retryRequest(
                HttpRequest request, IOException exception, int execCount, HttpContext context) {
            if (context.getAttribute(WRITE_RETRY) != null) {
                return Optional.empty();
            }
            var pause = super.retryRequest(request, exception, execCount, context);
            // The default strategy never resends a failed connection, so the failed attempt may
            // have reached the server.
            if (pause.isPresent()) {
                context.setAttribute(UNCERTAIN_ATTEMPT, Boolean.TRUE);
            }
            return pause;
        }
    }

    /**
     * The partition of a progress call. HTTP has no partition id independent of the spelling of the stream and the
     * topic, so a key names them as the call spells them, with the incarnation of the partition when the call carries
     * its context, which names one partition in every spelling.
     */
    record ProgressKey(String stream, String topic, long partition, Optional<BigInteger> incarnation) {
        // The partition that the server reads for a call that names none.
        private static final long DEFAULT_PARTITION = 0;

        static ProgressKey of(
                StreamId stream, TopicId topic, Optional<Long> partition, Optional<PartitionContext> context) {
            return new ProgressKey(
                    stream.toString(),
                    topic.toString(),
                    partition.orElse(DEFAULT_PARTITION),
                    // Incarnation 0 is a context that was never read.
                    context.map(PartitionContext::incarnation).filter(incarnation -> incarnation.signum() != 0));
        }

        /** Whether a block of this key covers a call of {@code other}. */
        boolean covers(ProgressKey other) {
            return partition == other.partition
                    && ((stream.equals(other.stream) && topic.equals(other.topic))
                            || (incarnation.isPresent() && incarnation.equals(other.incarnation)));
        }

        ProgressKey lane() {
            return new ProgressKey(stream, topic, partition, Optional.empty());
        }
    }

    /** The lane of one partition, which one progress poll at a time holds. */
    static final class ProgressLane {
        private final ProgressKey key;
        private final ReentrantLock gate = new ReentrantLock(true);
        private int holders;

        private ProgressLane(ProgressKey key) {
            this.key = key;
        }
    }
}
