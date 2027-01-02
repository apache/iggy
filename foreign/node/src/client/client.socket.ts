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

import { EventEmitter } from 'node:events';
import type {
  ClientConfig, ClientConfigOrString, ClientCredentials, CommandResponse, ConnectionInfo,
  PasswordCredentials, RawClient, SendCommandOptions, SessionChange, SessionState, TokenCredentials
} from './client.type.js';
import { DeserializeError, ResponseError, responseError } from '../wire/error.utils.js';
import { IggyConnection, endpointKey, type Endpoint } from './client.connection.js';
import { DEFAULT_MAX_RESPONSE_FRAME_SIZE, normalizeClientConfig } from './client.config.js';
import {
  ChangeSignal, FetchProgressUncertainError, FetchSessionChangedError, MutationLanes, NotConnectedError,
  OperationUncertainError, OperationNotRetainedError, PartitionCountChangedError,
  OPERATION_TIMEOUT_MS, PermitPool, VsrResponseTimeoutError, pause, waitWithin, type ClientOperation
} from './client.operation.js';
import { LOGIN, LOGIN_WITH_TOKEN, LOGOUT, PING } from '../wire/index.js';
import { GET_CLUSTER_METADATA } from '../wire/cluster/get-cluster-metadata.command.js';
import { compareEpochView, deserializePartitionEpochRoute, deserializePartitionRoute, type PartitionRoute } from '../wire/partition/partition-route.js';
import { ConsumerKind } from '../wire/offset/offset.utils.js';
import { COMMAND_CODE } from '../wire/command.code.js';
import { serializeIdentifier, type Id } from '../wire/identifier.utils.js';
import { assertUInt32, uint32ToBuf } from '../wire/number.utils.js';
import { deserializeOptions } from '../wire/options.utils.js';
import { OptionsScope } from '../wire/system/describe-options.command.js';
import { PartitionKind } from '../wire/message/partitioning.utils.js';
import { PollingStrategyKind } from '../wire/message/poll.utils.js';
import { CommitErrorScope, provesNothingStored } from '../wire/message/commit-outcome.js';
import {
  DEFERRED_POLL_OFFSET, DEFERRED_POLL_OPTIONS_SIZE, MAX_PARTITIONS_PER_REQUEST, MIN_DEFERRED_POLL_MAX_BYTES,
  MIN_DEFERRED_POLL_REPLY_MARGIN_US, US_PER_MS, isDeferredBudget, isFetchBudget
} from '../wire/message/deferred-poll.utils.js';
import {
  FETCH_MESSAGES, FETCH_MESSAGES_FIELD, FETCH_MESSAGES_FIELDS_SIZE, FETCH_SECTION_FIELD, FETCH_SECTION_SIZE, FETCH_TARGET_FIELD,
  FETCH_TARGET_SIZE, fetchReplyHeadSize, type FetchMessagesSection
} from '../wire/message/fetch-messages.command.js';
import {
  EvictionReason, HEADER_SIZE, REPLY_OFFSET, hasCommittedResult, type PartitionContext,
  EMPTY_PARTITION_CONTEXT, readReplyOperation, sameContext
} from '../wire/vsr/header.js';
import { Operation, isMetadata, operationForCode } from '../wire/vsr/operation.js';
import {
  decodeVsrResponse, hasHeaderHeadroom, prepareVsrCommand, readRegisteredResponse,
  readWireName, VsrEvictionError, VsrSession
} from '../wire/vsr/index.js';
import { IGGY_PROTOCOL_VERSION_MIN, negotiatedProtocolVersion, ROUTES_BY_EPOCH } from '../wire/vsr/register.js';
import { validateReplyForRequest } from '../wire/vsr/reply.js';
import { debug } from './client.debug.js';
import { RACKS_REFRESH_BUDGET_MS, RACKS_TTL_MS, RackCache, deserializeNodeRacks } from './client.racks.js';
import { GET_PARTITIONS } from '../wire/partition/get-partitions.command.js';
import { MAX_PAGE_LIMIT, serializePageQuery, type PageCursor } from '../wire/page.utils.js';

export {
  FETCH_PROGRESS_UNCERTAIN, FetchProgressUncertainError, FetchSessionChangedError, LANE_BLOCKED, LaneBlockedError,
  NotConnectedError, OperationNotRetainedError, OperationUncertainError, PARTITION_LANE_BLOCKED,
  VsrResponseTimeoutError
} from './client.operation.js';

const RETRY_INTERVAL_MS = 50;
const MAX_RETRY_INTERVAL_MS = 1_000;
const SECOND_OPINION_TIMEOUT_MS = 2_000;
const MAX_LIFECYCLE_INTERVAL_MS = 1_000;
const MAX_RECONNECT_INTERVAL_MS = 10_000;
const LINK_SILENCE_TIMEOUT_MS = OPERATION_TIMEOUT_MS;
const MAX_REPLICAS = 256;
const MAX_CONCURRENT_DIALS = 4;
const MAX_PARTITION_ROUTES = 4096;
const TRANSIENT_NOT_COMMITTED = 57;
const TRANSIENT_NOT_ACCEPTED = 58;
const UNAUTHENTICATED = 40;
const UNAUTHORIZED = 41;
const STALE_CLIENT = 30;
const OPERATION_NOT_RETAINED = 85;
const HISTORY_UNAVAILABLE = 87;
const LIFECYCLE_BUSY = 88;
const NOT_PRIMARY = 89;
const DEFERRED_POLL_CAPACITY_EXCEEDED = 90;
const FREE_SPACE_RESERVE_REACHED = 4109;
const GROUP_PARTITION_NOT_OWNED = 5009;
/** The refusals of a partition after which its route can be stale: it moved, or its history or owner changed. */
const STALE_ROUTE_CODES = new Set([NOT_PRIMARY, HISTORY_UNAVAILABLE, GROUP_PARTITION_NOT_OWNED]);
const INVALID_COMMAND = 3;
const FEATURE_UNAVAILABLE = 5;
const INVALID_IDENTIFIER = 6;
const INVALID_SIZE_BYTES = 80;
// Session control, and the partition reads that need the primary and its incarnation.
const REPLICA_REFUSED_CODES = new Set<number>([
  COMMAND_CODE.LoginUser,
  COMMAND_CODE.LogoutUser,
  COMMAND_CODE.LoginRegister,
  COMMAND_CODE.LoginWithAccessToken,
  COMMAND_CODE.LoginRegisterWithAccessToken,
  COMMAND_CODE.PollMessages,
  COMMAND_CODE.PollMessagesDeferred,
  COMMAND_CODE.FetchMessages,
  COMMAND_CODE.FetchMessagesFromReplica,
  COMMAND_CODE.GetOffset,
]);
const EPOCH_ROUTES_REQUIRED = 98;
const INCOMPATIBLE_PROTOCOL_VERSION = 14003;
const INVALID_SESSION_BINDING = 14004;
const INVALID_FORMAT = 4;
const INVALID_CREDENTIALS = 42;
const INVALID_USERNAME = 43;
const INVALID_PASSWORD = 44;
const USER_INACTIVE = 47;
const INVALID_PERSONAL_ACCESS_TOKEN = 53;
const PERSONAL_ACCESS_TOKEN_EXPIRED = 54;
// Matches rejects_credentials in core/sdk/src/links/replicas.rs.
const CREDENTIAL_REFUSALS = new Set([
  INVALID_FORMAT, UNAUTHENTICATED, INVALID_CREDENTIALS, INVALID_USERNAME,
  INVALID_PASSWORD, USER_INACTIVE, INVALID_PERSONAL_ACCESS_TOKEN, PERSONAL_ACCESS_TOKEN_EXPIRED
]);
const ROUTE_NAMESPACE_MISSING = new Set([1009, 1010, 2010, 2011, 3007]);
/**
 * The refusals of a read for its user or a missing stream or topic. The
 * primary answers them alike, so they tell nothing about a replica.
 */
const TOPIC_REFUSALS = new Set([UNAUTHORIZED, 1009, 1010, 2010, 2011]);
const POLL_OPTIONS_SIZE = 9 + 4 + 1;
const POLL_COUNT_SIZE = 4;
const POLL_AUTOCOMMIT_SIZE = 1;
// Deferred polls and fetches together, as MAX_DEFERRED_REQUESTS
// in core/sdk/src/driver.rs. The server parks as many per session and shard.
const MAX_DEFERRED_REQUESTS = 64;
// A fetch leaves this long before its deadline for the reply, as
// MIN_DEFERRED_POLL_REPLY_MARGIN_US. A replica read that starts within it of
// the deadline may carry no request, so the replica is not paused for it.
const REPLY_MARGIN_MS = Number(MIN_DEFERRED_POLL_REPLY_MARGIN_US / US_PER_MS);
const MAX_ROUTE_LOOKUPS_IN_FLIGHT = 16;
const IDENTIFIER_PREFIX_SIZE = 2;
const NUMERIC_IDENTIFIER = 1;
const SEND_METADATA_LENGTH_SIZE = 4;
const PARTITION_ID_SIZE = 4;
const STORE_OFFSET_SUFFIX_SIZE = 8 + 1;
const DELETE_OFFSET_SUFFIX_SIZE = 1;
const RAW_SEND_NEEDS_PARTITION =
  'Raw sends need an explicit partition id. Use the typed send API for Balanced or MessageKey partitioning.';

const TOPIC_DISCOVERY_RESETS = new Set<number>([
  COMMAND_CODE.DeleteStream, COMMAND_CODE.CreateTopic, COMMAND_CODE.DeleteTopic,
  COMMAND_CODE.CreatePartitions, COMMAND_CODE.DeletePartitions
]);
const READ_COMMANDS = new Set<number>([
  COMMAND_CODE.Ping, COMMAND_CODE.GetStats, COMMAND_CODE.GetClusterMetadata, COMMAND_CODE.GetClusterIdentity,
  COMMAND_CODE.DescribeOptions, COMMAND_CODE.GetMetadataChanges, COMMAND_CODE.GetMe,
  COMMAND_CODE.GetClient, COMMAND_CODE.GetClients, COMMAND_CODE.GetUser, COMMAND_CODE.GetUsers,
  COMMAND_CODE.GetAccessTokens, COMMAND_CODE.GetPartitionRoute, COMMAND_CODE.GetPartitionEpochRoute, COMMAND_CODE.GetOffset,
  COMMAND_CODE.GetClusterMembers, COMMAND_CODE.GetClusterOperation,
  COMMAND_CODE.GetStream, COMMAND_CODE.GetStreams, COMMAND_CODE.GetTopic,
  COMMAND_CODE.GetTopics, COMMAND_CODE.GetPartitions, COMMAND_CODE.GetGroup, COMMAND_CODE.GetGroups,
  COMMAND_CODE.SyncGroup, COMMAND_CODE.GetNodeRacks,
]);
const OFFSET_COMMANDS = new Set<number>([
  COMMAND_CODE.GetOffset, COMMAND_CODE.StoreOffset, COMMAND_CODE.DeleteConsumerOffset
]);

type ReplicaSlot = {
  readonly replica: number,
  /** The advertised endpoint, which later rosters compare against. */
  readonly endpoint: Endpoint,
  dialEndpoint: Endpoint,
  readonly generation: number,
  readonly lifetime: AbortController,
  connection?: IggyConnection,
  attached: boolean,
  initial: boolean,
  dialFailed?: boolean,
  heartbeat: boolean,
  restartable: boolean,
  restartFailures?: number,
  restartAfter?: number,
  failure?: unknown
};
type CachedRoute = {
  route: PartitionRoute,
  group: string,
  minimum: PartitionRoute,
  refusedAt?: number,
  generation: number,
  stale: boolean,
  /**
   * When the route was looked up, or its primary last answered a request of
   * its partition. A balanced send counts an older primary as unknown.
   */
  confirmedAt: number,
  /** The stream and topic as the caller encoded them, in hex, and the partition, which key `routesByTopic`. */
  topic: string,
  partition: number
};
type Attempt = {
  response?: CommandResponse,
  raw?: Buffer,
  error?: unknown,
  committed: boolean,
  started: boolean
};
/**
 * The wait and the request timeout of a deferred poll or a
 * fetch, in microseconds, and where its body carries them.
 */
type DeferredBudget = {
  readonly started: number,
  readonly wait: bigint,
  readonly timeout: bigint,
  readonly waitOffset: number,
  readonly timeoutOffset: number
};
type DriveOptions = SendCommandOptions & { budget?: DeferredBudget };

/** A replica link used its retry budget, and nothing restarts it. */
class ReconnectExhaustedError extends Error {
  constructor() {
    super('replica reconnect attempts exhausted');
  }
}

/** One logical session owns every link, mutation lane and retained operation. */
export class CommandResponseStream extends EventEmitter {
  private readonly options: ClientConfig;
  private readonly vsrSession = new VsrSession();
  private readonly lanes: MutationLanes;
  private readonly replicas = new Map<number, ReplicaSlot>();
  private readonly linkProtocols = new WeakMap<IggyConnection, number>();
  private readonly connections = new Set<IggyConnection>();
  private connecting = false;
  private readonly partitionRoutes = new Map<string, CachedRoute>();
  /**
   * The entries of `partitionRoutes` by topic, then by partition, so a
   * balanced send reads the primaries of a topic without a key per partition.
   */
  private readonly routesByTopic = new Map<string, Map<number, CachedRoute>>();
  private readonly racks = new RackCache();
  private readonly deferredRequests = new PermitPool(MAX_DEFERRED_REQUESTS);
  private readonly changed = new ChangeSignal();
  private readonly lifetime = new AbortController();
  private sessionLifetime = new AbortController();
  private sessionOrLifetimeSignal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal]);
  private bootstrap?: IggyConnection;
  private bootstrapPromise?: Promise<IggyConnection>;
  private bootstrapAbort?: AbortController;
  private bootstrapWaiters = 0;
  private bootstrapPinned = false;
  /**
   * What the running bootstrap reports when it gives up: the bind failure of
   * the last endpoint that accepted a dial, else NotConnectedError with the
   * last dial failure.
   */
  private bootstrapFailure?: unknown;
  private authenticationPromise?: Promise<boolean>;
  private sessionAction: Promise<unknown> = Promise.resolve();
  private sessionActions = 0;
  private recoveryPromise?: Promise<void>;
  private pendingRecoveryGeneration?: number;
  private rosterPromise?: Promise<void>;
  private rosterInstalled = false;
  private readonly rosterCommits = new Map<number, bigint>();
  private clustered = false;
  /**
   * Whom the client signs in as by itself: the caller's last sign-in, else the
   * configured credentials while the caller never signed in. A logout, a
   * sign-in of the caller that fails and a refused sign-in clear it.
   */
  private signInCredentials?: ClientCredentials;
  /**
   * Raised by each sign-in, sign-out and disconnect of the caller. A call
   * continues under a new session only while the lineage it started with is
   * unchanged.
   */
  private sessionLineage = 0;
  private knownEndpoints: Endpoint[] = [];
  private readonly configuredEndpoint: Endpoint;
  private metadataReplica?: number;
  private metadataWatermark = 0n;
  /** The assignment that the last sync of each group in this session returned, by the body of the sync. */
  private readonly groupAssignments = new Map<string, Buffer>();
  private routingGeneration = 0;
  private routeRefusals = 0;
  private activeDials = 0;
  private pendingSubmissions = 0;
  private heartbeatIntervalHandler?: NodeJS.Timeout;
  private _sessionState: SessionState = 'idle';
  isAuthenticated = false;
  userId?: number;
  /** Settles once `destroy()` has closed every link and emitted `end`, whatever the `end` listeners do. */
  readonly ended: Promise<void>;
  private resolveEnded!: () => void;

  constructor(config: ClientConfigOrString) {
    super();
    this.ended = new Promise<void>((resolve) => { this.resolveEnded = resolve; });
    this.options = normalizeClientConfig(config);
    this.signInCredentials = this.options.credentials;
    this.configuredEndpoint = { host: this.options.options.host ?? '127.0.0.1', port: this.options.options.port };
    this.lanes = new MutationLanes(this.options.maxPendingOperations!, this.options.maxPendingOperationBytes!);
  }

  get lineage(): number { return this.sessionLineage; }

  get sessionState(): SessionState { return this._sessionState; }

  get canAuthenticate(): boolean {
    return !this.lifetime.signal.aborted && (this.isAuthenticated || this.authenticationPromise !== undefined ||
      this.recoveryPromise !== undefined || this.signInCredentials !== undefined);
  }

  get busy(): boolean { return this.pendingSubmissions > 0; }

  async sendCommand(command: number, payload: Buffer, options: SendCommandOptions = {}): Promise<CommandResponse> {
    assertUInt32(command, 'command');
    // Only a link cancels a deferred request, the one that it sent.
    if (command === COMMAND_CODE.CancelDeferredRequest)
      throw responseError(command, INVALID_COMMAND);
    if (options.replica !== undefined && !isReplicaCommand(command))
      throw responseError(command, INVALID_COMMAND);
    if (options.replica !== undefined && !(Number.isInteger(options.replica) && options.replica >= 0 && options.replica < MAX_REPLICAS))
      throw responseError(command, INVALID_IDENTIFIER);
    // The client picks the node of every fetch itself, a replica in its rack or the primary.
    if (command === COMMAND_CODE.FetchMessagesFromReplica)
      return this.sendCommand(COMMAND_CODE.FetchMessages, payload, options);
    if (isLoginCommand(command)) return this.loginByCaller(command, () => Buffer.from(payload), options);
    const lineage = options.lineage ?? this.lineage;
    if (!hasHeaderHeadroom(payload)) payload = Buffer.from(payload);
    const budget = deferredBudget(command, payload,
      (this.options.maxResponseFrameSize ?? DEFAULT_MAX_RESPONSE_FRAME_SIZE) - HEADER_SIZE);
    const release = this.hold();
    // A deferred request gives up at its own request timeout.
    const deadline = budget
      ? Math.min(options.deadline ?? Number.POSITIVE_INFINITY, budget.started + Number(budget.timeout / US_PER_MS))
      : options.deadline ?? Date.now() + OPERATION_TIMEOUT_MS;
    const signal = options.signal ? AbortSignal.any([this.lifetime.signal, options.signal]) : this.lifetime.signal;
    try {
      if (command === LOGOUT.code) {
        const signedOut = ++this.sessionLineage;
        this.signInCredentials = undefined;
        return await this.serializeSession(async () => {
          this.ensureLineage(signedOut, command);
          const generation = this.routingGeneration;
          let confirmed = false;
          try {
            if (!this.isAuthenticated)
              throw responseError(command, UNAUTHENTICATED);
            const response = await this.drive(command, payload, options, deadline, signal, signedOut);
            confirmed = true;
            return response;
          } finally {
            if (signedOut === this.lineage) {
              this.signInCredentials = undefined;
              this.resetSession('loggedOut');
            } else if (confirmed && generation === this.routingGeneration) {
              this.resetSession('loggedOut');
            }
          }
        });
      }
      await this.ready(command, lineage, deadline, signal);
      if (!budget) return await this.drive(command, payload, options, deadline, signal, lineage);
      const lease = await this.deferredLease(command, deadline, signal);
      try {
        if (command === COMMAND_CODE.FetchMessages)
          return await this.fetchMessages(payload, { ...options, budget }, deadline, signal, lineage);
        return await this.drive(command, payload, { ...options, budget }, deadline, signal, lineage);
      } finally {
        lease();
      }
    } finally {
      release();
    }
  }

  async partitionCount(streamId: Id, topicId: Id, options: SendCommandOptions): Promise<number> {
    const command = COMMAND_CODE.SendMessages;
    const lineage = options.lineage ?? this.lineage;
    const deadline = options.deadline ?? Date.now() + OPERATION_TIMEOUT_MS;
    const signal = AbortSignal.any([this.lifetime.signal, ...(options.signal ? [options.signal] : [])]);
    await this.ready(command, lineage, deadline, signal);
    const topic = Buffer.concat([serializeIdentifier(streamId), serializeIdentifier(topicId)]);
    const [entry] = await this.routesOf(command, topic, [uint32ToBuf(0)], deadline, signal, lineage, true);
    return entry.route.partitionsCount;
  }

  /**
   * The partitions of a topic grouped by their primary, in replica id order,
   * and split to fit one fetch each. Each group keeps the order of
   * `partitions`. The routes come from the cache, so only the partitions
   * without a fresh route are looked up. A client with a rack also groups
   * them by the node that reads them, the primary or an in-sync replica in
   * the rack, so every group still shares one primary.
   */
  async readinessGroups(streamId: Id, topicId: Id, partitions: number[],
    options: SendCommandOptions = {}): Promise<number[][]> {
    const command = COMMAND_CODE.GetPartitionRoute;
    const lineage = options.lineage ?? this.lineage;
    const release = this.hold();
    const deadline = options.deadline ?? Date.now() + OPERATION_TIMEOUT_MS;
    const signal = AbortSignal.any([this.lifetime.signal, ...(options.signal ? [options.signal] : [])]);
    try {
      await this.ready(command, lineage, deadline, signal);
      const topic = Buffer.concat([serializeIdentifier(streamId), serializeIdentifier(topicId)]);
      const groups = await this.primaryGroups(command, topic, partitions.map((partitionId) => uint32ToBuf(partitionId, 'partitionId')), deadline, signal, lineage);
      return groups.flatMap((group) => Array.from(
        { length: Math.ceil(group.length / MAX_PARTITIONS_PER_REQUEST) },
        (_, index) => group.slice(index * MAX_PARTITIONS_PER_REQUEST, (index + 1) * MAX_PARTITIONS_PER_REQUEST)
          .map((target) => target.readUInt32LE(0))
      ));
    } finally {
      release();
    }
  }

  /** Waits for a session of `lineage` and for the roster that routes a call of it. */
  private async ready(command: number, lineage: number, deadline: number, signal: AbortSignal): Promise<void> {
    if (lineage !== this.lineage) throw responseError(command, UNAUTHENTICATED);
    if (command !== PING.code && (!this.isAuthenticated || this.sessionActions > 0 || this.authenticationPromise !== undefined)) {
      if (!this.isAuthenticated && this.authenticationPromise === undefined && this.signInCredentials)
        void this.signIn();
      await this.nextSession(command, lineage, deadline, signal);
      if (lineage !== this.lineage) throw responseError(command, UNAUTHENTICATED);
    }
    if (this.isAuthenticated && this.replicas.size === 0) {
      const generation = this.routingGeneration;
      // The call waits for a session lost meanwhile itself.
      await this.refreshRoster(deadline, signal).catch((error: unknown) => {
        if (generation !== this.routingGeneration) return;
        // The call sent nothing yet, so a deadline leaves it not accepted.
        throw error instanceof VsrResponseTimeoutError ? responseError(command, TRANSIENT_NOT_ACCEPTED) : error;
      });
    }
    if (this.isAuthenticated && this.rosterInstalled && !this.authenticationPromise)
      this.activateSession();
  }

  private activateSession(): void {
    if (this._sessionState === 'active') return;
    this._sessionState = 'active';
    this.emit('session', { state: 'active', signedIn: true } satisfies SessionChange);
  }

  async resolveOperation(operationId: bigint, options: SendCommandOptions = {}): Promise<void> {
    try {
      await this.replay(this.lanes.retained(operationId), options);
    } catch (error) {
      // A replay that proved the outcome released the operation.
      if (!(error instanceof OperationNotRetainedError)) throw error;
      this.lanes.provedOutcome(operationId);
    }
  }

  abandonOperation(operationId: bigint): void {
    this.lanes.abandon(operationId);
  }

  private async replay(operation: ClientOperation, options: SendCommandOptions): Promise<void> {
    const lineage = options.lineage ?? this.lineage;
    operation.frame.retain();
    const release = this.hold();
    const deadline = options.deadline ?? Date.now() + OPERATION_TIMEOUT_MS;
    const signal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal,
      operation.lifetime.signal, ...(options.signal ? [options.signal] : [])]);
    let unlock: (() => void) | undefined;
    try {
      unlock = await this.lanes.acquireResolution(operation, deadline, signal);
      await this.drive(operation.command, operation.frame.buffer.subarray(HEADER_SIZE),
        { context: operation.context }, deadline, signal, lineage, operation);
    } finally {
      unlock?.();
      operation.frame.release();
      release();
    }
  }

  private async drive(command: number, body: Buffer, options: DriveOptions,
    deadline: number, signal: AbortSignal, lineage: number, retained?: ClientOperation): Promise<CommandResponse> {
    /** The session that the frame of the call belongs to. */
    let generation = this.routingGeneration;
    const target = partitionRoute(command, body);
    const fetch = command === COMMAND_CODE.FetchMessages ? readFetch(body) : undefined;
    const replicated = command !== LOGOUT.code && operationForCode(command) !== Operation.NonReplicated;
    const pollEnd = command === COMMAND_CODE.PollMessagesDeferred ? body.length - DEFERRED_POLL_OPTIONS_SIZE : body.length;
    const progress = fetch ? fetch.progress : isPoll(command) &&
      (body[pollEnd - POLL_AUTOCOMMIT_SIZE] !== 0 || body[pollEnd - POLL_OPTIONS_SIZE] === PollingStrategyKind.Next);
    const safeRead = READ_COMMANDS.has(command) || ((isPoll(command) || fetch !== undefined) && !progress);
    // A read that stores its offset can store it before a cancel arrives, so once it is sent the caller's abort only
    // cancels it on the server and the call waits for its one reply.
    const commits = fetch ? fetch.commits : isPoll(command) && body[pollEnd - POLL_AUTOCOMMIT_SIZE] !== 0;
    // A progress fetch holds the progress lane of each target, in ascending
    // partition order, as offset stores take them.
    const fetchPartitions = fetch?.progress
      ? new Map(fetch.targets
        .map((fetchTarget) => [fetchTarget.readUInt32LE(FETCH_TARGET_FIELD.partitionId),
          fetchTarget.readBigUInt64LE(FETCH_TARGET_FIELD.incarnation)] as const)
        .sort(([left], [right]) => left - right)
        .map(([partition, incarnation]) => [progressLaneOf(laneKey(incarnation, partition)), partition]))
      : undefined;
    const fetchLanes = fetchPartitions ? [...fetchPartitions.keys()] : [];
    // A replay and a logout belong to their session. Any other call that
    // needs a session waits for the one that replaces a lost one.
    const restartable = !retained && command !== LOGOUT.code && (command !== PING.code || this.isAuthenticated);
    let operation = retained;
    let frameLease = false;
    /** The frame of the operation belongs to a replaced session, or an 88 spent its request id. */
    let staleFrame = false;
    let frame: Buffer | undefined;
    // The server fences the history that a poll or an offset call names, and no partition has history 0.
    const fencesHistory = isPoll(command) || OFFSET_COMMANDS.has(command);
    /**
     * The context of the caller. A fully zero context names nothing, so it counts as none, as in the Rust SDK. Only a
     * fetch keeps it, as its header, because each target of a fetch carries its own fence. A fenced call of history 0
     * takes the history of its first route, so every attempt names the same history and keeps the owner and op of the
     * caller.
     */
    let callerContext = !fetch && options.context && sameContext(options.context, EMPTY_PARTITION_CONTEXT)
      ? undefined : options.context;
    let context = callerContext ? { ...callerContext } : undefined;
    let selected: CachedRoute | undefined;
    let historyRefreshed = false;
    let lifecycleDelay = RETRY_INTERVAL_MS;
    let retryDelay = RETRY_INTERVAL_MS;
    let notPrimary = false;
    let refresh = false;
    let lastRefusal: ResponseError | undefined;
    let previousLink: IggyConnection | undefined;
    let sent = false;
    let mayHaveCommitted = false;
    try {
      for (;;) {
        this.ensureLineage(lineage, command);
        signal.throwIfAborted();
        if (Date.now() >= deadline)
          throw new VsrResponseTimeoutError(0);
        if (generation !== this.routingGeneration || (restartable && !this.isAuthenticated)) {
          // No session but the one of a frame can apply it. A frame that can
          // have taken effect ends uncertain and never goes out again.
          if (operation?.uncertain)
            throw new OperationUncertainError(operation.id, responseError(command, TRANSIENT_NOT_ACCEPTED));
          if (!restartable)
            throw responseError(command, TRANSIENT_NOT_ACCEPTED);
          await this.nextSession(command, lineage, deadline, signal);
          generation = this.routingGeneration;
          selected = undefined;
          previousLink = undefined;
          refresh = false;
          frame = undefined;
          // A frame of the new session carries the context of the route that
          // the new session looks up.
          context = callerContext ? { ...callerContext } : undefined;
          if (operation) {
            if (frameLease) operation.frame.release();
            frameLease = false;
            staleFrame = true;
          }
        }
        const sessionSignal = signal === this.lifetime.signal
          ? this.sessionOrLifetimeSignal
          : AbortSignal.any([signal, this.sessionLifetime.signal]);
        const roster = { refreshed: false };
        if (target && !selected) {
          try {
            selected = await this.routeFor(target, deadline, sessionSignal, generation, false, roster);
          } catch (error) {
            // A session failure answered the lookup of the call itself.
            if (restartable && generation !== this.routingGeneration && !isSessionFailure(error)) continue;
            throw error;
          }
          if (fencesHistory && (callerContext?.incarnation ?? 0n) === 0n) {
            if (selected.route.context.incarnation === 0n) {
              // The route has no history yet, so its lookup goes again, as after a transient refusal.
              this.invalidateRoute(selected, false);
              selected = undefined;
              lastRefusal = responseError(command, TRANSIENT_NOT_ACCEPTED);
              lastRefusal.fromServer = true;
              try { retryDelay = await backOff(retryDelay, deadline, sessionSignal); }
              catch (error) { if (generation !== this.routingGeneration && !signal.aborted) continue; throw error; }
              continue;
            }
            if (callerContext) {
              callerContext = { ...callerContext, incarnation: selected.route.context.incarnation };
              context = { ...callerContext };
            }
          }
          context ??= { ...selected.route.context };
          if (!operation && options.expectedPartitionCount !== undefined &&
              selected.route.partitionsCount > 0 &&
              selected.route.partitionsCount !== options.expectedPartitionCount)
            throw new PartitionCountChangedError(selected.route.partitionsCount);
        }
        context ??= { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark };
        // Raised here, past the sign-in of a new session, whose Register installs the owners again at its op.
        if (callerContext && body[0] === ConsumerKind.Group && context.ownerGeneration === 0n &&
            (command === COMMAND_CODE.StoreOffset || command === COMMAND_CODE.DeleteConsumerOffset) &&
            context.metadataOp < this.metadataWatermark)
          context = { ...context, metadataOp: this.metadataWatermark };
        this.ensureLineage(lineage, command);
        // A caller's zero wire fence must not bypass the resolved history's local recovery block.
        const laneContext = context.incarnation === 0n && selected ? selected.route.context : context;
        const mutationLane = target ? groupKey(laneContext, target) : 'metadata';
        // Offset calls and progress polls keep their order in a progress lane
        // apart from sends, so a parked poll does not delay a send. An offset
        // store or delete holds both lanes, as in core/sdk/src/session_owner/lanes.rs.
        const progressLanes = fetch ? fetchLanes
          : target && (progress || OFFSET_COMMANDS.has(command)) ? [progressLaneOf(mutationLane)] : [];
        const lane = replicated ? mutationLane : progressLanes.at(-1);
        if (operation && staleFrame && operation.lane !== lane) {
          // A definitive refusal released the old history. The replacement
          // must enter the lane that orders writes to its current incarnation.
          this.lanes.complete(operation);
          operation = undefined;
        }
        if (operation && staleFrame) {
          staleFrame = false;
          try {
            await this.lanes.restart(operation, body, context, this.vsrSession, deadline, signal);
          } catch (error) {
            if (generation === this.routingGeneration) throw error;
            this.lanes.complete(operation);
            operation = undefined;
            continue;
          }
        } else if (!operation && lane) {
          try {
            // A committing poll keeps a recovery record for its partition, as a committing fetch does for each target.
            const recovered = fetchPartitions ?? (commits && target
              ? new Map([[lane, target.query.readUInt32LE(target.query.length - PARTITION_ID_SIZE)]]) : undefined);
            operation = await this.lanes.enter(lane, command, body, context, replicated,
              this.vsrSession, deadline, signal, replicated ? progressLanes : progressLanes.slice(0, -1), recovered,
              commits);
            staleFrame = false;
          } catch (error) {
            // A lane can free while no session is bound to encode the frame.
            if (restartable && generation !== this.routingGeneration) continue;
            throw error;
          }
        }
        if (operation && !frameLease) {
          operation.frame.retain();
          frameLease = true;
        }
        const attemptSignal = operation?.resolving
          ? AbortSignal.any([sessionSignal, operation.lifetime.signal]) : sessionSignal;
        let attempt: Attempt;
        let exchanged = false;
        let lookupFence = 0;
        try {
          const forcedRoute = refresh && target !== undefined;
          if (refresh && target)
            selected = await this.routeFor(target, deadline, attemptSignal, generation, true, roster);
          else if (refresh && options.replica === undefined)
            await this.refreshRoster(deadline, attemptSignal);
          refresh = false;
          const link = target
            ? await this.primaryLink(selected!, deadline, attemptSignal, roster.refreshed, forcedRoute)
            : options.replica !== undefined
              ? await this.replicaLink(command, options.replica, deadline, attemptSignal)
              : await this.readyLink(deadline, attemptSignal, safeRead ? previousLink : undefined);
          previousLink = link;
          lookupFence = this.routeRefusals;
          this.ensureGeneration(generation, command);
          attempt = await this.exchange(link, command, () => {
            this.ensureGeneration(generation, command);
            this.ensureLineage(lineage, command);
            const bytes = operation?.frame.buffer ?? (frame ??= this.vsrSession.encode(command, body, context));
            return options.budget ? deferredFrame(command, bytes, options.budget, deadline) : bytes;
          }, deadline, attemptSignal, operation, commits
            ? (operation?.resolving
              ? AbortSignal.any([this.sessionOrLifetimeSignal, operation.lifetime.signal])
              : this.sessionOrLifetimeSignal) : undefined);
          exchanged = true;
        } catch (error) {
          attempt = { error, committed: false, started: false };
        }
        sent ||= attempt.started;
        // The server refused the read because the cancel won, so it stored nothing.
        if (commits && attempt.started && options.signal?.aborted && attempt.error instanceof ResponseError &&
            attempt.error.fromServer && attempt.error.errorCode === TRANSIENT_NOT_ACCEPTED)
          throw options.signal.reason;
        if (commits && attempt.started)
          mayHaveCommitted = !(attempt.error instanceof ResponseError && attempt.error.fromServer &&
            provesNothingStored(CommitErrorScope.Request, attempt.error.errorCode));
        if (fetch?.commits && operation && !attempt.error) {
          const sections = fetchReplySections(attempt.response!, fetch.targets);
          const uncertain = new Set(sections.filter(({ status }) =>
            status !== 0 && !provesNothingStored(CommitErrorScope.Section, status))
            .map(({ partitionId }) => partitionId));
          if (uncertain.size > 0) {
            this.lanes.retainFetch(operation, uncertain);
            attempt.response!.fetchProgress = { operationId: operation.id, partitions: uncertain };
          }
          mayHaveCommitted = false;
          if (lineage !== this.lineage) {
            const progress = new Set(uncertain);
            for (const section of sections)
              if (section.status === 0 && section.messagesCount > 0) progress.add(section.partitionId);
            const interrupted = new FetchSessionChangedError(progress);
            if (uncertain.size > 0) throw new FetchProgressUncertainError(operation.id, interrupted);
            throw interrupted;
          }
        } else if (commits && !attempt.error) {
          mayHaveCommitted = false;
        }
        const hasCommittingReply = commits && !attempt.error;
        if (!hasCommittingReply && generation !== this.routingGeneration && attempt.started && (replicated || progress))
          throw uncertainOutcome(command, operation, attempt.error ?? responseError(command, TRANSIENT_NOT_ACCEPTED));
        // A committed rejection proves the outcome even when it also ends the session.
        if (operation?.uncertain && attempt.committed && attempt.error) {
          operation.uncertain = false;
          this.lanes.prove(operation, attempt.error);
          if (isSessionFailure(attempt.error)) this.recoverSession(generation);
          throw attempt.error;
        }
        if (isSessionFailure(attempt.error)) {
          // An eviction does not say whether a written request was applied,
          // while a 40 refusal or a committed 30 answers this exact request.
          const uncertain = operation?.uncertain ||
            (attempt.started && (replicated || progress) && attempt.error instanceof VsrEvictionError);
          this.recoverSession(generation);
          if (uncertain)
            throw uncertainOutcome(command, operation, attempt.error);
          // An eviction fails every exchange of its link, also one never written.
          if (restartable && exchanged && !attempt.started && generation !== this.routingGeneration) continue;
          throw attempt.error;
        }
        if (!hasCommittingReply && generation !== this.routingGeneration) {
          if (restartable && (!attempt.started || safeRead)) continue;
          throw responseError(command, TRANSIENT_NOT_ACCEPTED);
        }
        if (mayHaveCommitted && attempt.error)
          throw new FetchProgressUncertainError(operation!.id, attempt.error);
        if (!attempt.error) {
          if (operation?.uncertain && !attempt.committed)
            throw new OperationUncertainError(operation.id, new Error('reply does not prove the retained result'));
          if (isRouteCommand(command) &&
              !this.rememberRoute({ query: body, key: body.toString('hex') }, attempt.response!, command, generation, previousLink!, lookupFence)) {
            try { retryDelay = await backOff(retryDelay, deadline, sessionSignal); }
            catch (error) { if (generation !== this.routingGeneration && !signal.aborted) continue; throw error; }
            continue;
          }
          if (lineage === this.lineage) this._rememberCredentials(command, body);
          if (command === GET_CLUSTER_METADATA.code && options.replica === undefined)
            this.installRoster(attempt.response!, attempt.raw!.readBigUInt64LE(REPLY_OFFSET.commit), previousLink);
          if (TOPIC_DISCOVERY_RESETS.has(command) ||
              (command === COMMAND_CODE.UpdateResource && body.length > 0 && body[0] !== OptionsScope.User)) {
            for (const route of this.partitionRoutes.values()) route.stale = true;
            this.emit('topicDiscoveryReset');
          }
          if (operation) this.lanes.prove(operation);
          if (selected) selected.confirmedAt = Date.now();
          return options.handleResponse === false ? attempt.raw as unknown as CommandResponse : attempt.response!;
        }
        const error = attempt.error;
        if (error instanceof ResponseError && error.fromServer) lastRefusal = error;
        const code = error instanceof ResponseError && error.fromServer ? error.errorCode : undefined;
        const repeatedNotPrimary = notPrimary;
        notPrimary = code === NOT_PRIMARY;
        if (code === TRANSIENT_NOT_COMMITTED) {
          if (operation?.retainable) operation.uncertain = true;
          else if (!safeRead) throw error;
        } else if (code === OPERATION_NOT_RETAINED) {
          if (operation?.retainable) operation.uncertain = true;
          throw uncertainOutcome(command, operation, error);
        } else if (code === NOT_PRIMARY &&
            (options.replica !== undefined || fetch)) {
          // The caller chose the replica, so its refusal is the answer. A
          // fetch does not say which of its partitions moved, so its caller
          // looks up the route of each one again.
          throw error;
        } else if (code === NOT_PRIMARY || code === TRANSIENT_NOT_ACCEPTED) {
          if (selected) this.invalidateRoute(selected, code === NOT_PRIMARY);
          refresh = true;
          if (code === NOT_PRIMARY) {
            // Neither 58 nor 89 admitted the call, so the deadline reports both as 58.
            lastRefusal = responseError(command, TRANSIENT_NOT_ACCEPTED);
            lastRefusal.fromServer = true;
          }
          if (code === NOT_PRIMARY && !repeatedNotPrimary) continue;
        } else if (code === HISTORY_UNAVAILABLE && !operation?.uncertain) {
          if (selected) this.invalidateRoute(selected, false);
          if (target && command === COMMAND_CODE.SendMessages && !callerContext &&
              !options.skipHistoryRetry && !historyRefreshed) {
            historyRefreshed = true;
            if (operation) {
              this.lanes.complete(operation);
              operation.frame.release();
              frameLease = false;
              operation = undefined;
            }
            selected = undefined;
            context = undefined;
            continue;
          }
          throw error;
        } else if (code === LIFECYCLE_BUSY && !operation?.uncertain) {
          // The refusal spent the request id, so the call goes out again as a
          // new operation in its lane, with the context of its route by then.
          if (operation) {
            operation.frame.release();
            frameLease = false;
            staleFrame = true;
          }
          frame = undefined;
          selected = undefined;
          context = callerContext ? { ...callerContext } : undefined;
          try { await waitWithin(pause(lifecycleDelay, sessionSignal), deadline, sessionSignal); }
          catch (error) { if (generation !== this.routingGeneration && !signal.aborted) continue; throw error; }
          lifecycleDelay = Math.min(lifecycleDelay * 2, MAX_LIFECYCLE_INTERVAL_MS);
          continue;
        } else if (code !== undefined && ROUTE_NAMESPACE_MISSING.has(code) && attempt.started &&
            (selected || isRouteCommand(command)) &&
            !(await this.isMetadataPrimary(previousLink!, generation, deadline, attemptSignal))) {
          // A backup can lag the metadata create that the metadata primary
          // committed. A partition call retries with a new route, and a route
          // lookup asks the next replica. A miss of the lookup that routes a
          // partition call came before the request started and stays final.
          if (selected) {
            this.invalidateRoute(selected, false);
            refresh = true;
          }
          lastRefusal = responseError(command, TRANSIENT_NOT_ACCEPTED);
          lastRefusal.fromServer = true;
        } else if (code === DEFERRED_POLL_CAPACITY_EXCEEDED || code === FREE_SPACE_RESERVE_REACHED) {
          // The primary parks no more deferred requests of this session for
          // now, or has no room on its data disk and committed nothing. It still
          // leads the partition, so the call keeps its route.
        } else if (code !== undefined) {
          if (operation?.uncertain)
            throw new OperationUncertainError(operation.id, error);
          throw error;
        } else {
          if (attempt.started) {
            if (operation?.retainable) operation.uncertain = true;
            else if (!safeRead) throw uncertainOutcome(command, operation, error);
          }
          // NotConnectedError and an exhausted link leave no link up or
          // redialing, so the call fails now instead of at its deadline.
          if (error instanceof TypeError || error instanceof ResponseError || error instanceof VsrEvictionError ||
              signal.aborted || error instanceof NotConnectedError || error instanceof ReconnectExhaustedError)
            throw error;
          refresh = true;
        }
        try { retryDelay = await backOff(retryDelay, deadline, sessionSignal); }
        catch (error) { if (generation !== this.routingGeneration && !signal.aborted) continue; throw error; }
      }
    } catch (error) {
      if (operation?.fetchProgress && mayHaveCommitted) {
        this.lanes.retainFetch(operation);
        throw error instanceof FetchProgressUncertainError ? error : new FetchProgressUncertainError(operation.id, error);
      }
      // A call that sent nothing and saw no refusal was not accepted either.
      if (error instanceof VsrResponseTimeoutError && (lastRefusal || !sent))
        error = lastRefusal ?? responseError(command, TRANSIENT_NOT_ACCEPTED);
      if (operation?.uncertain) {
        // A frame of a replaced session must not block the lane of the new one.
        if (generation === this.routingGeneration && this.lanes.owns(operation)) this.lanes.retain(operation);
        throw error instanceof OperationUncertainError ? error : new OperationUncertainError(operation.id, error);
      }
      if (retained && !this.lanes.owns(retained))
        throw error instanceof ResponseError ? error : new OperationNotRetainedError(retained.id);
      throw refusalOf(command, error);
    } finally {
      if (operation && !operation.retained) this.lanes.complete(operation);
      if (operation && frameLease) operation.frame.release();
    }
  }

  /**
   * A fetch goes to the primary of its targets.
   * The header names only the metadata that the session saw, and each target
   * its own fence. A replica that has not applied that metadata answers 58
   * instead of judging the targets against older group state.
   * A target of history 0 takes the incarnation of its route once, before
   * the first attempt, and keeps its owner. A route names no owner, so a
   * fully zero target ends with the route context. A route of history 0
   * goes stale and is looked up again, as after a transient refusal. A
   * refusal of the fetch as not the primary, or for a history or an owner
   * that changed, does not say which partition it is about, so the routes of
   * all targets go stale. A section refused so names its partition, so only
   * that route goes stale. The next `readinessGroups` then looks them up.
   */
  private async fetchMessages(body: Buffer, options: DriveOptions, deadline: number,
    signal: AbortSignal, lineage: number): Promise<CommandResponse> {
    const command = COMMAND_CODE.FetchMessages;
    const { topic, targets, needsPrimary } = readFetch(body);
    const unfenced = targets.filter((target) => target.readBigUInt64LE(FETCH_TARGET_FIELD.incarnation) === 0n);
    if (unfenced.length > 0) {
      let retryDelay = RETRY_INTERVAL_MS;
      for (;;) {
        const routes = await this.routesOf(command, topic, unfenced, deadline, signal, lineage);
        const historyless = routes.filter(({ route }) => route.context.incarnation === 0n);
        if (historyless.length === 0) {
          unfenced.forEach((target, index) =>
            target.writeBigUInt64LE(routes[index].route.context.incarnation, FETCH_TARGET_FIELD.incarnation));
          break;
        }
        for (const route of historyless) this.invalidateRoute(route, false);
        const sessionAbort = this.sessionLifetime.signal;
        try {
          retryDelay = await backOff(retryDelay, deadline, AbortSignal.any([signal, sessionAbort]));
        } catch (error) {
          if (sessionAbort.aborted && !signal.aborted) continue;
          // No request of these targets went out.
          throw error instanceof VsrResponseTimeoutError ? responseError(command, TRANSIENT_NOT_ACCEPTED) : error;
        }
      }
    }
    const generation = this.routingGeneration;
    const replica = await this.replicaFor(topic, targets, needsPrimary, { deadline, signal, lineage });
    if (replica !== undefined) {
      const served = await this.fetchFromReplica(replica, generation, topic, targets, body, options, deadline, signal,
        lineage);
      if (served) return served;
    }
    let response: CommandResponse;
    try {
      response = await this.drive(command, body,
        { ...options, context: { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark } },
        deadline, signal, lineage);
    } catch (error) {
      if (error instanceof ResponseError && error.fromServer && STALE_ROUTE_CODES.has(error.errorCode))
        this.staleRoutes(topic, targets);
      throw error;
    }
    const data = options.handleResponse === false
      ? (response as unknown as Buffer).subarray(HEADER_SIZE) : response.data;
    // Fast scan without allocating section slices when all sections succeeded.
    if (data.length >= 4) {
      const count = data.readUInt32LE(0);
      if (count > 0 && count <= MAX_PARTITIONS_PER_REQUEST && data.length >= fetchReplyHeadSize(count)) {
        let stale: Buffer[] | undefined;
        for (let index = 0; index < count; index += 1) {
          const offset = fetchReplyHeadSize(0) + index * FETCH_SECTION_SIZE;
          if (STALE_ROUTE_CODES.has(data.readUInt32LE(offset + FETCH_SECTION_FIELD.status))) {
            (stale ??= []).push(data.subarray(offset, offset + FETCH_SECTION_SIZE));
          }
        }
        if (stale !== undefined) this.staleRoutes(topic, stale);
      }
    }
    return response;
  }

  /** Marks the routes of the partitions that lead `targets` stale. */
  private staleRoutes(topic: Buffer, targets: Buffer[]): void {
    if (!targets.length) return;
    const groups = new Set<string>();
    for (const target of targets) {
      const route = this.partitionRoutes.get(readinessTarget(topic, target).key);
      if (route?.generation === this.routingGeneration) groups.add(route.group);
    }
    for (const route of this.partitionRoutes.values())
      if (route.generation === this.routingGeneration && groups.has(route.group)) route.stale = true;
  }

  /** `targets` grouped by the primary of their partition, in replica id order, each group in the order of `targets`. */
  private async primaryGroups(command: number, topic: Buffer, targets: Buffer[], deadline: number,
    signal: AbortSignal, lineage: number): Promise<Buffer[][]> {
    const routes = await this.routesOf(command, topic, targets, deadline, signal, lineage);
    const primaries = routes.map(({ route }) => route.primaryReplica);
    const readers = await this.readNodes(topic, targets, primaries, { deadline, signal, lineage });
    const groups = new Map<number, Buffer[]>();
    targets.forEach((target, index) => {
      const key = primaries[index] * MAX_REPLICAS + readers[index];
      const group = groups.get(key);
      if (group) group.push(target);
      else groups.set(key, [target]);
    });
    return [...groups].sort(([left], [right]) => left - right).map(([, group]) => group);
  }

  /**
   * The routes of the partitions that lead `targets`, in their order. At most
   * MAX_ROUTE_LOOKUPS_IN_FLIGHT routes are looked up at once, as
   * `readiness_groups` in core/sdk/src/driver.rs does.
   */
  private async routesOf(command: number, topic: Buffer, targets: Buffer[], deadline: number,
    signal: AbortSignal, lineage: number, force = false): Promise<CachedRoute[]> {
    let generation = this.routingGeneration;
    for (;;) {
      this.ensureLineage(lineage, command);
      // As in `drive`, a lookup goes out only under a live session.
      if (generation !== this.routingGeneration || !this.isAuthenticated) {
        await this.nextSession(command, lineage, deadline, signal);
        generation = this.routingGeneration;
      }
      const sessionSignal = AbortSignal.any([signal, this.sessionLifetime.signal]);
      const routes: CachedRoute[] = [];
      let next = 0;
      let failed = false;
      try {
        await Promise.all(Array.from({ length: Math.min(MAX_ROUTE_LOOKUPS_IN_FLIGHT, targets.length) }, async () => {
          while (next < targets.length && !failed) {
            const index = next++;
            try {
              routes[index] = await this.routeFor(readinessTarget(topic, targets[index]), deadline, sessionSignal, generation, force);
            } catch (error) {
              failed = true;
              throw error;
            }
          }
        }));
      } catch (error) {
        // A session failure answered a lookup of the call itself.
        if (generation !== this.routingGeneration && !isSessionFailure(error)) continue;
        // No request of these targets went out.
        throw error instanceof VsrResponseTimeoutError ? responseError(command, TRANSIENT_NOT_ACCEPTED) : error;
      }
      return routes;
    }
  }

  /**
   * The partitions of a topic of `count` that a balanced send prefers: those
   * whose primary, as the client saw it within RACKS_TTL_MS, is in the rack of
   * the client, and those whose primary it has not seen in that time. Empty
   * without a rack, or when no primary it saw is in the rack, so the sends
   * spread over every partition. A send to a primary that it has not seen
   * learns it, also one that moved into the rack meanwhile.
   */
  async balancedPartitions(streamId: Id, topicId: Id, count: number,
    options: SendCommandOptions = {}): Promise<number[]> {
    const rack = this.options.clientRack;
    if (rack === undefined) return [];
    const topic = Buffer.concat([serializeIdentifier(streamId), serializeIdentifier(topicId)]).toString('hex');
    await this.refreshNodeRacks(rackLookupOptions(options));
    const now = Date.now();
    const routes = this.routesByTopic.get(topic);
    return this.racks.balancedPartitions(rack, topic, count, now, (partition) => {
      const cached = routes?.get(partition);
      return cached && this.usableRoute(cached, this.routingGeneration) && now - cached.confirmedAt <= RACKS_TTL_MS
        ? cached.route.primaryReplica : undefined;
    });
  }

  /**
   * A generation of the nodes that read the partitions of a topic. It moves
   * when one of them may have changed without a refusal: the racks of the
   * nodes or the in-sync replicas of the topic changed, or the partitions of
   * one fetch no longer read on one node. A reader groups its partitions
   * again when it moves. It stays 0 for a client without a rack.
   */
  destinationsGeneration(streamId: Id, topicId: Id): number {
    if (this.options.clientRack === undefined) return 0;
    return this.racks.destinations(
      Buffer.concat([serializeIdentifier(streamId), serializeIdentifier(topicId)]).toString('hex'));
  }

  /** The node that reads each of `targets`, whose primaries are `primaries`. */
  private async readNodes(topic: Buffer, targets: Buffer[], primaries: number[],
    options: SendCommandOptions): Promise<number[]> {
    const rack = this.options.clientRack;
    if (rack === undefined) return primaries;
    await this.refreshRacks(rack, topic, options);
    return this.racks.readNodes(rack, topic.toString('hex'),
      targets.map((target) => target.readUInt32LE(0)), primaries, Date.now());
  }

  /**
   * The replica in the rack of the client that reads every target, unless a
   * target reads from its primary or has no cached route, or the fetch needs
   * the primaries: they alone hold the stored offsets and the owners of a
   * consumer group. Targets that no longer read on one node move the
   * destinations of the topic, so a reader that grouped them groups its
   * partitions again.
   */
  private async replicaFor(topic: Buffer, targets: Buffer[], needsPrimary: boolean,
    options: SendCommandOptions): Promise<number | undefined> {
    if (this.options.clientRack === undefined || needsPrimary) return undefined;
    const primaries: number[] = [];
    for (const target of targets) {
      const route = this.partitionRoutes.get(readinessTarget(topic, target).key);
      if (!route) return undefined;
      primaries.push(route.route.primaryReplica);
    }
    const readers = await this.readNodes(topic, targets, primaries, options);
    if (readers.some((reader) => reader !== readers[0])) {
      this.racks.moveDestinations(topic.toString('hex'));
      return undefined;
    }
    return readers.some((reader, index) => reader !== primaries[index]) ? readers[0] : undefined;
  }

  /**
   * Sends a fetch once to `replica` as a FetchMessagesFromReplica. A section
   * that the replica refuses pauses only its partition, and its route stays,
   * because the primary did not move. Undefined when the whole read failed,
   * so the caller reads from the primary. A refusal for the topic or the user
   * then pauses the partitions of the fetch, and any other failure the
   * replica, also a read that it took and never answered. A refused or
   * changed session pauses nothing, as the primary path recovers it, and
   * neither does a read that began within the reply margin of its deadline.
   * `generation` is the routing generation in which the caller chose the
   * replica.
   */
  private async fetchFromReplica(replica: number, generation: number, topic: Buffer, targets: Buffer[], body: Buffer,
    options: DriveOptions, deadline: number, signal: AbortSignal, lineage: number): Promise<CommandResponse | undefined> {
    const command = COMMAND_CODE.FetchMessagesFromReplica;
    // A session reset while the replica was chosen also dropped its link,
    // which says nothing of the replica.
    if (generation !== this.routingGeneration || !this.isAuthenticated) return undefined;
    const started = Date.now();
    let attempt: Attempt;
    let sections: FetchMessagesSection[] = [];
    try {
      this.ensureLineage(lineage, command);
      const link = this.replicas.get(replica);
      // The primary reads at once rather than wait for the replica to reconnect.
      if (!link?.attached || !link.connection?.connected) throw new Error(`replica ${replica} has no link up`);
      attempt = await this.exchange(link.connection, command, () => {
        this.ensureGeneration(generation, command);
        const frame = this.vsrSession.encode(command, body,
          { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark });
        return options.budget ? deferredFrame(command, frame, options.budget, deadline) : frame;
      }, deadline, AbortSignal.any([signal, this.sessionLifetime.signal]));
      if (!attempt.error) sections = fetchReplySections(attempt.response!, targets);
    } catch (error) {
      attempt = { error, committed: false, started: false };
    }
    signal.throwIfAborted();
    const key = topic.toString('hex');
    if (!attempt.error) {
      const refused = sections.filter(({ status }) => status !== 0).map(({ partitionId }) => partitionId);
      if (refused.length > 0) this.racks.pausePartitions(key, refused, Date.now());
      return options.handleResponse === false ? attempt.raw as unknown as CommandResponse : attempt.response!;
    }
    if (attempt.error instanceof NotConnectedError) throw attempt.error;
    // A sign-in, sign-out or disconnect of the caller ends the call, as on the primary path.
    this.ensureLineage(lineage, COMMAND_CODE.FetchMessages);
    if (isSessionFailure(attempt.error)) this.recoverSession(generation);
    if (isSessionRefusal(attempt.error) || generation !== this.routingGeneration ||
        started >= deadline - REPLY_MARGIN_MS)
      return undefined;
    if (refusesTopic(attempt.error)) {
      debug('replica %d refused a read of a topic in the rack of the client, so its partitions read from the primary ' +
        'for a while', replica, attempt.error);
      this.racks.pausePartitions(key,
        targets.map((target) => target.readUInt32LE(FETCH_TARGET_FIELD.partitionId)), Date.now());
    } else {
      this.pauseReplica(replica, attempt.error);
    }
    return undefined;
  }

  /**
   * Looks the racks of the nodes and the in-sync replicas of the topic up
   * again once their cache expired, within one RACKS_REFRESH_BUDGET_MS. A
   * failed lookup keeps the last racks and asks again after RACKS_RETRY_MS,
   * and the reads go on with what the client knows. A caller that cancels
   * hands the lookup to the next one.
   */
  private async refreshRacks(rack: string, topic: Buffer, options: SendCommandOptions): Promise<void> {
    const lookup = rackLookupOptions(options);
    await this.refreshNodeRacks(lookup);
    // No node sits in the rack of the client, so every read goes to a primary
    // and the in-sync replicas never decide one.
    if (!this.racks.hasRack(rack)) return;
    const key = topic.toString('hex');
    if (!this.racks.claimTopic(key, Date.now())) return;
    try {
      this.racks.setTopic(key, await this.inSyncReplicas(topic, lookup));
    } catch (error) {
      if (lookup.signal?.aborted) {
        this.racks.releaseTopic(key);
        lookup.signal.throwIfAborted();
      }
      // A missing permission is not transient, so it keeps the full interval.
      if (error instanceof ResponseError && error.fromServer && error.errorCode === UNAUTHORIZED) {
        process.emitWarning(`A client with a rack cannot list the in-sync replicas of ${topicName(topic)}: ` +
          'Unauthorized. clientRack needs the read_topic permission, so the reads of the topic go to the primaries.');
        return;
      }
      debug('in-sync replica lookup failed, so the last in-sync replicas stay', error);
      this.racks.retryTopic(key, Date.now());
    }
  }

  /** The in-sync replicas of each partition of a topic, page by page. */
  private async inSyncReplicas(topic: Buffer, options: SendCommandOptions): Promise<Map<number, number[]>> {
    const inSync = new Map<number, number[]>();
    let cursor: PageCursor | undefined;
    for (;;) {
      const page = GET_PARTITIONS.deserialize(await this.sendCommand(COMMAND_CODE.GetPartitions, Buffer.concat([
        topic, serializePageQuery(COMMAND_CODE.GetPartitions, { limit: MAX_PAGE_LIMIT, cursor })]), options));
      for (const partition of page.items) inSync.set(partition.id, partition.inSyncMembers);
      if (!page.next) return inSync;
      // A cursor that does not move would ask for the same page forever.
      if (cursor !== undefined && page.next.toString() === cursor.toString())
        throw new DeserializeError('in-sync replica page answered the cursor it was sent');
      cursor = page.next;
    }
  }

  /** Looks the racks of the nodes up again once they expired, as `refreshRacks`. */
  private async refreshNodeRacks(lookup: SendCommandOptions): Promise<void> {
    if (!this.racks.claimNodes(Date.now())) return;
    try {
      this.racks.setNodes(deserializeNodeRacks(
        (await this.sendCommand(COMMAND_CODE.GetNodeRacks, Buffer.alloc(0), lookup)).data));
    } catch (error) {
      if (lookup.signal?.aborted) {
        this.racks.releaseNodes();
        lookup.signal.throwIfAborted();
      }
      debug('node rack lookup failed, so the last racks stay', error);
      this.racks.retryNodes(Date.now());
    }
  }

  private pauseReplica(replica: number, error?: unknown): void {
    debug('replica %d failed a read in the rack of the client, so the reads go to the primaries for a while',
      replica, error);
    this.racks.pauseNode(replica, Date.now());
  }

  /** A deferred request waits for one of the MAX_DEFERRED_REQUESTS leases within its deadline. */
  private async deferredLease(command: number, deadline: number, signal: AbortSignal): Promise<() => void> {
    try {
      return await this.deferredRequests.acquire(deadline, signal);
    } catch (error) {
      throw error instanceof VsrResponseTimeoutError ? responseError(command, TRANSIENT_NOT_ACCEPTED) : error;
    }
  }

  private async exchange(link: IggyConnection, command: number, frame: () => Buffer,
    deadline: number, signal: AbortSignal, operation?: ClientOperation, afterSend?: AbortSignal): Promise<Attempt> {
    const generation = this.routingGeneration;
    const protocol = command === COMMAND_CODE.GetClusterOperation
      ? this.linkProtocols.get(link) ?? IGGY_PROTOCOL_VERSION_MIN : undefined;
    let request: Buffer | undefined;
    const attempt = await link.exchange(() => request = frame(), deadline, signal, operation?.frame, afterSend);
    if (attempt.error || !attempt.response) {
      const error = this.isAuthenticated && command !== COMMAND_CODE.BindSession &&
        isDetachedFailure(attempt.error)
        ? new Error('replica link detached from its session', { cause: attempt.error }) : attempt.error;
      return { error, committed: false, started: attempt.started };
    }
    try {
      validateReplyForRequest(attempt.response, request!, command);
      const response = decodeVsrResponse(attempt.response, command);
      if (protocol !== undefined) response.protocolVersion = protocol;
      if (generation === this.routingGeneration) this.observeMetadata(attempt.response,
        command === COMMAND_CODE.SyncGroup && this.rememberAssignment(request!, response.data));
      return { response, raw: attempt.response, committed: hasCommittedResult(attempt.response), started: attempt.started };
    } catch (error) {
      if (this.isAuthenticated && command !== COMMAND_CODE.BindSession && isDetachedFailure(error) &&
          error instanceof ResponseError && error.errorCode === UNAUTHENTICATED) {
        link._destroy();
        const refusal = responseError(command, TRANSIENT_NOT_ACCEPTED);
        refusal.fromServer = true;
        // A read from a replica in the rack tells this session refusal apart from a refusal of the replica.
        refusal.cause = error;
        return { error: refusal, committed: false, started: attempt.started };
      }
      if (error instanceof ResponseError && error.committed)
        if (generation === this.routingGeneration) this.observeMetadata(attempt.response);
      return { error, committed: error instanceof ResponseError && error.committed, started: attempt.started };
    }
  }

  private async control(link: IggyConnection, command: number, body: Buffer,
    deadline: number, signal: AbortSignal): Promise<{ response: CommandResponse, raw: Buffer }> {
    let frame: Buffer | undefined;
    let retryDelay = RETRY_INTERVAL_MS;
    for (;;) {
      const attempt = await this.exchange(link, command, () => frame ??= this.vsrSession.encode(command, body,
        { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark }), deadline, signal);
      if (!attempt.error) return { response: attempt.response!, raw: attempt.raw! };
      if (!(attempt.error instanceof ResponseError) || !attempt.error.fromServer ||
          !isTransient(attempt.error.errorCode))
        throw attempt.error;
      try { retryDelay = await backOff(retryDelay, deadline, signal); }
      catch (error) { throw error instanceof VsrResponseTimeoutError ? attempt.error : error; }
      if (command === GET_CLUSTER_METADATA.code) {
        const alternative = [...this.replicas.values()].find((slot) =>
          slot.attached && slot.connection?.connected && slot.connection !== link);
        link = alternative?.connection ?? link;
      }
    }
  }

  private async routeFor(target: PartitionTarget, deadline: number, signal: AbortSignal,
    generation: number, force = false, roster = { refreshed: false }): Promise<CachedRoute> {
    const cached = this.partitionRoutes.get(target.key);
    if (!force && cached && this.usableRoute(cached, generation)) return cached;
    let lastRefusal: ResponseError | undefined;
    let previous: IggyConnection | undefined;
    let retryDelay = RETRY_INTERVAL_MS;
    const visited = new Set<IggyConnection>();
    for (;;) {
      this.ensureGeneration(generation, COMMAND_CODE.GetPartitionRoute);
      const preferred = !previous && cached?.generation === generation && cached.refusedAt !== undefined &&
        cached.minimum.configurationEpoch !== 0n ? this.replicas.get(cached.minimum.primaryReplica) : undefined;
      const link = preferred?.attached && preferred.connection?.connected
        ? preferred.connection : await this.readyLink(deadline, signal, previous);
      if (visited.has(link)) {
        visited.clear();
        // Each pass starts at the metadata primary, which a roster read after
        // a namespace miss can have moved.
        previous = undefined;
        try { retryDelay = await backOff(retryDelay, deadline, signal); }
        catch (error) { throw error instanceof VsrResponseTimeoutError && lastRefusal ? lastRefusal : error; }
        roster.refreshed = false;
        continue;
      }
      visited.add(link);
      previous = link;
      try {
        const lookupFence = this.routeRefusals;
        const version = this.linkProtocols.get(link) ?? IGGY_PROTOCOL_VERSION_MIN;
        const command = version & ROUTES_BY_EPOCH ? COMMAND_CODE.GetPartitionEpochRoute : COMMAND_CODE.GetPartitionRoute;
        const attempt = await this.exchange(link, command,
          () => this.vsrSession.encode(command, target.query,
            { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark }), deadline, signal);
        if (command === COMMAND_CODE.GetPartitionRoute && attempt.error instanceof ResponseError &&
            attempt.error.errorCode === EPOCH_ROUTES_REQUIRED) {
          await this.bindSession(link, generation, deadline, signal);
          if ((this.linkProtocols.get(link)! & ROUTES_BY_EPOCH) !== 0) continue;
        }
        if (attempt.error) throw attempt.error;
        const entry = this.rememberRoute(target, attempt.response!, command, generation, link, lookupFence);
        if (entry) {
          const slot = this.replicas.get(entry.route.primaryReplica);
          if ((!slot || slot.dialFailed) && !roster.refreshed) {
            roster.refreshed = true;
            await this.refreshRoster(deadline, signal);
          }
          this.ensureGeneration(generation, command);
          if (entry.stale || entry.route.context.metadataOp < this.metadataWatermark) continue;
          if (this.replicas.has(entry.route.primaryReplica)) return entry;
          const error = responseError(COMMAND_CODE.GetPartitionRoute, TRANSIENT_NOT_ACCEPTED);
          error.fromServer = true;
          throw error;
        }
      } catch (error) {
        if (isSessionFailure(error)) {
          this.recoverSession(generation);
          throw error;
        }
        this.ensureGeneration(generation, COMMAND_CODE.GetPartitionRoute);
        if (error instanceof ResponseError && ROUTE_NAMESPACE_MISSING.has(error.errorCode) &&
            !(await this.isMetadataPrimary(link, generation, deadline, signal))) {
          // A backup can lag a metadata create while the primary materializes the route.
          lastRefusal = responseError(COMMAND_CODE.GetPartitionRoute, TRANSIENT_NOT_ACCEPTED);
          lastRefusal.fromServer = error.fromServer;
          continue;
        }
        if (error instanceof DeserializeError || (error instanceof ResponseError && !isTransient(error.errorCode))) throw error;
        if (error instanceof ResponseError) lastRefusal = error;
      }
    }
  }

  /**
   * Whether the replica that answered a namespace miss on `link` is the
   * metadata primary. The belief can predate a view change, so one roster read
   * on `link` must still name that replica, and when another connected replica
   * exists it must agree on that leader without installing that second roster.
   */
  private async isMetadataPrimary(link: IggyConnection, generation: number, deadline: number,
    signal: AbortSignal): Promise<boolean> {
    const replica = [...this.replicas.values()].find((slot) => slot.connection === link)?.replica;
    const believed = this.metadataReplica === undefined ? undefined : this.replicas.get(this.metadataReplica);
    if (replica !== this.metadataReplica && believed?.attached && believed.connection?.connected)
      return false;
    let firstLeader: number | undefined;
    try {
      const attempt = await this.exchange(link, GET_CLUSTER_METADATA.code, () => this.vsrSession.encode(
        GET_CLUSTER_METADATA.code, GET_CLUSTER_METADATA.serialize(),
        { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark }), deadline, signal);
      if (attempt.error) throw attempt.error;
      this.ensureGeneration(generation, GET_CLUSTER_METADATA.code);
      const metadata = GET_CLUSTER_METADATA.deserialize(attempt.response!);
      firstLeader = metadata.nodes.find((node) =>
        node.endpoints.tcp !== 0 && node.role === 'Leader' && node.status === 'Healthy')?.replicaId;
      this.installRoster(attempt.response!, attempt.raw!.readBigUInt64LE(REPLY_OFFSET.commit), link);
    } catch (error) {
      debug('roster read after a namespace miss failed', error);
      return false;
    }
    if (replica === undefined || firstLeader !== replica) return false;
    const other = [...this.replicas.values()].find((slot) =>
      slot.attached && slot.connection?.connected && slot.connection !== link)?.connection;
    if (!other) return true;
    try {
      const secondDeadline = Math.min(deadline, Date.now() + SECOND_OPINION_TIMEOUT_MS);
      const second = await this.exchange(other, GET_CLUSTER_METADATA.code, () => this.vsrSession.encode(
        GET_CLUSTER_METADATA.code, GET_CLUSTER_METADATA.serialize(),
        { ...EMPTY_PARTITION_CONTEXT, metadataOp: this.metadataWatermark }), secondDeadline, signal);
      if (signal.aborted) return false;
      this.ensureGeneration(generation, GET_CLUSTER_METADATA.code);
      if (second.error) {
        debug('second-opinion roster read after a namespace miss failed', second.error);
        return true;
      }
      const metadata = GET_CLUSTER_METADATA.deserialize(second.response!);
      const leader = metadata.nodes.find((node) =>
        node.endpoints.tcp !== 0 && node.role === 'Leader' && node.status === 'Healthy')?.replicaId;
      return leader === replica;
    } catch (error) {
      if (signal.aborted || generation !== this.routingGeneration || this.lifetime.signal.aborted)
        return false;
      debug('second-opinion roster read after a namespace miss failed', error);
      return true;
    }
  }

  private rememberRoute(target: PartitionTarget, response: CommandResponse, command: number,
    generation: number, source: IggyConnection, lookupFence: number): CachedRoute | undefined {
    this.ensureGeneration(generation, command);
    const route = command === COMMAND_CODE.GetPartitionEpochRoute
      ? deserializePartitionEpochRoute(response.data) : deserializePartitionRoute(response.data);
    const group = groupKey(route.context, target);
    const cached = this.partitionRoutes.get(target.key);
    if (route.context.metadataOp < this.metadataWatermark) return undefined;
    if (cached && cached.group !== group) {
      const previous = cached.route.context;
      const named = target.query[0] === 2 || target.query[IDENTIFIER_PREFIX_SIZE + target.query[1]] === 2;
      if (route.context.metadataOp < previous.metadataOp || (route.context.incarnation < previous.incarnation &&
          (!named || route.context.metadataOp === previous.metadataOp))) return undefined;
    }
    const receivedMetadata = route.context.metadataOp;
    for (const alias of this.partitionRoutes.values()) {
      if (alias.group !== group || alias.generation !== generation) continue;
      const minimum = alias.minimum;
      const order = compareEpochView(route.configurationEpoch, route.view, minimum.configurationEpoch, minimum.view);
      if (order < 0 || (order === 0 && route.primaryReplica !== minimum.primaryReplica)) return undefined;
      if (order === 0 && alias.refusedAt !== undefined) {
        const primary = this.replicas.get(route.primaryReplica);
        if (route.configurationEpoch === 0n || lookupFence < alias.refusedAt ||
            receivedMetadata < minimum.context.metadataOp || !primary?.attached || primary.connection !== source)
          return undefined;
      }
      if (route.context.metadataOp < minimum.context.metadataOp) {
        route.context = minimum.context;
        route.partitionsCount = minimum.partitionsCount;
      }
    }
    const topic = target.query.subarray(0, -PARTITION_ID_SIZE).toString('hex');
    const partition = target.query.readUInt32LE(target.query.length - PARTITION_ID_SIZE);
    const entry = { route, group, generation, minimum: route, stale: false, confirmedAt: Date.now(), topic, partition };
    for (const alias of this.partitionRoutes.values()) {
      if (alias.group !== group || alias.generation !== generation) continue;
      alias.minimum = route;
      alias.refusedAt = undefined;
      if (compareEpochView(alias.route.configurationEpoch, alias.route.view, route.configurationEpoch, route.view) < 0)
        alias.stale = true;
    }
    this.partitionRoutes.delete(target.key);
    if (this.partitionRoutes.size >= MAX_PARTITION_ROUTES) this.forgetRoute(this.partitionRoutes.keys().next().value!);
    this.partitionRoutes.set(target.key, entry);
    let routes = this.routesByTopic.get(topic);
    if (!routes) this.routesByTopic.set(topic, routes = new Map());
    routes.set(partition, entry);
    this.emit('partitionRoute', { topic, count: route.partitionsCount, metadataOp: route.context.metadataOp });
    return entry;
  }

  /** Whether a cached route serves the calls of the session of `generation`: not stale, and no older than its metadata. */
  private usableRoute(cached: CachedRoute, generation: number): boolean {
    return cached.generation === generation && !cached.stale && cached.route.context.metadataOp >= this.metadataWatermark;
  }

  /** Drops the cached route of `key`, also from the routes of its topic. */
  private forgetRoute(key: string): void {
    const cached = this.partitionRoutes.get(key);
    if (!cached) return;
    this.partitionRoutes.delete(key);
    const routes = this.routesByTopic.get(cached.topic);
    routes?.delete(cached.partition);
    if (routes?.size === 0) this.routesByTopic.delete(cached.topic);
  }

  private invalidateRoute(refused: CachedRoute, advanceView: boolean): void {
    const refusal = advanceView ? ++this.routeRefusals : undefined;
    for (const route of this.partitionRoutes.values()) {
      if (route.generation !== refused.generation || route.group !== refused.group ||
          compareEpochView(route.minimum.configurationEpoch, route.minimum.view,
            refused.route.configurationEpoch, refused.route.view) > 0) continue;
      route.stale = true;
      if (refusal !== undefined) route.refusedAt = refusal;
    }
  }

  private async primaryLink(route: CachedRoute, deadline: number, signal: AbortSignal,
    refreshed: boolean, forced = false): Promise<IggyConnection> {
    for (;;) {
      const slot = this.replicas.get(route.route.primaryReplica);
      if (slot?.attached && slot.connection?.connected) return slot.connection;
      if (slot?.failure instanceof ResponseError || slot?.failure instanceof TypeError) {
        route.stale = true;
        throw slot.failure;
      }
      if (!slot || !slot.initial) {
        if (!refreshed && (!slot || slot.dialFailed || slot.failure instanceof ReconnectExhaustedError)) {
          refreshed = true;
          await this.refreshRoster(deadline, signal);
          this.ensureGeneration(route.generation, COMMAND_CODE.GetPartitionRoute);
          continue;
        }
        route.stale = true;
        if (forced && slot?.failure instanceof ReconnectExhaustedError) throw slot.failure;
        const error = responseError(COMMAND_CODE.GetPartitionRoute, TRANSIENT_NOT_ACCEPTED);
        error.fromServer = true;
        throw error;
      }
      try { await waitWithin(this.changed.promise, deadline, signal); }
      catch (error) {
        if (!(error instanceof VsrResponseTimeoutError)) throw error;
        const refusal = responseError(COMMAND_CODE.GetPartitionRoute, TRANSIENT_NOT_ACCEPTED);
        refusal.fromServer = true;
        throw refusal;
      }
    }
  }

  /** The link of the replica the caller chose, waited for while it reconnects. An id the roster does not name is looked up in one fresh roster, then refused. */
  private async replicaLink(command: number, replica: number, deadline: number, signal: AbortSignal): Promise<IggyConnection> {
    let rosterRead = false;
    for (;;) {
      const slot = this.replicas.get(replica);
      if (slot?.attached && slot.connection?.connected) return slot.connection;
      if (slot?.failure instanceof ResponseError || slot?.failure instanceof TypeError) throw slot.failure;
      if (!slot || ((slot.dialFailed || slot.failure instanceof ReconnectExhaustedError) && !rosterRead)) {
        if (rosterRead) throw responseError(command, INVALID_IDENTIFIER);
        rosterRead = true;
        await this.refreshRoster(deadline, signal);
        continue;
      }
      if (slot.failure instanceof ReconnectExhaustedError) throw slot.failure;
      try { await waitWithin(this.changed.promise, deadline, signal); }
      catch (error) {
        if (!(error instanceof VsrResponseTimeoutError)) throw error;
        const refusal = responseError(command, TRANSIENT_NOT_ACCEPTED);
        refusal.fromServer = true;
        throw refusal;
      }
    }
  }

  private async readyLink(deadline: number, signal: AbortSignal, avoid?: IggyConnection,
    pinBootstrap = false): Promise<IggyConnection> {
    for (;;) {
      if (avoid) {
        const ready = [...this.replicas.values()].filter((slot) => slot.attached && slot.connection?.connected);
        const previous = ready.findIndex((slot) => slot.connection === avoid);
        if (previous >= 0) return ready[(previous + 1) % ready.length].connection!;
      }
      const primary = this.metadataReplica === undefined ? undefined : this.replicas.get(this.metadataReplica);
      if (primary?.attached && primary.connection?.connected && primary.connection !== avoid) return primary.connection;
      for (const slot of this.replicas.values())
        if (slot.attached && slot.connection?.connected && slot.connection !== avoid) return slot.connection;
      if (this.bootstrap?.connected && !this.bootstrapPromise) return this.bootstrap;
      if (!this.isAuthenticated || this.replicas.size === 0)
        return await this.connectBootstrap(deadline, signal, !pinBootstrap);
      if ([...this.replicas.values()].every((slot) => slot.failure))
        throw [...this.replicas.values()][0]?.failure ?? new Error('no replica endpoints');
      await waitWithin(this.changed.promise, deadline, signal);
    }
  }

  private async refreshRoster(deadline: number, signal: AbortSignal): Promise<void> {
    if (!this.rosterPromise) {
      const generation = this.routingGeneration;
      const ownerSignal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal]);
      const pending = (async () => {
        const link = await this.readyLink(Date.now() + OPERATION_TIMEOUT_MS, ownerSignal, undefined, true);
        const { response, raw } = await this.control(link, GET_CLUSTER_METADATA.code, GET_CLUSTER_METADATA.serialize(),
          Date.now() + OPERATION_TIMEOUT_MS, ownerSignal);
        this.ensureGeneration(generation, GET_CLUSTER_METADATA.code);
        this.installRoster(response, raw.readBigUInt64LE(REPLY_OFFSET.commit), link);
      })().finally(() => { if (this.rosterPromise === pending) this.rosterPromise = undefined; });
      this.rosterPromise = pending;
    }
    await waitWithin(this.rosterPromise, deadline, signal);
  }

  private installRoster(response: CommandResponse, commit: bigint, source?: IggyConnection): void {
    const sourceReplica = source
      ? [...this.replicas.values()].find((slot) => slot.connection === source)?.replica
      : undefined;
    if (sourceReplica !== undefined) {
      const previous = this.rosterCommits.get(sourceReplica);
      if (previous !== undefined && commit < previous) return;
    }
    const metadata = GET_CLUSTER_METADATA.deserialize(response);
    if (metadata.nodes.length === 0 || metadata.nodes.length > MAX_REPLICAS || new Set(metadata.nodes.map((node) => node.replicaId)).size !== metadata.nodes.length)
      throw responseError(GET_CLUSTER_METADATA.code, INVALID_COMMAND, 'invalid replica roster');
    const clustered = this.clustered || metadata.nodes.length > 1 ||
      (this.replicas.size > 0 && !this.replicas.has(metadata.nodes[0].replicaId));
    const tcpNodes = metadata.nodes.filter((node) => node.endpoints.tcp !== 0);
    const single = !clustered && tcpNodes.length === 1;
    const answering = sourceReplica ?? (single
      ? tcpNodes[0]?.replicaId
      : tcpNodes.find((node) => source?.isConnectedTo(node.ip, node.endpoints.tcp))?.replicaId);
    if (answering !== undefined) {
      const previous = this.rosterCommits.get(answering);
      if (previous !== undefined && commit < previous) return;
      this.rosterCommits.set(answering, commit);
    }
    this.rosterInstalled = true;
    this.clustered = clustered;
    metadata.nodes = tcpNodes;
    this.metadataReplica = metadata.nodes.find((node) => node.role === 'Leader' && node.status === 'Healthy')?.replicaId;
    this.knownEndpoints = metadata.nodes.map((node) => ({ host: node.ip, port: node.endpoints.tcp }));
    const present = new Set(metadata.nodes.map((node) => node.replicaId));
    for (const [replica, slot] of this.replicas) {
      const endpoint = metadata.nodes.find((node) => node.replicaId === replica);
      if (!present.has(replica) || !endpoint || endpointKey(slot.endpoint) !== endpointKey({ host: endpoint.ip, port: endpoint.endpoints.tcp })) {
        slot.lifetime.abort();
        slot.connection?._destroy();
        this.replicas.delete(replica);
      } else if (this.clustered) {
        slot.dialEndpoint = slot.endpoint;
      }
    }
    // A single node can advertise an address the client cannot reach, such as
    // one behind a port mapping or a port-forward, so its slot dials the
    // configured endpoint.
    for (const node of metadata.nodes) {
      if (this.replicas.has(node.replicaId)) continue;
      const endpoint = { host: node.ip, port: node.endpoints.tcp };
      const slot: ReplicaSlot = {
        replica: node.replicaId, endpoint, dialEndpoint: single ? this.configuredEndpoint : endpoint,
        generation: this.routingGeneration, lifetime: new AbortController(), attached: false, initial: true,
        heartbeat: false, restartable: false
      };
      if (this.bootstrap?.connected && (single || this.bootstrap.isConnectedTo(endpoint.host, endpoint.port))) {
        slot.connection = this.bootstrap;
        slot.attached = true;
        slot.initial = false;
        this.bootstrap = undefined;
      }
      this.replicas.set(slot.replica, slot);
      void this.runReplica(slot);
    }
    if (this.bootstrap && metadata.nodes.length > 0) {
      this.bootstrap._destroy();
      this.bootstrap = undefined;
    }
    this.changed.pulse();
  }

  private async runReplica(slot: ReplicaSlot): Promise<void> {
    const signal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal, slot.lifetime.signal]);
    const reconnect = this.options.reconnect ?? { enabled: true, interval: 5_000, maxRetries: 12 };
    let failures = 0;
    try {
      for (;;) {
        signal.throwIfAborted();
        if (!slot.connection) {
          let permit = false;
          let bound = false;
          try {
            while (this.activeDials >= MAX_CONCURRENT_DIALS)
              await waitWithin(this.changed.promise, Date.now() + OPERATION_TIMEOUT_MS, signal);
            signal.throwIfAborted();
            this.activeDials += 1;
            permit = true;
            const connection = this.connectionFor(slot.dialEndpoint);
            slot.connection = connection;
            await connection.connect(signal);
            this.activeDials -= 1;
            permit = false;
            this.changed.pulse();
            await this.bindSession(connection, slot.generation, Date.now() + OPERATION_TIMEOUT_MS, signal);
            bound = true;
            slot.dialFailed = false;
            slot.failure = undefined;
            slot.restartFailures = 0;
            slot.restartAfter = undefined;
            slot.attached = true;
            failures = 0;
            this.changed.pulse();
          } catch (error) {
            if (permit) slot.dialFailed = true;
            else if (!bound) slot.dialFailed = !(error instanceof ResponseError);
            slot.connection?._destroy();
            slot.connection = undefined;
            if (isSessionFailure(error, true)) {
              this.recoverSession(slot.generation);
              return;
            }
            // A 30 refusal failed only the link, so the slot binds again.
            if (error instanceof TypeError || (error instanceof ResponseError &&
                !isTransient(error.errorCode) && error.errorCode !== STALE_CLIENT)) {
              slot.failure = error;
              slot.restartable = reconnect.enabled;
              if (reconnect.enabled) {
                const count = slot.restartFailures ?? 0;
                const delay = Math.min(reconnect.interval * 2 ** Math.min(count, 16), MAX_RECONNECT_INTERVAL_MS);
                slot.restartFailures = count + 1;
                slot.restartAfter = Date.now() + delay;
              }
              return;
            }
            // This dial failed another way, so an earlier refusal is outdated and calls wait for the reconnect.
            slot.failure = undefined;
          } finally {
            if (permit) this.activeDials -= 1;
            slot.initial = false;
            this.changed.pulse();
          }
        }
        if (slot.attached && slot.connection) {
          await waitWithin(slot.connection.closed, Number.MAX_SAFE_INTEGER, signal);
          if (isSessionFailure(slot.connection.failure)) {
            this.recoverSession(slot.generation);
            return;
          }
        }
        slot.attached = false;
        slot.connection?._destroy();
        slot.connection = undefined;
        this.changed.pulse();
        if (!reconnect.enabled || failures >= reconnect.maxRetries) {
          slot.restartable = reconnect.enabled;
          slot.failure = this.budgetFailure(slot);
          return;
        }
        const base = Math.min(reconnect.interval * 2 ** Math.min(failures, 16), MAX_RECONNECT_INTERVAL_MS);
        failures += 1;
        await pause(Math.floor(Math.random() * (base + 1)), signal, true);
      }
    } catch (error) {
      if (!signal.aborted) slot.failure = error;
    } finally {
      slot.attached = false;
      slot.connection?._destroy();
      slot.connection = undefined;
      this.changed.pulse();
    }
  }

  /**
   * Only a heartbeat restarts a link that used its budget, so without one the
   * link stays down for good.
   */
  private budgetFailure(slot: ReplicaSlot): Error {
    return slot.restartable && this.heartbeatIntervalHandler ? new NotConnectedError() : new ReconnectExhaustedError();
  }

  private connectionFor(endpoint: Endpoint): IggyConnection {
    this.lifetime.signal.throwIfAborted();
    const connection = new IggyConnection({ ...this.options, options: { ...this.options.options, ...endpoint } });
    this.connections.add(connection);
    void connection.socketClosed.then(() => this.connections.delete(connection));
    connection.on('connecting', () => {
      if (!this.lifetime.signal.aborted && !this.connecting) {
        this.connecting = true;
        this.emit('connecting');
      }
    });
    connection.on('connect', () => {
      if (!this.lifetime.signal.aborted) {
        this.connecting = false;
        // Listener exceptions must not enter the dial's transport retry path. A microtask runs
        // before the continuations of the connect() that is about to resolve, so no caller
        // can close the socket first.
        queueMicrotask(() => {
          if (!this.lifetime.signal.aborted)
            this.emit('connected');
        });
      }
    });
    // The link reports failures and evictions from inside its socket handlers,
    // whose catch blocks would take a listener exception for a transport
    // failure, so public listeners run in a microtask instead, which still precedes
    // the caller's continuation of a connect() that this failure rejects.
    connection.on('error', (error: unknown) => {
      if (connection.ending || this.lifetime.signal.aborted) return;
      // A custom DNS lookup can fail with a value that is not an Error.
      const reported = error instanceof Error ? error : new Error('connection failed', { cause: error });
      queueMicrotask(() => {
        // Keep diagnostic link errors separate from EventEmitter's special
        // 'error' event: internal events.once waits must survive link recovery.
        if (!this.lifetime.signal.aborted)
          this.emit('connectionError', reported);
      });
    });
    connection.on('eviction', (error) => {
      if (this.lifetime.signal.aborted) return;
      process.nextTick(() => {
        if (!this.lifetime.signal.aborted)
          this.emit('eviction', error);
      });
    });
    return connection;
  }

  private async connectBootstrap(deadline: number, signal: AbortSignal, cancellable = true): Promise<IggyConnection> {
    // A caller that already gave up must not start a dial that nobody waits for.
    signal.throwIfAborted();
    if (deadline <= Date.now()) throw new VsrResponseTimeoutError(0);
    if (this.bootstrap?.connected && !this.bootstrapPromise) return this.bootstrap;
    if (!this.bootstrapPromise) {
      const generation = this.routingGeneration;
      const cancel = new AbortController();
      this.bootstrapAbort = cancel;
      this.bootstrapPinned = !cancellable;
      const ownerSignal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal, cancel.signal]);
      this.bootstrapFailure = undefined;
      const pending = (async () => {
        // A synchronous custom lookup runs inside the first dial. Waiting a tick lets
        // `bootstrapPromise` exist by then, so a call made from the lookup shares this dial.
        await Promise.resolve();
        // A disconnect in the same turn must not leave a new link to report its cancellation.
        ownerSignal.throwIfAborted();
        const endpoints = [...new Map([this.configuredEndpoint, ...this.knownEndpoints].map((endpoint) => [endpointKey(endpoint), endpoint])).values()];
        const reconnect = this.options.reconnect ?? { enabled: true, interval: 5_000, maxRetries: 12 };
        let dialed = false;
        for (let pass = 0; ; pass += 1) {
          for (const endpoint of endpoints) {
            const link = this.connectionFor(endpoint);
            this.bootstrap = link;
            let accepted = false;
            try {
              await link.connect(ownerSignal);
              accepted = dialed = true;
              this.bootstrapFailure = undefined;
              if (this.isAuthenticated)
                await this.bindSession(link, generation, Date.now() + OPERATION_TIMEOUT_MS, ownerSignal);
              if (ownerSignal.aborted) throw ownerSignal.reason;
              return link;
            } catch (error) {
              link._destroy();
              if (this.bootstrap === link) this.bootstrap = undefined;
              if (this.isAuthenticated && isSessionFailure(error, true)) {
                this.recoverSession(generation);
                throw error;
              }
              if (error instanceof TypeError || ownerSignal.aborted) throw error;
              if (accepted) this.bootstrapFailure = error;
              else if (!dialed) this.bootstrapFailure = new NotConnectedError(error);
            }
          }
          if (!reconnect.enabled || pass >= reconnect.maxRetries)
            throw this.bootstrapFailure;
          const base = Math.min(reconnect.interval * 2 ** Math.min(pass, 16), MAX_RECONNECT_INTERVAL_MS);
          await pause(Math.floor(Math.random() * (base + 1)), ownerSignal, true);
        }
      })().finally(() => {
        if (this.bootstrapPromise === pending) {
          this.bootstrapPromise = undefined;
          this.bootstrapAbort = undefined;
          this.bootstrapPinned = false;
        }
      });
      void pending.catch(() => undefined);
      this.bootstrapPromise = pending;
    } else if (!cancellable) {
      this.bootstrapPinned = true;
    }
    const pending = this.bootstrapPromise;
    const cancel = this.bootstrapAbort;
    this.bootstrapWaiters += 1;
    try {
      return await waitWithin(pending, deadline, signal);
    } catch (error) {
      // Read the last dial/bind failure before cancelling the shared attempt.
      const failure = this.bootstrapFailure;
      // With the default reconnect values the deadline usually ends the dials
      // before the retry budget does, so it reports the last failure the same way.
      if (error instanceof VsrResponseTimeoutError && failure !== undefined)
        throw failure;
      throw error;
    } finally {
      this.bootstrapWaiters -= 1;
      if (this.bootstrapWaiters === 0 && !this.bootstrapPinned && this.bootstrapPromise === pending) {
        this.bootstrapPromise = undefined;
        this.bootstrapAbort = undefined;
        cancel?.abort();
      }
    }
  }

  private serializeSession<T>(action: () => Promise<T>): Promise<T> {
    this.sessionActions += 1;
    const pending = this.sessionAction.then(action, action);
    this.sessionAction = pending.catch(() => undefined).finally(() => { this.sessionActions -= 1; });
    return pending;
  }

  private async bindSession(link: IggyConnection, generation: number, deadline: number,
    signal: AbortSignal, registeredVersion?: number): Promise<void> {
    const bind = async (version: number) => {
      this.ensureGeneration(generation, COMMAND_CODE.BindSession);
      const body = this.vsrSession.resumePayload(this.metadataWatermark, version);
      if (!body) throw responseError(COMMAND_CODE.BindSession, UNAUTHENTICATED);
      const reply = readRegisteredResponse((await this.control(link, COMMAND_CODE.BindSession, body, deadline, signal)).response);
      this.ensureGeneration(generation, COMMAND_CODE.BindSession);
      if (reply.session !== this.vsrSession.sessionId)
        throw responseError(COMMAND_CODE.BindSession, INVALID_SESSION_BINDING);
      return negotiatedProtocolVersion(reply.serverProtocolVersion);
    };
    let declared = registeredVersion ?? this.vsrSession.protocolVersion;
    try {
      if (registeredVersion === undefined) {
        const negotiated = await bind(declared);
        if (negotiated !== declared) {
          declared = negotiated;
          await bind(declared);
        }
      } else if (declared !== IGGY_PROTOCOL_VERSION_MIN) {
        await bind(declared);
      }
    } catch (error) {
      if (!(error instanceof ResponseError) || error.errorCode !== INCOMPATIBLE_PROTOCOL_VERSION ||
          declared === IGGY_PROTOCOL_VERSION_MIN) throw error;
      const refused = declared;
      declared = IGGY_PROTOCOL_VERSION_MIN;
      const negotiated = await bind(declared);
      if (negotiated !== declared && negotiated !== refused) {
        declared = negotiated;
        await bind(declared);
      }
    }
    this.ensureGeneration(generation, COMMAND_CODE.BindSession);
    this.linkProtocols.set(link, declared);
    if (registeredVersion !== undefined) this.vsrSession.setProtocolVersion(declared);
  }

  private async login(command: number, body: Buffer, deadline: number, signal: AbortSignal,
    lineage: number, automatic = false): Promise<CommandResponse> {
    this.ensureLineage(lineage, command);
    signal.throwIfAborted();
    if (this.isAuthenticated) {
      const logoutGeneration = this.routingGeneration;
      let confirmed = false;
      try {
        await this.drive(LOGOUT.code, LOGOUT.serialize(), {}, deadline,
          AbortSignal.any([signal, this.sessionLifetime.signal]), lineage);
        confirmed = true;
      } finally {
        if (confirmed && logoutGeneration === this.routingGeneration) this.resetSession('loggedOut');
      }
    }
    this.ensureLineage(lineage, command);
    // A client without a session signs in on the link that `connect` dialed.
    if (this.isAuthenticated || this.vsrSession.hasActivity) this.resetSession(automatic ? 'lost' : 'loggedOut');
    const generation = this.routingGeneration;
    const sessionSignal = AbortSignal.any([signal, this.sessionLifetime.signal]);
    const prepared = prepareVsrCommand(command, body, this.vsrSession.bindSecret);
    let frame: Buffer | undefined;
    let retryDelay = RETRY_INTERVAL_MS;
    for (;;) {
      let link: IggyConnection;
      try {
        link = await this.connectBootstrap(deadline, sessionSignal);
      } catch (error) {
        if (automatic && lineage === this.lineage && error instanceof TypeError)
          this.signInCredentials = undefined;
        throw error;
      }
      this.ensureLineage(lineage, command);
      const attempt = await this.exchange(link, prepared.command,
        () => frame ??= this.vsrSession.encode(prepared.command, prepared.payload), deadline, sessionSignal);
      this.ensureLineage(lineage, command);
      this.ensureGeneration(generation, command);
      if (!attempt.error) {
        const registered = readRegisteredResponse(attempt.response!);
        this.vsrSession.bind(registered.session);
        try {
          await this.bindSession(link, generation, deadline, sessionSignal,
            negotiatedProtocolVersion(registered.serverProtocolVersion));
        } catch (error) {
          if (automatic && lineage === this.lineage && generation === this.routingGeneration)
            this.resetSession('lost');
          throw error;
        }
        this.ensureLineage(lineage, command);
        this.ensureGeneration(generation, command);
        this.userId = registered.userId;
        this.isAuthenticated = true;
        this.heartbeat(this.options.heartbeatInterval);
        try {
          await this.refreshRoster(deadline, sessionSignal);
        } catch (error) {
          if (automatic && (error instanceof ResponseError || error instanceof VsrEvictionError) &&
              lineage === this.lineage && generation === this.routingGeneration) {
            if (this.recoveryPromise && isSessionFailure(error))
              this.pendingRecoveryGeneration = generation;
            this.resetSession('lost');
          }
          throw error;
        }
        this.ensureLineage(lineage, command);
        this._rememberCredentials(command, body);
        this.activateSession();
        return attempt.response!;
      }
      if (attempt.error instanceof ResponseError && !isTransient(attempt.error.errorCode)) {
        if (automatic && lineage === this.lineage && CREDENTIAL_REFUSALS.has(attempt.error.errorCode))
          this.signInCredentials = undefined;
        throw attempt.error;
      }
      if (attempt.error instanceof VsrEvictionError || attempt.error instanceof TypeError) {
        if (automatic && lineage === this.lineage) this.signInCredentials = undefined;
        throw attempt.error;
      }
      retryDelay = await backOff(retryDelay, deadline, sessionSignal);
    }
  }

  private recoverSession(generation: number): void {
    if (generation !== this.routingGeneration || this.lifetime.signal.aborted) return;
    if (this.recoveryPromise) {
      this.pendingRecoveryGeneration = generation;
      return;
    }
    const lineage = this.lineage;
    this.pendingRecoveryGeneration = undefined;
    this.resetSession('lost');
    this.authenticationPromise = undefined;
    let delay = RETRY_INTERVAL_MS;
    const recovery = (async () => {
      for (;;) {
        try {
          await this.signIn();
        } catch (error) {
          debug('session recovery failed', error);
        }
        const pending = this.pendingRecoveryGeneration;
        this.pendingRecoveryGeneration = undefined;
        if (pending === undefined || lineage !== this.lineage ||
            this.lifetime.signal.aborted || !this.signInCredentials)
          return;
        if (pending === this.routingGeneration) {
          this.resetSession('lost');
          this.authenticationPromise = undefined;
        } else if (this.isAuthenticated) {
          return;
        }
        try {
          await pause(Math.floor(Math.random() * (delay + 1)), this.lifetime.signal);
        } catch {
          return;
        }
        if (lineage !== this.lineage || this.lifetime.signal.aborted || !this.signInCredentials)
          return;
        delay = Math.min(delay * 2, MAX_RETRY_INTERVAL_MS);
      }
    })().finally(() => { if (this.recoveryPromise === recovery) this.recoveryPromise = undefined; });
    this.recoveryPromise = recovery;
  }

  /**
   * Waits for the sign-in that runs or is queued now, and fails unless it binds
   * a session of the call's lineage. Only the client's own sign-in continues a
   * call: after a sign-in or sign-out of the caller, or a refused sign-in, the
   * call ends with 40, and at its deadline with 58.
   */
  private async nextSession(command: number, lineage: number, deadline: number, signal: AbortSignal): Promise<void> {
    let failure: unknown;
    if (lineage === this.lineage) {
      try {
        await waitWithin(this.authenticationPromise ?? this.sessionAction, deadline, signal);
      } catch (error) {
        signal.throwIfAborted();
        failure = error;
      }
    }
    if (lineage !== this.lineage) throw unauthenticated(command, failure);
    if (failure instanceof VsrResponseTimeoutError) throw responseError(command, TRANSIENT_NOT_ACCEPTED);
    if (!this.isAuthenticated && !this.signInCredentials) throw unauthenticated(command, failure);
    if (failure !== undefined) throw failure;
    if (!this.isAuthenticated)
      throw responseError(command, TRANSIENT_NOT_ACCEPTED);
  }

  /**
   * Emits a `session` event with the new state and whether it ended a
   * signed-in session. `disconnected` and `destroyed` always emit so open
   * readers pause or stop even when no session was bound yet.
   */
  private resetSession(state: Exclude<SessionState, 'idle' | 'active'> = 'lost'): void {
    if (this._sessionState === 'destroyed') return;
    const nextState = this.lifetime.signal.aborted ? 'destroyed' : state;
    const signedIn = this.isAuthenticated;
    const hadActivity = signedIn || this.vsrSession.hasActivity;
    this._sessionState = nextState;
    this.routingGeneration += 1;
    this.sessionLifetime.abort(responseError(0, TRANSIENT_NOT_ACCEPTED));
    this.sessionLifetime = new AbortController();
    this.sessionOrLifetimeSignal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal]);
    this.lanes.reset();
    for (const slot of this.replicas.values()) {
      slot.lifetime.abort();
      slot.connection?._destroy();
    }
    this.replicas.clear();
    this.bootstrap?._destroy();
    this.bootstrap = undefined;
    this.bootstrapAbort?.abort();
    this.bootstrapAbort = undefined;
    this.bootstrapPromise = undefined;
    this.bootstrapPinned = false;
    this.rosterPromise = undefined;
    this.rosterInstalled = false;
    this.rosterCommits.clear();
    this.partitionRoutes.clear();
    this.routesByTopic.clear();
    this.groupAssignments.clear();
    this.metadataReplica = undefined;
    this.isAuthenticated = false;
    this.userId = undefined;
    this.vsrSession.reset();
    clearInterval(this.heartbeatIntervalHandler);
    this.heartbeatIntervalHandler = undefined;
    this.changed.pulse();
    if (hadActivity || nextState === 'disconnected' || nextState === 'destroyed')
      this.emit('session', { state: nextState, signedIn } satisfies SessionChange);
  }

  private ensureLineage(lineage: number, command: number): void {
    if (lineage !== this.lineage) throw responseError(command, UNAUTHENTICATED);
  }

  private ensureGeneration(generation: number, command: number): void {
    if (generation !== this.routingGeneration || this.lifetime.signal.aborted)
      throw responseError(command, TRANSIENT_NOT_ACCEPTED);
  }

  /**
   * A sync that returned a new assignment raises the watermark too: a handover installs the owner of a partition in a
   * later op than the join, and a primary that has not applied it refuses a read of the member as not owned.
   */
  private observeMetadata(frame: Buffer, newAssignment = false): void {
    const operation = readReplyOperation(frame);
    if (!newAssignment && (!hasCommittedResult(frame) ||
        !(isMetadata(operation) || operation === Operation.DeleteSegments || operation === Operation.Register))) return;
    const commit = frame.readBigUInt64LE(REPLY_OFFSET.commit);
    if (commit > this.metadataWatermark) this.metadataWatermark = commit;
  }

  /**
   * Remembers the assignment that a sync returned for its group, and says whether it differs from the last one. An
   * empty assignment names no member.
   */
  private rememberAssignment(sync: Buffer, assignment: Buffer): boolean {
    const group = sync.subarray(HEADER_SIZE).toString('hex');
    const cached = this.groupAssignments.get(group);
    if (assignment.length === 0) this.groupAssignments.delete(group);
    else this.groupAssignments.set(group, Buffer.from(assignment));
    return assignment.length > 0 && !cached?.equals(assignment);
  }

  private _rememberCredentials(command: number, payload: Buffer): void {
    if (command === LOGIN.code) {
      const username = readWireName(payload, 0);
      this.signInCredentials = {
        username: username.value, password: readWireName(payload, username.next).value
      };
    } else if (command === LOGIN_WITH_TOKEN.code) {
      this.signInCredentials = { token: readWireName(payload, 0).value };
    } else if ((command === COMMAND_CODE.ChangePassword ||
        (command === COMMAND_CODE.UpdateResource && payload[0] === OptionsScope.User)) &&
        this.userId !== undefined && this.signInCredentials &&
        'username' in this.signInCredentials) {
      const credentials = this.signInCredentials;
      // An update leads with its scope byte, a password change with the user id.
      const start = command === COMMAND_CODE.ChangePassword ? 0 : 1;
      const identifier = [serializeIdentifier(this.userId), serializeIdentifier(credentials.username)]
        .find((encoded) => payload.subarray(start, start + encoded.length).equals(encoded));
      if (!identifier)
        return;
      if (command === COMMAND_CODE.ChangePassword) {
        const currentPassword = readWireName(payload, identifier.length);
        const password = readWireName(payload, currentPassword.next).value;
        this.signInCredentials = { ...credentials, password };
        return;
      }
      let position = start + identifier.length;
      const resetCount = payload.readUInt8(position);
      position += 1;
      for (let index = 0; index < resetCount; index++)
        position = readWireName(payload, position).next;
      const username = deserializeOptions(payload, position).username;
      if (typeof username !== 'string')
        return;
      this.signInCredentials = { ...credentials, username };
    }
  }

  hold(): () => void {
    this.pendingSubmissions += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.pendingSubmissions -= 1;
      if (this.pendingSubmissions === 0) this.emit('finishQueue');
    };
  }

  async authenticate(credentials: ClientCredentials): Promise<boolean> {
    if (credentials && typeof credentials === 'object' && 'token' in credentials)
      await this._authWithToken(credentials);
    else await this._authWithPassword(credentials as PasswordCredentials);
    return true;
  }

  private async loginByCaller(command: number, payload: () => Buffer, options: SendCommandOptions = {}): Promise<CommandResponse> {
    const lineage = ++this.sessionLineage;
    this.signInCredentials = undefined;
    const release = this.hold();
    const deadline = options.deadline ?? Date.now() + OPERATION_TIMEOUT_MS;
    const signal = AbortSignal.any([this.lifetime.signal, ...(options.signal ? [options.signal] : [])]);
    let bumped = false;
    try {
      const body = payload();
      let admit!: () => void;
      const admitted = new Promise<void>((resolve) => { admit = resolve; });
      const pending = this.serializeSession(async () => {
        admit();
        try {
          return await this.login(command, body, deadline, signal, lineage);
        } catch (error) {
          if (lineage === this.lineage) {
            bumped = true;
            this.sessionLineage += 1;
            this.signInCredentials = undefined;
            this.resetSession('loggedOut');
          }
          throw error;
        }
      });
      const authentication = pending.then(() => true)
        .finally(() => { if (this.authenticationPromise === authentication) this.authenticationPromise = undefined; });
      this.authenticationPromise = authentication;
      void authentication.catch(() => undefined);
      // Bound the queue wait separately so dial timeouts keep their last transport error.
      await waitWithin(admitted, deadline, signal);
      return await pending;
    } catch (error) {
      // A later sign-in, sign-out or disconnect of the caller ends this one with 40, whatever stage it waits at.
      if (!bumped) {
        this.ensureLineage(lineage, command);
        this.sessionLineage += 1;
        this.signInCredentials = undefined;
        this.resetSession('loggedOut');
      }
      if (error instanceof VsrResponseTimeoutError)
        throw responseError(command, TRANSIENT_NOT_ACCEPTED);
      throw error;
    } finally { release(); }
  }

  /** Only SDK recovery shares a sign-in. Callers always own a fresh attempt. */
  private signIn(): Promise<boolean> {
    if (this.isAuthenticated) return Promise.resolve(true);
    if (!this.authenticationPromise) {
      const lineage = this.lineage;
      const identity = this.signInCredentials;
      const pending = this.serializeSession(async () => {
        this.ensureLineage(lineage, LOGIN.code);
        if (this.isAuthenticated) return true;
        if (!identity) return false;
        const command = 'token' in identity ? LOGIN_WITH_TOKEN : LOGIN;
        let body: Buffer;
        try {
          body = 'token' in identity ? LOGIN_WITH_TOKEN.serialize(identity) : LOGIN.serialize(identity);
        } catch (error) {
          if (lineage === this.lineage && error instanceof TypeError)
            this.signInCredentials = undefined;
          throw error;
        }
        await this.login(command.code, body, Date.now() + OPERATION_TIMEOUT_MS, this.lifetime.signal, lineage, true);
        return this.isAuthenticated;
      }).finally(() => { if (this.authenticationPromise === pending) this.authenticationPromise = undefined; });
      this.authenticationPromise = pending;
    }
    return this.authenticationPromise;
  }

  async _authWithPassword(credentials: PasswordCredentials) {
    return LOGIN.deserialize(await this.loginByCaller(LOGIN.code, () => LOGIN.serialize(credentials)));
  }

  async _authWithToken(credentials: TokenCredentials) {
    return LOGIN_WITH_TOKEN.deserialize(await this.loginByCaller(LOGIN_WITH_TOKEN.code, () => LOGIN_WITH_TOKEN.serialize(credentials)));
  }

  async ping() {
    return PING.deserialize(await this.sendCommand(PING.code, PING.serialize()));
  }

  heartbeat(interval?: number): void {
    clearInterval(this.heartbeatIntervalHandler);
    this.heartbeatIntervalHandler = undefined;
    if (interval && this.isAuthenticated) {
      let readings = new Map<IggyConnection, { heard: number, at: number }>();
      this.heartbeatIntervalHandler = setInterval(() => {
        const now = Date.now();
        const nextReadings = new Map<IggyConnection, { heard: number, at: number }>();
        for (const slot of this.replicas.values()) {
          // A retry budget limits one reconnect burst, not the life of the
          // session, so a long outage cannot leave the client down for good.
          if (slot.restartable && (slot.restartAfter === undefined || now >= slot.restartAfter)) {
            slot.restartable = false;
            slot.restartAfter = undefined;
            if (slot.failure instanceof NotConnectedError || slot.failure instanceof ReconnectExhaustedError)
              slot.failure = undefined;
            void this.runReplica(slot);
          }
          if (!slot.attached || !slot.connection?.connected) continue;
          const connection = slot.connection;
          const previous = readings.get(connection);
          const reading = !previous || previous.heard !== connection.received
            ? { heard: connection.received, at: now } : previous;
          if (now - reading.at >= LINK_SILENCE_TIMEOUT_MS) {
            connection._destroy();
            continue;
          }
          nextReadings.set(connection, reading);
          if (slot.heartbeat) continue;
          slot.heartbeat = true;
          const signal = AbortSignal.any([this.lifetime.signal, this.sessionLifetime.signal, slot.lifetime.signal]);
          void this.control(connection, PING.code, PING.serialize(), now + OPERATION_TIMEOUT_MS, signal)
            .then(() => { this.emit('heartbeat'); })
            .catch((error) => {
              if (isSessionFailure(error)) this.recoverSession(slot.generation);
              else if (error instanceof VsrResponseTimeoutError && connection.connected &&
                  connection.received === reading.heard && Date.now() - reading.at >= LINK_SILENCE_TIMEOUT_MS)
                connection._destroy();
              debug('replica heartbeat failed', error);
            }).finally(() => { slot.heartbeat = false; });
        }
        readings = nextReadings;
      }, interval);
      this.heartbeatIntervalHandler.unref();
    }
    // A link that used its budget reports whether a heartbeat restarts it.
    for (const slot of this.replicas.values())
      if (slot.restartable && (slot.failure instanceof NotConnectedError || slot.failure instanceof ReconnectExhaustedError))
        slot.failure = this.budgetFailure(slot);
  }

  /**
   * Dials the configured endpoint now, unless the client is signed in. Calls
   * dial and sign in on demand, so a client needs this only to fail early, or
   * to dial again after `disconnect`. It does not sign in, and the next
   * sign-in uses the link. An aborted signal or a passed deadline dials
   * nothing.
   */
  async connect(options: SendCommandOptions = {}): Promise<void> {
    const release = this.hold();
    const deadline = options.deadline ?? Date.now() + OPERATION_TIMEOUT_MS;
    const signal = AbortSignal.any([this.lifetime.signal, ...(options.signal ? [options.signal] : [])]);
    try {
      if (!this.isAuthenticated) await this.connectBootstrap(deadline, signal);
    } finally {
      release();
    }
  }

  /**
   * Closes every link and ends the session, and keeps the client. Each earlier
   * call and sign-in ends. The next call signs in again with the credentials
   * of the last sign-in, unless the disconnect ended that one. As in the Rust
   * SDK, a write whose outcome is unknown leaves the client, because no later
   * session can replay it, and its lane is free. A committing read whose
   * outcome is unknown blocks its partition until it is abandoned.
   */
  disconnect(): void {
    if (this.lifetime.signal.aborted) return;
    this.sessionLineage += 1;
    // A later call starts a sign-in of its own and does not wait for an ended one.
    this.authenticationPromise = undefined;
    this.resetSession('disconnected');
  }

  /**
   * The transport and the address of the node that the client talks to: the
   * metadata primary once the roster of the session names it, else the
   * configured endpoint. A single node is the endpoint that the client dials.
   */
  connectionInfo(): ConnectionInfo {
    const primary = this.metadataReplica === undefined ? undefined : this.replicas.get(this.metadataReplica);
    const { host, port } = primary?.dialEndpoint ?? this.configuredEndpoint;
    return { protocol: 'tcp', serverAddress: host.includes(':') ? `[${host}]:${port}` : `${host}:${port}` };
  }

  getReadStream() {
    const connection = this.bootstrap ?? [...this.replicas.values()].find((slot) => slot.attached)?.connection;
    if (!connection?.socket) throw new Error('client has no connected replica');
    return connection.socket;
  }

  destroy(): void {
    if (this.lifetime.signal.aborted) return;
    const closed = Array.from(this.connections, (connection) => connection.socketClosed);
    void Promise.all(closed).then(() => {
      // Listener exceptions follow EventEmitter semantics, outside a promise chain.
      process.nextTick(() => {
        try {
          this.emit('end');
        } finally {
          this.resolveEnded();
        }
      });
    });
    this.sessionLineage += 1;
    this.authenticationPromise = undefined;
    this.signInCredentials = undefined;
    this.lifetime.abort(new Error('client destroyed'));
    this.resetSession('destroyed');
  }
}

export function getRawClient(options: ClientConfigOrString): RawClient {
  return new CommandResponseStream(options);
}

const isRouteCommand = (command: number): boolean =>
  command === COMMAND_CODE.GetPartitionRoute || command === COMMAND_CODE.GetPartitionEpochRoute;
const isLoginCommand = (command: number): boolean =>
  command === COMMAND_CODE.LoginUser || command === COMMAND_CODE.LoginWithAccessToken;
const isTransient = (code: number): boolean =>
  code === TRANSIENT_NOT_COMMITTED || code === TRANSIENT_NOT_ACCEPTED || code === NOT_PRIMARY;
/** A 40 that keeps why the call has no session, such as a refused sign-in. */
const unauthenticated = (command: number, cause: unknown): ResponseError => {
  const error = responseError(command, UNAUTHENTICATED);
  if (cause !== undefined) error.cause = cause;
  return error;
};
/** An unknown outcome. Only a retainable operation has an ID to resolve, any other call ends with 57. */
const uncertainOutcome = (command: number, operation: ClientOperation | undefined, cause: unknown): Error => {
  if (operation?.retainable) return new OperationUncertainError(operation.id, cause);
  const error = responseError(command, TRANSIENT_NOT_COMMITTED);
  error.cause = cause;
  return error;
};
const isDetachedFailure = (error: unknown): boolean =>
  error instanceof VsrEvictionError
    ? error.reason === EvictionReason.NoSession || error.reason === EvictionReason.StaleClient
    : error instanceof ResponseError && error.fromServer && !error.committed &&
      (error.errorCode === UNAUTHENTICATED || error.errorCode === STALE_CLIENT);
const isSessionFailure = (error: unknown, binding = false): boolean =>
  (error instanceof VsrEvictionError && (binding || !isDetachedFailure(error))) ||
  (error instanceof ResponseError && error.fromServer &&
    ((error.errorCode === UNAUTHENTICATED && (binding || error.committed)) ||
      (error.errorCode === STALE_CLIENT && error.committed)));
/** A refusal of the session, also of a link that it no longer binds, rather than of the node that answered. */
const isSessionRefusal = (error: unknown): boolean => {
  const refusal = error instanceof Error && isDetachedFailure(error.cause) ? error.cause : error;
  return refusal instanceof VsrEvictionError || (refusal instanceof ResponseError && refusal.fromServer &&
    (refusal.errorCode === UNAUTHENTICATED || refusal.errorCode === STALE_CLIENT));
};
const refusesTopic = (error: unknown): boolean =>
  error instanceof ResponseError && error.fromServer && TOPIC_REFUSALS.has(error.errorCode);
/**
 * The options of the rack lookups of a call with `options`. They share one
 * RACKS_REFRESH_BUDGET_MS from now, and end with the call.
 */
const rackLookupOptions = ({ deadline, signal, lineage }: SendCommandOptions): SendCommandOptions => ({
  deadline: Math.min(deadline ?? Number.POSITIVE_INFINITY, Date.now() + RACKS_REFRESH_BUDGET_MS), signal, lineage
});
/** The stream and the topic that two encoded identifiers name, as `stream: 1, topic: orders`. */
const topicName = (topic: Buffer): string => {
  const names: string[] = [];
  for (let at = 0; at < topic.length; at += IDENTIFIER_PREFIX_SIZE + topic[at + 1]) {
    const value = topic.subarray(at + IDENTIFIER_PREFIX_SIZE, at + IDENTIFIER_PREFIX_SIZE + topic[at + 1]);
    names.push(topic[at] === NUMERIC_IDENTIFIER ? String(value.readUInt32LE(0)) : value.toString());
  }
  return `stream: ${names[0]}, topic: ${names[1]}`;
};
const laneKey = (incarnation: bigint, partitionId: number): string => `${incarnation}:${partitionId}`;
const groupKey = (context: PartitionContext, target: PartitionTarget): string =>
  laneKey(context.incarnation, target.query.readUInt32LE(target.query.length - PARTITION_ID_SIZE));
const progressLaneOf = (lane: string): string => `progress:${lane}`;
const isPoll = (command: number): boolean =>
  command === COMMAND_CODE.PollMessages || command === COMMAND_CODE.PollMessagesDeferred;

/** Waits a random part of `delay`, so the retries of many clients spread out, and gives the next delay. */
const backOff = async (delay: number, deadline: number, signal: AbortSignal): Promise<number> => {
  await waitWithin(pause(Math.floor(Math.random() * (delay + 1)), signal), deadline, signal);
  return Math.min(delay * 2, MAX_RETRY_INTERVAL_MS);
};

/** `error` as the refusal of `command`, also when a step for it failed, such as a route lookup. */
const refusalOf = (command: number, error: unknown): unknown => {
  if (!(error instanceof ResponseError) || error instanceof VsrEvictionError || error.commandCode === command)
    return error;
  const remapped = responseError(command, error.errorCode);
  remapped.fromServer = error.fromServer;
  remapped.committed = error.committed;
  return remapped;
};

type PartitionTarget = {
  query: Buffer,
  key: string
};

const partitionRoute = (command: number, payload: Buffer): PartitionTarget | undefined => {
  if (command === COMMAND_CODE.SendMessages) {
    const { query } = sendTarget(payload);
    return { query, key: query.toString('hex') };
  }
  if (command === COMMAND_CODE.FetchMessages) {
    const { topic, targets } = readFetch(payload);
    return readinessTarget(topic, targets[0]);
  }
  if (!isPoll(command) && !OFFSET_COMMANDS.has(command))
    return undefined;
  let position = 1;
  const consumerEnd = identifierEnd(payload, position, command);
  const streamEnd = identifierEnd(payload, consumerEnd, command);
  position = identifierEnd(payload, streamEnd, command);
  const suffix = command === COMMAND_CODE.PollMessages ? POLL_OPTIONS_SIZE
    : command === COMMAND_CODE.PollMessagesDeferred ? POLL_OPTIONS_SIZE + DEFERRED_POLL_OPTIONS_SIZE
      : command === COMMAND_CODE.StoreOffset ? STORE_OFFSET_SUFFIX_SIZE
        : command === COMMAND_CODE.DeleteConsumerOffset ? DELETE_OFFSET_SUFFIX_SIZE : 0;
  if (payload.length !== position + 1 + PARTITION_ID_SIZE + suffix || payload[position] > 1)
    throw responseError(command, INVALID_COMMAND);
  if (payload[position] === 0) {
    if (command === COMMAND_CODE.StoreOffset || command === COMMAND_CODE.DeleteConsumerOffset ||
        (isPoll(command) && payload[0] === ConsumerKind.Group))
      throw responseError(command, INVALID_COMMAND);
  }
  const query = Buffer.concat([payload.subarray(consumerEnd, position),
    payload[position] === 0 ? Buffer.alloc(PARTITION_ID_SIZE)
      : payload.subarray(position + 1, position + 1 + PARTITION_ID_SIZE)]);
  return { query, key: query.toString('hex') };
};

/** The parts of a fetch body that the client reads. */
type Fetch = {
  /** Where the fields after the topic start. */
  fieldsAt: number,
  /** The stream and topic identifiers, which lead each route lookup of the fetch. */
  topic: Buffer,
  /** One view into the body per target, each led by its partition id. */
  targets: Buffer[],
  /** The fetch commits on read, or a target starts at the stored offset. */
  progress: boolean,
  /**
   * The fetch is a progress fetch or names a consumer group, so only the
   * primaries serve it: they alone hold the stored offsets and the owners.
   */
  needsPrimary: boolean,
  commits: boolean
};

/** Reads a fetch body, after the checks that the server's decoder makes. */
const readFetch = (payload: Buffer): Fetch => {
  const command = COMMAND_CODE.FetchMessages;
  const consumerEnd = identifierEnd(payload, 1, command);
  const topicEnd = identifierEnd(payload, identifierEnd(payload, consumerEnd, command), command);
  const targetsAt = topicEnd + FETCH_MESSAGES_FIELDS_SIZE;
  if (payload.length < targetsAt)
    throw responseError(command, INVALID_COMMAND);
  const count = payload.readUInt32LE(topicEnd + FETCH_MESSAGES_FIELD.targetsCount);
  const minCount = payload.readUInt32LE(topicEnd + FETCH_MESSAGES_FIELD.minCount);
  const maxBytes = payload.readUInt32LE(topicEnd + FETCH_MESSAGES_FIELD.maxBytes);
  if (count === 0 || count > MAX_PARTITIONS_PER_REQUEST || payload.length !== targetsAt + count * FETCH_TARGET_SIZE ||
      !isFetchBudget(payload.readBigUInt64LE(topicEnd + FETCH_MESSAGES_FIELD.wait),
        payload.readBigUInt64LE(topicEnd + FETCH_MESSAGES_FIELD.requestTimeout)) ||
      minCount === 0 || minCount > payload.readUInt32LE(topicEnd + FETCH_MESSAGES_FIELD.count) ||
      maxBytes < MIN_DEFERRED_POLL_MAX_BYTES)
    throw responseError(command, INVALID_COMMAND);
  const targets = Array.from({ length: count }, (_, index) =>
    payload.subarray(targetsAt + index * FETCH_TARGET_SIZE, targetsAt + (index + 1) * FETCH_TARGET_SIZE));
  const kinds = targets.map((target) => target[FETCH_TARGET_FIELD.kind]);
  const limits = targets.map((target) => target.readUInt32LE(FETCH_TARGET_FIELD.maxBytes));
  if (new Set(targets.map((target) => target.readUInt32LE(FETCH_TARGET_FIELD.partitionId))).size !== count ||
      kinds.some((kind) => kind !== PollingStrategyKind.Offset && kind !== PollingStrategyKind.Next) ||
      limits.some((limit) => limit < MIN_DEFERRED_POLL_MAX_BYTES || limit > maxBytes))
    throw responseError(command, INVALID_COMMAND);
  const commits = payload[topicEnd + FETCH_MESSAGES_FIELD.autoCommit] !== 0;
  const progress = commits || kinds.includes(PollingStrategyKind.Next);
  return {
    fieldsAt: topicEnd, topic: payload.subarray(consumerEnd, topicEnd), targets, progress,
    needsPrimary: progress || payload[0] !== ConsumerKind.Single, commits
  };
};

/** The sections of a fetch reply, after the checks that every section names one of `targets`, and only once. */
const fetchReplySections = (response: CommandResponse, targets: Buffer[]): FetchMessagesSection[] => {
  const sections = FETCH_MESSAGES.deserialize(response);
  const requested = new Set(targets.map((target) => target.readUInt32LE(FETCH_TARGET_FIELD.partitionId)));
  const seen = new Set<number>();
  for (const section of sections) {
    if (!requested.has(section.partitionId) || seen.has(section.partitionId))
      throw new DeserializeError('fetch reply names a duplicate or unrequested partition');
    seen.add(section.partitionId);
  }
  return sections;
};

/** The route lookup of a target partition. */
const readinessTarget = (topic: Buffer, target: Buffer): PartitionTarget => {
  const query = Buffer.concat([topic, target.subarray(0, PARTITION_ID_SIZE)]);
  return { query, key: query.toString('hex') };
};

/**
 * The budget of a deferred poll or a fetch, after the checks
 * that the server's decoder makes, which fail with 3 before anything is sent.
 * A deferred poll fills at most `replyBodyLimit` bytes, and a fetch that many
 * with its section table, because a link fails on a larger reply. A fetch
 * that cannot fit one message then fails with 80. Other commands have no
 * budget.
 */
const deferredBudget = (command: number, payload: Buffer, replyBodyLimit: number): DeferredBudget | undefined => {
  if (command === COMMAND_CODE.FetchMessages) {
    const { fieldsAt, targets } = readFetch(payload);
    if (payload.readBigUInt64LE(fieldsAt + FETCH_MESSAGES_FIELD.requestTimeout) <= MIN_DEFERRED_POLL_REPLY_MARGIN_US)
      throw responseError(command, INVALID_COMMAND);
    const maxBytes = Math.min(payload.readUInt32LE(fieldsAt + FETCH_MESSAGES_FIELD.maxBytes),
      replyBodyLimit - fetchReplyHeadSize(targets.length));
    if (maxBytes < MIN_DEFERRED_POLL_MAX_BYTES)
      throw responseError(command, INVALID_SIZE_BYTES);
    payload.writeUInt32LE(maxBytes, fieldsAt + FETCH_MESSAGES_FIELD.maxBytes);
    for (const target of targets)
      target.writeUInt32LE(Math.min(target.readUInt32LE(FETCH_TARGET_FIELD.maxBytes), maxBytes), FETCH_TARGET_FIELD.maxBytes);
    const waitOffset = fieldsAt + FETCH_MESSAGES_FIELD.wait;
    const timeoutOffset = fieldsAt + FETCH_MESSAGES_FIELD.requestTimeout;
    return {
      started: Date.now(), wait: payload.readBigUInt64LE(waitOffset), timeout: payload.readBigUInt64LE(timeoutOffset),
      waitOffset, timeoutOffset
    };
  }
  if (command !== COMMAND_CODE.PollMessagesDeferred)
    return undefined;
  partitionRoute(command, payload);
  const pollEnd = payload.length - DEFERRED_POLL_OPTIONS_SIZE;
  const count = payload.readUInt32LE(pollEnd - POLL_AUTOCOMMIT_SIZE - POLL_COUNT_SIZE);
  const waitOffset = pollEnd + DEFERRED_POLL_OFFSET.wait;
  const timeoutOffset = pollEnd + DEFERRED_POLL_OFFSET.requestTimeout;
  const wait = payload.readBigUInt64LE(waitOffset);
  const timeout = payload.readBigUInt64LE(timeoutOffset);
  const minCount = payload.readUInt32LE(pollEnd + DEFERRED_POLL_OFFSET.minCount);
  const maxBytes = payload.readUInt32LE(pollEnd + DEFERRED_POLL_OFFSET.maxBytes);
  if (!isDeferredBudget(wait, timeout) || minCount === 0 || minCount > count || maxBytes < MIN_DEFERRED_POLL_MAX_BYTES)
    throw responseError(command, INVALID_COMMAND);
  payload.writeUInt32LE(Math.min(maxBytes, replyBodyLimit), pollEnd + DEFERRED_POLL_OFFSET.maxBytes);
  return { started: Date.now(), wait, timeout, waitOffset, timeoutOffset };
};

/**
 * A frame of a deferred request that waits only for what remains of its wait,
 * and leaves its reply margin before the deadline of the call, as
 * `Call::deferred_payload` in core/sdk/src/driver.rs does. The frame is a
 * copy, because a link can still hold the bytes of an earlier attempt.
 */
const deferredFrame = (command: number, frame: Buffer, budget: DeferredBudget, deadline: number): Buffer => {
  const now = Date.now();
  const elapsed = BigInt(Math.max(0, now - budget.started)) * US_PER_MS;
  const timeout = smaller(budget.timeout - elapsed, BigInt(Math.floor(deadline - now)) * US_PER_MS);
  if (timeout <= 0n || ((command === COMMAND_CODE.FetchMessages || command === COMMAND_CODE.FetchMessagesFromReplica) &&
      timeout < MIN_DEFERRED_POLL_REPLY_MARGIN_US))
    throw responseError(command, TRANSIENT_NOT_ACCEPTED);
  const wait = smaller(budget.wait - elapsed, timeout - MIN_DEFERRED_POLL_REPLY_MARGIN_US);
  const bytes = Buffer.from(frame);
  bytes.writeBigUInt64LE(wait > 0n ? wait : 0n, HEADER_SIZE + budget.waitOffset);
  bytes.writeBigUInt64LE(timeout, HEADER_SIZE + budget.timeoutOffset);
  return bytes;
};

const smaller = (left: bigint, right: bigint): bigint => left < right ? left : right;

/** A command the caller may send to a replica it chooses: non-replicated, not a partition read, not session control. */
const isReplicaCommand = (command: number): boolean =>
  !REPLICA_REFUSED_CODES.has(command) && operationForCode(command) === Operation.NonReplicated;

const identifierEnd = (payload: Buffer, position: number, command: number): number => {
  if (position + IDENTIFIER_PREFIX_SIZE > payload.length)
    throw responseError(command, INVALID_COMMAND);
  const end = position + IDENTIFIER_PREFIX_SIZE + payload[position + 1];
  if (end > payload.length)
    throw responseError(command, INVALID_COMMAND);
  return end;
};

type SendTarget = {
  /** `GetPartitionRoute` body: stream, topic and partition id */
  query: Buffer
};

/**
 * Reads the explicit partition a raw send writes to. A Balanced or MessageKey
 * send names no partition, so there is no context to capture for it, and the
 * server refuses a send without one.
 */
const sendTarget = (payload: Buffer): SendTarget => {
  let position = SEND_METADATA_LENGTH_SIZE;
  for (let identifier = 0; identifier < 2; identifier++) {
    if (position + IDENTIFIER_PREFIX_SIZE > payload.length)
      throw responseError(COMMAND_CODE.SendMessages, INVALID_COMMAND);
    position += IDENTIFIER_PREFIX_SIZE + payload[position + 1];
  }
  if (position + IDENTIFIER_PREFIX_SIZE > payload.length)
    throw responseError(COMMAND_CODE.SendMessages, INVALID_COMMAND);
  if (payload[position] !== PartitionKind.PartitionId)
    throw responseError(COMMAND_CODE.SendMessages, FEATURE_UNAVAILABLE, RAW_SEND_NEEDS_PARTITION);
  const partition = position + IDENTIFIER_PREFIX_SIZE;
  if (payload[position + 1] !== PARTITION_ID_SIZE || partition + PARTITION_ID_SIZE > payload.length)
    throw responseError(COMMAND_CODE.SendMessages, INVALID_COMMAND);
  const identifiers = payload.subarray(SEND_METADATA_LENGTH_SIZE, position);
  return {
    query: Buffer.concat([identifiers, payload.subarray(partition, partition + PARTITION_ID_SIZE)])
  };
};
