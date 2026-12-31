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

import type { Readable } from 'stream';
import { type TcpNetConnectOpts } from 'node:net';
import { type ConnectionOptions } from 'node:tls';
import type { PartitionContext } from '../wire/vsr/header.js';
import type { Id } from '../wire/identifier.utils.js';

/**
 * TCP socket connection options.
 * Alias for Node.js TcpNetConnectOpts, what net.createConnection accepts.
 */
export type TcpOption = TcpNetConnectOpts;

/**
 * TLS socket connection options.
 * Combines port number with Node.js TLS ConnectionOptions and the
 * net.connect options tls.connect forwards at runtime. `caFile` is an SDK
 * extension: a CA certificate path read when the TLS socket is created.
 */
export type TlsOption = { port: number } & ConnectionOptions & Partial<TcpNetConnectOpts> & { caFile?: string };

/**
 * Response from a command sent to the Iggy server.
 */
export type CommandResponse = {
  /** Response status code (0 indicates success) */
  status: number,
  /** Length of the response data in bytes */
  length: number,
  /** Response payload data */
  data: Buffer,
  /** GetClusterOperation decodes the reply using the protocol version of the link that served it. */
  protocolVersion?: number,
  /** Local recovery metadata for uncertain sections. The wire bytes stay unchanged. */
  fetchProgress?: { operationId: bigint, partitions: ReadonlySet<number> }
};

export type SendCommandOptions = {
  /** Cancels this call without closing its shared replica link. */
  signal?: AbortSignal,
  /** Whether the response uses the standard command response decoder */
  handleResponse?: boolean,
  /** @deprecated Multiplexed calls ignore this queue-order hint. */
  last?: boolean,
  /** @deprecated The shared session owner manages replica routing. */
  followsLeaderMoves?: boolean,
  /**
   * When the whole request gives up, as an epoch timestamp in milliseconds.
   * Includes admission, discovery, link waits and retries. Defaults to 30 seconds.
   */
  deadline?: number,
  /**
   * Partition context of a poll, an offset store or delete, or a send to an
   * explicit partition, taken from an earlier reply. A context that is all
   * zero counts as none. Any other context replaces the context
   * the client would capture, stays on every retry, and is never refreshed
   * after a history refusal (87): work from one partition incarnation must
   * not land in another. A group offset store or delete with owner generation
   * 0 binds to the owner installed when it is sent: it names at least the last
   * metadata op that the client saw, and the server binds owner 0 only to an
   * owner installed by that op.
   */
  context?: PartitionContext,
  /**
   * Sends the command to the replica with this id instead of the replica the
   * client picks, for example to read the stats that replica keeps for itself.
   * Replica ids are the ones the cluster metadata returns. Only non-replicated
   * commands other than a poll, a consumer-offset read or session control are
   * accepted, others fail with status 3 before anything is sent. An id the roster does not name fails with status 6. The
   * replica's reply is returned as it is, a `NotPrimary` (89) refusal
   * included, and nothing is retried on another replica.
   */
  replica?: number,
  /**
   * The `RawClient.lineage` that a call of several commands started with. A
   * command of an older lineage fails with status 40 and sends nothing, so no
   * part of the call runs under a session the caller opened after it started.
   */
  lineage?: number,
  /**
   * @internal Skip the client's single `HISTORY_UNAVAILABLE` retry on `SendMessages`
   * so `sendMessages` can recompute a `Balanced` or `MessageKey` partition against the new topic.
   */
  skipHistoryRetry?: boolean,
  /**
   * @internal Partition count used to compute a `Balanced` or `MessageKey` partition id.
   * When a fresh route lookup returns a different count, `sendCommand` rejects before sending
   * so `sendMessages` can recompute once against the new count.
   */
  expectedPartitionCount?: number
};

/** Current session lifecycle state of a `RawClient`. */
export type SessionState =
  | 'idle'
  | 'active'
  | 'lost'
  | 'disconnected'
  | 'loggedOut'
  | 'destroyed';

/** Payload of the `session` event emitted by a `RawClient`. */
export type SessionChange = {
  readonly state: SessionState,
  /** Always true on `active`. Otherwise true if this change ended a signed-in session. */
  readonly signedIn: boolean
};

/**
 * Connection lifecycle events of a `Client`, with their listener arguments.
 */
export type ClientEventMap = {
  /** Dialing starts; retries share one event until a connection succeeds */
  connecting: [],
  /** The dialed socket is ready: TCP connected, or TLS handshake done */
  connected: [],
  /** The connection reported an error, such as a failed dial */
  error: [error: Error],
  /** `destroy()` closed the connection. No event follows this one */
  end: []
};

/**
 * Low-level client interface for communicating with the Iggy server.
 * Provides direct access to command sending and event handling.
 */
export type RawClient = {
  /** Sends a command to the server and returns the response */
  sendCommand: (
    code: number,
    payload: Buffer,
    options?: SendCommandOptions
  ) => Promise<CommandResponse>,
  /** Whether the client has been authenticated */
  isAuthenticated: boolean
  /** Current session lifecycle state of the client. */
  readonly sessionState?: SessionState
  /** Whether the client is signed in, signing in, or holds credentials to sign in again. */
  readonly canAuthenticate?: boolean
  /** Raised by each sign-in and logout of the caller. */
  readonly lineage?: number
  /** Uses caller credentials. Any failed attempt withdraws automatic sign-in. */
  authenticate: (c: ClientCredentials) => Promise<boolean>
  /** Typed login delegates validation to the session owner when supported. */
  _authWithPassword?: (c: PasswordCredentials) => Promise<{ userId: number }>
  _authWithToken?: (c: TokenCredentials) => Promise<{ userId: number }>
  /**
   * Resolves the original frozen operation. Never sends it under a fresh identity.
   * The client keeps the proved outcomes of its last `maxPendingOperations`
   * replays, also across a session reset, so a later resolve of the same
   * operation returns the same outcome without a request.
   * `OperationNotRetainedError` means that a session reset or an abandon came
   * before a replay proved the outcome, or that the proved outcome aged out.
   */
  resolveOperation?: (operationId: bigint, options?: SendCommandOptions) => Promise<void>,
  /**
   * Releases a retained lane without asserting that the operation did not commit.
   * A replay that is already running keeps the lane until it ends, and the
   * client keeps the outcome that it proves.
   */
  abandonOperation?: (operationId: bigint) => void,
  partitionCount?: (streamId: Id, topicId: Id, options: SendCommandOptions) => Promise<number>,
  /**
   * Groups partitions of a topic by their primary, from the cached routes,
   * so a partition reader can keep one fetch in flight per group.
   */
  readinessGroups?: (streamId: Id, topicId: Id, partitions: number[], options?: SendCommandOptions) =>
    Promise<number[][]>,
  /**
   * The partitions of a topic of `count` that a balanced send prefers: those
   * whose primary is in the rack of the client, and those whose primary it
   * has not seen yet. Empty when every partition is as good as another.
   */
  balancedPartitions?: (streamId: Id, topicId: Id, count: number, options?: SendCommandOptions) =>
    Promise<number[]>,
  /**
   * A generation of the nodes that read the partitions of a topic, which
   * moves when one of them may have changed without a refusal, as when a
   * partition leaves the in-sync replicas in the rack of the client. A reader
   * groups its partitions again when it moves. Constant without a rack.
   */
  destinationsGeneration?: (streamId: Id, topicId: Id) => number,
  /** The transport and the address of the node that the client talks to */
  connectionInfo?: () => ConnectionInfo,
  /** Dials now, unless the client is signed in */
  connect?: (options?: SendCommandOptions) => Promise<void>,
  /** Closes every link and ends the session, and keeps the client */
  disconnect?: () => void,
  /** Destroys the connection. Socket closure is reported through `end`. */
  destroy: () => void,
  /** Resolves once every socket has closed after `destroy()`. A wrapper exposes it so that callers can wait. */
  readonly ended?: Promise<void>,
  /** Tracks one facade operation across multiple command submissions. */
  hold?: () => () => void,
  /** Registers an event listener */
  on: {
    (ev: 'session', cb: (change: SessionChange) => void): void,
    (ev: string, cb: (e?: unknown) => void): void
  }
  /** Registers a one-time event listener */
  once: {
    (ev: 'session', cb: (change: SessionChange) => void): void,
    (ev: string, cb: (e?: unknown) => void): void
  }
  /** Removes an event listener */
  off?: {
    (ev: 'session', cb: (change: SessionChange) => void): void,
    (ev: string, cb: (e?: unknown) => void): void
  }
  /** Returns the underlying readable stream */
  getReadStream: () => Readable
}

/** The transport and the address of the node that a client talks to. */
export type ConnectionInfo = {
  /** `tcp`, also over TLS, as the Rust SDK names the transport */
  protocol: 'tcp',
  /**
   * `host:port` of the metadata primary once the roster of the session names
   * it, else the configured endpoint
   */
  serverAddress: string
};

/**
 * Function type that provides a RawClient instance.
 * Used for dependency injection.
 */
export type ClientProvider = () => Promise<RawClient>;

/**
 * Available transport protocols for connecting to the Iggy server.
 */
export const Transports = ['TCP', 'TLS' /**, 'QUIC' */] as const;

/**
 * Transport protocol type.
 * Currently supports 'TCP' and 'TLS'.
 */
export type TransportType = typeof Transports[number];

/**
 * Configuration options for automatic reconnection.
 */
export type ReconnectOption = {
  /** Whether automatic reconnection is enabled */
  enabled: boolean,
  /**
   * Initial reconnect delay in milliseconds. Each replica uses exponential
   * backoff capped at 10 seconds with jitter.
   */
  interval: number,
  /**
   * Maximum retries per replica after the first attempt. Bootstrap retries
   * sweep the configured seed and remembered endpoints. The budget limits one
   * reconnect burst: while the client stays signed in, each heartbeat restarts
   * a replica link that used its budget, with a fresh budget.
   */
  maxRetries: number
}

/**
 * Union type for transport-specific connection options.
 */
export type TransportOption = TcpOption | TlsOption;

/**
 * Token-based authentication credentials.
 */
export type TokenCredentials = {
  /** Authentication token */
  token: string
}

/**
 * Username/password authentication credentials.
 */
export type PasswordCredentials = {
  /** Username for authentication */
  username: string,
  /** Password for authentication */
  password: string
}

/**
 * Union type for client authentication credentials.
 * Supports either token-based or password-based authentication.
 */
export type ClientCredentials = TokenCredentials | PasswordCredentials;

/**
 * Legacy logical-client count. Replica links are managed independently.
 */
export type PoolSizeOption = {
  /** Minimum logical clients. Normalized to one */
  min?: number,
  /** Maximum logical clients. Only one is supported */
  max?: number
}

/**
 * Client configuration or a connection string such as
 * `iggy://username:password@host:port`.
 */
export type ClientConfigOrString = ClientConfig | string;

/**
 * Complete client configuration for connecting to the Iggy server.
 */
export type ClientConfig = {
  /** Transport protocol to use (TCP or TLS) */
  transport: TransportType,
  /** Transport-specific connection options */
  options: TransportOption,
  /** Authentication credentials */
  credentials: ClientCredentials,
  /** Legacy logical-client count. Does not limit replica links. */
  poolSize?: PoolSizeOption,
  /** Automatic reconnection configuration */
  reconnect?: ReconnectOption,
  /**
   * Interval for sending heartbeat pings, in milliseconds. Each heartbeat also
   * restarts replica links that used their reconnect budget. 0 disables both.
   */
  heartbeatInterval?: number,
  /** Maximum accepted response frame size in bytes */
  maxResponseFrameSize?: number,
  /** Maximum active plus retained mutations across this client. Default: 256. */
  maxPendingOperations?: number,
  /** Frozen mutation headers and bodies, including retained and writer-owned bytes. Default: 64 MiB. */
  maxPendingOperationBytes?: number,
  /**
   * The rack or zone of the client, none by default. A client with a rack
   * reads a fetch from an in-sync replica in its rack when one serves every
   * partition of the fetch, and its balanced sends prefer the partitions
   * whose primary is in its rack. `pollMessages`, consumer group reads and a
   * fetch that commits or starts at the stored offset stay on the primary.
   * Must not be empty.
   */
  clientRack?: string
}
