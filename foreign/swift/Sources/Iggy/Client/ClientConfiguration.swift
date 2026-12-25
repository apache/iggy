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

/// Credentials a client signs in with.
public enum Credentials: Sendable, Hashable {
    case usernamePassword(username: String, password: String)
    case personalAccessToken(String)
}

extension Credentials: CustomStringConvertible {
    /// Never includes the secret.
    public var description: String {
        switch self {
        case .usernamePassword(let username, _): "username \(username)"
        case .personalAccessToken: "a personal access token"
        }
    }
}

/// How the client reconnects after losing its connection.
public struct ReconnectionOptions: Sendable, Hashable {
    /// Whether to reconnect at all. Off, a dropped connection fails the
    /// request that hit it and every later one until `connect()` is called.
    public var enabled: Bool
    /// How many more rounds over the known endpoints to attempt after the
    /// first one fails; nil means forever, and zero still makes one round.
    public var maxRetries: UInt32?
    /// Pause between rounds.
    public var interval: Duration
    /// Grace period after a successful connection before redialing the same
    /// endpoint, so a flapping server is not hammered.
    public var reestablishAfter: Duration

    public init(enabled: Bool = true, maxRetries: UInt32? = nil, interval: Duration = .seconds(1), reestablishAfter: Duration = .seconds(5)) {
        self.enabled = enabled
        self.maxRetries = maxRetries
        self.interval = interval
        self.reestablishAfter = reestablishAfter
    }
}

/// Limits of the replicated writes that a client holds at once, as
/// `PendingOperationsConfig` in the Rust SDK: the writes in flight and the
/// writes with an unknown outcome that the client keeps for a resolution. A
/// write takes its place before it takes a request id. It waits for room
/// until its deadline and then fails with
/// ``IggyErrorCode/transientNotAccepted``. A write whose frame is larger than
/// ``maxBytes`` fails at once with ``IggyErrorCode/invalidSizeBytes``. An
/// offset store or delete takes no place, as the client does not keep one.
public struct PendingOperationsOptions: Sendable, Hashable {
    /// How many writes the client holds at once. A value below 1 counts as 1.
    public var maxOperations: Int
    /// How many bytes their frames take, each a 256-byte header and its body.
    /// A useful limit fits the largest write. A value below 1 counts as 1.
    public var maxBytes: Int

    public init(maxOperations: Int = 256, maxBytes: Int = 64 * 1024 * 1024) {
        self.maxOperations = maxOperations
        self.maxBytes = maxBytes
    }
}

/// Configuration of a TCP client.
///
/// ```swift
/// var configuration = ClientConfiguration(address: "localhost:8090")
/// configuration.autoLogin = .usernamePassword(username: "iggy", password: "iggy")
/// configuration.tls = TLSOptions(caFile: "core/certs/iggy_ca_cert.pem", domain: "localhost")
/// ```
public struct ClientConfiguration: Sendable, Hashable {
    /// `host:port` of the server, or of any node of a cluster.
    public var address: String
    /// TLS settings; nil for plain TCP.
    public var tls: TLSOptions?
    /// Credentials to sign in with after every connection, including the
    /// ones a reconnect establishes. Once the caller signs in, a reconnect
    /// signs in as the caller did instead, and after a logout it does not
    /// sign in at all. Without credentials a reconnect cannot restore the
    /// session, so a request that hits a dropped connection fails instead
    /// of replaying.
    public var autoLogin: Credentials?
    /// How the client reconnects after losing its connection.
    public var reconnection: ReconnectionOptions
    /// Period of the ping the client sends to stay alive; the server evicts
    /// clients that miss too many. Zero turns the heartbeat off.
    public var heartbeatInterval: Duration
    /// Disables Nagle's algorithm. On by default: a request waits for its
    /// reply, and segment coalescing would hold back its last segment.
    public var noDelay: Bool
    /// Upper bound on one dial, including the TLS handshake.
    public var connectTimeout: Duration
    /// Upper bound on waiting for one reply across every replay and failover.
    /// Far beyond any healthy round trip; it only trips when the server loses
    /// the reply entirely.
    public var requestTimeout: Duration
    /// Limits of the writes in flight and of the writes with an unknown
    /// outcome that the client keeps.
    public var pendingOperations: PendingOperationsOptions
    /// The rack or zone of the client, as `client_rack` in the Rust SDK. A
    /// fetch of a single consumer that commits nothing and reads no stored
    /// offset then goes to an in-sync replica in this rack, and falls back to
    /// the primary when that read fails. `pollMessages` and every read of a
    /// consumer group stay on the primary. A balanced send prefers the
    /// partitions whose primary is in this rack. Nil reads and sends through
    /// the primaries only. A blank rack fails ``IggyClient/connect()`` with
    /// ``IggyErrorCode/invalidConfiguration``.
    public var clientRack: String?

    public init(
        address: String = "127.0.0.1:8090", tls: TLSOptions? = nil, autoLogin: Credentials? = nil,
        reconnection: ReconnectionOptions = ReconnectionOptions(), heartbeatInterval: Duration = .seconds(5),
        noDelay: Bool = true, connectTimeout: Duration = .seconds(30), requestTimeout: Duration = .seconds(30),
        pendingOperations: PendingOperationsOptions = PendingOperationsOptions(), clientRack: String? = nil
    ) {
        self.address = address
        self.tls = tls
        self.autoLogin = autoLogin
        self.reconnection = reconnection
        self.heartbeatInterval = heartbeatInterval
        self.noDelay = noDelay
        self.connectTimeout = connectTimeout
        self.requestTimeout = requestTimeout
        self.pendingOperations = pendingOperations
        self.clientRack = clientRack
    }

    /// Refuses a blank rack, which a client must not take for no rack.
    func validate() throws {
        if clientRack?.allSatisfy(\.isWhitespace) == true {
            throw IggyError(.invalidConfiguration, context: "clientRack must not be blank, nil names no rack")
        }
    }
}

/// Where the client is in its lifecycle.
public enum ClientState: Sendable, Hashable, CustomStringConvertible {
    case shutdown
    case disconnected
    case connecting
    case connected
    case authenticating
    case authenticated

    public var description: String {
        switch self {
        case .shutdown: "shutdown"
        case .disconnected: "disconnected"
        case .connecting: "connecting"
        case .connected: "connected"
        case .authenticating: "authenticating"
        case .authenticated: "authenticated"
        }
    }
}

/// Lifecycle events a client publishes through ``IggyClient/events``.
public enum DiagnosticEvent: Sendable, Hashable, CustomStringConvertible {
    case shutdown
    case disconnected
    case connected
    case signedIn
    case signedOut

    public var description: String {
        switch self {
        case .shutdown: "shutdown"
        case .disconnected: "disconnected"
        case .connected: "connected"
        case .signedIn: "signed_in"
        case .signedOut: "signed_out"
        }
    }
}
