# Kafka authentication and Iggy identity

Status: implemented. Answers [#3549](https://github.com/apache/iggy/issues/3549), and
[#4510](https://github.com/apache/iggy/issues/4510) for the transport: a `SASL_SSL` listener
encrypts the Kafka hop and `IGGY_KAFKA_IGGY_TLS_ENABLED` the Iggy hop, so PLAIN leaves the trusted
network only inside TLS (see [Transport security](#transport-security)). A client certificate on an
`SSL` listener names a principal too (see [Client certificates](#client-certificates)). The
mechanism choice below is forced by how Iggy stores credentials, not preferred.

## Decision

Five parts.

**Mechanism: SASL/PLAIN only.** SCRAM cannot be implemented against Iggy's credential store at all, and
nothing else in Kafka's mechanism set maps without new server-side storage.

**Credentials pass straight through.** The username and password a Kafka client sends in its PLAIN payload
are an Iggy username and password. The gateway forwards them to a login and keeps no credential store and
no mapping table of its own. An Iggy account is created for each Kafka principal, and the Iggy server stays
the only place a credential is defined or verified.

**Identity: one Iggy user per Kafka principal.** Not one shared account for everyone. The first
connection of a user verifies its credentials against Iggy. A later connection with the same credentials
reuses that verification while Iggy's change log shows no change of the user. See
[Verification and the credential cache](#verification-and-the-credential-cache).

**Authorization is meant to stay in Iggy.** The gateway will not implement its own ACL model. The intent is
to carry the authenticated Iggy identity onto the data plane and let the server's existing permission checks
decide what it can do. That is later work: today the verified client signs out and shuts down as soon as the credential
clears, and nothing carries the principal past authentication.

**A client certificate is an identity too, with the same reach.** On an `SSL` listener that verifies client
certificates, the subject maps to an Iggy username through Kafka's `ssl.principal.mapping.rules` and the
gateway confirms the user exists. Nothing is logged into on the client's behalf, since Iggy's own transports
take no certificate ([#3930](https://github.com/apache/iggy/issues/3930)); the principal gates admission and
answers `DescribeAcls`, exactly as a SASL one does, and acting as it on the data plane is the same later work.

## Why SCRAM is out

Iggy stores exactly one credential per user, an Argon2id PHC string (`core/metadata/src/stm/user.rs:82`,
hashed at `core/server_common/src/crypto.rs:30`, verified at `core/server/src/dispatch/session_ops.rs:126`).

SCRAM-SHA-256 and SCRAM-SHA-512 require the server to hold `StoredKey` and `ServerKey`, both derived from
`PBKDF2(password, salt, iterations)`, and to send the salt and iteration count to the client in the
server-first message. None of that is derivable from an Argon2 hash, and the stored hash is never exposed
through any API. There is no second credential column and no per-mechanism credential table anywhere in
the tree.

Supporting SCRAM therefore means a new replicated credential table plus derivation at user-creation time,
which is a change to Iggy's own wire format and state machine. That is a product decision and does not
belong to this gateway.

SASL/OAUTHBEARER is the one other candidate, because a bearer token maps onto an Iggy personal access
token, which is verified by a BLAKE3 hash lookup (`core/common/src/utils/hash.rs:25`) rather than Argon2.
It is out of scope here and worth revisiting, since it avoids putting a password on the wire.

## Why not one Iggy session per Kafka connection

The obvious reading of "one-to-one user mapping" is one authenticated Iggy connection behind every Kafka
connection. The cost rules it out.

| Per login | Cost |
| ----------- | ------ |
| Argon2id verify, run inline on the shard thread | 19 MiB, t=2, p=1 |
| Replicated VSR `Register` | one consensus commit |
| Leader settlement round trip, plus a second login if it redirects | one or two round trips |
| Session slots, cluster-wide across all transports | 8192, and a full table refuses new logins |

The Argon2 verify runs on the shard's compio runtime, which has no blocking pool. A burst of Kafka
connections therefore stalls that shard's entire request loop, including produce and fetch traffic that has
nothing to do with authentication. The 8192 ceiling (`[metadata] clients_table_max`, `core/consensus/src/impls.rs:275`) is cluster-wide.
So connection churn on the Kafka side turns directly into session-table pressure on the Iggy side.

## Why not a shared service account

The other option in the issue is authenticating every Kafka client against one `kafka-bridge` account. It
removes the cost above and creates a worse problem: every Kafka client would reach Iggy as the same
privileged principal, so Iggy's own permission model could no longer distinguish them. The gateway would
have to carry an ACL model of its own, and become the only thing standing between any authenticated Kafka
client and every stream the bridge account can reach.

That is a larger security surface than the one it removes.

## Verification and the credential cache

A Kafka principal is the SASL `authcid`. The gateway verifies the presented credentials by logging into
Iggy with them. The gateway reaches Iggy over the binary TCP transport only, so there is no way to check a
password without a full session. One verification costs one Argon2 verify on an Iggy shard thread, one
replicated `Register` and one replicated `Logout`. In a cluster, a login that Iggy refuses costs one or two
more Argon2 verifies, each on another node, see [Error mapping](#error-mapping).

With a verification on every connection, the login rate follows the connection rate. A Kafka client opens
several connections to each broker, and it opens new ones after a timeout. In one deployment, about 100
franz-go clients filled the metadata prepare queue of Iggy: 32 operations in flight and 64 waiting. Iggy then
refused the logins with `metadata prepare queue is full`, the clients timed out, reconnected and logged in
again. The SDK also sends a login that Iggy refused for such a transient reason again. It waits a random
time below a ceiling that starts at 50 ms and doubles up to 1 s, and each attempt costs another Argon2
verify.

So `CachedAuthenticator` (`src/auth/credential_cache.rs`) sits in front of the Iggy login. The first
connection of a user logs in to Iggy. A later connection with the same username and password gets the
principal of that login, while all of these hold:

- The bridge follows Iggy's metadata change log: a read that reached the end of the log started less than
  2 s ago. The bridge reads the log every 250 ms. A password change, a revoke, a rename or a permission
  change of the user then shows on the `PermissionBoard` within 2 s. The replication lag of the node that
  the bridge reads adds to that.
- The bridge found no gap in the log since the login, and did not stop reading the log. A gap is a part of
  the log that the bridge cannot read, for example once Iggy no longer holds the changes after the bridge's
  position. A gap can hide a password change, so no login from before it answers another. Nor does a login
  that started before the bridge read the current state after the gap.
- The board shows no change of the user since the login.
- The login is younger than `IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS`, 300 s by default. `0` turns the
  cache off.

The cache checks these conditions again after the Argon2 verify, since the board can change while the
verify runs. Otherwise the connection logs in to Iggy. While the board follows the log, connections of one
user that find no login wait for one Iggy login instead of starting one each. The connection whose login
Iggy accepted gets its answer at once. The others wait until the cache keeps the hash of that login, and
then reuse the login. Without the log, each connection logs in to Iggy at once, as without the cache, and
the cache keeps no new login.

A connection that the cache admitted closes at its next request while the bridge does not follow the log,
with the cause `reauthentication_required`. That is the case once the last read that reached the end of the
log started 2 s ago. For example, the node that the bridge reads answers behind the bridge's position, or
the reads time out. A password change can then wait unread in the log. The connection also closes once the
bridge finds a gap or stops reading the log. It does not wait for the read of the current state, which can
fail or never come.

The client then signs in again. Until the bridge follows the log again, each of these sign-ins goes to Iggy
and waits at the gate below. After a gap, the cache answers no login from before the gap, so the first
sign-in of each user goes to Iggy. A connection whose password Iggy checked stays open. A gap is rare. By
default, Iggy keeps the last 65,536 changes of users and resources (`[metadata] change_log_resource_capacity`),
and sessions do not count against them.

The cache holds at most 4096 users. It drops each login that is older than the lifetime, and each user
without a login that no connection uses: at the first SASL login after each lifetime, with or without the
log, and at a login that finds the cache full. A login in progress keeps its user in the cache, but not the
old hash of that user. So the hash of a deleted user goes at the first login after two lifetimes at the
latest. A login that read the hash before that keeps it until the login ends.

An earlier revision of this document rejected two caches, and this one is neither:

- A cache keyed on the username alone lets a second connection present any password for a principal
  already seen. Here, the presented password must match the hash of the login that the cache keeps. A
  different password goes to Iggy, which decides.
- A cache keyed on something password-equivalent puts every password at risk in a memory dump. Here, the
  cache keeps an Argon2id hash with a random salt and Iggy's parameters, the same thing that Iggy keeps on
  disk. Nothing in it logs in to Iggy, and guessing a password from it costs what guessing one from Iggy's
  own state costs.

A reused login costs one Argon2 verify on the gateway, in Tokio's blocking pool, and nothing on Iggy. While
the board follows the log, a login that fails also costs one Argon2 verify on the gateway: against the
login that the cache keeps, or else against a fixed decoy hash. So the time of a refusal does not tell
whether the cache holds the user. Iggy runs the same decoy verify for a username that it does not know. At
most `IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS` Argon2 jobs of the cache run at once, the hashes of new
logins and the decoy verifies included. A job keeps its place until it ends, also after its check timed
out. The cache does not hash a login that can answer nothing, for example one whose Iggy login took longer
than the lifetime. A connection that the cache answers follows the change log from the revision before the
first login. So a change of the user during that login still reaches it.

The Iggy sign-ins of a gateway also wait at one gate: the credential check, the clients of the bridge and
the Produce sessions. The gate counts dials. A dial signs in to the first node that answers. On each
gateway, at most 4 dials run at once. Each dial keeps its place for 50 ms at least, also after its caller
stops waiting. So at most 80 dials start in a second. The bridge's clients sign in at their first call. At
the start of the traffic, those calls come together. Iggy can see more sign-ins than the gate starts:

- One dial can try several nodes, one after the other, until one answers. The credential check asks a second
  node when the first one refuses.
- The SDK sends a sign-in again inside its dial when Iggy refused it for a transient reason, such as a full
  prepare queue. Before each attempt, it waits a random time between zero and a ceiling. The ceiling starts
  at 50 ms and doubles with each attempt, up to 1 s. So an attempt can follow the one before at once. Each
  attempt costs another Argon2 verify on Iggy. A refusal of the credentials ends the dial.
- The SDK signs a client in again by itself once Iggy ended its session, for example after the gateway
  lost every node for longer than the session timeout, 36 s by default. The gateway does not see that
  sign-in.
- The reach probe of `/ready` dials every known node at once while it has no client, so that a node that
  does not answer delays no other.

`IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS` bounds the credential checks that run at once. A check that
the cache answers costs one Argon2 verify on the gateway, with about 19 MiB of memory. A check that goes
to Iggy also waits at the gate, so a value above 4 adds no Iggy dials.

One consequence remains:

- **Nothing holds the verified session.** The connection that proved a credential signs out at once.
  Produce and Fetch act as the bridge's Iggy user for every client. A data client per principal needs
  pooling, a separate question from how credentials are verified. Pooling is gateway-side code over the
  public SDK and needs no SDK change.

If the login cost still hurts, the lever is below.

### Personal access tokens, if login cost becomes a problem

Not part of the baseline. The gateway logs in with the username and password the Kafka client presented,
and that is the whole credential path. This section records why a token is the lever to reach for if the
login rate turns out to hurt, and what it costs to pull.

Argon2 is the expensive half of a login and the only half that runs inline on a shard thread with no
blocking pool. A token login replaces it with a hash lookup. The replicated `Register` is unchanged either
way, so tokens buy server CPU, not consensus, and only under churn: a cached client that stays connected
pays neither.

Minting is self-scoped, so a token can only be created for a principal while authenticated as that
principal. First contact therefore always pays the password path regardless, and a token would pay off only
afterwards, on internal SDK reconnects, pool growth and cache repopulation. Credentials also cannot be
swapped on a live client, so a token would apply to the next client built for that principal, never the one
that minted it.

What makes it a real cost rather than a free optimisation: the raw token is returned exactly once and is
never retrievable, so a restarted gateway cannot recover what it minted and must delete before creating
again, handling `PersonalAccessTokenAlreadyExists` (51). Names have to be instance-scoped or two gateways
fight over one token. A user holds at most `max_tokens_per_user` tokens, 100 by default
(`core/server/config.toml:305`), and tokens leaked by instances that never cleaned up count against that.
The gateway would also be holding bearer credentials carrying the full rights of their users with no scope
narrowing, in memory, for every principal it has seen.

Measure the login rate before taking any of that on.

## Handshake

Per connection, with SASL enabled. Only ApiVersions and SaslHandshake are legal before authentication.

| State | Input | Action |
| ------- | ------- | -------- |
| `AwaitHandshake` | ApiVersions (18) | answer, stay |
| | SaslHandshake (17) v1, supported mechanism | answer `error_code` 0, go to `AwaitToken` |
| | SaslHandshake (17) v0, supported mechanism | answer `error_code` 0, go to `AwaitRawToken` |
| | SaslHandshake (17) v0 or v1, unknown mechanism | answer 33 with the mechanism list, then close |
| | anything else | answer 34 shaped for that API, then close |
| `AwaitToken` | SaslAuthenticate (36), credentials valid | answer 0, empty `auth_bytes`, go to `Authenticated` |
| | SaslAuthenticate (36), credentials rejected | answer 58 with a generic message, then close |
| | anything else | answer 34, then close |
| `AwaitRawToken` | bare PLAIN token, credentials valid | send the empty server token in a length-prefixed frame (four zero bytes), go to `Authenticated` |
| | bare token rejected, malformed or longer than 4096 bytes | close without an answer |
| `Authenticated` | any supported API, including ApiVersions again | serve |
| `AwaitHandshake` | ApiVersions past the allowance | answer 34, then close (two are allowed: the one a real broker allows, plus the KIP-511 downgrade retry) |
| | SaslHandshake above v1 | close, no schema exists at that version |
| `AwaitToken` | SaslAuthenticate above the advertised ceiling | close, no schema exists at that version |
| any | Metadata or Produce while unauthenticated | close with no body (no error field, and acks=0 forbids one) |
| | SaslHandshake or SaslAuthenticate | answer 34, keep the connection |

Notes that decide the implementation.

- **Handshake v0 and v1.** The handshake version selects the token framing (KIP-152). After v0, the next
  frame is the bare token, with no request header. The connection loop reads it before it parses a header,
  and caps it at 4096 bytes. A bare token has no answer that can carry an error, so every failure closes
  the connection, as on a Kafka broker. kafka-python 2.0.2, Sarama up to 1.40.1 and aiokafka up to 0.12
  send v0.
- **`session_lifetime_ms` is 0.** No KIP-368 re-authentication, which keeps mid-connection identity change
  out of scope. That matters beyond convenience, see the re-authentication note below.
- **ApiVersions is answered twice.** The Java client sends it once before the handshake and again after
  authenticating, so it must stay legal in both states.
- **The pre-authentication allowance counts answers, not successes.** A refusal a client may retry at a
  lower version is one it may also repeat, and every frame resets the pre-authentication deadline, so
  spending the allowance only on a usable answer leaves the connection unbounded.
- **Produce with `acks=0` stays silent.** Answering an unauthenticated fire-and-forget produce desyncs the
  client's correlation stream, so that case closes without writing. The existing rationale in
  `protocol/api.rs` applies unchanged.
- **Pre-authentication deadline.** An unauthenticated connection holds a `max_connections` permit, so it
  gets `IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS` between frames rather than the ten-minute idle timeout.

## Error mapping

At authentication time a rejected credential becomes `SASL_AUTHENTICATION_FAILED` (58) with a generic
message. An Iggy that cannot be reached, an overloaded gateway, or a peer still inside the delay a previous
rejection earned, closes the connection without a body instead: Kafka clients treat 58 as fatal and raise it to the application, so borrowing it for a transient
condition turns a blip into a permanent failure for credentials that were always correct. A close reads as
a transport failure, which is retriable, and still says nothing about whether the account exists. Iggy's login path already runs a dummy hash for unknown users to avoid a user-enumeration oracle,
so the gateway must not reintroduce one by distinguishing unknown user from wrong password in the message
or by returning early.

In a cluster, one refusal is not enough for a 58. A node that is behind the others does not know a new user
or a new password yet, and it refuses that login like a wrong password. So the credential check asks the
other nodes of the roster in turn, until a second node refuses the login too. The first of them is the
metadata primary, because it knows every user. If the primary itself refused, a second node still has to
confirm it: the bridge reads the roster once a minute, so the primary of the last roster can be a node that
lost this role and is now behind.

| The other nodes | Answer to the client |
| --------------- | -------------------- |
| one accepts the login | the login succeeds |
| one refuses the login too | 58 |
| none of them accepts or refuses it | the connection closes without a body |

Each of these nodes gets the login once, and together they have 2 s to answer. A node that does not answer in
its share of that time decides nothing. A node that cannot tell decides nothing either. That is the case for
a node that cannot register a session at the moment, and for most nodes when Iggy uses an external
authentication service: only the metadata primary asks that service about a user that Iggy does not know. So
with such a service, a wrong password of that user gets no 58, and the client tries again.

A load balancer, or another name of a node, can be the configured Iggy address. If the roster does not list
that address, any node of the roster can be behind it. Then its refusal does not count, and two nodes of the
roster have to refuse the login. If the gateway can dial fewer than two nodes of the roster, no login gets a
58. In a cluster of one node, the first refusal decides.

The limit for failed logins of an address comes before all these checks. A refusal that no second node
confirms counts against this limit too. If it did not, a client could guess passwords without a delay while a
node is down.

### Permission checks

Before these requests, the gateway checks what Iggy grants the principal of the connection:

| Request | What the principal needs in Iggy | Refusal |
| ------- | -------------------------------- | ------- |
| `CreateTopics`, `DeleteTopics`, `CreatePartitions`, and a missing topic that a `Metadata` request asks for | a global `manage_topics` or `manage_streams` | 29 for each topic |
| `AlterConfigs`, `IncrementalAlterConfigs` | the same | 29, 30 or 31, by the type of the resource ([`CONFIGS.md`](CONFIGS.md#authorization)) |
| `DeleteGroups`, `OffsetDelete` | the same | 30 |
| `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` | a read or manage permission on topics or streams: global, on one stream or on one topic | 30 |
| `OffsetCommit` | the same, and one that covers the topic of each partition | 30 for each partition |
| `DescribeGroups` | the same as `JoinGroup`, or a global `read_servers` or `manage_servers` | 30 for each group |
| `ListGroups` | the same as `DescribeGroups` | an empty list |
| `DescribeLogDirs` | a global `read_servers` or `manage_servers` | no log directories, with 31 from version 3 |

The codes are `TOPIC_AUTHORIZATION_FAILED` (29), `GROUP_AUTHORIZATION_FAILED` (30) and
`CLUSTER_AUTHORIZATION_FAILED` (31). Kafka clients do not retry them.

The gateway serves every other request without a check of the principal. `Produce`, `Fetch` and
`OffsetFetch` are such requests, and run as the bridge's Iggy user
([#4518](https://github.com/apache/iggy/issues/4518)).

`ANONYMOUS` holds no permissions, so the gateway refuses it each request that needs `manage_topics` or
`manage_streams`. It can use every consumer group, commit offsets and read the log directories. A gateway
whose listeners all name nobody checks no request.

If the gateway did not read the permissions at the login, it refuses the requests of the table too. Some
answers differ, because a client gives up after a refusal:

- `JoinGroup`, `Heartbeat`, `LeaveGroup`, `DescribeGroups`, `ListGroups` and `OffsetCommit` answer
  `COORDINATOR_LOAD_IN_PROGRESS` (14) while the gateway follows Iggy's metadata change log. The log
  shows the permissions within about a second.
- `SyncGroup` answers `REBALANCE_IN_PROGRESS` (27) in the same case, and the member joins again. The
  Java consumer throws an exception when `SyncGroup` answers 14.
- A missing topic in `Metadata` answers `UNKNOWN_TOPIC_OR_PARTITION` (3).

`DeleteGroups` and `OffsetDelete` need the global `manage_topics` or `manage_streams`, so they answer 30
in this case too.

A refusal of Iggy itself is another case. Iggy reports each missing permission as `IggyError::Unauthorized`
(41). The calls of the gateway run as the bridge's user, so this error is about that user and not about the
principal. `bridge/error.rs` maps it to 29, which `OffsetDelete` answers for each partition too. Two
requests answer it in their own way:

- `DeleteGroups` answers 30 for the group.
- `DescribeLogDirs` leaves out a topic that the bridge user may not read. If Iggy refuses the list of
  topics, it answers 56 for the log directory.

Once requests run as the principal, the gateway must pick the code by the operation. The error of Iggy does
not tell a topic, a group and the cluster apart.

Iggy's data-plane permission checks read the local shard's view, so a permission revocation is visible on
the control plane immediately and on the data plane only after that shard applies it. Say so in the README
rather than leaving an operator to discover it.

## Transport security

SASL/PLAIN puts the password in the clear on the wire, and so does Iggy's own login. Both hops need TLS,
and the two are configured independently because they protect different hops.

**The Kafka hop** is a listener's security protocol. The gateway binds one listener per protocol, the way
Kafka's `listeners` does (`IGGY_KAFKA_LISTENERS`), and `SASL_SSL` is the one for PLAIN outside a trusted
network. TLS is rustls, one certificate for every `SSL` and `SASL_SSL` listener
(`IGGY_KAFKA_TLS_CERT_FILE`, `IGGY_KAFKA_TLS_KEY_FILE`), re-read on an interval so a rotation goes live
without a restart. Each listener advertises its own address, so a client on the TLS port is never
pointed at the plaintext one. A `SASL_PLAINTEXT` listener still exists for trusted networks, and the
gateway warns at startup that it carries the password in the clear.

**The Iggy hop** is `IGGY_KAFKA_IGGY_TLS_ENABLED` and its companions. They cover every connection the
gateway makes to Iggy: the credential check's and the bridge's, which carries `IGGY_KAFKA_IGGY_PASSWORD`.
They are what make SASL usable against a TLS-only Iggy server at all, where every verification would
otherwise fail as unreachable, and are refused while nothing dials Iggy.

Two limits worth recording. Iggy's own transports take no client certificate
([#3930](https://github.com/apache/iggy/issues/3930)), so a certificate identity on the Kafka side is
verified by the gateway and looked up through the bridge's session rather than presented to Iggy. And an
Iggy password is capped at 100 bytes with a `u8` length prefix on the wire
(`core/common/src/http/users/defaults.rs:20`), so a Kafka client with a longer PLAIN secret is rejected.

## Client certificates

`IGGY_KAFKA_TLS_CLIENT_AUTH` is Kafka's `ssl.client.auth`: `none`, `requested` or `required`. It applies
to `SSL` listeners, which verify the client certificate against `IGGY_KAFKA_TLS_CLIENT_CA_FILE` during the
handshake, and is refused when no `SSL` listener exists.

A `SASL_SSL` listener never asks for a client certificate. Kafka applies `ssl.client.auth` to a
`SASL_SSL` listener only when that listener overrides it, and leaves it at `none` otherwise; SASL names
the principal there. A deployment that wants certificate identities uses `SSL`.

On an `SSL` listener the certificate names the principal, in three steps the connection takes before its
first frame:

1. **Render the subject** the way Java's `X500Principal.getName()` does, RFC 2253 with the most specific
   RDN first and no spaces: `CN=alice,OU=eng,O=Example`. Operators write mapping rules against Java's
   rendering, so the gateway follows JDK 11 to 21's `AVA.toRFC2253String`: its keyword set, its escaping
   (NUL as `\00`), Latin-1 for `PrintableString`, `IA5String` and `GeneralString`, and hex for the string
   types Java does not decode, `UniversalString` among them. Malformed UTF-8 or BMP values are the one case
   not checked against Java.
2. **Map it** through `IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES`, Kafka's `ssl.principal.mapping.rules`
   syntax: `RULE:pattern/replacement/[LU]` applies when the pattern matches the whole subject, `DEFAULT`
   keeps it, the first match wins, and a subject no rule matches closes the connection with the subject in
   the log at `warn`. The default is `DEFAULT`. Iggy only requires a username of 3 to 50 characters, but a
   raw subject is usually longer than that and is rarely the name the operator created, so a deployment
   sets at least one rule. A replacement with a bare `$`, or a `${name}` with no such named group, is
   refused at startup, where Kafka would fail the first handshake it applies to. One that names a group
   the pattern lacks is refused too, which is stricter than Kafka: a broker writes it literally, so
   `RULE:^CN=(.*)$/$2/` maps to `$2`. The reverse case, `/$1\$2/`, makes Kafka throw while the gateway
   maps `alice` to `alice$2`, which is harmless because that Iggy user must still exist. The replacement is applied as Java's `replaceAll`, to every match in the subject, so
   `RULE:(.*)/$1@x/` maps `alice` to `alice@x@x` as it does on a broker. Patterns are the subset of
   Java's regex syntax whose meaning the gateway can reproduce: `\d \s \w` and their negations match
   ASCII only, and `.` outside `(?s)` stops at `\r`, U+0085, U+2028 and U+2029 as well as `\n`, both as
   in Java. Rust would read them over Unicode, so a CA-signed `CN=\u212Aafka` (Kelvin sign) would match
   `\w+` and lowercase to `kafka`. Case-insensitive matching (`(?i)`), the `u` and `U` flags, `\p{..}`
   and `\P{..}`, POSIX classes such as `[[:alpha:]]`, word boundaries (`\b`, `\B`), the `m`, `x` and
   `R` flags, `\v`, a quantifier directly after another (`.*+`, possessive in Java) and the `--` and
   `~~` class operations are refused at startup with the construct named: each has no faithful
   translation. Non-ASCII names still map, so
   `CN=Zoë` under `RULE:^CN=([^,]+).*$/$1/` maps to `Zoë` as on a broker.
3. **Look the name up** through the bridge's own session. The user must exist and be active, or the
   connection is closed after the handshake with the name in the log at `warn`: a certificate the CA signed
   for an account that does not exist is a provisioning mistake, not something the client can correct. The
   bridge is therefore required for certificate identities, and its Iggy user needs `read_users`. A failed
   lookup, including one refused for want of that permission, closes the connection too and never admits
   the name unchecked.

With `requested`, a client that presents no certificate is Kafka's `ANONYMOUS` principal, which holds no
permissions: `DescribeAcls` describes it as holding nothing, and `CreateTopics`, `DeleteTopics`,
`CreatePartitions`, `AlterConfigs`, `IncrementalAlterConfigs`, `DeleteGroups`, `OffsetDelete` and the auto topic creation a `Metadata` request asks for, which need a global
`manage_topics` or `manage_streams`, are refused. The gateway serves its other requests, also those that
need a read permission from a user that signed in ([Permission checks](#permission-checks)). With
`required`, rustls fails the handshake instead.

The same holds on every listener that names nobody once any listener names principals: a `PLAINTEXT`
listener beside a `SASL_SSL` or mTLS one serves `ANONYMOUS`, so the requests that need `manage_topics` are
refused there too. Only a gateway whose listeners all name nobody leaves those requests ungated.

The principal a certificate yields is the same `AuthenticatedPrincipal` a SASL login yields, with its
permissions read at admission. It is a snapshot. Unlike a SASL login, it is read again for each
connection, because the credential cache answers SASL logins only. The Iggy node that answers the read can
be behind the others. So the connection compares the permissions with the metadata change log, once the
gateway read that log after the lookup.
Nothing acts as it on the data plane yet ([#4518](https://github.com/apache/iggy/issues/4518)).

The snapshot follows Iggy's metadata change log when the bridge's Iggy user can read it, which needs root
or the global `manage_servers` permission. A connection then takes each permission change of its user
within about a second, and closes once its user is deleted or deactivated.
[`ACL_MAPPING.md`](ACL_MAPPING.md#staleness) has the detail. Without that permission, the snapshot holds
until the connection closes.

## Re-authentication

Iggy's only correct re-authentication is logout followed by login, which drops and re-mints the VSR session.
Sending a login on a still-bound connection takes a replay branch that verifies the new credentials and
returns the new user id to the caller while leaving the server bound to the previous user
(`core/server/src/dispatch/session_ops.rs:232`). Building Kafka re-authentication on that would silently
cross identities.

Returning `session_lifetime_ms` of 0 avoids the question entirely for now. Whoever implements KIP-368 later
has to resolve it first.

## Out of scope

- SCRAM-SHA-256 and SCRAM-SHA-512, blocked on credential storage that does not exist.
- SASL/OAUTHBEARER and GSSAPI.
- Presenting a client certificate to Iggy's own transports, which take none
  ([#3930](https://github.com/apache/iggy/issues/3930)); the gateway verifies it and looks the user up
  instead.
- Authorization of the data plane. `Produce`, `Fetch` and `OffsetFetch` run as the bridge's Iggy user, so
  every client that signs in reads and writes what that user can.
  [Permission checks](#permission-checks) lists the requests that the gateway does check.
- `CreateAcls` and `DeleteAcls`. An operator changes the permissions in Iggy, and `DescribeAcls` shows them.
- KIP-368 re-authentication.

## Open questions

1. **Who creates the Iggy accounts?** Each Kafka principal needs an Iggy user, since its credentials are
   the ones the Kafka client sends. An operator can create them with the existing user API
   (`core/common/src/traits/user_client.rs:38`), or the gateway can provision on first SASL login, which
   needs the `manage_users` permission and means the gateway holds a credential that can create users.
   Auto-provisioning also cannot work here: the gateway only ever sees a password it cannot validate
   against anything until a user already exists, so provisioning would accept any credential as a new
   account. Default: an operator creates the accounts, and the gateway only consumes them.
2. **What happens when SASL is enabled on a gateway that already serves unauthenticated clients?** Enabling
   it breaks every existing client at once, since the version advertisement changes. Default: SASL is
   off unless configured, and the two SASL keys are not advertised when it is off.

## References

- Scope and phases: [`SCOPE.md`](SCOPE.md)
- Record mapping: [`BRIDGE_MAPPING.md`](BRIDGE_MAPPING.md)
- Credential storage: `core/metadata/src/stm/user.rs`, `core/server_common/src/crypto.rs`
- Login and session binding: `core/server/src/dispatch/session_ops.rs`, `core/server/src/session_manager.rs`
- Permissions: `core/common/src/types/permissions/`, `core/metadata/src/permissioner/`
- Listener and dispatch: `gateways/kafka/src/server.rs`, `gateways/kafka/src/protocol/api.rs`
