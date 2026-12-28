# Kafka ACLs and Iggy permissions

Status: proposed. Answers the ACL half of [#3549](https://github.com/apache/iggy/issues/3549).
Depends on SASL, because every answer here is about the principal that authenticated.

## Decision

**Read only.** `DescribeAcls` (29) is implemented. `CreateAcls` (30) and `DeleteAcls` (31) are not,
and are not advertised, so they are refused the way every other unlisted key is.

**A principal can see its own permissions and nothing else.** The gateway holds no administrative
credentials, by design: a Kafka client's credentials are the only ones it ever has. Reading another
user's record needs a permission the gateway cannot supply, so a filter naming a different
principal returns an empty result rather than an error.

**Permissions are read once, at authentication.** The login that verifies the credentials also
fetches the principal's own record, and the connection keeps the result. No second session, no
stored password, one extra round trip on a path that already does one.

**Global permissions only, as wildcard bindings.** Iggy's per-stream and per-topic permissions are
not rendered. The checks the gateway makes against a principal read the same global grants. The
checks of `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `DescribeGroups`, `ListGroups` and
`OffsetCommit` also read stream and topic grants. See [What is not mapped](#what-is-not-mapped).

## Why this is worth doing before the data plane exists

Authorization cannot be *enforced* on the data plane yet. Produce and Fetch act as the bridge's Iggy
user for every client, so no read or write runs as the principal. The gateway checks a principal
only before admin requests, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` and `OffsetCommit`.
[`AUTHENTICATION.md`](AUTHENTICATION.md#permission-checks) lists them.

`DescribeAcls` is the one authorization surface that needs neither. It is a read: take the
authenticated principal, take the permissions Iggy already holds for it, and answer in Kafka's
vocabulary. That makes it verifiable end to end today with a real admin client, which nothing else
in the authorization story is. It also gives the discarded identity its first consumer, which is
what turns carrying it onto the connection from speculative plumbing into something with a caller.

## The mapping

Iggy grants permissions to a user. Kafka describes them as bindings of
`(resource, principal, host, operation, permission type)`. Three of those five are constant here.

| Kafka field | Value | Why |
| ------------- | ------- | ----- |
| principal | `User:<username>` | Kafka's own convention for a SASL principal |
| host | `*` | Iggy has no host-scoped permissions |
| permission type | `ALLOW` | Iggy has no deny rules, only grants |

The rest come from Iggy's global permissions, **after applying Iggy's own inheritance**. Its
enforcement is hierarchical, not flag for flag: polling is granted by any of the four read or manage
flags on topics or streams, appending by either manage flag, and reading server state by either
server flag. A literal copy of the flags therefore describes a principal that cannot do things Iggy
will in fact let it do, which is the same falsehood the derived group binding below exists to avoid.
The rules live in `core/metadata/src/permissioner/permissioner_rules/`.

| Iggy global permission | Kafka resource | Operation |
| ------------------------ | ---------------- | ----------- |
| `read_servers` or `manage_servers` | `CLUSTER` `kafka-cluster` | `DESCRIBE` |
| any read or manage flag on topics or streams | `TOPIC` `*` | `DESCRIBE` |
| `manage_topics` or `manage_streams` | `TOPIC` `*` | `CREATE`, `DELETE`, `ALTER` |
| `poll_messages`, or any read or manage flag | `TOPIC` `*` | `READ` |
| `send_messages`, `manage_topics` or `manage_streams` | `TOPIC` `*` | `WRITE` |
| same as the topic `DESCRIBE` row | `GROUP` `*` | `READ` |

Three notes on that table.

**Stream permissions fold into topic ones.** Iggy puts topics inside streams, and Kafka has no
resource above a topic. The topic mapping places every Kafka topic inside one Iggy stream, so a
stream-level grant is in practice a grant over the topics a Kafka client can reach. Rendering it as
a topic binding says the true thing in Kafka's vocabulary; inventing a resource type for it would
not.

**A consumer group grant is derived, not stored.** Iggy has no group-level permission. A Kafka
consumer needs `READ` on its group as well as on the topic, so a principal Iggy would admit to a
group is shown as having it. It is derived from the topic read grant, not from `poll_messages`,
because group *membership* operations route through Iggy's own `get_topic` rule, which admits on the
read and manage flags and never consults polling. Deriving it from polling granted a group to
principals Iggy denies.

Iggy routes offset commit and fetch through `poll_messages`, while Kafka gates them on this same
`GROUP READ`. The gateway gates every `OffsetCommit` on it, so a principal with polling alone
commits nothing. A read or manage grant on the topic's stream, or on the topic, also lets a
principal commit there, since Iggy needs one of these grants to create a consumer group. Without
them, the commit answers `GROUP_AUTHORIZATION_FAILED` (30)
([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md#gateway-rules)). `OffsetFetch` is not gated.

`JoinGroup`, `SyncGroup`, `Heartbeat` and `LeaveGroup` are gated on the same `GROUP READ`. A read or
manage grant on one stream or one topic is enough for them. It opens every group, because Iggy
has no permission for a single group. `DescribeGroups` and `ListGroups` show the groups to such a
principal, and also to one with the `CLUSTER` `DESCRIBE` above, as in Kafka
([`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md)).

**`manage_servers` renders nothing of its own.** Iggy reads it in exactly one rule, as an alias for
`read_servers`, so it gates no mutation anywhere. Rendering `CLUSTER ALTER` from it would advertise
an ability with nowhere to be used, and the write ACL APIs that operation authorizes are not even
advertised. This is the same argument that keeps `manage_users` out of the table.

**`manage_users` and `read_users` are not rendered.** Kafka's `USER` resource covers credential and
delegation-token administration, which this gateway does not expose at all. Mapping onto it would
claim an ability that has nowhere to be used.

Wildcards use `LITERAL` with the name `*`, which is how Kafka itself represents "every resource of
this type". `PREFIXED` is never emitted, because nothing in Iggy's model is prefix-scoped.

## Filters

`DescribeAcls` carries a filter. Each field is matched, with Kafka's `ANY` sentinel matching
everything:

- **resource type** filters the table above. `ANY` returns all of it.
- **resource name** matches the rendered name, so `*` matches the wildcard bindings.
- **principal** matches the authenticated principal. Naming anyone else returns empty, per the
  decision above.
- **host** matches `*`.
- **pattern type** selects nothing when it is `PREFIXED` or unknown, because nothing rendered is
  prefix-scoped.
- **operation** and **permission type** filter the rendered rows. Only `ANY` is a wildcard here:
  Kafka's `ALL` is a concrete operation, so a filter naming it selects nothing, because nothing
  rendered is an `ALL` binding.

`MATCH` widens the name comparison rather than narrowing it. A named filter under `MATCH` also
selects a literal pattern named `*`, which is how `kafka-acls.sh --topic orders
--resource-pattern-type match` asks what affects one topic. Since every binding here is a wildcard,
exact comparison alone would answer nothing to the one query that should find them all.

An empty result is `error_code` 0 with no resources, not an error. Kafka draws a firm line between
"no bindings match" and "the request failed", and an admin tool prints them very differently.

## What is not mapped

**Per-stream and per-topic permissions.** Iggy keys them by numeric slab id, not by name, so
rendering a Kafka topic name means resolving every id through a lookup, one call per resource, on
what should be a cheap read. Worse, the resolution can be ambiguous in the direction we need it:
the topic mapping is one-way, from Kafka name to Iggy stream and topic, and an override means an
Iggy topic name does not identify the Kafka name it came from. Closing it needs a reverse index,
which belongs with whichever change first needs one.

The consequence is honest but worth stating: a principal whose access is granted per topic rather
than globally is described as having no topic bindings. That under-reports rather than
over-reports, which is the safe direction for an authorization view.

**Writes.** `CreateAcls` and `DeleteAcls` would mean updating another user's permissions, which
needs `manage_users` on the *Kafka client's own* Iggy user. Coherent, but it turns a read-only
surface into one that mutates accounts, and it cannot be verified the way a read can. Left out
deliberately rather than half-built.

**Enforcement of per-stream grants.** The gateway refuses `CreateTopics`, `DeleteTopics`,
`CreatePartitions`, `AlterConfigs`, `IncrementalAlterConfigs` and the auto topic creation a
`Metadata` request asks for unless the principal holds `manage_topics` or `manage_streams` in the
global projection above. A principal granted `manage_topics` on one stream alone is therefore
refused, though Iggy would let it manage topics there. `DeleteGroups` and `OffsetDelete` ask for the
same global grants. `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `DescribeGroups`,
`ListGroups` and `OffsetCommit` read stream and topic grants too. A refused auto-creation is
answered `TOPIC_AUTHORIZATION_FAILED` (29), which Kafka clients treat as fatal (see the README's
[Auto topic creation](../README.md#auto-topic-creation)). A request that passes still runs as the
bridge's Iggy user, and Iggy decides it against that user's grants.

With `IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC=true`, `__consumer_offsets` is read like any topic: the
data plane checks no principal. It shows every client the group, topic, offset and commit
metadata of every commit made through any gateway, whatever group the client may read. So turn it
on only where every Kafka client may see the commits of every other group.

`DescribeLogDirs` asks for the `CLUSTER` `DESCRIBE` above, as in Kafka: a principal without
`read_servers` or `manage_servers` gets no log directories, and `CLUSTER_AUTHORIZATION_FAILED` (31)
from v3. A connection whose permissions were never read is refused the same way. `ANONYMOUS`, on a
listener that authenticates no one, is let through, as on a Kafka cluster without an authorizer.

## One divergence from a real broker

A real broker gates `DescribeAcls` on `CLUSTER DESCRIBE`. This gateway answers any authenticated
principal, including one the same response describes as lacking that permission.

That is deliberate rather than an oversight. The only thing a principal can learn here is its own
access, which it can discover anyway by attempting an operation, and enforcing the gate would mainly
hide a principal's own permissions from itself. Recorded so the difference is a decision rather than
a surprise.

## Staleness

A connection starts with the permissions its principal had when it authenticated. The bridge then
follows Iggy's metadata change log ([`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md#groups-that-only-hold-offsets)),
which records each change of a user's permissions with the new set. Before each request, a
connection takes the last set that the log showed for its user. So a change reaches open
connections within about a second. A connection whose user is deleted or deactivated closes before
its next request, as Iggy ends the sessions of such a user, also when the user comes back before
the connection looks. `ANONYMOUS` names no Iggy user, so no change applies to it.

The log needs root or the global `manage_servers` permission on the bridge's Iggy user. Without
it, a connection keeps the permissions it authenticated with until the client reconnects. The
gateway holds no Iggy session per connection and keeps no password, so it has no other way to read
them again.

A change follows the Iggy user, by its id and creation time, not its name. So a connection keeps
following its user after a rename, and never takes the permissions of a new user of the same name.

If a login did not read its user, the connection knows only the name. It has no permissions until
the bridge read the log past the login. Then it takes the active user of that name. When a user of
that name is revoked or renamed before that, the connection closes.

Until the permissions are known, the checks of a request depend on the log. While the gateway
follows it, `JoinGroup`, `Heartbeat`, `LeaveGroup`, `DescribeGroups`, `ListGroups` and
`OffsetCommit` answer `COORDINATOR_LOAD_IN_PROGRESS` (14), and clients retry. `SyncGroup` answers
`REBALANCE_IN_PROGRESS` (27), and the member joins again. Without the log, the gateway refuses the
requests as if the principal held nothing.

A client certificate names a user without a login. One Iggy node answers the lookup of that user,
and this node can be behind the others. So the connection also takes the permissions that the log
shows for the user, once the bridge read the log past the lookup. Before that read, the log can show
older permissions than the lookup, so the permissions of the lookup apply. If the log shows that the
user was deleted or deactivated, the connection closes at once. If the bridge read the log past the
lookup and the log does not show the user, the connection closes too.

The bridge reads all users at its start, and again after a gap in the log. If that read does not list
the user of a connection, the connection closes. A connection that still knows only the name closes
too. The client then signs in again. So a user that Iggy creates during such a read can lose its
connection once.

Say so in the README rather than leaving an operator to discover that an ACL view can lag.

## Testing

The state machine and the mapping are pure, so they unit test directly: a permission set in, a set
of bindings out, including the empty and wildcard cases.

End to end, `kafka-acls.sh --list` from the Kafka distribution image, against a gateway with SASL
enabled and a real Iggy server behind it. This is the part that matters, because it is the first
authorization behaviour that can be checked against a real client rather than a stub. It runs five
principals, chosen so that each one fails differently if the mapping is wrong:

| Principal | Holds | What it pins down |
| ----------- | ------- | ------------------- |
| root | everything | every row of the table renders |
| `consumer-only` | `read_topics` | the derived group binding appears |
| `poller-only` | `poll_messages` | and *only* here: a topic read with no group binding. Deriving the group from polling instead makes this the one listing that grows a GROUP section |
| `producer-only` | `send_messages` | a write with no read and no group |
| `no-grants` | nothing | an empty list is a success, not an error |

Each assertion is paired: the binding that must be present and the one that must be absent. A
principal asserted only on absence would also be satisfied by a client container that never
started, which is how an earlier revision of this suite passed over nothing.

`kafka_client_e2e_tests.rs` skips itself when Docker is missing, so a local run without it is green
rather than broken. CI sets `KAFKA_E2E_REQUIRED=1`, which turns that skip into a failure, because
there the missing prerequisite is a broken job rather than a developer without Docker.

## References

- Authentication: [`AUTHENTICATION.md`](AUTHENTICATION.md)
- Record mapping: [`BRIDGE_MAPPING.md`](BRIDGE_MAPPING.md)
- Scope and phases: [`SCOPE.md`](SCOPE.md)
- Iggy permissions: `core/common/src/types/permissions/`
- Self-read exemption: `core/server/src/dispatch/authz.rs`
