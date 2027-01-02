- Feature Name: `schema_registry`
- Start Date: 2026-11-18
- RFC PR: [apache/iggy#5261](https://github.com/apache/iggy/pull/5261)
- Discussion: [apache/iggy#0000](https://github.com/apache/iggy/discussions/0000)
- Iggy Issue: [apache/iggy#0000](https://github.com/apache/iggy/issues/0000)

## Summary

This proposal adds an embedded schema registry to Iggy. It targets a subset of the Confluent Schema Registry HTTP API and wire format without requiring Confluent software in Iggy or its Rust SDK. Iggy checks Avro and Protobuf compatibility at registration. A four-byte schema id in the header lets readers fetch the writer schema after a topic changes subjects. Bound topics check ids by default and can also validate payloads. The Rust SDK reuses its connection.

## Motivation

Iggy is built for high-throughput messaging. A natural next step is an embedded schema registry, a feature common to many streaming platforms. Shared schemas help teams build type-safe producers and consumers, catch incompatible changes early, and write less serialization and deserialization code.

A primary goal is compatibility with the Confluent Schema Registry APIs and wire formats used by Kafka clients. Teams that rely on those interfaces could adopt Iggy gradually, keeping their existing Avro and Protobuf serializers and deserializers as they migrate.

Embedding the registry lets Iggy check schema IDs locally and preserve the schemas needed for replay. Native clients can use their existing Iggy connection.

### Examples in this document

This RFC uses a typical order processing example throughout. An online store is moving its order stream from Kafka to Iggy. Its checkout service publishes an Avro `Order` record for each purchase. Its billing service reads those records and occasionally replays older orders to reconcile payments.

Suppose checkout adds a required `currency` field without a default. The updated billing service can read today’s orders but fails when it replays yesterday’s. A backward compatibility check at registration catches the problem before either service deploys the change.

## Schema registry in practice

After the team [registers the `Order` schema](#schema-registration-and-lookup), it can [add a field](#compatibility-rules-and-errors) or [bind the topic to a different subject](#topic-rebinding-and-replay). In both cases, billing still needs to read earlier orders.

### Subjects, versions, and schema IDs

![A producer registers Order and sends messages with id 42. The partition checks the id locally. The consumer fetches the schema on a cache miss.](assets/schema-registry-flow.svg)

Checkout includes a schema ID with each order so billing can look up the exact schema checkout used to write it.

Before checkout sends its first order, the team registers the Avro schema for `Order` under the subject `orders-value`. This is version 1 for that subject. In this example, the registry returns ID `42`. If the reply gets lost, retrying the same registration returns `42` without creating another version.

Later, the team adds `currency` with a default of `USD`. The registry accepts the change as version 2 of `orders-value` and assigns the new schema ID `43`. New orders carry `43`, while yesterday’s orders still carry `42`. Billing can cache both schemas by ID.

Each subject has its own version history. If another team registers the `Order` schema with `currency` under a new subject, it becomes version 1 there and remains version 2 under `orders-value`. Both versions share schema ID `43` because they identify the same schema in the registry.

### Schema registration and lookup

Clients use the registry’s [HTTP API](#http-compatibility-target) to register a schema with `POST` and look it up by ID with `GET`.

#### Registering the first schema version

In this example, checkout publishes to a Kafka topic named `orders`. The team first registers the Avro `Order` schema under `orders-value`. No topic is bound to this subject yet, so registration requires `manage_streams`.

An administrator sends `POST /schema-registry/subjects/orders-value/versions`. The JSON request body specifies the schema type and includes the Avro definition as a JSON string.

| Field | JSON value |
| --- | --- |
| `schemaType` | `"AVRO"` |
| `schema` | `"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"` |

The registry returns `{"id":42}`.

#### Topic binding and schema lookup

To have Iggy check each order’s schema ID, the administrator enables `message_schema_ids` on `orders` and [binds the topic](#topic-options-and-batch-admission) by setting `schema_subject` to `orders-value`. Enabling schema IDs is permanent for this topic. Unbinding stops validation for new writes and leaves the IDs on retained messages intact.

When billing first reads an order with schema ID `42`, it fetches the writer schema with `GET /schema-registry/schemas/ids/42`. That lookup still returns the original schema after the team registers version 2 of `orders-value`.

#### Kafka and Rust client configuration

Kafka clients connect to the registry over HTTP. For example, checkout sets `schema.registry.url=https://iggy.example.com/schema-registry`. A producer with only `send_messages` sets `auto.register.schemas=false` and looks up the registered schema and its imports. An authorized deployment process registers changes.

The initial [Kafka gateway](#kafka-gateway) target covers Avro and Protobuf values. Keys pass through unchanged. JSON Schema is out of scope.

The Rust SDK uses [binary commands](#binary-registry-commands) on its existing connection. Automatic registration defaults to off.

### Compatibility rules and errors

![An Avro v2 reader supplies its USD default for an order written with v1 and keeps the explicit EUR value in an order written with v2.](assets/schema-registry-evolution.svg)

Each subject carries a compatibility rule. The default rule is `BACKWARD`, which means consumers using the new schema must still read data written with the previous one. Subjects can choose another rule, and a global default covers subjects without an override. A failed registration stores nothing.

In the diagram, billing uses the default of `USD` when it reads an older order without `currency`. If the team adds `currency` without a default, the new reader cannot read those orders. Under `BACKWARD`, the registry rejects the change with HTTP 409 and returns an `error_code` and a `message` explaining the incompatibility. The team can test the change without registering it and request details with `verbose=true`.

By default, resubmitting a Protobuf schema with only a comment change returns the same ID and version. A subject configured for strict text matching can record a new version with that same ID. Check this behavior before migrating a client that uses registration to track text changes.

### Topic rebinding and replay

![An authorized reader replays a partition in offset order, fetching writer 42 for earlier orders and writer 81 for messages after the change.](assets/schema-registry-replay.svg)

A topic can switch to a new subject for future writes while retaining messages written under the previous subject.

For this example, checkout uses a native Iggy client to write to `orders`. The topic is initially bound to `orders-value`. By default, Iggy checks that each schema ID belongs to that subject. The owner can also set `schema_validation` to `payload` to check that each value decodes. One invalid message rejects the batch.

Suppose the owner switches to `purchases-value` while `orders-value` still has only version 1. The old subject has only schema ID `42`. The new subject has only schema ID `81`. A Kafka client using `TopicNameStrategy` would still look for `orders-value` because the topic name has not changed.

| Topic state | Ids accepted for new writes in this example | What a reader with an empty cache can fetch |
| --- | --- | --- |
| Before the change | 42 | The writer schema for 42 and its pinned imports |
| After the change, with old orders still present | 81 | Both writers and their pinned imports once both occur in the log |
| After the last old order expires | 81 | The topic no longer needs to protect 42 once Iggy can prove it is unused |

The new binding controls future writes. Authorized readers can still fetch the writer schemas and pinned imports for retained orders. Whether billing can decode those orders with its current schema depends on compatibility with each writer schema.

Revoking replay permission blocks further lookups through the topic. A schema ID alone grants no access. A manager can soft-delete an unused version. Permanent deletion waits for [proof that it is safe](#soft-and-permanent-deletion).

### Message bytes

![The gateway converts id 57 from a big-endian Kafka prefix to a little-endian Iggy header. The Protobuf index and message stay together in the payload.](assets/schema-registry-gateway.svg)

On a bound topic, the Kafka gateway moves the schema id from the [Confluent value prefix][wire-format] into the Iggy message header. For example, consider id 57 and the first top-level message in a Protobuf file.

| Location | Bytes in hexadecimal | Meaning |
| --- | --- | --- |
| Kafka value prefix | `00 00 00 00 39` | Magic byte followed by id 57 in big-endian order |
| Iggy frame, bytes 40–43 | `39 00 00 00` | Id 57 in little-endian order |
| Iggy frame, bytes 44–47 | `00 00 00 00` | Reserved bytes remain zero |
| Protobuf payload on both sides | `00` followed by the encoded message | The index selects the first top-level message |

On produce, the gateway removes the five-byte prefix. On fetch, it reconstructs the prefix from the id. The Protobuf index stays in the payload. Avro records have no such index. An Iggy header with id zero indicates no schema.

## Reference-level explanation

### Registry records

A subject owns a numbered history and a compatibility setting. A version stores its submitted text, schema id, resolved references, commit position and deletion state. A global id identifies one immutable writer schema. Equivalent schemas can share an id across subjects. Import can preserve multiple ids for the same schema. Caches must distinguish registries because the same number can mean different things elsewhere.

A reference pins a name, subject, version and resolved id. For example, `order.proto` can import `common/money.proto` from version 3 of `payments-types`. When `payments-types` version 4 is registered, `order.proto` still uses version 3.

Resolve all imports before registration. Reject missing versions, conflicting definitions, ambiguous pins and cycles between registered files. Recursion inside a schema follows the format's own rules. Bundled Protobuf well-known types apply only when the request supplies no explicit pin.

Use a fingerprint to find candidates, then compare the schema type, canonicalization version, canonical bytes and sorted resolved pins before sharing an id. Preserve existing ids across algorithm upgrades. If an upgrade yields conflicting identities, fail the lookup explicitly.

- Protobuf uses resolved descriptors. Ignore comments and the synthetic root filename. Preserve options and declaration order because message indexes select types by position. Sort imports and remap their indexes.
- Avro uses deterministic JSON with qualified names. Preserve field order, union order, defaults, aliases, documentation, logical types and custom properties. Avro Parsing Canonical Form drops information we need.

The proposed default compares canonical schemas. Strict subjects also compare submitted bytes. A request with `normalize=true` selects semantic matching. Otherwise the subject setting applies.

Retrying a registration that matches an active version returns its id without another version. If several versions match, the proposal prefers the latest matching active version in that subject. An exact version read always returns its submitted text.

### Compatibility checks

The initial global default is `BACKWARD`. A subject can override it. The proposed levels follow these rules.

| Level | Read test |
| --- | --- |
| `NONE` | Check schema syntax and references only |
| `BACKWARD` | The new reader can read the previous writer |
| `FORWARD` | The previous reader can read the new writer |
| `FULL` | Both directions |

The `_TRANSITIVE` variants of the last three compare against every earlier active version. The ordinary levels compare against the latest active version. Test Avro resolution and Protobuf evolution against a versioned corpus of compatible and incompatible pairs, including changes to pinned types.

Soft deletion removes a version from future comparisons. The proposed id check still admits its id while the subject is bound, so existing producers can continue. This can leave an old producer outside the compatibility check. Replay guarantees access to the original writer schema. It cannot guarantee that an arbitrary new reader understands all historical data.

### Id allocation and import

Ids and versions range from 1 to 2^31 - 1. Automatic allocation takes the next free id and skips retired ids. An explicit id raises the high-water mark when necessary without advancing the automatic allocator. Reject an id that was retired or assigned to another schema. Fail on exhaustion without wrapping.

`READONLY` prohibits changes to schema data. Entering `IMPORT` requires an empty subject or, for a global import, an empty registry. Import dependencies first. Preserve supplied ids and version numbers and check schema validity and pins, skipping evolution checks. Repeating an identical import is safe. Reject conflicts with a stored version. Distinct imported ids can reference one canonical record. For a new subject without an explicit id, reuse the lowest live id for that identity.

An optional client id in `READWRITE` is an Iggy extension. Normal compatibility checks still apply and Iggy assigns the version. Reject a conflicting id for an existing match in that subject. The permission to reserve a global id remains open. Two independent registries can assign the same id to different schemas. Copying ids cannot resolve that conflict.

### Topic options and batch admission

![On a bound topic, a confirmed miss for id 81 rejects the entire batch. A timeout calls for a retry. Matching ids proceed to any required payload checks.](assets/schema-registry-batch.svg)

Topic configuration determines which schema IDs Iggy accepts and whether it validates message payloads. The diagram shows how these checks apply to a batch of three messages.

| Topic configuration | New writes |
| --- | --- |
| Default | Only zero ids |
| `message_schema_ids` enabled, no binding | Zero or any id in range. An external registry can own the ids. |
| Also set `schema_subject` | Require membership in that subject, except for Kafka tombstones |
| Also set `schema_validation=payload` | Require membership and check that the payload decodes |

The three options are critical. A node that cannot enforce them refuses the topic. A binding requires `message_schema_ids`. The flag stays set because retained frames can contain ids. Validation requires a binding, defaults to `id` and clears on unbind. Ids from unbound writes have no implied association with Iggy's registry. Operators must preserve their source registry and avoid conflicting id spaces when they later bind a topic.

#### Batch validation and errors

The owner shard publishes one immutable view per topic for batch validation. It contains the options, their revision and a shared set of ids accepted by the subject. A sorted array and a cache of the last id are sufficient to try first. The normal id check requires no network call, allocation per message or payload decode. A topic with no ids and no binding can skip the check after structural and checksum validation.

Check authorization and partition identity first. Honor a retained result for a committed retry before applying the current schema policy. Preserve the existing producer sequence and epoch checks. The partition primary checks the entire batch before it assigns offsets. Mixed valid ids are allowed. A rejection consumes neither offsets nor producer sequence numbers.

Check the current policy again when a queued request advances. Validate before object storage upload and check the revision again at prepare. If it changed, retry without referencing the uploaded object. Preserve all eight bytes through server encryption and decryption. Any check that needs plaintext runs before encryption and its result is valid only for the same policy revision.

The proposed binary errors retain the existing empty response body. Return `SchemaIdNotAllowed` for a disabled or out-of-range id, `MissingSchemaId` for a required id, `InvalidSchemaId` for confirmed nonmembership and `InvalidSchemaPayload` for a decode failure. Log a bounded sample of positions and ids with the request id, without payloads. This leaves producers without per-message diagnostics.

#### Changes in flight

The metadata group orders changes to topic options. The proposal uses a small [partition state machine][partition-machines] to order each binding, unbinding or validation change with appends. A new partition starts at the current revision. Adding an allowed id only refreshes the subject view. It requires no partition barrier.

To switch policies, pause new append prepares on the partition and resolve earlier prepares. Commit the next offset and new revision as a partition command. Follow the [migration seal][migration-seal] example by checking for a pending command as well as an applied one during failover. Resume fresh writes only when the new view is ready. Recheck the revision and metadata watermark after queueing or upload.

A committed command can be refused. Verify the applied boundary and record it in metadata with the partition incarnation and configuration epoch. After a move, confirm it against the new configuration. A new primary recovers the boundary before accepting writes. A duplicate of the current revision returns its original offset. Reject stale revisions.

Acknowledge a change after every affected partition has applied it and metadata has recorded the results. On timeout or failover, resume the same change. Partitions can switch at different offsets. Preserve both subjects until every old write is accounted for.

#### Confirming a missing schema ID

A replica may be missing a schema ID because it has yet to apply a registration. After a miss, confirm a committed metadata position with the current primary and a quorum. Wait for at least that position and any `minimum_metadata_op` on the request, then recheck. This rule also applies before a definitive missing schema, subject or version response. A freshness lease alone cannot prove absence. Lists and `latest` can reflect local applied state subject to the caller's minimum position.

Track how far metadata has been processed separately from the last change to the topic's policy. An unrelated metadata operation advances progress without changing the policy. A pending descriptor build holds back only the affected view.

If the policy changes during a recheck, the view lags or confirmation times out, return `SchemaMetadataPending`. Bound and share confirmation work across misses. The connection can wait outside partition admission. The SDK retries the same batch with its original sequence and backoff. Only a confirmed miss under the same policy yields `InvalidSchemaId`.

#### Optional payload validation

The first release proposes an opt-in decode check. Compile and share immutable schemas off the partition threads. Publish an id to a validating view only when its schema and imports are ready. The primary walks the bytes once without constructing a decoded object.

- Avro requires one complete datum with valid lengths, union indexes, block counts and strings. Reject trailing bytes. Check logical types as their underlying types. The top-level `bytes` exception for Java clients needs an explicit encoding choice before claiming support.
- Protobuf requires a valid message-index path, complete tags and lengths, legal wire types for known fields, valid nested messages and required fields. Allow well-formed unknown fields. The path `[1, 0]` selects the first nested message of the second top-level type and encodes as `04 02 00`.

These checks establish decodability. Two types can accept the same bytes. The broker cannot infer the actual writer or reliably detect client ciphertext. Use id checks for client-encrypted data. Bound the depth, work and memory per batch, including Avro arrays whose items encode to zero bytes. Distinguish temporary resource pressure from malformed data. The limits and exact decoder behavior require tests.

### Permissions

Use the existing [topic][topic-grants] and [message][message-grants] permission checks, including inherited grants. Recheck changes against committed permissions and bindings [when applying the operation][apply-auth]. Recheck reads after waiting for metadata. A cached binding cannot authorize a request.

| Action | Proposed authority |
| --- | --- |
| Register or manage a bound subject | `manage_topic` or equivalent on every directly bound topic, checked by `update_topic` |
| Create or manage an unbound subject | Global `manage_streams` |
| Bind or rebind | `manage_topic` or equivalent, checked by `update_topic`, plus management authority over the destination subject |
| Unbind | `manage_topic` or equivalent, checked by `update_topic` |
| Look up a writer for produce | `send_messages` or equivalent, checked by `append_messages`, limited to the bound subject and its exact imports |
| Read for replay | Current `poll_messages` authority and a verified association with the writer and its exact transitive pins |
| Read all schemas | Global `manage_streams` |

Suppose two teams bind their topics to the same subject. A manager of only one topic cannot change the schema for both. The teams need a common administrator or separate subjects.

Pinning a shared type is different. Registering version 4 of the type leaves dependents on version 3. Who may expose a pinned version to another topic's readers remains open.

A send-only producer may look up a registered schema. Auto-registration requires management authority for each subject it changes, including imports.

An id lookup returns the earliest submitted text by commit position among versions the caller can read. A `subject` query narrows that set. Sharing an id never exposes another team's comments. Filter listings and reverse references by permission. Historical access alone gives no listing, management or write rights.

A historical reader can fetch the writer by id and dependencies by pinned subject and version, including soft-deleted pins. Authorize each lookup against current committed permissions, even on a cache hit. If a replica cannot establish those permissions, wait or retry. Revocation blocks further lookups but cannot retrieve a client's cached schemas.

### Replay and deletion

![A backup protects writer 57 and its pinned imports after the last old order expires. When the backup expires, Iggy must still check all conditions before deletion.](assets/schema-registry-retention.svg)

For each retained message accepted under a binding, preserve a readable version of its writer under the original subject, its reported id and the entire graph of pinned versions. This includes a write that commits while the binding changes. A later unbind or rebind cannot release this protection. A recreated topic with the same name must not inherit the previous topic's access.

For example, if Protobuf schema 57 pins `payments-types` version 3, the reader needs version 3 even after version 4 arrives. A lookup must check the stored id of version 3. It must never silently substitute a new version. A reader authorized only through orders gains no access to unrelated versions of `payments-types`.

#### Binding history and the replay index

To identify which subject covered a retained message, Iggy needs the binding in effect at its offset. The proposal stores binding history in registry KV by partition incarnation and policy revision. Each entry records a first offset and a subject or unbound state. The next entry closes the range, which can be empty. Checkpoint and transfer the current boundary with the partition. Serialize changes on a topic so a later revision cannot overwrite a result before metadata records it.

Index the distinct writer ids in each segment and binding range. Keep this rebuildable index outside the [bounded partition snapshot][machine-snapshot]. Rebuild it from retained frames and binding history, including the active tail and placed batches. Ids alone cannot distinguish two subjects that share a writer.

For example, if the first offset under the new subject is 120, a retained order at 119 still protects the old writer. Evicting its local segment leaves that obligation intact while the segment is [readable from tiered storage][tiered-retention]. Release the association only after all retained copies and backup obligations are accounted for.

For each closed range, report the writers still in use and the committed retention position covered by the scan. Keep the old subject protected until every partition accounts for its range. Incomplete evidence blocks permanent deletion and cannot grant access. If a lookup needs missing evidence, check permission and return a retryable error.

The size of the index depends on how many distinct writer IDs appear in each segment and binding range. For example, ten million orders in one segment under one binding need just one index entry if they all share a writer ID. In the worst case, every message has a different ID. Keeping every past subject instead saves indexing work for deletion, but retains unused schemas and still needs proof for scoped reads.

#### Soft and permanent deletion

Soft deletion hides a version from ordinary listings and latest reads. Preserve its id and pins. A registration after soft deletion gets a new version. Reject soft deletion of a dependency with active dependents. Protect dependencies of soft-deleted records against permanent deletion too.

Permanent deletion requires a prior soft delete. Check the following conditions atomically with removal.

- No active binding protects the subject and no retained local, tiered or placed data needs the association.
- No version still pins the target and no backup or in-flight transition needs the records.
- The references, permissions and retention evidence used for the check are still current.

Remove an id only with its last association and retire it permanently. Reclaim a shared canonical body only after its last id and all live snapshots release it.

#### Deletion retries

A retried delete must never affect a replacement version. Suppose a client deletes version 3 and loses the reply. An administrator then permanently removes it. If a new version takes number 3, the client's retry can hide the replacement.

To keep numeric deletes safe, the proposal retires each issued version number under its subject name, even after subject recreation. Remember issued ranges across recovery. Imports may fill unused gaps but cannot reuse a retired number. This costs metadata and differs from [Confluent version reuse][deletion].

Restrict version deletes to numeric targets. For whole-subject deletes, the proposal requires an `expected_revision` from the subject's version listing. Check it atomically before starting the delete. A missing or stale revision fails without changes. A retry must keep the original revision. Apply the same protection to every affected version. If removal spans transactions, resume only that deletion after a crash and recheck protection at each step.

### Storage contract

Production requires Iggy's embedded key-value store. The separate KV project owns the implementation. A temporary implementation can support development and contract tests. There is no production fallback or assumed delivery date.

The proposal orders registry mutations alongside topic and permission changes in Iggy's existing metadata group. Journal enough information to replay each mutation. Apply the KV update and its metadata position atomically. After a crash, replay must neither allocate a second id nor publish a partial registration.

| Operation | Required guarantee |
| --- | --- |
| Read and scan | Fetch by key and scan ordered prefixes for versions, ids and reverse references. Resolve a graph at one committed position. |
| Conditional write | Make id allocation and subject changes linearizable. Check revisions and absent keys. Commit the version, id, allocator, pins, indexes and quotas together or change nothing. |
| Coordinate metadata | Order permission checks with mutations. Publish a binding and any new subject atomically. Retain prior associations across a change. |
| Confirm and wait | Return the durable commit position. Support confirmation after a miss and a wait for local application through that position. |
| Persist and recover | Acknowledge registrations and publish ids to partitions only after durable quorum commit. Recover the graph, quotas, issued and retired numbers, revisions and replay evidence after failure or transfer. |
| Pin and release | Keep a consistent read or backup alive within bounded resources. Defer reclamation until its last user releases it. |

Parse and compare outside the metadata commit. At apply, check the subject history, configuration, references and permissions used for the decision. On conflict retry against a fresh snapshot within a bounded budget. A retry after a primary change must find the original registration.

Pair each [metadata checkpoint][metadata-snapshot] with a recoverable KV snapshot at the same operation. Keep the required journal entries until both are durable. Transfer and restore the pair together, then replay later operations before serving requests. The KV project chooses the physical layout. This integration needs agreement with the KV maintainers.

After registration, an authorized read by id on any node must find the writer or return a retryable error while catching up. Reuse the binary session watermark and the [HTTP read checks][http-reads]. A different HTTP node may have no record of the caller's last write. On a miss, follow the steps for [confirming a missing schema ID](#confirming-a-missing-schema-id), or return a retryable error. Apply the same rule to schema lookup by content.

#### Backup and restore

Partition offsets and metadata commit positions advance independently. An order can reach a partition segment before the next metadata checkpoint. Recovery must still find its writer and imports.

A backup must protect dependencies before it copies any partition. One proposed sequence is to hold reclamation, capture consistent partition snapshots and their replay evidence, then pin a confirmed metadata snapshot that covers every copied append. Preserve the associations for the copied offsets even if live retention advances or the topic changes during the copy.

Record partition incarnations, offsets, binding revisions and the metadata position together. Include any boundary still awaiting publication in metadata. Fail the backup if protection lapses or the snapshot cannot account for every copied range.

Release the hold only once the backup owns stable copies or pins for everything it needs. Before serving restored data, verify the graph and reconcile permissions, including revocations since the backup. A missing writer or import must fail restore for that partition.

Restoring an older backup can lose id assignments. For example, a producer can still hold id 81 for a schema registered after the backup. To resume under the same registry identity, prove that all issued and retired ids, version numbers and revision history remain protected. The backup's high-water mark alone cannot prove this, especially with explicit ids.

Otherwise recover as a separate registry. Isolate old clients and outstanding requests before exposing it. Rebuild serializers and caches. Quarantine buffered records until their writer and pins are verified and remap them if necessary. A new registry name alone cannot fence old Kafka values because the prefix carries only a number. The backup tool and coordination mechanism remain open.

### HTTP compatibility target

Iggy implements the protocol in Rust. Neither the server nor the Rust SDK requires Confluent software. The following subset of the [registry API][registry-api] is a target for verification. Mount the routes under `/schema-registry` on Iggy's HTTP listener. Use Iggy bearer authentication or, over HTTPS, Basic authentication with the Iggy username and personal access token. Treat an encoded slash in an import such as `common%2Fmoney.proto` as part of a single subject name.

| Operation | Routes |
| --- | --- |
| Register or look up a schema | `POST /subjects/{subject}/versions`, `POST /subjects/{subject}` |
| Read a version or its schema text | `GET /subjects/{subject}/versions/{version}`, `GET /subjects/{subject}/versions/{version}/schema` |
| List subjects and versions | `GET /subjects`, `GET /subjects/{subject}/versions` |
| Read by global id | `GET /schemas/ids/{id}`, `GET /schemas/ids/{id}/schema`, `GET /schemas/ids/{id}/versions` |
| Inspect references | `GET /subjects/{subject}/versions/{version}/referencedby` |
| Delete a numbered version | `DELETE /subjects/{subject}/versions/{version}` |
| Configure compatibility and identity | `GET`, `PUT`, and `DELETE` on `/config` and `/config/{subject}` |
| Test compatibility | `POST /compatibility/subjects/{subject}/versions/{version}`, `POST /compatibility/subjects/{subject}/versions` |
| Import and inspect mode | `GET` and `PUT` on `/mode` and `/mode/{subject}` |
| List schema types | `GET /schemas/types` |

#### Request formats and lookup options

The registry’s HTTP routes accept `application/vnd.schemaregistry.v1+json`, `application/vnd.schemaregistry+json`, and `application/json`, and return the corresponding registry JSON shapes. `deleted=true` applies to lookups and reads, `permanent=true` to deletion, `verbose=true` to compatibility tests, and `normalize` to registration, lookup, and compatibility tests. The Confluent 8.1.1 client sends `fetchMaxId=false` with id reads, and the routes accept it.

With `fetchMaxId=true`, return the high-water mark in `maxId`. Support the default `format` only. A request for a specific subject on an id lookup must match an authorized association for that subject. An id-only lookup can resolve the original writer after a rebind. A client that always sends a different subject needs a matching association or a change of configuration. Do not silently widen the lookup.

#### HTTP errors and compatibility limits

Registry errors include `error_code` and `message`. The target includes HTTP 404 with 40401, 40402 and 40403 for missing subjects, versions and schemas respectively, HTTP 422 with 42201 for invalid schemas, and HTTP 409 with 409 for incompatible registration. A compatibility test returns `{"is_compatible":false}` on mismatch with details when `verbose=true`.

Distinguish quota failures and retryable capacity limits from invalid schemas. Return an explicit unsupported error for nonempty `metadata` or `ruleSet`, contexts, tags, GUID workflows and unsupported formats. Verify error shapes, retries and deletion responses per operation.

Differences include semantic matching by default, explicit ids outside import, access filtering and [deletion protection](#replay-and-deletion). Whole-subject `DELETE /subjects/{subject}` with `expected_revision` is an Iggy extension. The proposed version listing returns this opaque revision in a response header to a manager. It changes on every subject mutation, including recreation. Unconditional whole-subject deletion and deletion by `latest` are outside the compatibility target.

### Kafka gateway

Target the Java Avro and Protobuf serializers and deserializers at 8.1.1 with numeric payload prefixes, value schemas and `TopicNameStrategy`. Bind the Kafka topic name plus `-value`. Keys remain unchanged. Other naming strategies, header GUIDs and other client versions are outside this initial claim.

#### Retries and binding changes

![The first send commits at offset 17. After a lost reply and a change of binding, the primary recognizes the retained duplicate and returns 17 without a second append.](assets/schema-registry-retry.svg)

A topic’s binding can change between a successful write and a producer’s retry. If the partition’s retained producer history identifies the retry as a duplicate, Iggy must return the original offset even when the current binding would reject the message as a new write.

Suppose an idempotent producer sends a one-byte value to an unbound topic. The partition commits it at offset 17 but the reply is lost. The owner then binds the topic. If the gateway rejects the retry as too short for a schema prefix, the producer sees a failure for a successful write.

The reverse change also matters. A gateway can strip a prefix just before the owner unbinds the topic. The partition now accepts any id in range. Kafka fetch can reconstruct the bytes, yet the write has no protected writer. A refresh only on schema errors misses this case.

Reuse the [partition context][partition-context] for incarnation and minimum metadata position. Add the exact schema-option revision to the gateway send request, including for unbound topics. Capture it with the topic instance used to map the batch and preserve it through forwarding and queueing. A newer binding can satisfy a minimum position and still change the meaning of the bytes. The revision takes no space in stored messages.

Advance the revision on every option change, including unbind. The gateway can invalidate cached mappings from the metadata change log. Refresh on an expired cursor. The primary checks the revision even if the gateway missed the change.

After structural checks and authorization, the partition primary decides in this order.

1. Reject a different incarnation. Never redirect an outstanding send to a recreated topic.
2. For an idempotent producer, check the producer id, epoch and sequence range in normal admission order. Return the original offset for a retained duplicate. Preserve sequence and epoch errors. If an earlier queued or in-flight copy can still commit, report an uncertain outcome.
3. For a fresh write, require the expected revision at admission and again at prepare, including after queueing or upload. If the owner view lags the partition's required revision, return a retryable error. A mismatch consumes no sequence or offset. Only a matching revision permits the owner's schema checks and append.

If a well-formed batch cannot be mapped, send the same condition, record count and producer fields for an ordered check that cannot append. Only a fresh batch under matching policy gets the schema refusal. This adds a round trip only on the error path.

Reuse the [partition producer check][producer-check] at admission and queue promotion. It currently expects a stored batch. The new path needs the same decision from producer fields and a record count. Never fabricate an empty write. A gateway retry can have a new Iggy request number, so session receipts alone cannot identify it. Only [retained producer history][idempotence] can recover the original offset. Plain sends have at-least-once semantics.

On a definite revision mismatch with no append, refresh and remap once from the original records. Keep the producer sequence, deadline and memory budget. Return a retryable error on another change. A timeout alone never authorizes a remap.

#### Record values

Apply the following rules with [Kafka mapping version 1][bridge]. On bound topics reject the `__value_schema_id` header. Require a zero magic byte and a valid id on non-null values. Strip the five-byte prefix before envelope encoding. On unbound topics use the existing mapping with id zero.

| Input | Stored representation | Kafka fetch |
| --- | --- | --- |
| Ordinary Kafka null | Id zero, `kafka.v`, `kafka.value=null` and one placeholder byte | Null |
| Empty non-null Kafka value on a bound topic | Reject the missing prefix | No append |
| Empty non-null Kafka value on an unbound topic | Id zero, empty marker and placeholder | Empty value |
| Bound value with valid prefix and data | Nonzero id and remaining bytes | Restore prefix before those bytes |
| Bound value with valid prefix alone | Nonzero id, zero payload bytes and no value marker | The original five bytes |
| Bound non-null value requiring an envelope | Nonzero id and envelope containing the stripped value, only in id mode | Extract value, then restore prefix |
| Native message without `kafka.v` | Native header and payload | Prefix the payload only for a nonzero id |

Fetch uses the stored id regardless of today's binding. Count the extra five bytes in the fetch budget. A zero-length Avro datum can represent an empty record. Adding a placeholder corrupts it. Payload validation still rejects incomplete data, including Protobuf without message indexes.

Native consumers must unwrap envelopes before decoding. Reject non-null envelopes under payload validation until the broker can check the enclosed value. Native writers can also set Kafka headers. Require the broker and gateway to agree on the null marker and payload, and reject ambiguous shapes. Reject enveloped tombstones on bound topics until those checks are defined.

The [Java 8.1.1 Avro serializer][java-bytes] writes top-level `bytes` without Avro's usual length prefix. Both encodings can accept the same input with different results. Avoid guessing from the payload. The recommendation is to exclude this root type from the gateway compatibility claim until Rust and Java agree on one representation. Ordinary `bytes` fields inside records use normal Avro encoding.

### Binary registry commands

The proposed Rust `SchemaClient` uses the same registry logic, limits and permissions over HTTP and the existing binary transports. Operator functions such as deletion and configuration stay on HTTP initially.

| Command | Request | Reply |
| --- | --- | --- |
| `RegisterSchema` | Subject, schema type, schema text, references, an optional id, and `normalize` | Schema id |
| `LookupSchema` | Subject, schema type, schema text, references, and `normalize` | Schema id and version |
| `GetSchema` | Schema id and an optional subject | Schema type, schema text and references |
| `GetSchemaVersion` | Subject, a version number or the latest version, and `deleted` | Schema id, version, schema type, schema text and references |
| `GetSchemaBinding` | Stream and topic | Bound subject if any, `message_schema_ids`, `schema_validation`, and the schema-option revision |

The Iggy-specific HTTP equivalent of `GetSchemaBinding` is `GET /schema-registry/bindings/streams/{stream}/topics/{topic}`. A sender, reader or manager of that topic can inspect just these options. This lets a send-only client resolve the subject without broader topic access.

A Rust serializer resolves its id at construction. Automatic registration defaults to off. An unbound topic needs an explicit subject. Serialization uses the cached id and, for Protobuf, the message indexes. On `InvalidSchemaId` the producer wrapper returns the error and invalidates the cached id and any inferred subject before the next send.

Deserialization uses a cache scoped to the registry and credentials. On a miss, fetch the writer by id and the exact imports, even if a newer version exists.

### Wire, storage, and SDK compatibility

The schema id occupies the first four of the eight reserved bytes, at offsets 40 to 43 of the 48-byte message frame and at offsets 56 to 59 of the 64-byte message header that the SDKs expose, in little-endian order. The four bytes after it, at offsets 44 to 47 and 60 to 63, stay reserved and zero.

The frame keeps its size and layout, and the message checksum already covers those bytes. Topic segments, batches and payloads keep their format. A message stored before the field is defined has zero in those bytes and reads as a message without a schema id.

#### Cluster upgrade and rollback

Older decoders treat nonzero reserved bytes as damage. The proposal changes the storage marker, replica wire revision, snapshot and transfer formats. Plan a [coordinated restart][upgrade] with one verified recovery point for replica directories, registry KV and object stores. Run storage preflight before restart. Make interrupted migration resumable. Older builds must refuse the new directory. Rollback restores the whole recovery point and loses later writes.

Extend [release activation][activation] with a level for registry support. Require the metadata group and all affected partition groups to confirm readiness before enabling ids or accepting registry mutations. The proposal assumes a coordinated restart even if several client protocol versions remain supported.

Reject enabling ids on geo or shadow topics and converting an id-enabled topic to either kind. Other topics in the cluster can still use the registry. Refuse migration to an independent cluster if the transfer would omit registry state, binding history or retained producer results.

#### Binary clients and SDKs

Carrying schema IDs requires a new binary protocol version. Retain older versions on ordinary topics where conformance tests pass. Otherwise refuse login. Upgrade gateways and connectors before enabling ids. Recheck permissions and protocol support when deferred polls and multi-partition fetches complete. Never serve id-bearing topics to a binary client that cannot preserve ids.

All SDKs must preserve the schema ID, expose the topic options and classify retryable errors. Keep Rust's `reserved: u64` with typed accessors and validate nonzero ids on send. Changes to public binary protocol structs such as `RawMessage` can break struct literals and need a crate version change. Stored reads preserve the bytes and verify checksums. Only admission enforces zero in the remaining reserved bytes.

#### HTTP sends and polls

HTTP has no login version gate. A load balancer can route a capability check and the actual send to different servers. The current [HTTP decoder][http-decoder] ignores unknown message keys but rejects unknown top-level keys.

Require `"require_schema_ids": true` at the top level of any send with a nonzero `schema_id` on a message. An upgraded server rejects an id without that flag and validates the ids before append. Preserve the flag and ids through forwarding and retries. Never fall back to a send without them. Check older releases for rejection before claiming safe interoperability.

The [poll decoder][poll-decoder] currently fills `reserved` with zero when reconstructing a header. Preserve the frame bytes there. Both ordinary and streamed HTTP replies must include a nonzero `schema_id` alongside the existing packed `reserved` value when a message carries an id. Test older decoders and forwarders for silent loss. A forwarder must deliberately clear an id to send to a topic without ids.

### Evaluation plan

Use the deterministic simulator for registration conflicts, deletion races, primary changes and partial binding transitions. Run the same contract tests against a test store and production KV. Add header preservation, topic options and errors to the [cross-SDK conformance suite][conformance]. Use its TCP fault proxy to drop a registration reply. Test Kafka serializers separately.

For replay, compare the index against a full scan of retained data and binding history after each injected failure. Every retained writer and pin must resolve for an authorized reader. No absent association may grant access. A missing index must prevent unsafe deletion. Once the last obligation is gone, a complete rebuild must allow an otherwise valid delete.

| Integration test | Required observation |
| --- | --- |
| Replay across a rebind | Read 42 and 81 from a cold cache after restart. Protect 42 and its old imports until the last retained copy expires. Deny unrelated versions and respect revocation. |
| Binding recovery | Move a partition after it applies a binding but before metadata records it. Recover the boundary. Rebind again at the same offset and verify the empty range. |
| Registration recovery | Lose the reply, change metadata primary and retry. Get one version and id. Read through another HTTP node while its KV snapshot catches up. |
| Lost Kafka reply | Commit a short value at offset 17, bind, then retry the retained producer sequence through another gateway. Return 17 without another append. An in-flight copy stays uncertain. A fresh short value fails. |
| Stale mapping | Pause after prefix removal, unbind, then resume. Reject the stale attempt without consuming a sequence. Remap to the original value with id zero. For a rebind that shares the id, protect the new association on a fresh append. |
| Backup and recovery | Interrupt a checkpoint after registration and append. Copy during a rebind and retention advance. Verify the old writer and pins. Reject an incomplete backup. After rollback, isolate a producer with an id issued after the cut. |
| Deletion retries | Lose a delete reply, remove the version permanently, recreate the subject, then retry. Neither the old version number nor a stale subject revision may delete the replacement. |
| HTTP downgrade | An old send decoder must reject the required flag. Poll and forward a nonzero id through both JSON paths and detect any silent loss. |
| Upgrade | Interrupt activation with one partition unavailable. Refuse early enablement. Test old clients on ordinary and enabled topics, including parked reads and multi-partition fetches. |
| Native and Kafka clients | Run Java to Rust and Rust to Java with and without auto-registration. Compare nested Protobuf indexes, envelopes and encoded import names. With validation on, distinguish Kafka null, empty value and a five-byte Avro record. |
| Protocol and identity | Check each route, error and flag independently. Exercise alias ids, strict text, changed pins, soft deletes, conflicting imports, old clients and upgrades. |
| Validation | Compare with decoders and fuzz malformed and worst-case inputs. Exercise queued, encrypted and placed batches. A rejected batch leaves the offset and producer sequence unchanged. |

#### Performance and resource limits

To isolate the cost of each check, measure produce latency and throughput with the registry disabled, with ID checks and with payload checks. Include cold misses, mixed ids, concurrent registration and maximum-size batches on a shared shard. Compare identical hardware, data and offered load.

As initial targets for discussion, try a p99 latency increase of at most 2% on untouched topics versus the previous release and 10% for bound id checks versus unbound writes. These are unmeasured targets. Measure interference on neighboring partitions separately from the cost on the validating topic.

Size limits must cover submitted and canonical bytes, resolved graphs, comparison work, queued requests, parsed schemas, pinned snapshots and replay indexes. Start experiments with 1 MiB submitted schemas and 1,024 versions per subject. Measure actual memory, disk, transfer, recovery and gateway copy costs before choosing defaults. If the registry fills, refuse new work before dropping required history.

## Drawbacks

A coordinated upgrade requires downtime even on clusters that never enable ids. Every SDK must preserve the header. The server must maintain parsers, compatibility rules and earlier canonicalization algorithms. Production depends on the separate KV project.

Binding changes pause new appends while each partition records its boundary. A slow KV checkpoint can delay metadata journal reclamation. Long retention can keep schemas and imports alive for years. A large payload check can delay unrelated partitions on the same shard. Registry misses can require a quorum even when the partition is healthy.

## Rationale and alternatives

- An external registry works today for teams that coordinate credentials, backups and retention themselves. Embedding the registry lets the partition check ids locally and protects historical reads across rebinding.
- A prefix on every native message simplifies Kafka forwarding but changes every native payload and can disappear under client encryption. A user header requires parsing and can also be encrypted. The reserved field costs no extra frame bytes. The id determines the format. Protobuf indexes have variable length.
- A dedicated storage engine duplicates recovery work. Waiting for the shared KV store adds schedule risk but keeps one production storage contract.
- Rejecting a whole batch preserves retry semantics. Partial acceptance or dead-letter delivery requires per-message outcomes and a way to retry without duplicating successful writes.

## Prior art

- [Confluent Schema Registry][registry-api] supplies the subject protocol and [wire format][wire-format]. Numeric framing lets existing serializers work through the gateway. GUID headers need a different mapping.
- [Redpanda](https://docs.redpanda.com/streaming/current/manage/schema-reg/schema-id-validation/) demonstrates local schema id checks. Those checks alone cannot tell if a value decodes.
- [Google Cloud Pub/Sub](https://docs.cloud.google.com/pubsub/docs/publish-topics-schema) checks published values. The optional mode here has a similar goal with Iggy's batch semantics.

[registry-api]: https://docs.confluent.io/platform/current/schema-registry/develop/api.html
[idempotence]: ../gateways/kafka/docs/IDEMPOTENCE.md
[bridge]: ../gateways/kafka/docs/BRIDGE_MAPPING.md
[message-grants]: ../core/metadata/src/permissioner/permissioner_rules/messages.rs
[topic-grants]: ../core/metadata/src/permissioner/permissioner_rules/topics.rs
[apply-auth]: ../core/metadata/src/stm/authz.rs
[partition-machines]: ../core/partitions/src/state_machine/registry.rs
[migration-seal]: ../core/partitions/src/migration_seal.rs
[machine-snapshot]: ../core/partitions/src/state_machine/snapshot.rs
[tiered-retention]: rfc-1-tiered-storage.md#retention
[metadata-snapshot]: ../core/metadata/src/stm/snapshot.rs
[http-reads]: ../core/server/src/http/reads.rs
[partition-context]: ../core/binary_protocol/src/primitives/partition_history.rs
[producer-check]: ../core/partitions/src/iggy_partition/polls.rs
[upgrade]: ../docs/server/upgrading.mdx#release-compatibility
[activation]: ../core/partitions/src/release_activation.rs
[poll-decoder]: ../core/common/src/types/message/polled_messages.rs
[conformance]: ../conformance/README.md
[http-decoder]: ../core/common/src/http/messages/send_messages.rs
[deletion]: https://docs.confluent.io/platform/current/schema-registry/schema-deletion-guidelines.html
[wire-format]: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
[java-bytes]: https://github.com/confluentinc/schema-registry/blob/v8.1.1/avro-serializer/src/main/java/io/confluent/kafka/serializers/AbstractKafkaAvroSerializer.java#L174-L179

## Unresolved questions

- Can registry KV checkpoint and recover at the metadata group's commit position? Which component coordinates a consistent backup across both planes?
- How much space and rebuild time do segment indexes need under frequent binding changes? Can a moving partition confirm its boundary without delaying the move?
- Should Kafka migrations default to strict text matching?
- Who can reserve an explicit schema id? What permission allows a subject manager to share a dependency?
- How should the gateway carry the revision and request a decision without an append? Can the existing partition admission path order that check with queued sends without extra work on successful writes?
- Are version retirement and conditional whole-subject deletion acceptable compatibility trade-offs?
- Should a soft-deleted writer remain eligible for new writes if it no longer participates in compatibility checks?
- What limits keep validation affordable for other partitions? How should the gateway handle enveloped tombstones and Java's raw top-level Avro `bytes` values? Can clients that always qualify lookups by subject replay across a subject change without configuration changes?
- Which commands and bounded error details do producers need at launch? Can the existing client protocol report failed positions without changing batch atomicity?

Other formats, key subjects, additional naming strategies, partial acceptance and dead-letter delivery can be considered separately.
