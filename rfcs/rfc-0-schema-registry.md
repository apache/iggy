- Feature Name: `schema_registry`
- Start Date: 2026-11-18
- RFC PR: [apache/iggy#5261](https://github.com/apache/iggy/pull/5261)
- Discussion: [apache/iggy#0000](https://github.com/apache/iggy/discussions/0000)
- Iggy Issue: [apache/iggy#0000](https://github.com/apache/iggy/issues/0000)

## Summary

This proposal adds a schema registry to the Iggy server. Producers register Protobuf and Avro schemas under a subject,
and the registry checks each new version against that subject's compatibility rule. A message carries its schema id in
the message header and not in its payload. The eight bytes Iggy reserved in the header hold the id, the payload format
and, for Protobuf, the message indexes. Consumers use the id to retrieve the writer schema. Existing serializers can use
a defined Confluent-compatible subject and version API on Iggy's HTTP listener, tested first with Confluent's Java Avro
and Protobuf serializers version 8.1.1, and the Kafka gateway moves the id and the message indexes between their payload
prefix and the header. A topic owner can bind a topic to a subject so Iggy checks the schema ids in each batch before
appending it. Work on JSON Schema and Thrift begins immediately after Protobuf and Avro pass the compatibility tests.

## Motivation

Kafka applications using registries such as Redpanda and Apicurio can keep the serializers they use with Confluent
Schema Registry. The shared conventions let teams serialize and read each other's events consistently. Iggy proposes to
support the same [registry API][registry-api], and the same [schema id wire format][wire-format] for Kafka clients that
connect through the Kafka gateway. Inside Iggy the id is stored in the reserved bytes of the message header and not in
the payload.

A Java producer that registers `orders-value` could use Iggy's registry and Kafka gateway. A team that moves its
producers to an Iggy SDK first could leave its consumers on the gateway, which adds the prefix their deserializers
expect. To replay existing records, the operator first imports the writer schemas and their dependencies, preserving the
original ids and pinned versions.

Replay makes registry durability part of the broker's data contract. A team replaying a year of orders needs the writer
schema for every retained id, not just the latest schema for the topic. A second team sharing `Money` between order and
invoice Protobuf messages needs to register that definition once and pin the version used by each parent schema. An
external registry can provide both capabilities, but its backup, permissions, availability, and deletion policy then
have to be coordinated separately with Iggy's retained messages.

Running Apicurio Registry 3 in Kafka-backed mode requires a compacted topic, which Iggy's gateway does not provide. An
embedded registry also lets Iggy check schema ids locally before appending a batch.

This RFC assumes familiarity with Iggy, producers, consumers, and topics. Readers new to schema registries can start
with the [IBM overview][ibm], [Conduktor guide][conduktor], or [Confluent course][course].

[registry-api]: https://docs.confluent.io/platform/current/schema-registry/develop/api.html
[wire-format]: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
[ibm]: https://www.ibm.com/think/topics/schema-registry
[conduktor]: https://www.conduktor.io/glossary/schema-registry-and-schema-management
[course]: https://developer.confluent.io/courses/schema-registry/manage-schemas/
[discussion-2554]: https://github.com/apache/iggy/discussions/2554

## Guide-level explanation

### How a message finds its schema

```mermaid
sequenceDiagram
    participant P as Producer
    participant R as Registry
    participant T as Topic
    participant C as Consumer
    P->>R: Register schema under a subject
    R->>R: Check compatibility
    R-->>P: Schema id
    P->>T: Id in the header + payload (every message)
    T-->>C: Id in the header + payload
    C->>R: Fetch schema by id on cache miss
    R-->>C: Schema
    C->>C: Decode payload
```

### Subjects, versions, and schema ids

A subject owns a line of schema versions. Suppose the Avro `Order` schema is the first version registered under
`orders-value` and the registry returns id 42. If the reply is lost, the producer can submit the same request again.
It gets 42 back and the subject still has one version.

When the team adds `currency` with a default, the registry accepts the new schema as version 2. If this schema is new
to the registry, it gets a new id, say 43. Yesterday's orders still carry 42. Consumers can cache both schemas by id.
Another subject that registers the same canonical schemas gets its own version history and uses the same global ids.

For Protobuf, Iggy resolves the pinned imports and compiles the schema into descriptors. It uses those descriptors
to check compatibility and assign a global id. Editing a Protobuf comment or changing indentation preserves both the
id and the subject version. Changing a field option changes the schema and, if compatible, creates a new version. The
comment example is Protobuf only. Avro canonical identity retains `doc`, so an Avro `doc` change gives a distinct
canonical identity in either matching mode.

A subject can opt into strict text matching. A Protobuf comment edit then creates a new version with the same id.
Fetching by subject and version returns the exact submitted text. Fetching by id returns the first submitted text for
that id that the caller can read.

### The schema id in the message header

Every Iggy message header ends with eight reserved bytes, which producers send as zero today. This proposal defines them
as shown below. The split into a `format` byte, a four-byte `schema_id` id and three more bytes follows the sketch in
[discussion 2554][discussion-2554].

| Field | Size | Meaning |
| --- | --- | --- |
| `format` | 1 byte | The format of the payload: 1 for JSON, 2 for Avro, 3 for Protobuf and 4 for Thrift. Zero means a custom format or no format stated, which is also what existing messages carry. The registry `schemaType` values `JSON`, `AVRO` and `PROTOBUF` map to 1, 2 and 3. Thrift has no `schemaType` yet. |
| `schema_id` | 4 bytes | The schema id as an unsigned little-endian integer, like the other header fields. Zero means the message has no schema id. |
| `message_indexes` | 3 bytes | For Protobuf, the message indexes described below. Zero for every other format. |

An Iggy producer sets `schema_id` to 42 and `format` to Avro, and sends the encoded Avro order as the payload with
nothing in front of it. A consumer that already knows the schema reads the same bytes as today. Messages stored before
the fields are defined have zero there and read as messages without a schema id. A topic accepts nonzero fields only
after its owner enables them with the topic option `message_schema_fields`. The option cannot be cleared once it is set,
and an older binary-protocol client cannot poll such a topic.
[Wire, storage, and SDK compatibility](#wire-storage-and-sdk-compatibility) explains why.

Kafka clients keep the Confluent format, which puts the numeric schema id in front of the record value.

| Bytes | Meaning |
| --- | --- |
| 0 | Zero marks the framing version. |
| 1 to 4 | The schema id is a positive, signed 32-bit integer written big-endian. |
| 5 onward | Protobuf message indexes, when applicable, followed by the encoded message. |

On a topic bound to a subject, the Kafka gateway converts between the two forms. On produce it removes the five bytes
and the message indexes from the front of the record value and writes the id and the indexes to the header. On fetch it
puts them back in front of every message whose `schema_id` is not zero. A Java producer with a Confluent serializer and
a Rust consumer with an Iggy deserializer can then use the same topic, and so can a Rust producer and a Java consumer.
Clients configured to put a schema GUID in a Kafka header must select payload-prefix mode.

A Protobuf schema is a `.proto` file that can declare several message types, and one schema id covers the whole file.
The message indexes say which of those types a payload holds, which the id alone cannot say. They select a type by its
position in the descriptor. The path `[1, 0]` selects the first nested message of the second top-level message. The
length and indexes are `2, 1, 0`, which encode as the hex bytes `04 02 00` using zigzag varints. The path `[0]` has a
shorthand encoding of `00`. Reordering message declarations can change what an index selects, so Iggy preserves their
order.

The header holds the encoded indexes unchanged, followed by zeros. Three zero bytes therefore select the first message
of the file. Three bytes are enough for a top-level message up to index 8191 and for a message nested one level deep
when both indexes are at most 63. When the encoded indexes are longer than three bytes, the three header bytes are
`FF FF FF`, which is not the encoding of any path, and the encoded indexes stay in front of the message in the payload.
In every other case a Protobuf payload is exactly the encoded message. Avro has no message indexes, so an Avro payload
is always exactly the encoded record.

### Registering and reading back

The orders producer registers its first Avro schema with this request.

```text
POST /schema-registry/subjects/orders-value/versions
{
  "schemaType": "AVRO",
  "schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"
}
```

In this example the response is `{"id":42}`. A consumer reading an order with that id fetches its writer schema with
`GET /schema-registry/schemas/ids/42`, even after version 2 becomes the latest version under `orders-value`. Registering
a schema is a management operation, so a producer that can only send messages cannot register one by itself. With
auto-registration disabled, it can look up schemas already registered under the topic's subject and fetch their pinned
imports.

### Compatibility rules and errors

Each subject carries a compatibility rule. The default rule is `BACKWARD`, which means consumers using the new schema
must still read data written with the previous one. Subjects can choose another rule, and a global default covers
subjects without an override. A failed registration stores nothing.

Suppose the team adds a required Avro `currency` field without a default. Yesterday's orders have no value for it.
Under `BACKWARD`, registration returns HTTP 409 with an `error_code` and a `message` explaining the
incompatibility. The team can test the change without registering it and request details with `verbose=true`.

### Enforcement is opt-in per topic

A topic owner opts in by binding the topic to a subject. Iggy then rejects a whole batch when one message fails the
[schema-id check](#the-schema-id-check-on-a-bound-topic). The check reads the schema id and the format and never the
payload. On a bound topic the Kafka gateway also removes and restores the Confluent prefix as described above.

Binding a topic to an existing subject requires permission to manage both. Binding it to a new subject creates the
subject with inherited settings and also requires global `manage_streams`, the same permission as direct creation of an
unbound subject. The topic accepts messages with an id once that subject's first schema is registered. A
binding applies to new writes. An owner can change or remove it. Iggy acknowledges the change under the binding fence
below, and no append lands under the previous binding after the change is acknowledged. A bound subject and its versions
are protected from permanent deletion.

## Reference-level explanation

### Integration with the existing server

- The server has no key-value store. Replicated metadata is a set of typed state machines for users and streams. One
  consensus group orders their operations, shard 0 applies them, and every shard reads the applied state through its own
  read handle.
- Every node tracks the highest metadata operation it has applied. A request can name the operation it needs, and the
  node holds the request until it has applied that operation or answers with a retryable error. The Rust SDK stamps
  each request with the highest commit it has seen.
- The HTTP listener runs on shard 0 and accepts bearer credentials as a JWT or a personal access token. Its default
  request limit is 2 MB. A follower relays a control-plane write to the metadata primary.
- The server never inspects a message payload. On produce it walks each message to verify checksums and nothing else.
- Every message header ends with eight reserved bytes. The message checksum covers them, and the server and the SDKs
  reject a message in which they are not zero. [Discussion 2554][discussion-2554] sketched a schema use for them. The
  guide table above gives the field meanings.
  [Wire, storage, and SDK compatibility](#wire-storage-and-sdk-compatibility) gives their byte layout.
- A batch is accepted or rejected as a whole. A rejected binary request returns a status code with an empty body.
- Topic options form a closed catalog. A critical option must also appear in the resource's critical-keys marker on
  creation and update. A node that does not know a marked option refuses to serve the resource.
- The Kafka gateway is a separate process that reaches Iggy through the Rust SDK. It produces and fetches as one Iggy
  user of its own. Every gateway-written message has a `kafka.v` mapping-version header. The gateway stores a record
  value as the payload and the record key in `kafka.key`. A null or empty value becomes one zero byte with a
  `kafka.value` marker. Original Kafka headers use the `kafka.h.` prefix. A record that does not fit header limits uses
  an envelope marked by `kafka.envelope`.
- The gateway stores records in Iggy's own message format so that a Kafka consumer can read a topic an Iggy producer
  wrote. On fetch it serves a message without `kafka.v` as a record whose value is the payload.
- The `kafka.` namespace is a storage-mapping convention, not authenticated proof of origin. A native producer can
  write the same markers.
- The Rust SDK has no payload serializer abstraction. Messages take raw bytes. The SDK can encrypt the payload and the
  user headers on the client, and it does not encrypt the message header.

### The first-release protocol surface

The compatibility claim covers the following operations, and the payload-prefix wire format as Kafka clients see it
through the gateway. It does not cover the entire Confluent product API.

| Operation | Routes |
| --- | --- |
| Register or look up a schema | `POST /subjects/{subject}/versions`, `POST /subjects/{subject}` |
| Read a version or its schema text | `GET /subjects/{subject}/versions/{version}`, `GET /subjects/{subject}/versions/{version}/schema` |
| List subjects and versions | `GET /subjects`, `GET /subjects/{subject}/versions` |
| Read by global id | `GET /schemas/ids/{id}`, `GET /schemas/ids/{id}/schema`, `GET /schemas/ids/{id}/versions` |
| Inspect references | `GET /subjects/{subject}/versions/{version}/referencedby` |
| Delete | `DELETE /subjects/{subject}`, `DELETE /subjects/{subject}/versions/{version}` |
| Configure compatibility and identity | `GET`, `PUT`, and `DELETE` on `/config` and `/config/{subject}` |
| Test compatibility | `POST /compatibility/subjects/{subject}/versions/{version}`, `POST /compatibility/subjects/{subject}/versions` |
| Import and inspect mode | `GET` and `PUT` on `/mode` and `/mode/{subject}` |
| List schema types | `GET /schemas/types` |

The routes accept `application/vnd.schemaregistry.v1+json`, `application/vnd.schemaregistry+json`, and
`application/json`, and return the corresponding registry JSON shapes. `deleted=true` applies to lookups and reads,
`permanent=true` to deletion, `verbose=true` to compatibility tests, and `normalize` to registration, lookup, and
compatibility tests. The Confluent 8.1.1 client sends `fetchMaxId=false` with id reads, and the routes accept it.
`fetchMaxId=true` adds `maxId`, the id high-water mark, to the response, as Confluent does. The default `format` is
supported. Other `format` values, schema contexts, schema tags, `version:-1`, GUID lookup, and the extended `guid`,
`ts`, and response `deleted` fields are outside this release. An unsupported value or field on a supported route returns
HTTP 422 with Iggy extension code 42290 where it affects a request. A route or operation outside the table above returns
HTTP 501 with Iggy extension code 50101. Every such body names the unsupported element in `message`.

Absent, null, or empty `metadata` and `ruleSet` objects are accepted. A nonempty `ruleSet`, or a nonempty
`metadata` object, returns HTTP 422 with Iggy extension code 42290 because the first release cannot honor the associated
behavior. Version records still reserve both fields for a later phase.

Missing subjects, versions, and schemas return HTTP 404 with codes 40401, 40402, and 40403 respectively. Invalid schemas
return HTTP 422 with code 42201. An incompatible registration returns HTTP 409 with code 409, as Confluent 8.1.1 does.
Later Confluent releases return 40901 there, which is a compatibility question for a later release. A compatibility test
returns `{"is_compatible":false}` for that candidate and includes a `messages` array only with `verbose=true`.

Other errors include 42203 for an invalid compatibility level, 42204 for an invalid mode, 42205 for a forbidden import,
and 42206 for a reference or dependent conflict. A submitted schema text above its size limit returns 42209, as in
Confluent. Iggy-specific quota exhaustion uses 42292. A change to a subject that hard deletion is still removing uses
42293. A hard deletion that a running backup holds back answers HTTP 409 with 42294 and is retryable. A full
registration queue returns HTTP 429 with Iggy extension code 42901 and is retryable. Storage, timeout, and forwarding
failures use 50001, 50002, and 50003, and an exhausted id space uses 50090. Codes 42290 to 42299, 42901, 50090 to 50099,
and 50101 are Iggy extensions to the mirrored numbering. They sit outside the codes that Confluent 8.1.1 defines, 42201
to 42211 and 50001 to 50004, so a client that branches on `error_code` never reads an Iggy cause as a Confluent one.
Every registry error body has `error_code` and `message`. Binary produce errors remain Iggy status codes with empty
bodies.

### Delete behavior

A soft delete marks a subject-version without removing its global id. Ordinary listings and latest-version reads omit
it, while `deleted=true` and global-id reads can still resolve it. The set of ids accepted on a bound topic includes
active and soft-deleted versions. Registering the same schema again under the same subject creates a new version with
the same global id, and soft-deleted versions continue to count toward the next version number.

Deleting a whole subject soft-deletes every version and removes its compatibility and normalization overrides. That
logical delete is one subject state change in one metadata operation, and reads apply it to every version without one
write per version. The subject record stores the highest version number that the delete covered, and reads treat each
version at or below it as soft-deleted, so a later registration that revives the subject leaves the older versions
deleted. A later hard deletion of the whole subject is resumable instead: the subject record stores a `deleting` state
and the next version key, each step removes at most 128 subject-version records and stops before its write passes 600
tested or written keys, counting the id, pin and reverse-reference entries of each removed version. A crash resumes from
that stored key. The metadata primary drives the steps, as it drives schema-option changes, and a new primary resumes
every subject in the `deleting` state after a crash or a view change. A DELETE whose wait times out returns a retryable
timeout, and the deletion continues. Reads treat the subject as deleted from the first step, and the last step removes
the subject record and its overrides. While the subject is `deleting`, registration, import, binding, and configuration
or mode changes for that subject name fail with HTTP 409 and Iggy extension code 42293, which is retryable after the
last step or an abort. Each step tests the subject state and the derived binding index entry in its conditional write,
so no version registered or bound during the deletion falls under a later step. Each step also tests the dependent list
of each version it removes. A pin from another subject can commit after the DELETE check and before a step reaches the
pinned version. A step that finds such a dependent aborts the deletion: it returns the subject to soft-deleted with the
versions not yet removed, and a waiting DELETE answers 42206. A later registration inherits the global configuration
unless a new override is created. Active dependents block deletion of a referenced version with HTTP 422 and error code
42206. A soft-deleted order still needs its pinned version of `Money` for replay. Iggy therefore proposes to allow soft
deletion of that dependency but to refuse permanent deletion until the last dependent version has been permanently
removed.

Hard deletion requires a preceding soft delete and a numeric version, not `latest`. It is refused while the version has
an active or soft-deleted dependent or while any topic is bound to its subject. A hard delete of a subject or version
that is not soft-deleted, and a repeated soft delete, answer with the HTTP status and error code that Confluent 8.1.1
returns for that case. The compatibility tests record each answer from the reference registry. Hard deletion also waits
for a running backup. The backup tool records a backup hold in the metadata before it copies partition data and releases
it when it takes its cut, and a hard deletion under a hold fails with 42294. A hold expires after a stated lease, so a
failed backup does not block deletion for good. The tool renews the hold while it copies, and it fails the backup if the
lease runs out. When the target is not the last subject-version that reports its global id, hard deletion removes only
that subject-version and its submitted text, and the id record and global schema record remain.

Removing the last subject-version that reports an id also removes its id record, and the global schema record when
no id record names it. The bound-topic rule is conservative because scanning all retained messages for an id is not a
registry metadata operation. Unbinding is therefore an administrative assertion that later deletion can make old
messages undecodable. The same assertion covers topics that enable `message_schema_fields` without a binding,
because those topics can store any id and the registry cannot detect which ones they stored. Hard deletion can
therefore make retained messages on an unbound topic permanently undecodable, and the operator asserts by deleting
that no such message names the version. Bound topics stay the only case the server itself blocks.

After a last copy is deleted, a later registration of the same canonical schema can receive a different id. Numeric ids
are never reused. Soft-deleted versions retain their numbers, while a hard-deleted version number can be reused by a
later registration, matching the existing protocol's behavior. A reused number cannot redirect a stored pin to another
schema. Hard deletion is refused while any version pins the target, and each stored pin also records the global id it
resolved. A lookup that finds a different id under a pinned number fails instead of returning the wrong schema.

### How clients reach the registry

The registry routes mount on the existing HTTP listener under the path prefix `/schema-registry`, so a client's base URL
is the listener address followed by that prefix. Every supported client is tested with such a base URL. A follower
relays a registry write to the metadata primary as it relays other control-plane writes. The registry routes have their
own request body limit, sized so that a 1 MiB schema still fits after JSON escaping and its reference list, because an
Avro schema is JSON inside a JSON string and can nearly double in size.

Iggy uses its existing bearer authentication. For clients configured for HTTP Basic, the registry also accepts an Iggy
username and that user's personal access token in the password field over HTTPS. Both forms use the token owner's
permissions. OAuth deployment support is outside this proposal.

A subject name is valid UTF-8 of 1 to 255 bytes, with no NUL or other control character. The registry compares subject
names byte for byte and applies no Unicode or case normalization. Creation, import, configuration, mode changes, and
binding all enforce that rule before they store or name a subject. Subject names can contain a slash. Version 8.1.1 of
Confluent's Java Protobuf serializer sends subject `common/money.proto` as `common%2Fmoney.proto` in the path, and the
router must treat it as one path parameter. With auto-registration disabled, the serializer still issues POST lookups.
`Permissioner::append_messages` or `Permissioner::poll_messages` on a topic bound to the subject authorizes them, as
[Permissions](#permissions) defines, and a lookup cannot create a version.

A deserializer with an empty cache requests the root schema by id with the subject in the query string. The
response includes the reference list. For each import the client can fetch the pinned subject version with
`deleted=true`, so replay can resolve a soft-deleted dependency. Iggy's own serializers and the Kafka gateway use the
same HTTP routes in the first release.

### Schema identity and canonicalization

#### Global records and version records

A global schema record is the canonical identity of one root schema. It contains the schema type, canonicalization
version, canonical form of the root schema, and sorted resolved references. It does not embed the canonical forms or
submitted texts of its references. A separate global id record maps each numeric schema id to one global schema record.
Ordinary registration creates the two together. Import, described below, can add another id record for an existing
global schema record so that a source registry's distinct ids stay fetchable after Iggy canonicalization merges them.
Each resolved reference carries its `name`, `subject`, `version` and the global id that resolution found, so a stored
pin names exact bytes even if a subject name or version number later names another schema. The global record holds no
submitted text. A subject-version record contains the global id that its version reports, the metadata commit position
that created it, its exact submitted text, its resolved references in the same form, its deletion state, and empty
slots for `metadata` and `ruleSet`. The commit position is part of the stored record and its snapshot form, so replay
and snapshots preserve it. This separation lets a strict subject retain byte-distinct versions without multiplying
canonical identities for schemas that have the same meaning. A fetch by id reads the first submitted text among the
readable versions that report that id, as the permission rules below already state. The first text is the one whose
subject-version record holds the lowest stored commit position, so every node picks the same one.

The fingerprint is BLAKE3-256 over a domain-separated, length-prefixed encoding of the schema type, canonicalization
version, canonical form, and resolved references sorted by `name`, `subject`, `version` and global id. Reference order
does not affect identity. Duplicate entries with the same `name` must be identical after sorting. Two different pins for
one `name` are rejected as ambiguous. Changing a pin changes the fingerprint even when the parent text is unchanged. The
hash is an index, never the identity decision. On a fingerprint hit the registry compares every field that the
fingerprint encodes byte for byte before it reuses the id: the schema type, the canonicalization version, the canonical
form, and the `name`, `subject`, `version` and global id of every resolved reference. A fingerprint hit with different
bytes allocates a new id for a distinct schema and logs the collision.

Canonicalization versions are format-specific, such as `protobuf-v1` and `avro-v1`. An upgrade never recomputes a
stored fingerprint under a new algorithm. Semantic lookup canonicalizes the candidate under every supported
algorithm version, collects every fingerprint hit, and byte-compares each hit as above. Registration first looks for
the candidate among the target subject's versions and reuses that version's reported id. Otherwise, when byte-equal
hits under one canonicalization version name one global schema record through several imported id records, a new
subject version reports the lowest of those ids. A candidate that matches two different global schema records, or
matches through two canonicalization versions with different canonical bytes, fails with HTTP 422 and Iggy extension
code 42291, and no rule picks the newest match first. Registration uses the newest algorithm only for a genuinely new
schema. Lookup tries only canonicalization versions that a stored global record of that format still uses, and the
starting bound is four such versions per format. A version retires from candidate lookup when its last global record
is deleted. The store records the distinct versions in use, so lookup cost stays bounded by stored state instead of by
release history. Changing the canonical form requires tests that check existing ids across the upgrade.

#### Semantic and strict matching

Semantic matching is the registry default. Strict text matching requires a subject override of `normalize=false` in the
subject configuration. A request with `normalize=true` selects semantic matching. An omitted or false request flag uses
the subject setting, as in Confluent, where the request flag can only turn normalization on. A change to that setting
advances the subject revision.

Strict matching adds a byte comparison when looking up a subject version. Both modes use the same canonical
identity and compatibility checks. An accepted change to an annotation creates a version in either mode.

#### Protobuf canonical form

The Protobuf handler compiles the root and its pinned imports into a transient graph of `FileDescriptorProto` records
for resolution and compatibility. The stored canonical form contains only the root file's canonical
`FileDescriptorProto`, with its import names and indexes. The descriptors of pinned imports come from their own global
records during resolution and compatibility checks and enter the candidate's fingerprint only through the pins and
their global ids. A different fingerprint alone says nothing about whether the change is compatible.

Canonicalization removes `SourceCodeInfo` and clears the synthetic root filename. It keeps import names, sorts
dependencies, and remaps the `public_dependency` and `weak_dependency` indexes. Option fields are serialized
deterministically by field number. Repeated option values retain their order.

Message, nested-message, field, oneof, enum-value, and extension declaration order remains unchanged. In particular,
top-level and nested message order cannot be normalized away because wire message indexes depend on it. Syntax,
editions, package names, defaults, JSON names, reserved ranges, custom options, and uninterpreted options remain in the
canonical descriptor. Unknown options are not discarded merely because the registry does not understand them.

#### Avro canonical form

The Avro handler parses named types with their namespaces and emits deterministic JSON for the submitted root schema.
Primitive schemas use their simple form, names are fully qualified, redundant namespace attributes are removed, and
object keys are sorted. Array order is retained, including record fields, union branches, and enum symbols. Defaults are
rendered from their parsed JSON values rather than their source formatting. A separately referenced schema stays a name
and a pin in the root canonical form, so the canonical form never embeds a referenced schema body.

Unlike Avro Parsing Canonical Form, this rendering retains `doc`, `default`, `aliases`, logical types, and custom
properties. Those fields affect compatibility, annotations, or later validation and cannot be stripped from identity.

#### Requirements for later formats

JSON Schema canonicalization must define dialect selection, `$id` and base-URI handling, `$anchor`, `$dynamicRef`,
unknown keywords, and deterministic JSON rendering before JSON Schema support is complete. Thrift canonicalization
must define defaults, namespaces, typedefs, includes, services, field ids, requiredness, and annotations. Neither
format is claimed to have a settled canonical form in this RFC.

### References between schemas

A schema may name other schemas as dependencies. For a separately registered dependency, the request gives its import
name, subject, and version. The registry resolves each pin against an active or soft-deleted stored version, records
that version's global id in the stored pin, and rejects a missing pin before writing a version. Later reads and imports
resolve a stored pin through its recorded global id and check it against the named subject and version, never through
the version number alone. The resolved graph is immutable when dependencies gain newer versions later.

Suppose `order.proto` imports `common/money.proto` and uses `payments.Money`. The producer supplies reference name
`common/money.proto`, subject `payments-types`, and version 3. The Protobuf handler matches the import path, loads that
version, and resolves `payments.Money` through its descriptors and pinned imports. A missing version or type fails the
registration.

The import path and subject name serve different purposes. A serializer can use the filename as the dependency subject
or choose another naming strategy. A well-known type such as `google.protobuf.Timestamp` can resolve from the bundled
descriptor set when no explicit reference is supplied. An explicit reference always wins.

Two imports that lead to the same pinned file reuse one descriptor. Conflicting definitions of one fully qualified
type in a graph fail registration and identify both paths. For Avro, nested named records must resolve even when the
client lists the outer dependency first. Resolution repeats until all names resolve or no progress is possible.

### Compatibility checking

The registry accepts the seven Confluent levels: `NONE`, `BACKWARD`, `BACKWARD_TRANSITIVE`, `FORWARD`,
`FORWARD_TRANSITIVE`, `FULL` and `FULL_TRANSITIVE`. The default is `BACKWARD`. A backward check reads data written
with an older version through the candidate, a forward check reads data written with the candidate through an older
version, and a full check does both. The per-format rules follow Confluent 8.1.1, the Avro specification's schema
resolution for Avro and Confluent's Protobuf rules for Protobuf. A corpus of schema pairs runs through both
registries, and each verdict must match.

The registry parses each candidate and compares it with every active version required by the subject rule. A transitive
rule checks every earlier active version, and a plain rule checks only the latest active version. Soft-deleted versions
do not participate. A failed check leaves the subject unchanged. One registration task parses each distinct canonical
form once and caches its parsed descriptor or schema by global schema record for every comparison and conflict repeat
in that task. The cache counts against the same transient reservation. It does not persist across registrations.

One format interface covers parsing, canonicalization, fingerprinting, reference listing, and compatibility. The
registry core handles subjects, versions, ids, configuration, and permissions once.

The registry parses and compares schemas before submitting the metadata operation. Parsers and compilers such as the
Protobuf descriptor builder run as one call with no yield point inside, so this work runs on dedicated registry threads
off the shard threads, as [Resource limits and shard access](#resource-limits-and-shard-access) defines. Shard 0 only
receives the result and submits the final conditional store commit, which alone enters metadata replication. Dependency
count, graph bytes, descriptor nodes, and compared versions all have hard limits under the quota rules below.

### Key-value store assumptions

The registry would use Iggy's proposed metadata key-value store. That store is separate work, tracked on its own
ticket, and the two efforts proceed at the same time. The registry therefore codes against a small generic interface,
and the requirements below are the list both sides check against as the store takes shape. A temporary, simpler
storage implementation of the same interface can support a proof of concept, serializer work and registration tests
during development. The registry does not ship until the finished Iggy store sits behind that interface, and the
registry work can stay on its development branch until then.

| Operation | What the registry needs |
| --- | --- |
| Read by key | Fetch a global schema, subject-version, configuration, or revision. A list or latest-version read returns the node's applied state. A caller that needs its own earlier write passes that write's position as `minimum_metadata_op`. |
| Scan a prefix | List subjects, versions, versions by reported global id in commit-position order, and reverse references in key order. |
| Read at a commit position | Read every record of one lookup, fetch or reference graph as of one commit position, so a commit between two key reads never returns a torn graph. The read pins that position and every body it names until the caller releases it. Pinned records and bodies count against one stated pinned-byte budget, and a read that cannot pin within it fails retryable instead of reading a moving state. |
| Conditional write | Test the revision of every key that the check read, and publish all registration changes atomically. At the reference quota the write set has at most 600 tested or written keys, as the paragraph after this table lists. The store stamps a created subject-version with the commit position at apply. |
| Derive the binding index | Take the topic option `schema_subject` as the only durable binding record. In the same metadata apply that creates, updates, or deletes a topic, rebuild the derived subject-to-topics index entry for that topic. The index is derived state that recovery can rebuild from topic options. It is never a second binding write. A resolved topic operation that creates a subject creates that subject in the same metadata operation that stores the option. |
| Authorization order | Order registry and binding writes with permission changes in one sequence, and check permissions at apply against the committed state. |
| Durable commit | Acknowledge a registration only after a quorum commit backed by recoverable stable-storage copies, the `Persisted` level of the topic durability option. The registry takes this stronger level for every write, because one store serves topics at both durability levels. |
| Visibility after commit | Return no id to a client and publish none to a shard before its write is committed and durable. A committed id never rolls back, so a view change cannot hand the same id to another schema. |
| Confirmed commit position | Report a position confirmed in the primary's current view by a quorum round, equivalent to a read index, with the view and highest committed position the quorum witnesses. A primary that cannot finish the round reports none. Each write returns a position for `minimum_metadata_op`. Wait for the higher of that confirmed position and any request position before every negative registry answer. |
| Replication and state transfer | Hold the same records on every node, and carry them with state transfer, backups and restore. |
| Restore cut | A backup tool copies the partition data first. It then takes a confirmed commit position as its cut, pins one registry snapshot at that position, and copies only from that pin. Hard deletion waits for the cut, and an unbind or hard deletion after it never enters the backup. Restore serves no partition until the registry reaches the cut, so every restored id on a bound topic resolves. Iggy backups are node data-directory copies today, so this tool is part of this work. |
| Version gates | Version the snapshot and wire formats so each build accepts only its stated snapshot range. A reading build takes formats from its `MIN_READABLE_SNAPSHOT_FORMAT_VERSION` through its `SNAPSHOT_FORMAT_VERSION`, and that upper bound makes an older build refuse a newer snapshot. |
| Bounded values | Store a 1 MiB root schema text, a 2 MiB root canonical form, one conditional write of at most 4 MiB, and 256 MiB of logical bytes in total. The write holds the root text, root canonical form, records and pins by id. It never embeds referenced schema bodies. The store states how many physical copies each logical byte takes in memory, journal, snapshots and state transfer, and sizes its disk and memory budget as that multiple. |
| Checkpoint on bytes | Count journaled bytes of each metadata write against one byte budget. Start a background checkpoint at half the budget. Force one when the free budget falls to a full prepare queue, `max(64, prepare_queue_depth)` operations at 4 MiB each, the margin that already-pipelined writes use after a failed checkpoint. Validation keeps the budget at least twice that margin. Today the checkpoint counts operations, not bytes, so the store adds both triggers. |
| Shard access | Give each partition owner shard a synchronous, allocation-free read of one atomic topic view, with no cross-shard message on the ordinary produce path. The view pairs the fields flag, bound subject, schema-option revision, applied position, and a shared immutable sorted id-and-type set per subject. Search that set by binary search and replace the whole view at one commit position. |
| Delete by key | Remove individual version, id and global schema records during hard deletion, with their derived entries in the same write: the fingerprint index entry, the reverse-reference entry of each pin, and the record of canonicalization versions in use. |

The conditional write set covers the subject with its configuration and mode, the global configuration and mode, the
fingerprint index entry, the global schema and id records, the id high-water mark and tombstone set, the global quota
counters, each referenced version, and the reverse-reference entry and dependent-list revision update for each pin. At
apply the store also tests and updates the subject, version and logical-byte counters, so parallel registrations cannot
pass one stale quota read. Each hard deletion and the tombstone that retires its id publish in the same conditional
write, with no visible state between the record removal and the tombstone. A key that the check found absent, such as an
id, fingerprint or subject-version key, is tested as absent, so the write fails if another write created it. A derived
binding index entry carries a revision that each rebuild advances, so a deletion step can test it. A metadata checkpoint
writes only the registry records and bodies changed since the previous checkpoint, as stream checkpoints write only
changed streams.

#### Commit and recovery

The metadata consensus group and each partition order their operations separately. A metadata checkpoint saves a
snapshot at a committed operation. For streams, a checkpoint writes only the streams changed since the previous
checkpoint ([apache/iggy#5118](https://github.com/apache/iggy/pull/5118)) to new segment files and records every file
making up the snapshot in a root. Iggy records the operation and snapshot checksum in the superblock before reclaiming
the corresponding journal entries. Recovery restores the snapshot and replays subsequent committed operations.
Partitions checkpoint independently, including when the write-ahead log reaches a size limit or a partition has been
idle.

A producer can register a schema and append an order before the next metadata checkpoint. After a restart the order
may already be in a partition segment. The registry must recover the acknowledged id and its pinned imports even if
the registration was still in the journal. The partition offset cannot tell the registry which metadata operation
to replay.

The proposal puts registry writes in the metadata consensus group. The topic option `schema_subject` is the only
durable binding record. A resolved topic operation that must create the subject and store that option applies both
changes in one metadata operation, and the same apply rebuilds the derived subject-to-topics index entry. Topic and
stream deletion remove the option with the topic and rebuild the derived entry in that apply. No binding record waits
for a second store write, so a crash cannot leave a binding without its subject or a stale binding without its topic.
Recovery can also rebuild the whole derived index from the topic options in a snapshot.

Where the schema bodies live inside that storage is an open choice for the store owners. Bodies can sit inside metadata
snapshots with the records that reference them, or snapshots can reference immutable bodies the store persists
separately, much as a stream checkpoint root now lists segment files holding only changed streams. The second layout
keeps snapshots smaller, but the store must then persist each body before its id becomes visible and keep it for as long
as any snapshot, journal entry, backup or state transfer can still reference it. Each separately stored body, a
canonical form or a submitted text, carries a BLAKE3-256 checksum over its exact stored bytes. That checksum is separate
from the identity fingerprint, which covers other bytes and can collide by design. Load and state transfer verify the
checksum before any id that names the body turns visible. The prepare that first names a body carries its bytes once,
inside the 4 MiB conditional-write bound, and the metadata journal syncs that prepare before the replica acknowledges it
(`core/journal/src/prepare_journal.rs`). Until a checkpoint, the journal entry is the durable copy. A checkpoint writes
each body that a committed entry names to a temporary file, syncs the file, renames it into place, and syncs the
directory before the superblock update lets the journal drop that entry, as stream segment files are written. An
uncommitted prepare therefore leaves no body file. No replica fetches a body on the acknowledgment path. A later state
transfer or checksum repair can still fetch one by checksum. The store reclaims a body file only when nothing names it:
no snapshot, no pinned read, no checkpoint in progress, no journal entry after the last checkpoint, no state transfer in
progress, and no backup copy in progress. A later registration can name a reclaimed checksum again, and a checkpoint
that finds a verified file with that checksum reuses it. At boot the store removes body files that no snapshot root
lists, as boot removes leftover snapshot segment files today. Separately stored bodies are content-addressed by that
checksum. When one copy fails its checksum, the store first fetches the body with the same checksum from another
replica, a snapshot, or a state-transfer source, verifies the fetched bytes, and atomically replaces the bad local copy
through the same sync, rename, and directory-sync sequence. It reports a storage error only when no surviving copy
verifies. A body that fails its checksum never becomes a silent wrong schema. The test plan compares both layouts
against the recovery and latency requirements.

#### Concurrent registration and deletion

The registry checks compatibility before submitting the write. It records the revision of each subject, configuration
and referenced version used in that check. A subject's revision changes with its history, settings or bindings. Checking
the subject revision covers earlier versions used by a transitive comparison. The list of versions that reference a
version has its own revision, which only deletion checks. A new dependent therefore does not force a concurrent
registration that pins the same version to repeat its check. If an input has changed by the time the write is applied,
registration reads it again and repeats the check.

The write checks the fingerprint lookup, id records, tombstones, and id high-water mark before publishing a new global
record, subject version, references and high-water-mark update together. An existing canonical schema reuses its id. A
retry matching an active version leaves the history unchanged.

Deletion checks the same revisions and the revision of the dependent list. A soft-deleted order still references its
pinned version of `Money`. Permanent deletion of that version and registration of an order referencing it cannot both
succeed. Binding changes check the current subject and topic revisions, including whether the subject already exists.

#### Id allocation and import

Ids and versions occupy the positive signed 32-bit range. The registry stores an id high-water mark, the highest id it
ever allocated, imported, or retired. Ordinary allocation takes one above that mark and raises it, so it never fills a
gap or reuses a value after hard deletion. A request that needs id 2^31 or a version above 2^31-1 fails before commit.
Id-space exhaustion returns error code 50090 and requires operator intervention rather than wraparound.

`READONLY` rejects writes. Subject-level `IMPORT` requires an empty or nonexistent subject. Global `IMPORT` requires an
empty registry. The mode change tests emptiness when it applies, against the committed state, under the same revision
check as other writes. Import accepts an explicit positive id and version, validates the schema and references, and
skips the compatibility check so existing history can be restored. The registry keeps a tombstone for every id that hard
deletion retires, stored as sorted ranges of retired ids. Adjacent ranges merge, and ids are allocated in order, so
register-and-delete churn usually extends one range instead of adding a record per id. The ranges count against the
logical-byte quota. An explicit id at or below the high-water mark is accepted when it is currently unassigned and no
tombstone retires it, with no requirement that imports arrive in ascending id order. It is also accepted when it already
names the same canonical identity, which makes a repeated import a no-op for that id. An import whose subject and
version already exist with a different reported global id fails with 42205. A retired id, or an id assigned to a
different canonical schema, fails with 42205. When the candidate's canonical identity already has an id but the imported
id is free and not retired, import creates an id record for the imported id that names the existing global schema
record. The imported subject-version reports the imported id, so fetch by that id and fetch by subject and version
return the same id and the imported exact text. Import advances the high-water mark in the same commit when the explicit
id is above it. Dependency order still applies: every pinned version must exist before a version that references it.
That is a graph order, not a numeric id order. Returning the subject or registry to `READWRITE` uses the same
revision-checked write path. Bulk export and import tooling are separate work.

#### When a node can report an unknown schema id

A producer can register over HTTP and immediately send on another connection. A consumer can also look up through a
different node or user. Iggy requests can specify `minimum_metadata_op`, the earliest metadata operation the node
must have applied. A separate connection may have no record of the registration.

Store writes share the metadata commit sequence, because a resolved topic operation creates a subject and stores the
topic option in one metadata operation. A miss causes the node to ask the metadata primary for a confirmed commit
position, wait until it applies that position, and check again. The primary confirms its leadership in its current view
with a quorum round, equivalent to a read index, and returns that view with the highest committed position the quorum
witnesses. It confirms only after it applies its view start and reaches its recovery barrier, the same conditions the
current metadata floor checks in `core/server/src/http/forward.rs`. A primary that cannot complete the round, or learns
of a newer view during it, returns no position. The existing metadata floor rests on a freshness lease and is not
strictly linearizable, so it can raise the local wait target but cannot by itself authorize a negative registry answer.
A miss shares only a confirmation round that the node sends after the miss arrives, because a round already sent can
predate a registration that the client saw acknowledged. Misses that arrive while a round is in flight share the next
round, as `FloorReads` in `core/server/src/http/state.rs` does for the metadata floor today. A timeout is retryable.
This rule applies to every negative registry answer, an unknown id, a missing subject, or a missing version, and to
writes to bound topics. A node reports the negative answer only after the wait reaches the higher of the confirmed
position and any `minimum_metadata_op` from the request.

One produce batch waits at most once for the node to catch up before its missing ids are rechecked. A known id never
waits. The node keeps no negative cache after that wait ends. It still rate-bounds confirmation rounds: one node starts
at most one round per 100 ms, and a miss past that bound answers `SchemaMetadataPending` without a round. An advance of
the applied frontier starts no round. It only rechecks waiting misses against the local view. That reuses no negative
answer, so it cannot turn a new registration into `InvalidSchemaId`. The SDK driver backs off exponentially with jitter
between its own resends. A producer that keeps sending an unknown id therefore costs one bounded wait per batch outside
the sharing window, and the admission budget bounds each wait. After the wait reaches the waited position on the owner
shard, an id the bound subject still lacks answers `InvalidSchemaId`. A timeout answers `SchemaMetadataPending`, never
`InvalidSchemaId`.

Positive registry reads make a narrower claim. A fetch of one record or one reference graph reads at one commit
position, so it never mixes records from two commits. Subject and version lists, `latest`, configuration, mode, and
`referencedby` return the answering node's applied state unless the request carries a higher `minimum_metadata_op` or
the caller's session floor already covers a write. To a caller with neither, a list can omit a just-committed subject
and `latest` can name an older version. The negative-answer rule above is the only cross-node freshness promise.

The first setting of `message_schema_fields` and every setting, change, or removal of `schema_subject` is a
schema-option change. Each carries a schema-option revision, its metadata commit position. Within one binding revision
the set of accepted ids only grows, because registration adds ids and hard deletion is refused while the subject is
bound. Iggy acknowledges a schema-option change, including a topic creation that sets either option, after two steps.
The reply carries its commit position:

1. The change commits in the metadata consensus group.
2. Each existing partition of the topic commits a partition operation that raises its `required_metadata_frontier` to
   the schema-option revision, as an installed history transition raises it today. The same operation raises a partition
   field `required_schema_revision` to that revision, and partition snapshots and state transfer carry that field. A
   partition created by the change, or later by `CreatePartitions`, initializes `required_metadata_frontier` from its
   creation operation, as today, and `required_schema_revision` from the topic's stored schema-option revision, so a new
   partition never waits for a schema event that already happened.

Owner shard views apply the change as they apply metadata, and the acknowledgment does not wait for them, because the
second gate below answers `SchemaMetadataPending` from an owner whose view lags. The owner decides each batch against
its own view where the prepare takes its offsets, as described below. Two gates keep a batch under the previous flag or
binding after the acknowledgment, and neither needs a field on the wire:

- A node whose metadata predates the change cannot dispatch to the partition, because the existing gate compares a
  request's `metadata_watermark` with `required_metadata_frontier`, at admission and again at queue promotion, and
  answers `TransientNotAccepted`.
- An owner whose view carries a schema-option revision below `required_schema_revision` rejects every batch with
  `SchemaMetadataPending` until its view catches up, before it decides a flag-dependent field error. This covers a
  partition view change that elects a primary whose view lags. The gate does not compare the view with
  `required_metadata_frontier`, because session retirements and history transitions also raise that frontier, and
  the view changes only on schema events.

The same `required_schema_revision` check runs before a poll that depends on the flag and again when a deferred poll
completes. A poll that parked before the first enable change therefore takes the client-version gate under the view at
completion, not the view at park time. A poll owner whose view lags `required_schema_revision` holds or rejects the poll
as retryable and serves no messages under a stale flag value. Once its view reaches that revision, the flag in that view
decides the older-client poll gate. A producer therefore cannot store the first nonzero fields after an acknowledged
enable change ahead of a poll owner that still serves the topic as if fields were disabled.

A replica that is down does not block the change, because step 2 needs a partition quorum and not every replica. A
partition without a quorum delays the acknowledgment until it recovers.

The metadata primary drives step 2. The step is idempotent, because raising a frontier to a value it already holds
changes nothing. The durable topic record and its snapshot form store the latest schema-option revision and an
acknowledged schema revision beside the options. When step 2 finishes on each partition of the topic, the primary
commits the acknowledged revision in a small metadata operation, and the reply does not wait for it. After a crash or a
view change, the new metadata primary repeats step 2 for each topic whose acknowledged revision is below its
schema-option revision. A caller whose wait for the acknowledgment times out receives a retryable timeout with the
commit position. The change stays committed, and a retry of the same change waits for the same steps and acknowledges.

#### Resource limits and shard access

The values below are starting points for measurement. They are conservative and become configurable server defaults
only after checkpoint and produce costs are measured.

| Limit | Starting point for measurement |
| --- | --- |
| Submitted schema text | 1 MiB per root schema |
| Root canonical form | 2 MiB per root schema |
| Conditional registration write | 4 MiB, including root text, root canonical form, records and pins |
| Resolved references | 256 distinct versions and 16 MiB of schema text read per graph |
| Reference depth | 64 |
| Parsed descriptor or schema nodes | 1,000,000 per registration |
| Versions per subject | 1,024 |
| Subjects per registry | 10,000 |
| Versions per registry | 100,000 |
| Registry logical bytes | 256 MiB across bodies, canonical forms, records, indexes, pins and tombstones |
| Compared canonical bytes per registration | 64 MiB in total across every compared version |
| Node comparisons per registration | 4,000,000 in total across every compared version |
| Transient registration memory per node | 512 MiB reserved before a task parses its graph |
| Concurrent registration tasks per node | 8, with a queue of 64 |

A schema that does not parse fails with 42201, and a submitted schema text above 1 MiB fails with 42209. Every other
per-request work or size limit in the table is an Iggy limit and fails with 42292, so a valid schema never takes a
Confluent invalid-schema code for an Iggy resource limit. A registry or subject quota failure also uses 42292. A full
registration queue returns 429 with code 42901. Parsing, descriptor compilation, canonicalization and compatibility
comparison run on dedicated registry threads, not on shard threads. The shard executors disable compio's blocking pool
with `thread_pool_limit(0)` in `core/server_common/src/executor.rs`, so the registry starts its own OS threads at boot,
as the diagnostic snapshot in `core/server/src/snapshot.rs` uses its own thread today. The starting count is two
threads. Each runs a single-threaded executor and hands each result back to shard 0 through a channel. The threads are
pinned to cores outside the shard set when the machine has such cores and are otherwise unpinned, and the produce
budgets in [Testing](#testing) measure their effect on each shard. Shard 0 authenticates and bounds the request, hands
its owned bytes to a registry thread, and later submits only the conditional store commit. The registry thread decodes
the request JSON and reads the referenced and compared versions from the store. External parser and compiler calls have
no yield point inside them. Iggy's own graph walks and comparison loops yield to the thread's executor after each 64 KiB
of input and after each 4,096 node comparisons, so one task does not starve the other tasks on that thread. The yield
slice never replaces the total caps. One registration stops with 42292 when its compared bytes or node comparisons reach
the total in the table, across every version it compares against and every repeated check after a revision conflict.
Each task reserves against the transient memory budget before it parses. As starting expansion factors, the reservation
charges 8 bytes per input byte for the whole resolved graph plus 256 bytes per parsed node. The node count is known only
after a parser call returns, so the reservation charges a node bound before the parse: the smaller of the node cap and
the input byte count, because each parsed node takes at least one input byte. It also charges every distinct compared
version once because the task caches its parsed form. Those factors are release-gated measurements, not a claim about a
parser's internals: the conformance corpus at the input and node caps must show peak retained task memory at or below
the reservation before the defaults ship. A queued request's body bytes count against the same budget from the moment
shard 0 accepts the body. A task that cannot reserve waits in the queue, and a task whose reservation alone exceeds the
budget fails at once with 42292. Eight tasks therefore cannot multiply reserved memory past the total. At the caps one
task can reserve most of the budget, so the largest graphs run one at a time while small graphs share the other slots.
The measured defaults must keep a request inside each per-request cap within the budget. The limits bound total work
without claiming a wall-clock deadline for one monolithic parser call on every machine. The shard-0 budget in Testing
measures the final commit and any interference from the registry threads under this model, not parser time on shard 0.

Metadata state is held in memory on every node and checkpointed. A thousand 10 KiB schemas add about ten megabytes
before indexes, while ten thousand 100 KiB schemas add about a gigabyte. The one logical-byte quota counts original and
canonical bodies plus records, indexes, pins and tombstones, so the second case cannot arise inside one part of the
accounting. Physical copies take the multiple that the store requirement above states. Store owners must confirm where
values reside and the real checkpoint cost before the defaults ship.

The registry HTTP listener runs on shard 0, which authenticates and bounds each request and submits its final store
commit. The registry threads above do the parsing and comparison between those steps.

`convert_request_message` stays a structural admission walk. It validates the batch layout and checksums and exposes the
raw schema bytes of each frame, and it decides no schema status. In particular, it does not decide whether nonzero bytes
are allowed, because that depends on the topic view. It records one `any_nonzero_schema_fields` flag in a small local
sidecar at no extra pass. The convert error branch in `admit_request` answers the mapped structural status to the
waiting client instead of dropping the reply. On an encrypted stream whose owner view shows a bound topic, the first
plaintext convert adds the counts of zero-id messages and zero-id Kafka tombstones to that sidecar, read from their
plaintext user headers before `encrypt_batch_request` runs. The partition is already in scope at that call site
(`core/partitions/src/iggy_partitions.rs`), so an unbound topic reads no user headers. If the verdict finds a bound
topic and a sidecar without counts, because a binding arrived between the two steps, it answers `SchemaMetadataPending`
and the resend counts. The sidecar travels with the local request entry, never on the wire or in a prepare, and the
encryption rebuild copies bytes 40 to 48 unchanged. The second convert of that canonical encrypted batch takes its fast
path and recomputes only the one flag.

The schema verdict is a separate header-only walk where the prepare takes its offsets, after the backup gate, the
request dedup lookup, and `admit_producer_batch`. A retry of a committed batch therefore keeps its original outcome. The
walk follows frame lengths without reading payload bytes. It serves no verdict while the owner view lags
`required_schema_revision`. Once the view reaches it, a batch whose convert sidecar reports no nonzero schema byte on a
topic that the view shows unbound needs no walk at all. That skip keeps topics that never opted in off the schema path.
Otherwise the walk validates the field syntax, applies the flag rules, and, on a bound topic, binary-searches each
message's id in the view's sorted set, with the previous message's pair as a one-entry cache. It collects no
distinct-pair set. Its error list and unknown-id list are fixed arrays of 16 entries plus a total count and an overflow
flag for unknown ids past the cap. Only a bound topic reads user headers, and only for zero-id messages. On an encrypted
stream it uses the plaintext tombstone count from the sidecar instead of reading ciphertext headers. A send that waits
in the request queue runs this walk again in `drain_request_queue_into_prepares`, which already repeats the history and
metadata frontier checks at promotion. The encrypted-stream sidecar stays with that queued request.

A partition that places batches in the object store first looks the request up in the partition's request dedup state in
`admit_fresh_send`, as the direct path does before its verdict. A retry of a committed batch takes its recorded outcome
and runs no verdict. A new request runs the same full verdict on the primary owner shard before the upload, while user
headers are still plaintext, and the partition later receives only a `PlacedBatch`. A bad batch therefore costs no
upload. The staged send keeps the schema-option revision it used in memory with the queued request, and the
`PlacedBatch` record does not change. Where the prepare takes its offsets, the partition compares that revision with the
current view. Within one binding revision accepted ids only grow, so an equal revision keeps the verdict. A different
revision answers `SchemaMetadataPending` and leaves the uploaded bytes in the object with nothing that names them, as a
refused duplicate does today.

When the verdict finds an id that the view lacks, or the view lags `required_schema_revision`, the partition rejects the
batch without waiting. Its internal reply names at most 16 missing ids, the overflow flag, every deterministic error
class it found, and the commit frontier its view has applied. The connection shard gave the batch to the partition at
submit and keeps no copy, so it does not send the batch again. Its reply task waits for the confirmed position above,
then sends one `PartitionRead::SchemaRecheck` cross-shard read to the owner with the capped ids, the waited position,
and the overflow flag. Only this miss path uses a cross-shard read, with a matching `PartitionReadReply::SchemaRecheck`.
The owner answers from its own view once that view reaches the position. A capped id that is still absent there proves
the batch bad, and the reply task answers the deterministic class with the highest precedence among the classes that the
reply named, and `InvalidSchemaId` for the ids still absent. When every capped id is known there, the owner view caught
up with `required_schema_revision`, or the wait times out, the reply task answers the retryable `SchemaMetadataPending`,
and the client sends the batch again. With the overflow flag set, that resend names the next unknown ids, so each round
settles up to 16 ids and a bad batch ends with `InvalidSchemaId` after a bounded number of resends. The partition's
request path never waits on metadata. If every shard can read the store, the view comes from store snapshots. Otherwise
registration and deletion publish the view beside replicated topic metadata. Today a partition copies its topic options
once, when it is built (`set_runtime_options`), and the partition plane has no metadata access. Publication of the
atomic view replaces that copy, the flag, the binding, its revision and the id set in one swap on the owner shard, under
the acknowledgment rule above.

### The produce path and batches

An opted-in topic rejects the whole batch when any message fails the schema-id check. Partial acceptance is outside this
proposal because it needs per-message outcomes and retry semantics that avoid duplicating accepted messages. A batch may
contain different valid ids.

The server reads the `format` and `schema_id` fields of each message header in the header-only verdict described above.
The fields stay in clear text in the header. On a server-encrypted stream, only the zero-id tombstone count comes from
the plaintext convert before encryption. Every other verdict input is a header field or a frame length, so the walk can
run on the canonical encrypted batch and never reads the payload. The verdict runs after authorization and before
replication. It validates every message, collects at most the first 16
errors plus one total count, and then rejects the batch. The binary reply carries one of the new statuses below with an
empty body, so an SDK user receives the status and no per-message detail. That limit is accepted for the first release,
because a rejected binary request returns no body today. The server log names the first 16 offending message positions
and ids, the total count, and the request and client ids for correlation, without logging payload bytes. After any
rejection the partition end offset is unchanged. A schema rejection happens after `admit_producer_batch` checks the
producer sequence and before the prepare takes offsets, so it consumes no producer sequence or offset. The Rust SDK
holds the partition's sequence lock across a send, so it sends no later batch past a rejected one. Today the SDK drops
an unwritten chunk on a surfaced error and starts a new producer epoch. The SDK driver therefore retries
`SchemaMetadataPending` itself with the same frame, as it retries `TransientNotAccepted`, so the resend reuses the
sequence and the producer keeps its epoch. A deterministic schema status ends the send and starts a new epoch, as other
errors do.

| Status | Code | Retryable | When |
| --- | --- | --- | --- |
| `MissingSchemaId` | 16000 | No | A message on a bound topic has a zero `schema_id` and is not a Kafka tombstone. |
| `InvalidSchemaId` | 16001 | No | A message on a bound topic carries an id that the bound subject does not have. |
| `InvalidSchemaFormat` | 16002 | No | `format` is not the type of the schema that the id names. |
| `InvalidSchemaFields` | 16003 | No | `format`, `schema_id` or the message-index bytes are malformed on a topic with `message_schema_fields`, or nonzero on a topic without it. |
| `SchemaMetadataPending` | 16004 | Yes | The node applied the metadata for an unknown id only after the partition rejected the batch, the owner view lagged the partition's `required_schema_revision`, or the wait timed out. The SDK driver sends the batch again. |
| `SchemaFieldsUnsupportedByClient` | 16005 | No | A client whose protocol version predates the fields polls a topic with `message_schema_fields`. |

The 16000 range is new and holds only schema errors. The numbers are proposals until the implementation reserves them.
HTTP send answers `SchemaMetadataPending` with 503 and a `Retry-After` header, as it answers `TransientNotAccepted`,
because the batch did not append and a resend is safe. The other schema statuses answer 400. Each body carries the Iggy
status code. One reply carries one status, so a batch with several error classes takes the first match in this
precedence order: `InvalidSchemaFields`, then `SchemaMetadataPending`, then `MissingSchemaId`, then `InvalidSchemaId`,
then `InvalidSchemaFormat`. Malformed bytes come first because no other check can read them, and the retryable status
comes next because the resend surfaces every remaining deterministic error under current metadata. The partition reply
names every class it found, so the reply task can apply this order after the wait.

Server-side stream encryption rebuilds each frame header when it encrypts a batch on ingest and decrypts it on poll, in
`encrypt_batch_request` and `decrypt_batch_record`. Today both copy only bytes 8 to 40 of the frame and leave the rest
zero. Both must copy bytes 40 to 48 unchanged, and an encrypted-stream round trip covers the fields.

The field checks run only at produce admission. `BatchMessageHeader::decode` and every path that reads a stored or
transferred batch, including segment recovery, state transfer, tiered upload and placed reads, verify the message
checksum, which covers the eight bytes, and accept any value in them. A `format` value from a later release then never
turns a durable batch into apparent damage, and the read paths pay nothing for the check.

On a topic without `message_schema_fields`, admission rejects nonzero bytes with `InvalidSchemaFields` at the verdict.
Today the shared decoder reports them as a structural error that maps to `InvalidCommand` (3), but the direct partition
path logs that convert error and drops its reply, so the client receives `TransientNotCommitted` when the submit wait
ends. The encrypted and placed paths answer the mapped code. The schema work changes the direct convert error branch to
answer its mapped status, as described above, so one structural failure has one answer on every path. On a topic with
the option, `format` must be zero or a defined value, and `schema_id` must be at most 2^31-1 because the Kafka gateway
turns it into a positive signed Confluent id. A nonzero `schema_id` also requires a defined nonzero `format`, because
the id names a schema of a known type and the gateway cannot rebuild a Protobuf prefix from an unstated type. JSON and
Thrift ids are accepted, for example from an outside registry on an unbound topic. The gateway rebuild depends on the
`format` byte alone, so a later release that accepts another schema type cannot change what fetch serves. The three
message-index bytes must be zero unless `format` is Protobuf. For Protobuf they must hold one complete encoded array of
message indexes followed by zeros, or `FF FF FF`. A message that fails this check is rejected with
`InvalidSchemaFields`.

#### The schema-id check on a bound topic

A binding is the topic option `schema_subject`, which names the subject and requires `message_schema_fields`. The option
is the single durable binding record from which the subject-to-topics index derives. Both options are critical, so a
node that does not know them refuses to serve the topic instead of serving it without enforcement. The first release
refuses both options on geo and shadow topics, as [Rollback](#rollback) states. On a topic without a binding the server
does not check `schema_id` against a subject. On a bound topic it applies the table below. An id is associated with the
bound subject when an active or soft-deleted version of that subject has it. A bound topic has exactly one subject, so
Confluent value serializers on it must name that subject. The bound-topic claim covers value serializers only in the
first release. A key serializer that names `{topic}-key` gets no lookup grant or enforcement from the value binding, and
record keys stay outside that claim. `TopicNameStrategy` uses the Kafka topic name that the client produces to, so it
fits when the bound subject is that name followed by `-value`, also for a topic that the gateway maps to an Iggy topic
with another name. `TopicRecordNameStrategy` and `RecordNameStrategy` name other subjects and take no support on bound
topics in the first release.

| Message on a bound topic | Required first-release behavior |
| --- | --- |
| `schema_id` holds an id associated with the bound subject, and `format` is that schema's type | Accept. The payload and the user headers are not read. |
| `schema_id` holds an id associated with the bound subject, and `format` is anything else | Reject with `InvalidSchemaFormat`. |
| `schema_id` holds any other nonzero value | Reject with `InvalidSchemaId`, after the single wait for metadata described above. |
| `schema_id` is zero, with `kafka.v` equal to 1, `kafka.value=null`, and either a payload length of one or the `kafka.envelope` marker | Pass as a Kafka tombstone without an id. |
| `schema_id` is zero in any other message | Reject with `MissingSchemaId`. |

The server compares `format` with the schema's type because the Kafka gateway uses `format` to rebuild a record value on
fetch. It does not check that the message indexes select a message that the schema declares. That check needs the
descriptors and belongs with payload validation.

The tombstone row is the only case in which the check reads user headers, and it reads them only for a zero-id message
on a bound topic. The `kafka.envelope` marker is itself a user header, so the payload length cannot rule a message out.
The verdict therefore parses the headers of each such message, and a message that meets neither tombstone shape takes
`MissingSchemaId`. On a bound topic a zero-id message is a tombstone or an error, so this parse stays off the ordinary
produce path. On an encrypted stream the plaintext sidecar supplies the tombstone count and the verdict parses no
ciphertext headers. The gateway puts a record into an envelope when its key is empty or a header value is null or empty,
and the envelope path writes no `kafka.value` header today. On a bound topic the gateway therefore also writes
`kafka.value=null` on an enveloped tombstone, so the row covers it. The supported mapping version set holds exactly
version 1, the `MAPPING_VERSION` the gateway writes today, and a message with any other value takes the last row of the
table. A later mapping version enters the set in a server release first, and a gateway build that writes it deploys only
after that release, so no server ever meets a supported gateway version it cannot pass. Any producer can imitate
`kafka.v`. The convention detects storage format, not producer identity. This does not weaken an authorization boundary
because schema-id validation is not payload validation and a producer with write permission can already pair a known id
with arbitrary bytes. Treating a marked null value as a tombstone is consistent with that threat model. Topics without a
binding never interpret these headers.

#### The Confluent prefix at the Kafka gateway

The gateway learns from a topic's options whether the topic is bound. On a bound topic it applies the table below to
each record value before it sends the batch to Iggy. On any other topic it stores the value unchanged, as it does today.
In this section the prefix of a record value means its first five bytes and, for Protobuf, the message indexes that
follow them.

A Protobuf record value has message indexes after its first five bytes and an Avro value has none, so the gateway needs
the schema type of each id. It reads the type from the registry the first time it sees an id and keeps it, because an id
never changes its type. Within one produce request it looks up each distinct unseen id once. It stops the lookups for a
partition at the first refused record, because one refused record already fails that partition. It makes that request as
the Iggy user it produces with, whose `send_messages` permission on the bound topic covers the schemas of that topic's
subject.

| Record value produced to a bound topic | Gateway behavior |
| --- | --- |
| Null | Store the tombstone as today, with `schema_id` zero. |
| Byte 0 zero, then the id of a schema that is not Protobuf | Remove the five bytes, set `schema_id` to the id and `format` to the schema's type, and store the rest as the payload. A value of exactly five bytes leaves an empty payload, which is valid for a format such as an empty Avro record. |
| Byte 0 zero, then the id of a Protobuf schema, then message indexes of at most three bytes | Remove the five bytes and the indexes, set `schema_id` and `format`, copy the indexes to the header and store the rest as the payload. |
| Byte 0 zero, then the id of a Protobuf schema, then message indexes longer than three bytes | Remove the five bytes, set `schema_id` and `format`, set the three message-index bytes to `FF FF FF` and store the rest as the payload, which then begins with the indexes. |
| Byte 0 zero, then the id of a Protobuf schema, then message indexes that are cut short | Refuse the record. |
| Byte 0 zero, then an id for which the registry returns no schema | Refuse the record. |
| Shorter than five bytes, including empty | Refuse the record. |
| Byte 0 not zero, or an id that is not positive | Refuse the record. |
| Any value in a record with the `__value_schema_id` GUID header | Refuse the record as unsupported in this release. |

When the gateway refuses a record, the produce response reports a non-retryable error for that partition. It reports the
same when Iggy rejects the batch with `InvalidSchemaId`. If the gateway cannot reach the registry for an id it has not
seen, the produce response reports a retryable error. A record that needs the gateway's envelope follows the same rules.
The gateway removes the prefix from the value before it builds the envelope, so the server does not have to decode the
envelope. Record keys are stored unchanged, and key subjects are not enforced in this release.

On fetch the gateway rebuilds the record value of every message whose `schema_id` is not zero and whose `format` is a
defined nonzero value, whether the gateway or an Iggy client wrote it. A stored message with a nonzero id and `format`
zero, which admission rejects, is served with its payload unchanged and no invented prefix. The gateway rebuilds from
the stored message alone, without a request to the registry. The value starts with a zero byte and the id as four
big-endian bytes. When `format` is Protobuf and the three message-index bytes are not `FF FF FF`, the gateway decodes
the zigzag varint count and indexes to find the exact encoded length, writes only those bytes, and never strips trailing
zero bytes from an encoding. The payload, or the value held in the envelope, comes last. The Kafka record encoder takes
each value as one `Bytes`, and today the gateway passes the stored payload without a copy. For one fetch response,
`encode_records` first applies the fetch byte budget to the page, then reserves one response `BytesMut` arena for the
kept records, writes every prefixed value into it, and hands each record a `split_to` slice of it. A prefixed value
therefore costs its payload copy into that arena but no allocation per message. `record_size_bound` counts the prefix
bytes, so the fetch byte budget holds. A later custom record encoder can write the prefix without the copy. The release
budget under [Testing](#testing) bounds the cost of the copy. A message with a zero `schema_id` is served as it is
today. That covers tombstones, topics that were never bound, and values with a prefix that were stored before a topic
was bound. This depends on the stored message and not on the current binding, so removing a binding does not change what
a Kafka consumer reads from earlier messages.

The gateway's view of a binding can be out of date. If it sends a value with its prefix to a topic that was just bound,
Iggy answers `MissingSchemaId`. The gateway then reloads the topic's options, removes the prefixes and retries once. The
same reload and one retry follows `InvalidSchemaFields`: a topic recreated under the same name can be unbound while the
gateway still removes prefixes for it, so the gateway rebuilds the batch from the original record values under the
reloaded options and retries once. A second failure surfaces as the produce error. If it removes the prefix for a topic
that was just unbound, the message is stored with its id and is still served correctly on fetch.

### Permissions

Registry permissions reuse the existing topic checks. Changing a subject's schemas, compatibility settings or mode
requires `Permissioner::update_topic` on every topic already bound to it. An existing subject with no bindings requires
global `manage_streams`. Creating an unbound subject, including an import registered automatically by a serializer, also
requires global `manage_streams`.

To bind or rebind a topic, the caller needs `Permissioner::update_topic` on that topic and permission to manage the
destination subject if it exists. If the destination subject does not exist, the caller also needs global
`manage_streams`, so binding and later unbinding cannot create an unbound subject with weaker permission than direct
creation requires. Iggy checks the derived binding index before it applies the new option. Otherwise a topic manager
could gain control of an unbound subject simply by attaching a topic. Unbinding requires `Permissioner::update_topic` on
the topic. As with Iggy's other metadata writes, the server checks permissions when applying the operation, including
after a concurrent change to permissions or bindings.

One Iggy-specific read sits outside the Confluent compatibility claim:
`GET /schema-registry/bindings/streams/{stream}/topics/{topic}` returns a JSON object with only `subject`, the bound
subject name or null, `message_schema_fields`, a boolean, and `schema_option_revision`, a number.
`Permissioner::append_messages`, `Permissioner::poll_messages`, or topic management on that exact topic authorizes it.
It returns no other topic option, so a send-only producer can resolve its serializer subject without
`Permissioner::get_topic`. An absent stream or topic returns the ordinary Iggy HTTP 404 for that stream or topic, with
its existing `StreamIdNotFound`, `StreamNameNotFound`, `TopicIdNotFound`, or `TopicNameNotFound` code. An existing
unbound topic returns 200 with `subject` null, the current fields flag, and the schema-option revision.

A caller that passes `Permissioner::poll_messages` on a bound topic can read the subject and the pinned versions it
imports, including soft-deleted history needed for replay. That check already accepts global `read_streams`,
`read_topics` and `manage_topics` as well as per-topic grants, so anyone who can poll a bound topic can decode it.
Global `manage_streams` can read every subject.

A producer with only `send_messages` on a bound topic can look up a registered schema under that subject and fetch
the schema and its pinned imports. Iggy uses the existing `Permissioner::append_messages` check. With
`auto.register.schemas=false`, `POST /subjects/{subject}` looks up a schema. `POST /subjects/{subject}/versions`
registers one and requires management permission. If an order pins version 3 of `payments-types`, the producer can
look up or fetch version 3 through that order. This grant excludes other versions of `payments-types`, subject
listings, changes to schemas and polling messages.

For lookups and fetches, the server checks the caller's permissions against the current bindings and follows the
stored references. A shared id alone gives no access to another subject's versions.

For `GET /schemas/ids/{id}`, the registry checks that the caller can fetch at least one version with that id. A
`subject` query restricts both authorization and the returned association to that subject. The response contains
the first submitted text among versions the caller may fetch within that scope, along with its references.
Returning the first text globally could expose comments from a different team sharing the same id.
`/schemas/ids/{id}/versions` returns only readable pairs and returns 40403 when none remain. Subject and version
listings are filtered the same way.

`referencedby` returns only dependent ids the caller can read. A delete that encounters any dependent the caller cannot
manage fails with 403 instead of hiding that dependent and allowing an unsafe deletion. Direct fetches of a pinned
dependency follow the read rules above. Resolution inside a registration is narrower. A caller authorized to register
under the destination subject receives resolution-only access to each exact version named by the candidate and to its
transitive pins. The registry loads those records only to parse, check, and store the candidate. It returns none of
their text, lists no other version, and writes no dependency text into an error, so this grants no fetch, list, or
latest-version access. It lets a subject manager register a first candidate that pins a shared version without a topic
read grant on the dependency's subject.

### Format order and serializers

The first release stores and checks [Protobuf](https://protobuf.dev/) and
[Apache Avro](https://avro.apache.org/docs/1.12.0/specification/), in that order. The first Iggy serializer
abstraction is added to the Rust SDK with Protobuf and Avro implementations. An Iggy serializer writes the id to the
`schema_id` header field, the schema's type to `format` and, for Protobuf, the message indexes to the three bytes after
them. It writes the encoded message to the payload. Message indexes longer than three bytes go in front of the message
in the payload, with `FF FF FF` in the header. An Iggy deserializer reads the id and the format from the header, and
the message indexes from the header or, in that case, from the payload. Serializers for the other SDKs remain additive
follow-up work.

The Rust abstraction takes this shape:

```rust
pub trait SchemaSerializer<T> {
    fn serialize(&self, value: &T) -> Result<Serialized, SchemaError>;
}

#[async_trait]
pub trait SchemaDeserializer<T> {
    fn deserialize_cached(&self, message: &IggyMessage) -> Option<Result<Decoded<T>, SchemaError>>;
    async fn deserialize(&self, message: &IggyMessage) -> Result<Decoded<T>, SchemaError>;
}
```

Serialize is synchronous. An async factory resolves the subject and the id for `T` once before it returns the
serializer, so the per-value path takes no future and no network call. Deserialize keeps a synchronous cache-hit path
and one async path that fetches the schema on a miss. `T` is the typed value, so a Protobuf serializer knows the message
type that sets the message indexes. `Serialized` carries the encoded payload and a `SchemaFields` value with the
`format`, `schema_id` and `message_indexes`. `IggyMessage::builder()` gains an optional `schema_fields` step, so
`IggyMessage::builder().payload(serialized.payload).schema_fields(serialized.fields).build()?` makes the message through
the builder's existing `Result` step, and the caller adds an id and user headers as today. `Decoded` carries the writer
schema identity beside the decoded value. `SchemaError` is an enum that keeps the registry `error_code` and `message` of
a failed registry call apart from transport and encoding failures, and it converts into `IggyError`. The deserializer
trait uses `#[async_trait]`, as the other public SDK client traits do, so its future carries the `Send` bound that
multi-threaded Tokio callers need. The factory takes a registry configuration: the base URL of the registry routes and
one credential, a bearer token or an Iggy username with a personal access token, because a client on TCP or QUIC has no
HTTP session to reuse. An async factory resolves the serializer subject at construction from the stream and topic
identifiers. For a bound topic it calls the binding read above, which `append_messages` authorizes, and caches the
returned subject with its schema-option revision. An explicit subject at construction skips that read. An unbound topic
needs an explicit subject, and there is no default, because topic names are unique only within a stream. The serializer
serves one `T` and holds the one id that the registry lookup returned at construction, with its message indexes, so it
computes nothing per value. It makes no registry call after construction. Only `SchemaProducer` renews serializer state,
as the next paragraph describes.

Serialize does not send, so the SDK's `SchemaProducer` wrapper owns send feedback. It holds the serializer, the Iggy
producer, and the shared cache core, and its send path is the supported way to produce with a serializer. On
`InvalidSchemaId` or `InvalidSchemaFormat`, the wrapper invalidates the cached id and a factory-resolved subject inside
that core before it returns the error. The serializer holds one id, so the error names that id. No public trait method
asks a direct serializer user to report a send result. The next wrapper send re-reads the binding and resolves the
schema again, so a rebind takes effect without a producer restart and an id that hard deletion retired does not stay
cached. An explicit subject stays fixed until the caller builds a new serializer. A caller that encodes with the raw
serializer and sends by hand also owns that feedback outside this API, and recovers from a rebind or a retired id by
building a new serializer. One flag, `auto_register`, defaults to false. With the flag off the serializer only looks a
schema up, and a lookup miss at construction returns `SchemaError` with the registry `error_code`, such as 40403, and
registration stays a separate management call by a caller with management permission.

The external-client compatibility claim is limited to a set of tested client versions. Confluent's Java Protobuf and
Avro serializers, version 8.1.1, are the required initial cases. They call the registry routes directly and produce and
consume through the Kafka gateway on a bound topic. Python and .NET clients enter the claim only after their versions
and equivalent round trips are pinned in the integration suite. No other client or GUID-header workflow is implied.

After the Protobuf and Avro compatibility tests pass, format work continues immediately with
[JSON Schema](https://json-schema.org/specification), then [Apache Thrift](https://thrift.apache.org/docs/idl).
Thrift extends the same operations with one additional schema type value and uses `format` 4.

A brief registry outage need not interrupt a consumer that has already resolved the writer schema. The Iggy client
can reuse the descriptor and pinned imports cached for that registry and id. A loaded Protobuf class is usable when
the client has verified that association. For an unfamiliar id, the class name alone cannot identify the writer
version. The client retries the lookup when the registry is available.

### Validation and later record kinds

A later phase can check payloads against field-level rules written inside schemas. Canonical forms retain unknown
annotations, an annotation change creates a version, and the format interface leaves room for a payload check
beside compatibility. Client-side checks avoid decoding bytes but still pay traversal and rule-evaluation cost.
Broker-side checking needs separate measurements and design.

Version records reserve `metadata` and `ruleSet` without accepting behavior that the first release cannot execute.
Each stored record also names its kind, allowing later mapping and projection records to sit beside schemas without
reinterpreting schema keys. Those later records need their own identity, compatibility, and permission designs. The
reserved kind field does not presume them.

Hard-deletion rules keep writer schemas available while a topic is bound. This preserves the descriptors needed by a
future payload validator for current enforcement. Unbound historical data still requires the same operational care as
it does for deserialization.

### The web interface

Operators will want to browse subjects, versions, and references. Screens follow as separate work against the API.
Editing compatibility from a screen waits until the API permission rules have shipped.

### Wire, storage, and SDK compatibility

The fields from the guide table occupy the eight reserved bytes at offsets 40 to 47 of the 48-byte message frame, and
at offsets 56 to 63 of the 64-byte message header that the SDKs expose. Byte 0 of the eight is `format`, bytes 1 to 4
are `schema_id` in little-endian order, and bytes 5 to 7 are the message indexes. The frame keeps its size and layout,
and the message checksum already covers those bytes. Topic segments, batches and payloads keep their format. A message
stored before the fields are defined has zero in those bytes and reads as a message without a schema id.

#### Rollback

An older build does more than refuse a client batch that sets the fields. Every path that decodes a stored or
transferred batch rejects a frame whose reserved bytes are not zero, and segment recovery treats such a batch as damage.
An older build that walks a segment holding batches with ids truncates them as a torn tail, or refuses the partition
when an older batch follows them. A rollback of the binary after the first id is stored could therefore lose
acknowledged messages.

The release that adds the registry therefore changes the storage-format marker at boot, as
[apache/iggy#5118](https://github.com/apache/iggy/pull/5118) did when it replaced `IGGY-REVISION-CHECKSUMS-1` with
`IGGY-METADATA-SEGMENTS-1`. When the build finds the marker of an earlier build in `PREVIOUS_STORAGE_FORMATS`, it writes
the new marker before it writes anything else. It accepts the markers of earlier builds when it reads, writes only the
new one, and never writes an earlier one again. An older build then refuses the whole data directory at boot instead of
reading segments with ids as damage. No runtime activation state is needed, and no crash window exists between a marker
write and a metadata operation.

The same release already needs a coordinated upgrade with a backup, as [Server versions](#server-versions) explains,
because an older build cannot read the new metadata operations. A rollback of the binary is therefore unsupported after
the upgrade, whether or not a message carries an id. The only way back is to restore the backup taken before the
upgrade, which discards every write accepted after it. The upgrade guide says so.

The rule covers more than one cluster when a shadow topic follows a geo topic through another cluster's object store.
An older follower build decodes the origin's stored batches on that path and reports a tiered-storage fault for a batch
whose reserved bytes are nonzero. The first release therefore refuses `message_schema_fields` and `schema_subject` on
geo topics and shadow topics. Those topics keep zero schema bytes, so an older follower reads their objects as today.
Cross-cluster schema fields need a later design that propagates the flag and poll rule through the geo topic object and
sets the follower-first upgrade order. They are outside this proposal.

#### Server versions

The registry and binding operations are new metadata operations that an older build cannot decode. The partition
operation that raises `required_schema_revision` is also new, and partition snapshots and state transfer hold that
field. The release that adds them bumps `REPLICA_WIRE_REVISION` once for all of them and updates the metadata and
partition transfer format tests, as revisions 7, 8 and 9 did for earlier operations and revision 10 did for metadata
snapshot format 23. A release with another revision cannot be listed in `RELEASE_COMPATIBILITY`, so an older node cannot
join a cluster of the new release. The first release with the registry therefore needs a coordinated upgrade. Operators
stop all nodes, back up the cluster and upgrade every node before resuming writes. Each node must be able to finish an
interrupted migration on restart. Restoring the backup discards writes accepted after the backup. If the registry state
changes the metadata snapshot format, `SNAPSHOT_FORMAT_VERSION` advances as it did for format 23. A reading build
accepts only the range from its `MIN_READABLE_SNAPSHOT_FORMAT_VERSION` through its `SNAPSHOT_FORMAT_VERSION`, and the
older build's upper bound makes it refuse the newer snapshot.

#### Clients

Older SDKs reject a polled frame whose reserved bytes are not zero and stop decoding the rest of the batch, so one
message with an id would stall every older consumer of that partition. The release bumps `IGGY_PROTOCOL_VERSION` and
keeps `IGGY_PROTOCOL_VERSION_MIN` at the previous release's version, so an older client can still log in. That wider
window accepts the older client for every command, not only polls, so it ships only under one release gate. The release
proves the previous release's client against every command in the conformance suite first. The version module allows a
minimum below the current version only when every protocol in that range is deliberately supported, and this proof is
how the release meets that rule. One incompatible command closes the window again, and older clients then fail at login
instead of at the poll gate. The server learns each client's protocol version at login. A topic with
`message_schema_fields` refuses a poll from a client with an older protocol version with
`SchemaFieldsUnsupportedByClient`, so that client fails at the first poll instead of stalling at the first message with
an id. An older SDK does not know code 16005 and reports it as an unknown error code, so the upgrade guide names it. The
Kafka gateway and the connectors runtime reach Iggy through the Rust SDK and pass the same gate. Topics without the
option are unaffected. Because stored messages keep their fields, an owner cannot clear `message_schema_fields` once it
is set.

A new SDK cannot log in to an older server, because its protocol version is above that server's
`IGGY_PROTOCOL_VERSION`. It reports the version mismatch at login, so it never sends the fields to a server that cannot
store them.

HTTP clients send no protocol version, so the poll gate does not apply to them. In an HTTP poll response the message
`header` object gains `format` and `schema_id` as numbers and `message_indexes` as one tagged object, beside `reserved`,
which keeps the packed value. The server writes the three keys only when the eight bytes are nonzero, so a response for
a topic that never enabled the fields has the same keys as today. The object is `{"kind":"none"}` for no indexes,
`{"kind":"path","indexes":[...]}` for a decoded path, `{"kind":"payload"}` when the indexes are in the payload, and
`{"kind":"malformed","bytes":[...]}` for bytes that do not decode. For Protobuf, header bytes `00 00 00` give the path
`[0]`, not an empty path. For every other format, zero index bytes give `none`. The server writes the split fields and
`reserved` from the same eight bytes. A new SDK decoder derives the fields from `reserved` alone and ignores the split
keys, which serve callers that read the JSON without an SDK. An older Rust client deserializes that header with serde,
needs `reserved` to exist, and does not check its value, so it reads such a message and ignores the fields. That proof
covers Rust only. Before the server release, every other SDK's HTTP decoder gets an older-client poll test with the new
keys, including the Java client's Jackson `MessageHeader` mapping. An SDK whose shipped decoder rejects an unknown key
must upgrade before its consumers poll a fields-enabled topic, and its next release configures the decoder to ignore
unknown header keys. The compatibility claim names the audited SDK versions instead of treating HTTP as version-free.

HTTP send has no header object. Each message carries only `id`, `payload` and `user_headers`, and the server reads each
key with a lookup that ignores unknown keys. Each message gains optional `format`, `schema_id` and `message_indexes`
keys at that level. A client that resends a polled message moves the three keys from the poll `header` object to the
message. Send ignores a `header` object as it ignores other unknown keys, so the SDK HTTP clients make that move
themselves. Send accepts only the `none`, `path`, and `payload` object forms and rejects `malformed`. An older server
ignores them and stores the message without its id. The stats route that reports the server version needs the
`get_stats` permission, which a producer often lacks. The release therefore adds `GET /version`, open to any
authenticated user. It returns a JSON object with `iggy_server_version`, the server crate version string, and
`schema_fields`, a boolean that is true only when HTTP send accepts the three keys. A new HTTP client sends the keys
only after a 200 response with `schema_fields` true. It caches that answer for one client connection to one base URL and
checks again after a reconnect. An older server answers 404, or a newer body without the field reads as false, and the
client then refuses to send the fields. The HTTP send JSON is parsed and written in
`core/common/src/http/messages/send_messages.rs`, and the HTTP send handler builds each `RawMessage` in
`core/server/src/http/wire.rs`. Both drop the header bytes today, so both must carry them.

All nine SDKs, Rust, Node.js/TypeScript, Go, C#, Java, Swift, Python, C++, and PHP, gain the three header fields, the
two topic options, the new statuses, and retry classification. Python, C++, and PHP may wrap Rust implementations, but
each exposes and tests its own API. Serializers remain optional. The eight non-Rust SDKs gain no registry client in
the first release. Their supported path to an id is the registry HTTP surface above, called directly or through a
Confluent client, and an SDK registry client is additive follow-up work per SDK.

One validated value sets the fields everywhere. `SchemaFields` and its `MessageFormat` and `MessageIndexes` types live
in `iggy_binary_protocol`, and `iggy_common` and the SDK re-export them, so the wire encoder can hold the same type.
`SchemaFields::new(format, schema_id, message_indexes)` returns `Result<Self, SchemaFieldsError>`, validates the three
fields together, and holds their packed eight bytes. It rejects a schema id above 2^31-1, any `MessageFormat::Unknown`
value whatever the id is, a nonzero id with `MessageFormat::Unspecified`, message indexes under any format but Protobuf,
any `MessageIndexes::Malformed` value, and any index path whose encoding is not complete. It therefore accepts exactly
the values that admission accepts. Each SDK maps `SchemaFieldsError` to its local invalid-schema-fields error with code
16003. `IggyMessage::builder().schema_fields(fields)` and `IggyMessageHeader::set_schema_fields(&fields)` take that same
value. `TryFrom<u64> for SchemaFields` unpacks eight bytes and runs the same validation as `new`. Every send path that
starts from a header's `reserved` value, such as the Rust SDK binary send path in
`core/common/src/traits/binary_impls/messages.rs` and the server HTTP path in `core/server/src/http/wire.rs`, converts
through it, so no second validation rule exists. A raw write to `reserved` that fails that conversion fails the send
locally with code 16003. That includes a `format` value that a later release defines, because the SDK reads it as
`MessageFormat::Unknown`. Each SDK of the first release knows all four values that the release defines. A later release
that adds a value therefore requires a forwarder that resends polled messages with that value to upgrade its SDK first,
and that release's upgrade guide says so. `SchemaFields::default()` is the zero value.

In the Rust SDK, `IggyMessageHeader` keeps `reserved: u64` as the storage of the eight bytes, so code that builds a
header literally still compiles. It gains `format_byte()`, `format()`, `schema_id()`, `message_indexes()` and
`set_schema_fields(&SchemaFields)`. The public `IggyMessageHeaderView` gains the same read accessors.
`IggyMessageHeaderViewMut`, which no code in the repository uses, stays unchanged. A write to the public `reserved`
field bypasses validation by construction, and admission still validates the bytes. `IggyMessageHeader::from_raw_bytes`,
`IggyMessageHeader::from_bytes`, and `IggyMessage::from_bytes` stop rejecting nonzero bytes and preserve them in
`reserved`. Error code 4101, `InvalidReservedField`, retires from those decoders. The code stays reserved in the error
numbering and never takes a new meaning, and older SDKs can still produce it locally when they decode a message that
carries an id.

`IggyMessageHeader` is the 64-byte header the SDKs expose, and `BatchMessageHeader` in `core/binary_protocol` is the
48-byte frame header on the wire. Implementation work names all four Rust types. `BatchMessageHeader` gains a public
`reserved: u64` field for bytes 40 to 48, named as on `IggyMessageHeader`, and its decoder stores those bytes instead of
rejecting them. Stored and transferred batch reads accept any value there. `RawMessage` instead gains a public
`schema_fields: SchemaFields` input field. A constructor that this change adds sets it to the zero value.
`SendMessagesEncoder` writes its packed bytes instead of zero and takes no raw `u64` path around validation. Adding a
field to either public struct breaks downstream struct literals in `iggy_binary_protocol`, so the compatibility notes
and the crate version bump must call out that source break with the schema release. The other SDKs use the same names in
their own casing. SDKs that expose `reserved` keep it, and SDKs that do not, such as Python and Swift, add only the
accessors.

`format()` returns `MessageFormat`, a `#[non_exhaustive]` enum with the variants `Unspecified`, `Json`, `Avro`,
`Protobuf`, `Thrift` and `Unknown(u8)`. `Unspecified` is the value 0 and covers both a custom format and no stated
format. `Unknown(u8)` lets a consumer read a value that a later release defines. When a later release names such a
value, it leaves `Unknown`, and a match arm on `Unknown(n)` for that value stops matching without a compile error.
`format_byte()` returns the raw byte and never changes meaning, so code that routes on values it does not know matches
the byte and not the enum. `Json` and `Thrift` name header values only in the first release, because the registry
accepts no schema of either type yet. An unbound topic can carry either byte as a label, and a bound topic rejects it
because no bound schema has that type. `message_indexes()` returns a `MessageIndexes` value with four cases: no indexes,
the decoded index path, a marker that the indexes are in the payload, and `Malformed([u8; 3])` for bytes that no
admission check let through, such as a stored batch from a direct write. For Protobuf, bytes `00 00 00` return the path
`[0]`. The accessor never panics, and a user of an SDK or of the HTTP JSON never decodes zigzag varints or `FF FF FF`
by hand.

### Implementation order

1. Add registry records, revisions, quotas, the format interface, and Protobuf against the generic store interface,
   with a temporary implementation behind it. Include tests with expected canonical forms.
2. Add the HTTP protocol surface, permissions, import mode, deletion, and Avro. Test both Java serializers.
   Once both pass, work on JSON Schema and Thrift can proceed alongside the remaining steps.
3. Define `SchemaFields` and the `format`, `schema_id` and `message_indexes` accessors on `IggyMessageHeader`
   and `IggyMessageHeaderView`, add `reserved: u64` to `BatchMessageHeader`, and add
   `schema_fields: SchemaFields` to `RawMessage`. In `core/binary_protocol`, `SendMessagesEncoder` writes the packed
   value instead of zero, and so do the HTTP send handler and server stream encryption. Remove the nonzero rejection
   from `IggyMessageHeader::from_raw_bytes`, `IggyMessageHeader::from_bytes`, `IggyMessage::from_bytes`, and
   `BatchMessageHeader::decode`, and retire error 4101 from those decoders without reusing its number. The shared poll
   decoder `PolledMessages::from_bytes`, which sets `reserved: 0` today, and the poll decoder of each SDK read the
   eight bytes. Add the Rust serializer abstraction and Protobuf and Avro serializers on top of it.
4. Add topic binding and the schema-id check on produce. Make the Kafka gateway read schema types from the registry and
   remove and restore the prefix on bound topics. The gateway configuration gains the registry base URL and its
   credentials, `registry_url`, `registry_username` and `registry_password`, next to the binary `address`, `username`
   and `password`, and `docs/gateways` describes them. Carry the header fields, options, error mappings, and shared
   tests through all nine SDKs.
5. Carry the operator surface through the documentation, the CLI topic options, the MCP tools, and the web header and
   topic models, with one test per surface that it reads the same fields.
6. Replace the temporary store implementation with the Iggy key-value store behind the same interface, including any
   required storage migration, and complete the store contract tests against the finished store before release.
   Additional serializers and web screens follow later.

### Later iterations

The first release leaves these items to later iterations, each with its own review. None of them changes the header
fields that the first release defines:

- JSON Schema, then Thrift, as [Format order and serializers](#format-order-and-serializers) describes.
- Key subjects. A binding can grant lookup of `{topic}-key` to a send-only producer, and the produce check can then
  verify key ids. Keys that no schema serializer writes, such as plain UUID or string keys, need neither and work in
  the first release.
- `RecordNameStrategy` and `TopicRecordNameStrategy` on bound topics, which need a topic bound to more than one
  subject.
- Registry rules, stored in the `metadata` and `ruleSet` slots that version records already reserve.
- Serializers and registry clients for the SDKs other than Rust.

### Testing

The test cases using version 8.1.1 of Confluent's Java Protobuf and Avro serializers register a schema, send a framed
order through the Kafka gateway to a bound topic, and decode it with an empty consumer cache. The stored message must
carry the id, the format and the message indexes in its header and only the encoded order in its payload. A Rust
consumer reads the same order with an Iggy deserializer, and a Java consumer decodes an order that a Rust producer
wrote. A second run disables auto-registration and checks lookup of an existing schema.
Simple schemas exercise auto-registration. Reference cases pre-register dependencies unless the test user has the
cluster-wide authority required for new unbound subjects.

Framing tests check the message-index bytes for `[0]`, `[1, 0]`, the largest indexes that fit in three bytes and a
message nested two levels deep, whose indexes stay in the payload. They cover messages sent by an Iggy client and
records sent through the gateway. Each test verifies the decoded message type and compares the record value a Kafka
consumer receives with the bytes its producer sent. Reordering the top-level messages must give the reordered schema a
distinct id if accepted. Old records must still decode to their original types.

The Protobuf round trip includes a separately registered import. After a dependency gains a new version, a fresh
consumer must still decode using the pinned version. Registration must fail when the pin exists but lacks the imported
type. Tests cover a non-default reference subject and both settings of `skip.known.types`. Avro registers the same
dependencies in another order and must preserve the id.

Protocol tests cover content types, encoded slashes, `normalize`, `deleted`, `permanent`, `verbose`, unsupported
fields, every documented error shape, and base URLs containing the route prefix. Import tests fill an unassigned id
below the high-water mark out of numeric order, refuse a tombstoned id, and import two source ids whose texts Iggy
canonicalizes to one identity. Fetch by either imported id and by each subject version must return that version's
reported id and exact text. Strict and semantic subjects register comment-distinct texts in both orders and verify
global-id reuse plus exact subject-version text. Canonicalization tests cover comments, import and option order,
annotations, unknown options, message indexes, Avro defaults and logical types, and upgrades that introduce a new
canonicalization version.

Deletion tests cover last and shared global ids, subject configuration removal, version-number reuse after hard
deletion, a stored pin that still resolves through its global id, active and soft dependents, and bound-subject refusal.
A reader with an empty cache must still resolve a soft-deleted order and its soft-deleted import after an attempted
permanent deletion of the import. Permission tests use one id shared by readable and unreadable subjects and verify that
listings omit unreadable subjects. A lookup by id must not return comments from a version the caller cannot read.

Test a producer with only `send_messages` and auto-registration disabled. Start with an empty cache and fetch an
order and its pinned imports. Its serializer resolves the subject through the binding read without `get_topic`, and
after a rebind its `SchemaProducer` send path drops the cached subject and id and resolves the new subject on the next
value. Registration, polling and lookup of an unrelated dependency version must fail. A topic manager must also be
unable to bind an existing subject they cannot manage, even if another caller creates it between the initial check and
the write, and cannot create a subject through a binding and unbind without global `manage_streams`. A subject manager
registers a first candidate that pins a shared version through resolution-only access while a direct fetch of that
version still fails.

Produce tests on a bound topic cover mixed valid ids, a zero `schema_id` field, an unknown id, an id that belongs to
another subject, a `format` that is not the schema's type, an undefined `format`, message-index bytes that are not a
complete encoding, and marked tombstones with and without the one-byte payload. Gateway tests cover record values of
zero through four bytes, exactly five bytes, bad magic, an id that is not positive, an id the registry does not know,
message indexes that are cut short, a registry that cannot be reached, GUID headers, null and empty values, plain and
enveloped records, and a binding that changes between two produce requests. Fetch tests read messages written by an Iggy
client, by the gateway, and before the topic was bound. Every rejected batch leaves the partition end offset unchanged.
Binding updates race with produce, and an acknowledged rebind takes effect on every owner shard. The first enabling of
`message_schema_fields` takes the same fence: a lagging owner answers `SchemaMetadataPending`, never
`InvalidSchemaFields`, and a lagging poll owner serves no batch under the stale flag. An owner whose view lags its
frontier answers `SchemaMetadataPending` and appends nothing. A structural convert failure on the direct partition path
answers its mapped status instead of leaving the client with `TransientNotCommitted`. A metadata primary that crashes
between steps of a schema-option change leaves the steps to its successor, which acknowledges a retry. A send queued
before a rebind and promoted after it is decided under the new binding. A resend of a batch that committed before a
rebind gets its committed reply. After a partition view change, a node whose metadata predates the binding cannot
dispatch to the partition. A batch with several error classes takes the status that the precedence order names. The SDK
driver resends a batch rejected with `SchemaMetadataPending` with the same sequence and epoch. A placing partition
rejects a batch with an unknown id before the upload, and a rebind between upload and prepare leaves the uploaded bytes
unreferenced. Enveloped tombstones pass on a bound topic.

Upgrade tests start a cluster on the previous release and upgrade it. They check that the new build replaces the
storage-format marker at boot, that the previous release then refuses the data directory, and that a restore of the
backup brings the previous release back without a truncated or refused batch. Client tests poll a topic with
`message_schema_fields` with an older protocol version and expect `SchemaFieldsUnsupportedByClient`. They log in to an
older server with a new SDK and expect the version error, check that the option cannot be cleared, poll fields over HTTP
with each older SDK decoder named in the compatibility audit, including the older Java Jackson client, refuse to send
the HTTP keys to an older server after the version check, and round trip the fields through an encrypted stream. The
server refuses both schema options on geo and shadow topics. Produce tests send a batch with an id that the node learns
during the wait, expect `SchemaMetadataPending`, and expect the SDK driver's resend to be accepted.

Store contract tests run against the temporary implementation during development and are completed against the
finished Iggy key-value store before release. They cover concurrent registration, normalization and compatibility
changes, import races, deletion racing a dependent, crash recovery, and id exhaustion. The deterministic simulator
covers revision conflicts, crash points, waits for metadata, and changes to topic bindings. Real clusters cover HTTP
clients, gateway envelopes and prefixes, consumers on an older SDK, permissions, storage migration and restore, and
produce latency. Benchmarks report local hits, a newly registered id on a lagging node, a genuinely unknown id, and
checkpoint time at each quota boundary, and gateway fetch throughput on a bound topic. Eight numeric budgets gate the
release:

- The p99 produce latency on a bound topic stays within 10% of the same workload on an unbound topic. The topic binds a
  subject at the 1,024-version cap. The workload sends 100-byte messages in batches of 1,000 messages, and consecutive
  messages hold different ids from that set, so each binary search runs over the largest set and the one-entry cache
  never hits. A second case mixes Kafka tombstones into each batch, so the header parse for zero-id messages is
  measured.
- Gateway fetch throughput on a bound topic, for the same messages, stays within 10% of an unbound topic. A second
  fetch case uses 1 MiB payloads, so the arena copy that `encode_batch` then copies again is measured at large payload
  size and not only in the small-message case.
- The p99 produce latency on partitions that shard 0 owns, and on partitions of each other shard, while registrations
  run at the concurrency limit on the registry threads, stays within 10% of the same workload without registrations.
  This budget measures the store commit on shard 0 and registry-thread interference under the chosen execution model.
  It does not put parser time on shard 0.
- The p99 produce latency on a topic without `message_schema_fields`, sending the same 100-byte messages in batches of
  1,000 with every schema byte zero, stays within 2% of the previous release on the same cluster and workload. This
  budget catches tombstone parsing or schema-view work leaking onto topics that never opted in.
- A metadata checkpoint at the full registry quota takes at most twice the checkpoint of an empty registry, under
  the same fixed stream workload on the same cluster.
- The p99 latency of an ordinary metadata write at the full registry quota stays within 10% of the same write with an
  empty registry on the same cluster. A second case measures the same write while 4 MiB registrations run at the
  concurrency limit.
- A node that joins by state transfer at the full registry quota receives no more than the stated physical multiple of
  the 256 MiB logical quota for registry state, and the transfer takes at most twice the empty-registry join.
- Restart recovery at the full registry quota, from process start to a served registry read, takes at most twice the
  empty-registry recovery on the same node and data directory shape.

A run past any budget blocks the release until the cost falls or the quota defaults fall with the measurement
recorded.

Compare the two snapshot layouts described under [Commit and recovery](#commit-and-recovery). For each layout,
register a schema, append an order and restart before and after a metadata checkpoint. Interrupt a
snapshot write and repeat with a change of primary and a lagging replica. A consumer with an empty cache must
decode every acknowledged order with the original writer schema and imports. Measure checkpoint bytes and duration,
recovery time, and 99th-percentile latency for metadata writes and appends on bound and unbound topics. Compare
these with the same workload on an empty registry.

## Drawbacks

The server gains a parser and compatibility checker for every format, and each must stay correct as its format evolves.
Canonicalization versions make upgrades explicit, but they also leave the registry maintaining old algorithms for
lookup and replay.

Registration becomes a producer dependency. Auto-registration needs manage authority, and recursive registration of a
new unbound reference subject needs cluster-wide management. Many deployments should pre-register schemas instead,
which is operational work that an external registry also requires but that this proposal does not eliminate.

Mirroring an existing protocol means living with soft deletes, numeric errors, subject naming, and client-specific
behavior. Semantic matching by default is a deliberate divergence. Strict subjects can retain several texts for one
global id, so tooling that expects id lookup to return their exact submitted bytes must use subject-version reads.

Carrying the id in the message header changes the message header type of every SDK, and older nodes and SDKs reject a
message that sets it. The upgrade is one-way: the only way back to an older release is a backup taken before the
upgrade. Consumers of a topic have to upgrade before its owner enables the fields. Confluent serializers work for
producing and consuming only through the Kafka gateway, and the bytes stored for a Kafka record on a bound topic differ
from the bytes its producer sent. A pipeline that polls messages from a topic with `message_schema_fields` and sends
them on to a topic without the option fails with `InvalidSchemaFields`, because the SDK send path now keeps the polled
schema bytes, which were always zero before. Such a forwarder clears them with
`set_schema_fields(&SchemaFields::default())`, and the upgrade guide names this change.

The proposal gives all eight reserved bytes a meaning, three of them only for Protobuf. A later header field would have
to use those three bytes under another `format` value or find room elsewhere. The Kafka gateway has to read the type of
each new id from the registry before it can store a record on a bound topic. It therefore needs the registry's HTTP
address, and the first record with each id waits for that lookup. A Rust client on TCP or QUIC that uses a serializer
needs the same: an HTTP address and a credential next to its binary connection. A Protobuf message whose indexes do not
fit in three bytes keeps them in the payload, so a deserializer has to read them from either place.

Protecting soft-deleted dependents adds a deletion constraint for clients. To permanently remove a shared type,
an operator must first permanently remove every version that pins it, including soft-deleted history.

A producer that keeps sending a well-formed but unknown id pays the metadata wait once per batch, as
[When a node can report an unknown schema id](#when-a-node-can-report-an-unknown-schema-id) states.

Registry HTTP requests compete with other metadata operations on shard 0. Storing schema bodies and original texts
with the metadata increases memory use. It also increases checkpoint time unless the store writes only changed
records, as stream checkpoints now do. Iggy normally starts a background checkpoint when half the metadata journal
has committed since the previous checkpoint. If the journal nearly fills, metadata writes can wait for a checkpoint.

The first release with the registry needs a coordinated upgrade, so operators need downtime and a backup they can
restore.

## Rationale and alternatives

### Why host the registry inside Iggy

External options include Karapace backed by Kafka and Apicurio backed by a database. Adding log compaction to the
gateway would help Kafka-backed registries, but it would not provide a local produce check, Iggy permission mapping,
or coordinated deletion rules.

Embedding the registry makes those properties available and lets existing clients keep their serializers. The cost
is new metadata state, parser maintenance, shard-0 work, and a possible storage migration.

### Why the id is in the message header

Iggy reserves eight bytes in every message header, and [discussion 2554][discussion-2554] sketched a schema id among
them. Using that field keeps the leading zero byte and the id out of the payload. An Avro payload is then exactly the
encoded record, and a consumer that never contacts the registry reads it unchanged. The server reads the id from a
header it already reads for every message, and the check still works when a client encrypts the payload and the user
headers. The message checksum already covers the field.

Existing Kafka clients expect the id in front of the record value, and the gateway provides that. It already stores
records in Iggy's own format so that Kafka and Iggy clients can use the same topic, and the Confluent prefix becomes one
more part of that mapping. Storing the prefix in payloads would let the gateway store Kafka record values unchanged, but
every Iggy client would then write and remove the Confluent prefix.

Protobuf message indexes are in the header for the same reason. One schema id covers a whole Protobuf file, as it does
in Confluent Schema Registry, so each message has to say which message type it holds. In front of the payload, the
indexes would give every Protobuf payload at least one byte that is not part of the message, usually a single zero, and
a consumer that decodes the payload directly would have to know to skip it. Confluent's serializers make the same choice
when they carry the schema GUID in a record header. They put the message indexes in that header and leave only the
serialized data in the record value. The cost is at the gateway, which has to learn each id's schema type before it can
tell whether message indexes follow the id.

### Other decisions and their alternatives

| Decision | Alternative | Why not the alternative |
| --- | --- | --- |
| Mirror the subject protocol | An Iggy-only protocol | Existing serializers and registration scripts would need replacement before using Iggy. |
| Carry the id in the reserved header field | Carry it in front of the payload | Every Iggy consumer would remove the Confluent prefix, the produce check would read payload bytes, and client-side encryption would hide the prefix from that check. |
| Carry the id in the reserved header field | Carry it in an Iggy user header | The server would parse the user headers of every message to find a reserved key, the key and value cost more bytes than the header field, and client-side encryption hides user headers too. |
| Remove and restore the prefix at the Kafka gateway | Store Kafka record values unchanged | An Iggy producer could not write a message that a Confluent deserializer reads without adding the prefix itself, and one topic would hold the id in two places. |
| Carry Protobuf message indexes in the last three header bytes | Leave them in front of every Protobuf payload | Every Protobuf payload would begin with at least one byte that is not part of the message, so part of the Confluent prefix would stay in the payload. The gateway would not need schema types. |
| Carry Protobuf message indexes in the last three header bytes | Carry them in an Iggy user header | The header would need a reserved key and more bytes in each message, a consumer would parse user headers before it could decode a payload, and the gateway would need schema types either way. |
| Keep one schema id for a whole Protobuf file | Give each message type its own id | An id would not mean what it means to Confluent clients and registries, and ids imported from another registry could not keep their numbers. |
| Leave message indexes longer than three bytes in the payload | Refuse them | A record that a Confluent serializer can produce would fail on a bound topic. |
| Separate global canonical identity from version text | One body per subject or one body globally | The first duplicates global ids. The second cannot represent strict subjects. |
| Resolve references from the registry | One flattened payload per registration | Flattening moves work onto every producer and loses the record of which shared versions each schema uses. |
| Keep registry data in the key-value store | An internal compacted topic | Iggy has no compaction, and a private storage engine would duplicate metadata durability. |
| Block hard deletion while bound, and rest deletion after unbinding on an operator assertion | Scan retained messages for the id before the last copy is deleted | The scan reads every retained local, tiered and placed segment of every fields-enabled topic, and it needs a deletion marker that every produce check reads. That cost lands on the produce path for a rare administrative operation. |
| Keep no negative cache for unknown ids | Cache a negative answer | A cached negative stays correct only while the primary has not moved past it, and checking that takes the same primary query. A cache without that query answers the non-retryable `InvalidSchemaId` to a producer that registered a moment earlier. Concurrent misses already share one wait. |
| Reuse hard-deleted version numbers | Never reuse a version number | Confluent reuses them, and clients written for it expect that. Each stored pin records its global id, so a reused number never redirects a pin. |
| Treat a request `normalize=false` as an omitted flag | Treat it as a request for strict matching | Confluent treats it this way, so the request flag can only turn normalization on, and the subject setting decides otherwise. |
| Replace the storage-format marker at boot | Activate the new marker when the first id is stored | The boot swap leaves no crash window between a marker write and a metadata operation. A rollback is already unsupported after the coordinated upgrade. |
| Keep `reserved: u64` with typed accessors | Replace it with typed fields | Code that builds a header literally keeps compiling, and the accessors give typed reads. |
| Keep `IGGY_PROTOCOL_VERSION_MIN` at the previous release under a conformance proof | Raise the minimum to the new release | Every older client would fail at login, including on topics that never use the fields. The poll gate already stops an older client on a fields-enabled topic. |
| Fence schema-option changes with `required_metadata_frontier` and the partition's `required_schema_revision` | Stamp the binding revision in `RoutedRequestHeader` | The stamp changes a `#[repr(C)]` wire type, and the frontier gate with the owner-view check covers the same cases. |
| Gate the owner view on the partition's `required_schema_revision` | Compare the view with `required_metadata_frontier` | Session retirements and history transitions also raise that frontier, and the view changes only on schema events, so every topic would answer `SchemaMetadataPending` after unrelated metadata changes. |
| Keep a new body in the prepare until a checkpoint writes it as a file | Write and sync a body file on each replica before the replica acknowledges the prepare | The journal already syncs the prepare before the acknowledgment, so a further sync adds latency, and an uncommitted prepare would leave an orphan file that needs release rules. |
| Derive the HTTP header fields from `reserved` only in a new SDK decoder | Reconcile the split keys with `reserved` and reject a mismatch | The server writes both from the same bytes, so the check catches only responses that no Iggy server sends, and it adds a decode path to each SDK. |
| Parse and compare schemas on dedicated registry threads off the shard threads | Yield inside parsing on shard 0 | The Protobuf and Avro parser calls have no yield point inside, so one large schema would stall shard 0. |
| Accept a nonzero id with any defined nonzero `format` | Accept ids only for the Avro and Protobuf types the registry stores | The fetch rebuild depends on the `format` byte alone, so no later release changes stored messages. A bound topic already rejects a JSON or Thrift id with `InvalidSchemaFormat`. The restriction would only block outside registries on unbound topics. |
| Abort a whole-subject hard deletion that meets a new dependent | Test each dependent list in the first step | One write cannot test the dependent lists of 1,024 versions inside the 600-key bound. |
| Acknowledge a schema-option change once the partitions raise `required_schema_revision` | Wait until each owner view applies the change | The owner-view gate already answers `SchemaMetadataPending` while a view lags, so the wait adds a cross-node confirmation and crash rules without adding safety. |
| Fail a local send of a `format` value the SDK does not know | Pass unknown `format` bytes to the server | Send paths would need a second, weaker rule than `SchemaFields::new`, and each first-release SDK knows each value that release defines. |
| Refuse hard deletion while a backup copies partition data | Take the cut before the partition copy | Messages appended during the copy could name ids registered after the cut. |
| Leave `IggyMessageHeaderViewMut` unchanged | Add `set_schema_fields` to it | No code in the repository uses the type, and `IggyMessageHeader` and `IggyMessageHeaderView` cover the fields. |
| Reject nonempty rules in the first release | Store and ignore them | Successful no-op rules would tell clients that governance or migration behavior exists when it does not. |

### The impact of not doing this

Iggy operators keep attaching a separate registry or agreeing on schemas out of band. Existing serializers can still
work with that external service, but Iggy cannot enforce ids locally or tie schema lifecycle to topic lifecycle.

## Prior art

- Confluent Schema Registry defined the subject and version protocol and the compatibility levels that this proposal
  mirrors, and the payload-prefix format that the Kafka gateway accepts and serves. Since Confluent Platform 8.1.1 its
  serializers can instead carry a schema GUID in a record header, together with the Protobuf message indexes, so that
  the record value holds only the serialized data. Public documentation and observable client behavior form the
  compatibility target. No code or text comes from implementations under licenses that the Apache Software Foundation
  cannot accept.
- Apicurio Registry implements the same protocol beside a native API under the Apache-2.0 license. Its Kafka serializers
  can write the schema identifier to record headers instead of the payload. Its tests cover
  conflicting Protobuf definitions reached through separate imports and nested Avro references supplied out of
  dependency order. [Protobuf validation tests](https://github.com/Apicurio/apicurio-registry/blob/f647876799d49d355b317c82e578c45f5b25ffba/schema-util/util-provider/src/test/java/io/apicurio/registry/rules/validity/ProtobufContentValidatorTest.java#L141)
  and [Avro reference-order test](https://github.com/Apicurio/apicurio-registry/blob/f647876799d49d355b317c82e578c45f5b25ffba/schema-util/avro/src/test/java/io/apicurio/registry/avro/content/canon/AvroContentCanonicalizerTest.java#L45)
  inform the test corpus.
- Redpanda ships a registry inside the broker, demonstrating the operational value of sharing a deployment.
  [Redpanda Schema Registry](https://docs.redpanda.com/streaming/current/manage/schema-reg/schema-reg-overview/)
- Karapace implements the same protocol as a standalone Apache-2.0 service and is the simplest external alternative
  when broker integration is unnecessary.
- The AWS Glue Java serializer illustrates the cost of unresolved Protobuf imports. Versions 1.1.25 and 3.0.1 emit an import
  in schema text without a registered version pin, and their reader cannot resolve a team's separate `money.proto`.
  Iggy follows Confluent-style name, subject, and version references instead.
  [Glue 1.1.25](https://repo.maven.apache.org/maven2/software/amazon/glue/schema-registry-serde/1.1.25/),
  [Glue 3.0.1](https://repo.maven.apache.org/maven2/software/amazon/glue/schema-registry-serde/3.0.1/), and the
  [AWS registration API](https://docs.aws.amazon.com/glue/latest/webapi/API_RegisterSchemaVersion.html).
- `buf.validate` and the protovalidate libraries are prior art for later payload rules only.

### Protocol and client references

- [Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html) covers the
  subject, version, configuration, compatibility, response, and error shapes.
- [Serialization formats and wire framing](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format)
  covers numeric ids, Protobuf indexes, normalization, and the alternative GUID header.
- [Schema deletion and recovery](https://docs.confluent.io/platform/current/schema-registry/schema-deletion-guidelines.html)
  covers soft and hard deletion, global-id lifetime, and version numbering.
- [Schema migration](https://docs.confluent.io/platform/current/schema-registry/installation/migrate.html) covers
  subject-level and global import mode.
- [Schema Registry client configuration](https://docs.confluent.io/platform/current/schema-registry/sr-client-configs.html)
  lists client credentials and TLS settings.

## Unresolved questions

- For the separately tracked key-value store, can one resolved metadata operation create a subject and store a topic's
  `schema_subject` option while the same apply rebuilds the derived binding index? Can the store also confirm a commit
  position with a quorum round and let a lagging node wait for that position?
- Iggy backups are copies of node data directories today, and the restore cut needs a backup tool that records one
  metadata commit position after it copies the partition data. Is a backup tool owned by Iggy the intended direction,
  and does it belong to this work or to separate work that this proposal depends on?

- Which of the two snapshot layouts under [Commit and recovery](#commit-and-recovery) meets the recovery and latency
  requirements? One registration can carry 600 tested or written keys and a 4 MiB root write through replication, so
  the layout is decided before the quota defaults enter the release budgets.
- What measured registry sizes and produce latencies should replace the starting quota values, and should those
  defaults be global server settings or per-tenant limits when Iggy gains tenant accounting?
- Should later Iggy-specific binary registry commands be added for SDK efficiency? They are not needed for the
  first-release HTTP compatibility target and would add work to every SDK.
- Does the split of the reserved header bytes in this proposal, which gives the three bytes that
  [discussion 2554][discussion-2554] left reserved to Protobuf message indexes, match the maintainers' intent,
  and are 1 for JSON, 2 for Avro, 3 for Protobuf and 4 for Thrift the right `format` values?
- Should the Kafka gateway read schema types over the registry's HTTP routes, as proposed, or through the binary
  protocol it already uses?
- The poll gate refuses an older gateway build on a topic with `message_schema_fields`. Should a message whose prefix
  the gateway removed take a new `kafka.v` mapping version for a path that the
  poll gate does not cover, such as a reader that does not pass through that gate?

Partial batch acceptance, payload validation, dead-letter handling, bulk migration tooling, additional naming
strategies, and web screens remain outside this proposal and need their own designs.
