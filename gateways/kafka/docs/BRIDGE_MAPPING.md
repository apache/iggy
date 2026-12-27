# Kafka to Iggy record mapping

Status: proposed. Direction agreed with @spetz and @hubcio on 2026-09-16 ("messages should be
stored in iggy format"); the escape hatches below still need sign-off. Closes the last open
scope item of [#3533](https://github.com/apache/iggy/issues/3533) and blocks
[#3535](https://github.com/apache/iggy/issues/3535) (Produce) and
[#3536](https://github.com/apache/iggy/issues/3536) (Fetch).

## Decision

One Kafka record becomes one Iggy message, in Iggy's own format: the record value is the
message payload, the key and the Kafka headers become Iggy user headers. The gateway rebuilds
a Kafka record batch on Fetch.

Two properties drive this.

A Kafka consumer must be able to read a topic an Iggy producer wrote. This is the staged
migration the maintainers described: rewrite producers to the Iggy SDK first, leave consumers
on the gateway until later. The gateway can only encode an arbitrary Iggy message as a Kafka
record if the stored form has no Kafka framing in it.

Kafka offsets must line up with Iggy offsets. A Kafka record batch carries N records under one
base offset, while an Iggy message consumes exactly one offset. Storing a batch whole makes
every offset the gateway reports wrong by the batch size, and fixing that inside Iggy means
teaching the server to count records inside an opaque payload.

Storing the Kafka payload and headers as a dump inside the Iggy payload was the alternative
raised in the same thread. It does not satisfy the first property on its own: the gateway would
still need a native path for Iggy-written messages, so it would carry two storage formats
instead of one. Native storage with a narrow fallback (see below) keeps that to one.

## Field mapping

Produce, per record:

| Kafka | Iggy |
| ------- | ------ |
| (nothing) | `kafka.v` user header, one byte, the mapping version |
| record value | `payload` |
| record key | `kafka.key` user header, `Raw` |
| record header `name` | `kafka.h.<name>` user header, `Raw` |
| record timestamp (CreateTime), milliseconds | `origin_timestamp`, microseconds, plus `kafka.ts` when that cannot hold it |
| record offset | partition offset, assigned by Iggy |
| partition index | partition index, both 0-based |
| topic | stream and topic per `TopicMapping` |

Fetch reverses it. A message with no `kafka.v` header is a message an Iggy client wrote. It
encodes as a Kafka record with a null key, and its Iggy user headers become Kafka headers under
their own names. The record timestamp comes from `origin_timestamp`. If the origin timestamp is zero, it comes
from the server-assigned `timestamp` instead.

An Iggy header key carries a kind as well as bytes. If the bytes are UTF-8, they are the Kafka
header name, whatever the kind says. The kind is the producer's choice, and a Kafka name is a
string either way. Iggy header values are emitted as their raw bytes.

### Provenance

`kafka.v` is on every message the gateway writes and on no other. Fetch reads it first, and
everything else in this document follows from what it says.

Present and equal to the version this build implements: the gateway wrote this message. Every
marker on it is authoritative, and a marker this build does not recognize is an error rather than
a guess. Only `kafka.h.` headers reach the consumer as Kafka headers.

Present and some other value: a later mapping wrote this message. Fetch refuses it rather than
reading it under rules that changed after it was written.

Absent: an Iggy client wrote this message. No `kafka.` header on it means anything, every header
passes through under its own name, and the payload is the record value.

The alternative was to take any `kafka.`-prefixed header as proof of provenance. This document
reserves the namespace and nothing in the server enforces it, so that proof was worthless. One
stray `kafka.` header hid every other header on a message, and a `kafka.value` of `null` turned
the message into a tombstone. One version header costs about 14 bytes against the 100 KB header
budget and settles all of it.

The native path is versioned for a second reason. It is the storage form for nearly every record,
and open questions 2 and 3 below can still change it. Without a version on the stored message, a
change to either one decodes older records wrongly and gives no way to notice.

What `kafka.v` does not give is enforcement. It is a claim the message makes. The server keeps no
namespace for it, so an Iggy writer can set `kafka.v` to a version no build implements. Every read
of that message then fails. Fetch cannot serve a record it cannot decode, and a Kafka consumer
cannot step over one. One such message therefore stalls the partition for every Kafka consumer.

This is the open end of the provenance design, and it belongs to Fetch rather than to the mapping.
The handler in [#3536](https://github.com/apache/iggy/issues/3536) owns the policy for a message
the mapping refuses. Two shapes are on the table. Skipping serves the records around it and
leaves a gap, which Kafka consumers already tolerate on a compacted topic. Its cost is that a
message goes missing with no signal. Quarantining records the offset and surfaces a metric. Its
cost is somewhere to keep the record. Neither is decided here. Until one is, Fetch serves the
records before such a message and answers `-1` at it, so the consumer stops at that offset.
Fetch then reads that offset at most once per `max_wait_ms`.

### Timestamps

Kafka carries a record timestamp in milliseconds. Iggy carries `origin_timestamp` in
microseconds (`core/common/src/types/message/iggy_message.rs:187`). Produce multiplies by 1000.
Fetch divides by 1000 and truncates toward zero.

A record that arrived through Produce survives the round trip exactly, because its microsecond
value is always a whole number of milliseconds. A message an Iggy client wrote does not. Its
sub-millisecond digits are lost on the way out, and Kafka has no field to keep them in.

Kafka sends `-1` for a record with no timestamp. That is stored as `0`, and Fetch reads a zero
origin timestamp as the server-assigned one. A real broker does the same under `LogAppendTime`.

One Iggy send holds origin timestamps at most `u32::MAX` µs apart, about 71.6 min
(`core/binary_protocol/src/batch.rs:55`). Kafka has no such bound. So each produce batch gets one
window, from its earliest real timestamp. A timestamp outside it is clamped in, and the `kafka.ts`
header (`Int64`, ms) keeps the real one:

| Record timestamp | `origin_timestamp` | `kafka.ts` |
| ---------------- | ------------------ | ---------- |
| In the window | timestamp × 1000 | none |
| After the window | window end | timestamp |
| `-1`, no real timestamp in the batch | `0` | none |
| `-1`, next to real timestamps | window start | `-1` |
| `0`, the epoch | window start, or `0` | `0` |

Fetch reads `kafka.ts` first. `-1` there means the server-assigned timestamp. An Iggy client sees
the clamped `origin_timestamp`. Only a batch over 71.6 min, or one mixing `-1` with real
timestamps, has one.

## Records Iggy cannot hold natively

Iggy caps a user header value at 255 bytes (`core/common/src/types/message/user_headers.rs:700`),
keys headers in a `BTreeMap` so a name cannot repeat, and caps all user headers of one message at
100 KB (`MAX_USER_HEADERS_SIZE`, `iggy_message.rs:58`). Kafka allows all of the shapes those
rules exclude. The envelope fallback below covers them, except a repeated header name, which the
gateway refuses. Iggy also has no null payload, so a placeholder carries a Kafka null value.

None of those numbers is a gateway setting. They are fixed constants on the server's
message type, with no configuration knob and no recorded rationale. The header budget works out
to roughly 350 headers at the 255-byte value cap, so in practice the key-length rule below is
what sends a record into the fallback and the budget is not.

### Null and empty values

A record with a null value (a tombstone) or a zero-length value is stored with a single `0x00`
byte payload and a `kafka.value` header holding `null` or `empty`. Fetch reads that header and
restores the original, discarding the placeholder byte.

This keeps tombstones on the fast path rather than pushing them into the fallback, because they
are ordinary traffic on compacted Kafka topics. Iggy has no compaction, so a tombstone is stored
and served like any other record and nothing acts on it.

Iggy accepts an empty payload, so the placeholder byte is no longer something Iggy forces.
Mapping version `1` writes it all the same, and the `kafka.value` header is still what tells a
null value from an empty one.

### Everything else: the envelope fallback

A record takes the fallback when any of these hold:

- the key is present and zero-length, which is not the same as a null key. Iggy rejects an
  empty header value on the same rule that caps it at 255 bytes, so `kafka.key` cannot carry it
- the key is longer than 255 bytes
- a header name, prefixed with `kafka.h.`, is longer than 255 bytes
- a header value is null, empty, or longer than 255 bytes
- the headers together would exceed the 100 KB user-header budget

A repeated header name is refused with `INVALID_RECORD` (87). Kafka allows one, but
`kafka_protocol` decodes headers into an `IndexMap` and keeps only the last value. The gateway
checks the raw record bytes first (`scan_records`).

Such a record is stored with a `kafka.envelope` header whose value is one byte, the byte layout
version, currently `1`. The payload holds the key, the value and the headers in the layout below.
Fetch checks for that header first and takes the plain path only when it is absent.

That byte numbers the layout below and nothing else. `kafka.v` numbers the mapping as a whole.
Both exist because the envelope layout can change while the rest of the mapping stands. A record
on the native path also needs a version, and it has no envelope to carry one.

The layout is fixed here rather than left to the implementation, because `kafka_protocol` hands
a handler a decoded `Record` and never a raw slice of the record, so there is no verbatim body
to copy. All integers are little-endian.

```text
u8   flags           bit 0 key present, bit 1 value present
u32  key_len         0 when the key is absent
..   key
u32  value_len       0 when the value is absent
..   value
u32  header_count
     repeated header_count times:
       u32  name_len
       ..   name
       u8   value_present
       u32  value_len   0 when the header value is absent
       ..   value
```

That is 13 bytes of fixed overhead plus 9 bytes per header. Re-encoding the record as a
one-record Kafka batch would also work and would cost less code, but it puts batch framing back
into storage, which is the thing this document decided against.

The cost is that these messages are opaque to Iggy consumers and connectors. That is the point
of confining the fallback to record shapes that are rare in practice, rather than making it the
default storage form.

The envelope moves the key and the headers into the payload, so it cannot hold every record the
native path cannot. A value close enough to `MAX_PAYLOAD_SIZE`, on a record whose key is empty or
over 255 bytes, comes to more than `MAX_PAYLOAD_SIZE` once the envelope wraps it, and Produce
rejects the record with `MESSAGE_TOO_LARGE` (10). The gateway measures the envelope before it
builds one, so the answer does not depend on allocating a payload already known to be too big.

## Batch-level fields

Per-record storage drops the transactional flag, the compression and the batch CRC of the Kafka
record batch header. With `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=true`, the producer id, the epoch and
the base sequence of an idempotent batch go to the Iggy batch header, and the partition keeps them
as producer state. Otherwise the gateway drops them. Fetch synthesizes a
batch with producer id `-1`, epoch `-1`, base sequence `-1`, no compression, `CreateTime`
timestamps, and a recomputed CRC32C.

Two consequences worth stating before they surprise someone:

- The partition writes each batch of an idempotent producer once, from the producer state that
  it keeps. See [`IDEMPOTENCE.md`](IDEMPOTENCE.md).
- The bytes a consumer receives are not the bytes the producer sent, so anything comparing
  batches byte for byte across the gateway will differ.

Fetch sends producer id `-1` whatever producer wrote the batch. A consumer does not need it.

Produce refuses a control batch and a transactional batch. A stored message carries neither flag.
A control record admitted here therefore reaches consumers as ordinary application data, and a
consumer filters control records by exactly that flag. Transactions are out of scope in
[`IDEMPOTENCE.md`](IDEMPOTENCE.md), so refusing is the answer that leaves a consumer's view
intact.

Fetch writes one batch per response rather than one per record. The encoder groups records while
`offset - sequence` holds, so each record's `sequence` is numbered from the first offset in the
response. The record constructor leaves `sequence` at `-1` on every record. That breaks the group
on every record, and each one then carries its own 61-byte batch header.

Two counts in a batch drive an allocation, and upstream checks each one for sign alone. Both are
bounded here, in different places, because no single place can see them both.

The batch header's record count sits in the header, and `RecordBatchDecoder` reserves a `Vec` from
it (`kafka-protocol-0.18.0/src/records.rs:517`). A 61-byte batch declaring `i32::MAX` records asks
for 377 GB. Produce reads the batch header before it decodes a record and refuses a count the
blob cannot produce. That ceiling is the blob's own length. If the batch is compressed, the whole
decompression budget is added to it. An uncompressed batch's records are already
in the blob, and granting it the budget as well lets a 70-byte batch declare a million records.

The per-record header count sits inside a record body, as a varint, so no batch header reports it
and the header pass cannot see it. `Record::decode_new` reserves an `IndexMap` from it
(`kafka-protocol-0.18.0/src/records.rs:896`), and that allocation is resident rather than virtual,
because hashbrown writes its control bytes. A 72-byte batch declaring one record and `i32::MAX`
headers aborts the process. Produce therefore walks the record bytes in the decompression step,
which runs for every batch including an uncompressed one. It refuses a header count the record's
own bytes cannot hold, at two length varints per header.

- One batch per partition, as Kafka from v3. A second one: 87.
- More records than the batch declares: 87. The decoder would drop the extra ones.

Neither bound changes the ratio between a wire record and a decoded `Record`. Produce therefore
also caps record slots per request at `max_frame_size / 64` (131,072 for 8 MiB). Headers take 1
slot per 3. Past it: 10, or 6 if earlier partitions used the slots and this one fits alone.

Produce decompresses gzip, snappy, lz4 and zstd batches. `gateways/kafka/Cargo.toml` turns those
four features on for `kafka-protocol` and the workspace entry stays on `broker` alone, so the
codecs are declared by the crate that needs them. Fetch emits uncompressed batches.

Decompression needs its own bound, and the bound is per request rather than per batch.
`max_frame_size` bounds the frame a client sent, which is the compressed size, and zstd reaches
1000 to 1 on repetitive input without being asked, so an 8 MiB frame can expand to gigabytes. One
frame also carries many batches: the request holds up to `MAX_REQUEST_ELEMENTS` (4096) topic and
partition entries, each with its own records blob. A cap applied to one batch at a time would
therefore still admit 4096 times that much output.

Produce keeps a single decompression budget for the whole request, set to `max_frame_size`, so a
compressed request can never yield more than the same client could have sent uncompressed. A
partition over the whole budget: `MESSAGE_TOO_LARGE` (10). One that fits alone after earlier
partitions used the budget: `NOT_LEADER_OR_FOLLOWER` (6). Each decompressed
record value has to clear Iggy's own `MAX_PAYLOAD_SIZE` (64 MB, `iggy_message.rs:44`) separately,
since one record becomes one message.

The budget bounds the peak, not just the total. `kafka_protocol`'s own decompressors write the
whole stream into a growing buffer before they hand it over (`compression/gzip.rs:46` and its
three siblings). A batch decoded through them reaches its full decompressed size in memory, and
the budget then reports an overrun that already happened.

The gateway therefore drives the four codecs itself, through an `io::Write` sink that refuses the
write past the budget. Gzip, zstd and lz4 stream through that sink. Snappy is the one codec that
states its output size up front, and `snap` reads that number without allocating. The declared
size is charged before the decoder runs, for Kafka's own block framing and for raw snappy alike.

`records::decode_batch` decompresses, and `records::DecompressionBudget` is the bound. The
budget is a parameter, and the Produce handler
([#3535](https://github.com/apache/iggy/issues/3535)) sets it to `max_frame_size` once per
request. The handler converts and sends one entry at a time. It borrows the budget only in sync
calls, because a borrow held across an await makes the connection task `!Send`.

## Offsets

Kafka offset and Iggy offset are the same number for the same record, and both partition spaces
are 0-based, so neither direction converts.

Produce takes the base offset from the send confirmation
(`SendMessagesConfirmationResponse::base_offset`). The server may return no confirmation, for
example for a request it classifies as a duplicate, in which case the response carries `-1`
rather than a guessed offset; Kafka clients surface that as an unknown offset.

ListOffsets LATEST answers the offset after the last record. The gateway reads the high watermark of
the topic probe (`IggyBridge::partition_probes`, on the bridge's probe client). In a cluster, the
node that answers the probe learns the end of a partition that it does not store from reports, about
one a second, and knows none before the first. So the gateway also polls the node that takes the
partition's writes (`IggyBridge::partition_end`). It does so without a cluster too. Iggy lists such a
server like a cluster of one node, and that cluster can grow before the gateway reads its nodes
again. The poll starts past every offset. It returns no record, and its reply names the last
committed offset. The answer is the higher one of the two ends, or the polled one alone if the topic
was deleted and created again after the probe. A partition whose node does not answer gets 6 or 7, as
in a lookup by time.

Iggy reports a message count of 0 and a last committed offset of 0 for a partition that never held a
record. It reports the same for one whose only record expired. If the probe shows these counters,
LATEST reads offset 0 instead of that poll, once and without a wait (`IggyBridge::written_end`). A
Fetch at offset 1 that finds them does the same read. The answer shows whether the partition
committed a record there, kept or not, and names the last committed offset. So the end is 0 for a
partition that never held a record, and 1 after the only record expired. If every replica stops
shortly after the only record expired, Iggy can forget that it was there.

EARLIEST has no server-side field today (`Partition` carries no log start offset), so it answers
`0`.

ListOffsets by timestamp ([#4516](https://github.com/apache/iggy/issues/4516)) polls one record
by time and answers its offset and its timestamp as Fetch reports it: the producer timestamp when
one was set, otherwise the append time.

| Request | Answer |
| --- | --- |
| A timestamp | The first record Iggy appended at or after it |
| A timestamp past the last record, or any time on a partition that retains no message | No error, offset and timestamp `-1`, as Kafka answers |
| A lookup that polls empty without proof that no record matches (below) | `NOT_LEADER_OR_FOLLOWER` (6), which clients retry |
| `MAX_TIMESTAMP` (`-3`, a v7 sentinel, answered at every version) | The last record |
| A negative time other than the sentinels | The first record, as on a Kafka broker |

Iggy searches by the time it appended each batch, not by the producer timestamp. A Kafka broker
searches a `CreateTime` topic by producer timestamps, so the two differ when producer clocks
disagree with Iggy's or records arrive late: a record stamped earlier by its producer but
appended after the time is found here and skipped there. With clocks in step the difference is
the delay between send and append. `MAX_TIMESTAMP` is the last record for the same reason, where
Kafka would name the record with the largest producer timestamp.

The timestamp answered is the producer timestamp when one was set, while the search runs on
append time. So on a `CreateTime` topic the answer can carry a timestamp earlier than the one
asked for, which a Kafka broker never sends. Clients seek by the offset, but
`OffsetAndTimestamp.timestamp()` shows the timestamp to applications as it is.

Iggy can poll empty while records remain: on a read fault, or before a partition seeds its commit
point. In a cluster the polls can also reach a node behind the one the probe read, which serves a
shorter tail. An empty lookup therefore answers `-1` only when:

- a poll of the last record shows it was appended before the time and its offset + 1 reaches the
  probed high watermark, so the polled node is not behind the probe; or
- the probe counted no message and the poll of the last record comes back empty too.

Otherwise it answers 6 and the client asks again, since a `-1` would make
`kafka-consumer-groups --to-datetime` fall back to LATEST and skip the records.

The server reports a message count of 0 both when retention removed every message and when it has
no stats for the partition, with the high watermark above 0 in both. So a count of 0 alone answers
nothing, and the lookup polls. When both polls come back empty as well, it answers `-1`, as Kafka
does for a partition that retains nothing. A node that has no stats for a partition and also polls
it empty while it holds records answers `-1` too: nothing the probe or the polls return tells the
two apart, and answering 6 instead would never let a reset by time finish on an expired partition.

A partition Iggy is still loading can read `(messages_count, current_offset) == (0, 0)`, the same
as an empty one, and the probe cannot tell them apart without a server-side signal. A lookup by
time in that window still polls, and answers `-1` only when the polls come back empty as well. A
reset by time there then moves to LATEST.

The lookups of one request, by time or for the end of a partition, share one Fetch read slot,
however many partitions the request names, and up to 8 run at once. Each poll gets the time of a
Fetch poll, 2 s or more for a partition whose pages took long. Lookups start only in the first 2 s
after the request takes its slot. The request waits no longer for them, apart from a partition whose
pages took long. A lookup with no answer by then answers `REQUEST_TIMED_OUT` (7). Clients retry 7. A
poll with no answer in its time stalls its partition, as in Fetch. The lookups of a stalled
partition answer `NOT_LEADER_OR_FOLLOWER` (6) with no poll until a re-check answers. Repeated
entries for one partition and time are looked up once.

### Header order

Kafka carries record headers as an ordered list. Iggy keys them in a `BTreeMap`, so Fetch emits
them sorted by name and the producer's order is gone.

There is no fallback for this, because the gateway cannot tell whether a record's header order
carries meaning. The envelope does preserve order, since it stores the headers as a list, but a
record only reaches the envelope for one of the reasons above. A consumer that depends on header
order therefore sees a different order through the gateway than a real broker would give it.

### Header name collisions

An Iggy header key is bytes plus a kind, and the key orders on kind before bytes
(`core/common/src/types/message/user_headers.rs:209`). Two keys holding the same bytes under
different kinds are therefore two stored headers. A Kafka header name is a string, so both map to
one name.

Kafka carries headers as a list and holds both. A `kafka_protocol` `Record` keys them in an
`IndexMap`, so nothing here keeps the pair, and the later key in stored order wins.

On a message the gateway wrote this cannot happen, because `to_iggy` writes one key kind. Fetch
therefore refuses such a message, rather than dropping a header from it quietly. On a message an
Iggy client wrote it can happen, and Fetch keeps one header and loses the other. Refusing that
message lets one Iggy writer stall the partition for every Kafka consumer of it, which is the
worse of the two.

## Partitioning

Both systems number partitions from 0, so the partition index passes through unchanged in each
direction and neither side converts.

Produce sends to the partition the request names, `Partitioning::partition_id(index)`. A Kafka
producer resolves the partition itself before it builds the request, so every partition index in
a `ProduceRequest` is a real one and `Partitioning::balanced()` has no trigger on this path. The
`-1` that `SCOPE.md` refers to belongs to CreateTopics, where it means "use the broker default
partition count", and it is handled there rather than here.

`CreatePartitions` grows a topic through Iggy's `create_partitions`, which appends the new
partitions after the current last index. Every existing index keeps naming the same Iggy
partition and no stored record moves, so a key that hashed to partition 1 before the grow is
still read from partition 1 afterwards. New records of that key may land elsewhere, as they do
after a Kafka broker grows a topic: the producer's partitioner sees more partitions and Kafka
makes no ordering promise across a grow either.

Kafka consumer groups are not mapped onto Iggy consumer groups. The gateway assigns partitions
to group members the way Kafka does, in the client, and polls every partition by explicit offset.
Iggy's group registry is used as an offset key and for nothing else, which
[`OFFSET_STORAGE.md`](OFFSET_STORAGE.md) covers.

## Topic deletion and the shared default stream

`TopicMapping::resolve` sends every Kafka topic with no configured override to the same
`default_stream` - one Iggy stream holding many Iggy topics, one per Kafka topic name. An
override can point a specific Kafka topic at a different stream, but nothing stops two different
overrides, or an override and the default, from naming the same stream for two different Kafka
topics.

`DeleteTopics` ([#3546](https://github.com/apache/iggy/issues/3546)) therefore deletes the Iggy
*topic* only, never the Iggy *stream* it lives in - even when that delete leaves the stream with
no topics left in it. A stream `DeleteTopics` happens to empty out is not the same thing as a
stream nothing will ever use again: the next `CreateTopics` for an unrelated Kafka topic sharing
that same default stream recreates exactly the state the delete just left, and this bridge has no
way to tell "abandoned" apart from "temporarily empty" from here. Real Kafka has no analogous
container object a topic delete would need to clean up either, so leaving the stream alone also
matches what a Kafka client actually expects to observe.

`ensure_stream_and_topic`'s own doc comment (`src/bridge/iggy_bridge/topics.rs`) flags the
identical sharing risk from the create side: it never rolls back a stream it just created on a
failed topic create, for the same reason.

## Reserved header namespace

`kafka.` is reserved on messages the gateway writes. Nothing in the server enforces it, so the
reservation buys nothing on its own. `kafka.v` carries the provenance instead, as the Provenance
section above describes. An Iggy producer that sets `kafka.value` or `kafka.envelope` without
`kafka.v` gets those headers back under their own names. The gateway reads none of them as
metadata.

A producer that sets `kafka.v` as well is claiming to be this gateway, and Fetch takes the claim:
a marker or an envelope that does not parse is then an error for that message. The header block
and the envelope payload are still treated as untrusted throughout, so the error is a rejection
and never an allocation. The envelope decoder charges the nine bytes each header needs against
the payload before it reserves for one, and it rejects a payload with bytes left over after the
last header.

One more case is not a namespace question. Iggy folds a user-header block it cannot parse into
"this message has no headers" (`core/common/src/types/message/iggy_message.rs:236`). Read that
way, an enveloped message loses its `kafka.envelope` marker. Its envelope bytes then reach the
consumer as the record value, and a tombstone arrives as a one-byte message. Fetch tells an
unreadable block from an absent one by the stored `user_headers_length`, and refuses the
message.

## Open questions

Four questions need an answer before Produce ([#3535](https://github.com/apache/iggy/issues/3535))
is written. Each one carries a default. If no answer lands by 2026-09-22, the default is taken,
this document is updated to record that it was decided by default, and the work proceeds.

### 1. Envelope fallback, or reject the record?

A record that Iggy cannot hold natively goes into the envelope described above. The alternative
is to reject it with `MESSAGE_TOO_LARGE` (10), so that nothing an Iggy consumer cannot read ever
reaches a stream.

Rejecting is the stricter guarantee and the worse compatibility story: a Kafka producer that
sends a 300-byte key works against a real broker and fails against the gateway.

Default: keep the envelope.

### 2. Is `kafka.` the right prefix?

Every Kafka header name is stored as `kafka.h.<name>`, which spends 8 of the 255 bytes an Iggy
header name has, on every header of every record. A shorter prefix buys those bytes back and
costs readability for anyone reading a stream by hand.

Default: keep `kafka.`. `kafka.v` makes the answer revisable: a later mapping version can use a
shorter prefix, and already stored records keep decoding under the version they carry.

### 3. Is the placeholder byte acceptable for tombstones?

A null or empty value is stored as one `0x00` byte plus a `kafka.value` marker header. The
payload a native Iggy consumer sees is therefore a byte the producer never sent.

The alternative is the envelope, which costs a tombstone the fast path. Tombstones are ordinary
traffic on compacted Kafka topics, and Iggy has no compaction, so they are stored and served
like any other record.

Default: keep the placeholder byte. `kafka.v` makes this answer revisable too, on the same
terms as question 2.

### 4. Recompress on Fetch, or always emit uncompressed?

Produce decompresses, and Fetch currently rebuilds an uncompressed batch. Recompressing per
topic costs CPU on the read path and saves bytes on the wire to the consumer.

Default: always emit uncompressed, and revisit when a benchmark says it matters.

### Topic configuration

Topic configuration is not part of the record mapping. `CreateTopics` maps `retention.ms` onto
Iggy's `message_expiry`, `retention.bytes` onto `max_topic_size` times the partition count, and
`segment.bytes` onto `segment_size`. The Kafka replication factor is Iggy's `replication_factor`.
`flush.messages=1` or `flush.ms=0` makes the messages `persisted`. A `cleanup.policy` without
`delete` gives the topic no expiry and no size cap, because Iggy does not compact. See
[`CONFIGS.md`](CONFIGS.md).

## References

- Scope and phases: [`SCOPE.md`](SCOPE.md)
- Bridge API: `gateways/kafka/src/bridge/iggy_bridge.rs`
- Iggy message limits: `core/common/src/types/message/iggy_message.rs`,
  `core/common/src/types/message/user_headers.rs`
- Produce confirmations: `core/binary_protocol/src/responses/messages/send_messages.rs`
