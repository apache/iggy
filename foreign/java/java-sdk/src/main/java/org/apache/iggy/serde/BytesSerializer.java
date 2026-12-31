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

package org.apache.iggy.serde;

import com.dynatrace.hash4j.hashing.ByteAccess;
import com.dynatrace.hash4j.hashing.HashStream64;
import com.dynatrace.hash4j.hashing.Hasher64;
import com.dynatrace.hash4j.hashing.Hashing;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.internal.PlatformDependent;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.identifier.Identifier;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.identifier.UserId;
import org.apache.iggy.message.BigIntegerMessageId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.MessageId;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.stream.StreamUpdate;
import org.apache.iggy.system.MetadataChangeCursor;
import org.apache.iggy.system.MetadataChangeGroup;
import org.apache.iggy.system.MetadataChangeStart;
import org.apache.iggy.system.MetadataChangesQuery;
import org.apache.iggy.system.MetadataCurrentPageToken;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.OptionsScope;
import org.apache.iggy.system.PageCursor;
import org.apache.iggy.system.PageQuery;
import org.apache.iggy.system.SnapshotCompression;
import org.apache.iggy.system.SystemSnapshotType;
import org.apache.iggy.topic.TopicUpdate;
import org.apache.iggy.user.GlobalPermissions;
import org.apache.iggy.user.Permissions;
import org.apache.iggy.user.StreamPermissions;
import org.apache.iggy.user.TopicPermissions;
import org.apache.iggy.user.UserStatus;
import org.apache.iggy.user.UserUpdate;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Unified serializer for both blocking and async clients.
 * Provides serialization of domain objects to ByteBuf according to Iggy wire protocol.
 */
public final class BytesSerializer {

    /**
     * Credential bounds the server enforces, in UTF-8 bytes. Checked before the round trip so a bad value
     * fails here instead of as an opaque server error.
     */
    public static final int MIN_USERNAME_LENGTH = 3;

    public static final int MAX_USERNAME_LENGTH = 50;

    public static final int MIN_PASSWORD_LENGTH = 3;

    public static final int MAX_PASSWORD_LENGTH = 100;

    /** Size of the batch header on the wire; bytes past the stamped fields stay zero. */
    static final int BATCH_HEADER_SIZE = 256;

    /**
     * Key and value length bound, in encoded bytes rather than characters. Belongs to the
     * header-field codec that both user headers and resource options ride, so the server refuses a
     * block carrying a field outside this range.
     */
    private static final int MAX_HEADER_FIELD_LENGTH = 255;

    /** Bound on a u8-length-prefixed wire string, in encoded bytes. */
    private static final int MAX_U8_STRING_LENGTH = 255;

    private static final long MAX_UNSIGNED_INT = 0xFFFF_FFFFL;

    /** Encoded user headers of a message that carries none. */
    private static final byte[] EMPTY_USER_HEADERS = new byte[0];

    private static final Hasher64 XXH3_64 = Hashing.xxh3_64();
    private static final ByteAccess<ByteBuffer> LITTLE_ENDIAN_BYTE_BUFFER =
            ByteAccess.forByteBuffer(ByteOrder.LITTLE_ENDIAN);
    private static final boolean USE_DIRECT_UNSAFE =
            PlatformDependent.hasUnsafe() && !PlatformDependent.BIG_ENDIAN_NATIVE_ORDER;
    private static final ByteAccess<Void> DIRECT_MEMORY_ACCESS = new ByteAccess<>() {
        @Override
        public byte getByte(Void data, long idx) {
            return PlatformDependent.getByte(idx);
        }

        @Override
        public int getInt(Void data, long idx) {
            return PlatformDependent.getInt(idx);
        }

        @Override
        public long getLong(Void data, long idx) {
            return PlatformDependent.getLong(idx);
        }

        @Override
        public void copyToByteArray(Void data, long idx, byte[] array, int offset, int length) {
            PlatformDependent.copyMemory(idx, array, offset, length);
        }
    };
    private static final ThreadLocal<HashStream64> BATCH_CHECKSUM = ThreadLocal.withInitial(XXH3_64::hashStream);
    private static final MessageId DEFAULT_MESSAGE_ID = BigIntegerMessageId.defaultId();

    private BytesSerializer() {}

    public static ByteBuf toBytes(Consumer consumer) {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeByte(consumer.kind().asCode());
        buffer.writeBytes(toBytes(consumer.id()));
        return buffer;
    }

    public static ByteBuf toBytes(Identifier identifier) {
        return identifier.toBytes();
    }

    public static ByteBuf toBytes(Partitioning partitioning) {
        ByteBuf buffer = Unpooled.buffer(2 + partitioning.value().length);
        buffer.writeByte(partitioning.kind().asCode());
        buffer.writeByte(partitioning.value().length);
        buffer.writeBytes(partitioning.value());
        return buffer;
    }

    public static ByteBuf toBytes(PollingStrategy strategy) {
        var buffer = Unpooled.buffer(9);
        buffer.writeByte(strategy.kind().asCode());
        buffer.writeBytes(toBytesAsU64(strategy.value()));
        return buffer;
    }

    public static ByteBuf toBytes(Optional<Long> optionalLong) {
        long value = optionalLong.orElse(0L);
        if (value < 0 || value > MAX_UNSIGNED_INT) {
            throw new IggyInvalidArgumentException(
                    "Value must be between 0 and " + MAX_UNSIGNED_INT + ", got " + value);
        }
        var buffer = Unpooled.buffer(5);
        if (optionalLong.isPresent()) {
            buffer.writeByte(1);
            buffer.writeIntLE(optionalLong.get().intValue());
        } else {
            buffer.writeByte(0);
            buffer.writeIntLE(0);
        }
        return buffer;
    }

    public static ByteBuf toBytes(Map<HeaderKey, HeaderValue> headers) {
        if (headers.isEmpty()) {
            return Unpooled.EMPTY_BUFFER;
        }
        var buffer = Unpooled.buffer();
        for (Map.Entry<HeaderKey, HeaderValue> entry : headers.entrySet()) {
            HeaderKey key = entry.getKey();
            checkFieldLength(key.value().length, "key", key);
            buffer.writeByte(key.kind().asCode());
            buffer.writeIntLE(key.value().length);
            buffer.writeBytes(key.value());

            HeaderValue value = entry.getValue();
            checkFieldLength(value.value().length, "value for key", key);
            buffer.writeByte(value.kind().asCode());
            buffer.writeIntLE(value.value().length);
            buffer.writeBytes(value.value());
        }
        return buffer;
    }

    public static ByteBuf toBytes(Permissions permissions) {
        var buffer = Unpooled.buffer();
        buffer.writeBytes(toBytes(permissions.global()));
        if (permissions.streams().isEmpty()) {
            buffer.writeByte(0);
        } else {
            for (Map.Entry<Long, StreamPermissions> entry :
                    permissions.streams().entrySet()) {
                buffer.writeByte(1);
                buffer.writeIntLE(entry.getKey().intValue());
                buffer.writeBytes(toBytes(entry.getValue()));
            }
            buffer.writeByte(0);
        }

        return buffer;
    }

    public static ByteBuf toBytes(GlobalPermissions permissions) {
        var buffer = Unpooled.buffer();
        buffer.writeBoolean(permissions.manageServers());
        buffer.writeBoolean(permissions.readServers());
        buffer.writeBoolean(permissions.manageUsers());
        buffer.writeBoolean(permissions.readUsers());
        buffer.writeBoolean(permissions.manageStreams());
        buffer.writeBoolean(permissions.readStreams());
        buffer.writeBoolean(permissions.manageTopics());
        buffer.writeBoolean(permissions.readTopics());
        buffer.writeBoolean(permissions.pollMessages());
        buffer.writeBoolean(permissions.sendMessages());
        return buffer;
    }

    public static ByteBuf toBytes(StreamPermissions permissions) {
        var buffer = Unpooled.buffer();
        buffer.writeBoolean(permissions.manageStream());
        buffer.writeBoolean(permissions.readStream());
        buffer.writeBoolean(permissions.manageTopics());
        buffer.writeBoolean(permissions.readTopics());
        buffer.writeBoolean(permissions.pollMessages());
        buffer.writeBoolean(permissions.sendMessages());

        if (permissions.topics().isEmpty()) {
            buffer.writeByte(0);
        } else {
            for (Map.Entry<Long, TopicPermissions> entry : permissions.topics().entrySet()) {
                buffer.writeByte(1);
                buffer.writeIntLE(entry.getKey().intValue());
                buffer.writeBytes(toBytes(entry.getValue()));
            }
            buffer.writeByte(0);
        }

        return buffer;
    }

    public static ByteBuf toBytes(TopicPermissions permissions) {
        var buffer = Unpooled.buffer();
        buffer.writeBoolean(permissions.manageTopic());
        buffer.writeBoolean(permissions.readTopic());
        buffer.writeBoolean(permissions.pollMessages());
        buffer.writeBoolean(permissions.sendMessages());
        return buffer;
    }

    /** A u8-length-prefixed wire string; {@code field} names it in the error when it does not fit. */
    public static ByteBuf toBytes(String value, String field) {
        return toBytes(value, field, 1, MAX_U8_STRING_LENGTH);
    }

    /**
     * A u8-length-prefixed wire string bounded to {@code [minLength, maxLength]} UTF-8 bytes, for
     * fields the server holds to a tighter range than the prefix allows.
     */
    public static ByteBuf toBytes(String value, String field, int minLength, int maxLength) {
        byte[] stringBytes = value.getBytes(StandardCharsets.UTF_8);
        if (stringBytes.length < minLength || stringBytes.length > maxLength) {
            throw new IggyInvalidArgumentException("Invalid " + field + " length: " + stringBytes.length
                    + " bytes when UTF-8 encoded, must be between " + minLength + " and " + maxLength);
        }
        ByteBuf buffer = Unpooled.buffer(1 + stringBytes.length);
        buffer.writeByte(stringBytes.length);
        buffer.writeBytes(stringBytes);
        return buffer;
    }

    /**
     * An options block: the user-headers TLV with string keys, written in ascending key byte order so one
     * set of options has one encoding. A request carries it to the end of its payload.
     */
    public static ByteBuf toOptionsBlock(Map<String, HeaderValue> options) {
        if (options.isEmpty()) {
            return Unpooled.buffer(0);
        }
        Map<byte[], HeaderValue> sorted = new TreeMap<>(Arrays::compareUnsigned);
        options.forEach((key, value) -> sorted.put(key.getBytes(StandardCharsets.UTF_8), value));
        var buffer = Unpooled.buffer();
        for (Map.Entry<byte[], HeaderValue> entry : sorted.entrySet()) {
            HeaderKey key = new HeaderKey(HeaderKind.String, entry.getKey());
            checkFieldLength(key.value().length, "key", key);
            buffer.writeByte(HeaderKind.String.asCode());
            buffer.writeIntLE(key.value().length);
            buffer.writeBytes(key.value());

            HeaderValue value = entry.getValue();
            checkFieldLength(value.value().length, "value for key", key);
            buffer.writeByte(value.kind().asCode());
            buffer.writeIntLE(value.value().length);
            buffer.writeBytes(value.value());
        }
        return buffer;
    }

    /** {@code CreateStream}: {@code [name][options to end]}. */
    public static ByteBuf toCreateStream(String name, Map<String, HeaderValue> options) {
        var payload = toBytes(name, "name");
        writeAndRelease(payload, toOptionsBlock(options));
        return payload;
    }

    /**
     * Encodes a get snapshot request: the compression code, the count of types, then one code per type.
     *
     * @throws IggyInvalidArgumentException if the list has more types than its one byte count holds
     */
    public static ByteBuf toGetSnapshot(SnapshotCompression compression, List<SystemSnapshotType> snapshotTypes) {
        var compressionCode = compression.asCode();
        var validatedTypes = SystemSnapshotType.validatedCopyOf(snapshotTypes);
        var payload = Unpooled.buffer(2 + validatedTypes.size());
        payload.writeByte(compressionCode);
        payload.writeByte(validatedTypes.size());
        for (var type : validatedTypes) {
            payload.writeByte(type.asCode());
        }
        return payload;
    }

    /**
     * {@code GetMetadataChanges}: {@code [start:u8][cursor:44][has_since:u8][since:u64]?[has_until:u8][until:u64]?}
     * {@code [limit:u32][groups_count:u8][group:u8]*[token_len:u16][token]}. The cursor is all zero unless the query
     * starts after one, and groups keep the caller's order. Validate the query first.
     */
    public static ByteBuf toGetMetadataChanges(MetadataChangesQuery query) {
        var start = query.start();
        byte[] cursor = start instanceof MetadataChangeStart.After after
                ? after.cursor().toBytes()
                : new byte[MetadataChangeCursor.SIZE];
        byte[] token = start instanceof MetadataChangeStart.Current current
                ? current.pageToken().map(MetadataCurrentPageToken::payload).orElse(new byte[0])
                : new byte[0];
        List<MetadataChangeGroup> groups =
                query.groups().size() > 255 ? query.groups().stream().distinct().toList() : query.groups();
        var payload = Unpooled.buffer(1 + MetadataChangeCursor.SIZE + 9 + 9 + 4 + 1 + groups.size() + 2 + token.length);
        payload.writeByte(start.asCode());
        payload.writeBytes(cursor);
        for (Optional<BigInteger> bound : List.of(query.since(), query.until())) {
            payload.writeByte(bound.isPresent() ? 1 : 0);
            bound.ifPresent(value -> writeAndRelease(payload, toBytesAsU64(value)));
        }
        payload.writeIntLE((int) query.limit());
        payload.writeByte(groups.size());
        groups.forEach(group -> payload.writeByte(group.asCode()));
        payload.writeShortLE(token.length);
        payload.writeBytes(token);
        return payload;
    }

    /**
     * A list request: the identifiers of its parents, then the page block {@code [order:u8][descending:u8][limit:u32]}
     * {@code [cursor_len:u8][cursor][name_len:u8][name]}, where a length of 0 means no cursor or no name. A list without
     * names sends its {@link PageQuery} as a query without a name. Validate the query first.
     */
    public static ByteBuf toPageRequest(NamedPageQuery query, Identifier... parents) {
        PageQuery page = query.page();
        byte[] cursor = page.cursor().map(PageCursor::toBytes).orElse(new byte[0]);
        byte[] name =
                query.name().map(text -> text.getBytes(StandardCharsets.UTF_8)).orElse(new byte[0]);
        var payload = Unpooled.buffer();
        for (Identifier parent : parents) {
            writeAndRelease(payload, toBytes(parent));
        }
        payload.writeByte(page.order().asCode());
        payload.writeBoolean(page.descending());
        payload.writeIntLE((int) page.limit());
        payload.writeByte(cursor.length);
        payload.writeBytes(cursor);
        payload.writeByte(name.length);
        payload.writeBytes(name);
        return payload;
    }

    /**
     * {@code CreateTopic}: {@code [stream_id][partitions_count:u32][name][options to end]}.
     * {@code partitions_count} is an argument of the command, never an option: admission consumes it to
     * compute partition assignments.
     */
    public static ByteBuf toCreateTopic(
            StreamId streamId, String name, long partitionsCount, Map<String, HeaderValue> options) {
        var payload = Unpooled.buffer();
        writeAndRelease(payload, toBytes(streamId));
        payload.writeIntLE((int) partitionsCount);
        writeAndRelease(payload, toBytes(name, "name"));
        writeAndRelease(payload, toOptionsBlock(options));
        return payload;
    }

    /**
     * {@code CreateUser}: {@code [username][password][status:u8][has_permissions:u8]
     * [permissions_len:u32 permissions]?[options to end]}.
     */
    public static ByteBuf toCreateUser(
            String username,
            String password,
            UserStatus status,
            Optional<Permissions> permissions,
            Map<String, HeaderValue> options) {
        var payload = Unpooled.buffer();
        writeAndRelease(payload, toBytes(username, "username", MIN_USERNAME_LENGTH, MAX_USERNAME_LENGTH));
        writeAndRelease(payload, toBytes(password, "password", MIN_PASSWORD_LENGTH, MAX_PASSWORD_LENGTH));
        payload.writeByte(status.asCode());
        permissions.ifPresentOrElse(
                granted -> {
                    payload.writeByte(1);
                    var permissionBytes = toBytes(granted);
                    payload.writeIntLE(permissionBytes.readableBytes());
                    writeAndRelease(payload, permissionBytes);
                },
                () -> payload.writeByte(0));
        writeAndRelease(payload, toOptionsBlock(options));
        return payload;
    }

    /** {@code UpdateResource} on a stream. */
    public static ByteBuf toUpdateResource(StreamId streamId, StreamUpdate update) {
        var target = Unpooled.buffer();
        target.writeByte(OptionsScope.Stream.asCode());
        writeAndRelease(target, toBytes(streamId));
        return updateResource(target, update.resetKeys(), update.entries());
    }

    /** {@code UpdateResource} on a topic. */
    public static ByteBuf toUpdateResource(StreamId streamId, TopicId topicId, TopicUpdate update) {
        var target = Unpooled.buffer();
        target.writeByte(OptionsScope.Topic.asCode());
        writeAndRelease(target, toBytes(streamId));
        writeAndRelease(target, toBytes(topicId));
        return updateResource(target, update.resetKeys(), update.entries());
    }

    /** {@code UpdateResource} on a user. */
    public static ByteBuf toUpdateResource(UserId userId, UserUpdate update) {
        var target = Unpooled.buffer();
        target.writeByte(OptionsScope.User.asCode());
        writeAndRelease(target, toBytes(userId));
        return updateResource(target, update.resetKeys(), update.entries());
    }

    public static ByteBuf toBytesAsU64(BigInteger value) {
        if (value.signum() == -1) {
            throw new IggyInvalidArgumentException("Negative value cannot be serialized to unsigned 64: " + value);
        }
        ByteBuf buffer = Unpooled.buffer(8, 8);
        byte[] valueAsBytes = value.toByteArray();
        if (valueAsBytes.length > 9 || (valueAsBytes.length == 9 && valueAsBytes[0] != 0)) {
            throw new IggyInvalidArgumentException("Value too large for U64: " + value);
        }
        ArrayUtils.reverse(valueAsBytes);
        buffer.writeBytes(valueAsBytes, 0, Math.min(8, valueAsBytes.length));
        if (valueAsBytes.length < 8) {
            buffer.writeZero(8 - valueAsBytes.length);
        }
        return buffer;
    }

    public static ByteBuf toBytesAsU128(BigInteger value) {
        if (value.signum() == -1) {
            throw new IggyInvalidArgumentException("Negative value cannot be serialized to unsigned 128: " + value);
        }
        ByteBuf buffer = Unpooled.buffer(16, 16);
        byte[] valueAsBytes = value.toByteArray();
        if (valueAsBytes.length > 17 || (valueAsBytes.length == 17 && valueAsBytes[0] != 0)) {
            throw new IggyInvalidArgumentException("Value too large for U128: " + value);
        }
        ArrayUtils.reverse(valueAsBytes);
        buffer.writeBytes(valueAsBytes, 0, Math.min(16, valueAsBytes.length));
        if (valueAsBytes.length < 16) {
            buffer.writeZero(16 - valueAsBytes.length);
        }
        return buffer;
    }

    /**
     * Encodes messages as one batch record: a batch header followed by per-message frames.
     * The server stamps {@code partition_id}, {@code base_offset}, and {@code base_timestamp},
     * so they are encoded as zero here.
     */
    public static ByteBuf toMessagesBatch(List<Message> messages) {
        var batch = Unpooled.buffer(BATCH_HEADER_SIZE);
        try {
            encodeMessagesBatchInto(batch, messages);
            return batch;
        } catch (RuntimeException | Error error) {
            batch.release();
            throw error;
        }
    }

    /**
     * Appends the same batch record to {@code out} at its current writer index. A caller that
     * has already written the bytes preceding the batch encodes it straight into their buffer
     * instead of filling a second one and copying it over, which is the whole payload once per
     * request.
     */
    public static void encodeMessagesBatchInto(ByteBuf out, List<Message> messages) {
        Message[] batch = messages.toArray(Message[]::new);
        byte[][] headers = null;
        for (int index = 0; index < batch.length; index++) {
            Map<HeaderKey, HeaderValue> userHeaders = batch[index].userHeaders();
            if (userHeaders != null && !userHeaders.isEmpty()) {
                if (headers == null) {
                    headers = new byte[batch.length][];
                }
                headers[index] = readAllBytes(toBytes(userHeaders));
            }
        }
        encodeBatchInto(out, batch, headers);
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private static BatchExtent measureBatch(Message[] messages, byte[][] headers, long capacityAllowance) {
        BigInteger firstTimestamp = messages[0].header().originTimestamp();
        long originTimestamp = validatedTimestampMicros(firstTimestamp, 0);
        long latestTimestamp = originTimestamp;
        var latestIndex = 0;
        BigInteger prevTimestamp = firstTimestamp;
        long prevMicros = originTimestamp;
        long length = BATCH_HEADER_SIZE;
        for (int index = 0; index < messages.length; index++) {
            Message message = messages[index];
            BigInteger timestamp = message.header().originTimestamp();
            long micros;
            if (timestamp == prevTimestamp) {
                micros = prevMicros;
            } else {
                micros = validatedTimestampMicros(timestamp, index);
                prevTimestamp = timestamp;
                prevMicros = micros;
            }
            if (Long.compareUnsigned(micros, originTimestamp) < 0) {
                originTimestamp = micros;
            } else if (Long.compareUnsigned(micros, latestTimestamp) > 0) {
                latestTimestamp = micros;
                latestIndex = index;
            }
            int headersLength = headers == null || headers[index] == null ? 0 : headers[index].length;
            length += (long) MessageHeader.SIZE + message.payload().length + headersLength;
            if (length > capacityAllowance) {
                throw new IggyInvalidArgumentException("Message batch exceeds the output buffer capacity");
            }
        }
        // Name the offending message and its delta, the way the server's own
        // InvalidMessageTimestampDelta does: the batch origin is whichever
        // message is oldest, so neither is obvious from the caller's input.
        long delta = latestTimestamp - originTimestamp;
        if (Long.compareUnsigned(delta, MAX_UNSIGNED_INT) > 0) {
            throw new IggyInvalidArgumentException("Message " + latestIndex
                    + " origin timestamp exceeds the batch origin by " + Long.toUnsignedString(delta)
                    + " microseconds, more than the timestamp delta field can hold");
        }
        return new BatchExtent(originTimestamp, length);
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    static void encodeBatchInto(ByteBuf out, Message[] messages, byte[][] headers) {
        if (messages.length == 0) {
            throw new IggyInvalidArgumentException("Cannot encode an empty message batch");
        }
        var batchStart = out.writerIndex();
        var extent = measureBatch(messages, headers, (long) out.maxCapacity() - batchStart);
        var batchOriginTimestamp = extent.originTimestamp();
        // measureBatch bounds every delta to 32 bits, so the difference of the low 32 bits of two timestamps is
        // their delta, without a BigInteger per message.
        int originLowBits = (int) batchOriginTimestamp;
        var batchLength = extent.length();
        // Size to the exact total before the first batch byte. Letting the
        // writes grow the buffer instead rounds up to the next power of two,
        // which on a batch just over a megabyte reserves two.
        var required = batchStart + (int) batchLength;
        if (out.capacity() < required) {
            out.capacity(required);
        }
        try {
            HashStream64 batchChecksum = BATCH_CHECKSUM.get();
            batchChecksum.reset();
            batchChecksum
                    .putLong(0)
                    .putLong(0)
                    .putLong(0)
                    .putLong(batchOriginTimestamp)
                    .putLong(batchLength)
                    .putInt(messages.length);
            MessageIdGenerator idGenerator = MessageIdGenerator.current();
            if (USE_DIRECT_UNSAFE && out.hasMemoryAddress()) {
                encodeFramesDirect(
                        out,
                        batchStart,
                        (int) batchLength,
                        messages,
                        headers,
                        batchOriginTimestamp,
                        originLowBits,
                        batchChecksum,
                        idGenerator);
                out.writerIndex(required);
                return;
            }
            out.writeZero(BATCH_HEADER_SIZE);
            if (out.nioBufferCount() == 1) {
                encodeFramesIntoView(
                        out,
                        batchStart,
                        (int) batchLength,
                        messages,
                        headers,
                        batchOriginTimestamp,
                        originLowBits,
                        batchChecksum,
                        idGenerator);
                out.writerIndex(required);
                return;
            }
            for (int index = 0; index < messages.length; index++) {
                Message message = messages[index];
                byte[] msgHeaders = headers == null || headers[index] == null ? EMPTY_USER_HEADERS : headers[index];
                var frameStart = out.writerIndex();
                out.writeLongLE(0);
                writeMessageId(out, message.header().id(), idGenerator);
                out.writeIntLE(index);
                out.writeIntLE(message.header().originTimestamp().intValue() - originLowBits);
                out.writeIntLE(msgHeaders.length);
                out.writeIntLE(message.payload().length);
                out.writeLongLE(0);
                out.writeBytes(message.payload());
                if (msgHeaders.length != 0) {
                    out.writeBytes(msgHeaders);
                }
                long checksum = xxHash3(out, frameStart + Long.BYTES, out.writerIndex() - frameStart - Long.BYTES);
                out.setLongLE(frameStart, checksum);
                batchChecksum.putLong(checksum);
            }
            out.setLongLE(batchStart + 24, batchOriginTimestamp);
            out.setLongLE(batchStart + 32, batchLength);
            out.setLongLE(batchStart + 40, batchChecksum.getAsLong());
            out.setIntLE(batchStart + 48, messages.length);
        } catch (RuntimeException | Error error) {
            out.writerIndex(batchStart);
            throw error;
        }
    }

    private static long validatedTimestampMicros(BigInteger timestamp, int index) {
        int signum = timestamp.signum();
        if (signum == 0) {
            return 0L;
        }
        if (signum < 0 || timestamp.bitLength() > Long.SIZE) {
            throw new IggyInvalidArgumentException(
                    "Message " + index + " origin timestamp " + timestamp + " is outside the unsigned 64-bit range");
        }
        return timestamp.longValue();
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private static void encodeFramesDirect(
            ByteBuf out,
            int batchStart,
            int batchLength,
            Message[] messages,
            byte[][] headers,
            long batchOriginTimestamp,
            int originLowBits,
            HashStream64 batchChecksum,
            MessageIdGenerator idGenerator) {
        long batchAddr = out.memoryAddress() + batchStart;
        PlatformDependent.setMemory(batchAddr, BATCH_HEADER_SIZE, (byte) 0);
        long pos = batchAddr + BATCH_HEADER_SIZE;
        BigInteger prevTimestamp = null;
        int prevTimestampDelta = 0;
        for (int index = 0; index < messages.length; index++) {
            Message message = messages[index];
            byte[] msgHeaders = headers == null ? null : headers[index];
            int headersLength = msgHeaders == null ? 0 : msgHeaders.length;
            byte[] payload = message.payload();
            long frameStart = pos;
            PlatformDependent.putLong(pos, 0L);
            pos += Long.BYTES;
            writeMessageId(pos, message.header().id(), idGenerator);
            pos += 16;
            PlatformDependent.putInt(pos, index);
            pos += Integer.BYTES;
            BigInteger timestamp = message.header().originTimestamp();
            int timestampDelta;
            if (timestamp == prevTimestamp) {
                timestampDelta = prevTimestampDelta;
            } else {
                timestampDelta = timestamp.intValue() - originLowBits;
                prevTimestamp = timestamp;
                prevTimestampDelta = timestampDelta;
            }
            PlatformDependent.putInt(pos, timestampDelta);
            pos += Integer.BYTES;
            PlatformDependent.putInt(pos, headersLength);
            pos += Integer.BYTES;
            PlatformDependent.putInt(pos, payload.length);
            pos += Integer.BYTES;
            PlatformDependent.putLong(pos, 0L);
            pos += Long.BYTES;
            if (payload.length != 0) {
                PlatformDependent.copyMemory(payload, 0, pos, payload.length);
                pos += payload.length;
            }
            if (headersLength != 0) {
                PlatformDependent.copyMemory(msgHeaders, 0, pos, headersLength);
                pos += headersLength;
            }
            long hashStart = frameStart + Long.BYTES;
            long checksum = XXH3_64.hashBytesToLong(null, hashStart, pos - hashStart, DIRECT_MEMORY_ACCESS);
            PlatformDependent.putLong(frameStart, checksum);
            batchChecksum.putLong(checksum);
        }
        PlatformDependent.putLong(batchAddr + 24, batchOriginTimestamp);
        PlatformDependent.putLong(batchAddr + 32, batchLength);
        PlatformDependent.putLong(batchAddr + 40, batchChecksum.getAsLong());
        PlatformDependent.putInt(batchAddr + 48, messages.length);
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private static void encodeFramesIntoView(
            ByteBuf out,
            int batchStart,
            int batchLength,
            Message[] messages,
            byte[][] headers,
            long batchOriginTimestamp,
            int originLowBits,
            HashStream64 batchChecksum,
            MessageIdGenerator idGenerator) {
        ByteBuffer view = out.nioBuffer(batchStart, batchLength).order(ByteOrder.LITTLE_ENDIAN);
        int viewBase = view.position();
        boolean hasArray = out.hasArray();
        byte[] array = hasArray ? out.array() : null;
        int arrayDelta = hasArray ? out.arrayOffset() + batchStart - viewBase : 0;
        view.position(viewBase + BATCH_HEADER_SIZE);
        for (int index = 0; index < messages.length; index++) {
            Message message = messages[index];
            byte[] msgHeaders = headers == null ? null : headers[index];
            int headersLength = msgHeaders == null ? 0 : msgHeaders.length;
            byte[] payload = message.payload();
            int frameStart = view.position();
            view.putLong(0L);
            writeMessageId(view, message.header().id(), idGenerator);
            view.putInt(index);
            view.putInt(message.header().originTimestamp().intValue() - originLowBits);
            view.putInt(headersLength);
            view.putInt(payload.length);
            view.putLong(0L);
            view.put(payload);
            if (headersLength != 0) {
                view.put(msgHeaders);
            }
            int hashStart = frameStart + Long.BYTES;
            int hashLength = view.position() - hashStart;
            long checksum = hasArray
                    ? XXH3_64.hashBytesToLong(array, arrayDelta + hashStart, hashLength)
                    : XXH3_64.hashBytesToLong(view, hashStart, hashLength, LITTLE_ENDIAN_BYTE_BUFFER);
            view.putLong(frameStart, checksum);
            batchChecksum.putLong(checksum);
        }
        view.putLong(viewBase + 24, batchOriginTimestamp);
        view.putLong(viewBase + 32, batchLength);
        view.putLong(viewBase + 40, batchChecksum.getAsLong());
        view.putInt(viewBase + 48, messages.length);
    }

    /**
     * The frame checksum covers the id, so a zero id is minted client-side before encoding
     * rather than assigned by the server.
     */
    private static void writeMessageId(ByteBuf out, MessageId id, MessageIdGenerator idGenerator) {
        if (id == DEFAULT_MESSAGE_ID) {
            idGenerator.writeNext(out);
            return;
        }
        if (id instanceof DecodedMessageId decoded) {
            if (decoded.isZero()) {
                idGenerator.writeNext(out);
            } else {
                decoded.writeTo(out);
            }
            return;
        }
        if (id.toBigInteger().signum() == 0) {
            idGenerator.writeNext(out);
            return;
        }
        ByteBuf bytes = id.toBytes();
        try {
            if (bytes.readableBytes() != 16) {
                throw new IggyInvalidArgumentException("Message id must have 16 bytes");
            }
            out.writeBytes(bytes);
        } finally {
            bytes.release();
        }
    }

    private static void writeMessageId(ByteBuffer out, MessageId id, MessageIdGenerator idGenerator) {
        if (id == DEFAULT_MESSAGE_ID) {
            idGenerator.writeNext(out);
            return;
        }
        if (id instanceof DecodedMessageId decoded) {
            if (decoded.isZero()) {
                idGenerator.writeNext(out);
            } else {
                decoded.writeTo(out);
            }
            return;
        }
        if (id.toBigInteger().signum() == 0) {
            idGenerator.writeNext(out);
            return;
        }
        ByteBuf bytes = id.toBytes();
        try {
            if (bytes.readableBytes() != 16) {
                throw new IggyInvalidArgumentException("Message id must have 16 bytes");
            }
            int readerIndex = bytes.readerIndex();
            out.putLong(bytes.getLongLE(readerIndex));
            out.putLong(bytes.getLongLE(readerIndex + Long.BYTES));
        } finally {
            bytes.release();
        }
    }

    private static void writeMessageId(long address, MessageId id, MessageIdGenerator idGenerator) {
        if (id == DEFAULT_MESSAGE_ID) {
            idGenerator.writeNext(address);
            return;
        }
        if (id instanceof DecodedMessageId decoded) {
            if (decoded.isZero()) {
                idGenerator.writeNext(address);
            } else {
                PlatformDependent.putLong(address, decoded.low());
                PlatformDependent.putLong(address + Long.BYTES, decoded.high());
            }
            return;
        }
        if (id.toBigInteger().signum() == 0) {
            idGenerator.writeNext(address);
            return;
        }
        ByteBuf bytes = id.toBytes();
        try {
            if (bytes.readableBytes() != 16) {
                throw new IggyInvalidArgumentException("Message id must have 16 bytes");
            }
            int readerIndex = bytes.readerIndex();
            PlatformDependent.putLong(address, bytes.getLongLE(readerIndex));
            PlatformDependent.putLong(address + Long.BYTES, bytes.getLongLE(readerIndex + Long.BYTES));
        } finally {
            bytes.release();
        }
    }

    private static long xxHash3(ByteBuf buffer, int index, int length) {
        if (buffer.hasArray()) {
            return XXH3_64.hashBytesToLong(buffer.array(), buffer.arrayOffset() + index, length);
        }
        var view = buffer.nioBuffer(index, length);
        return XXH3_64.hashBytesToLong(view, view.position(), length, ByteAccess.forByteBuffer(view.order()));
    }

    /**
     * Completes an {@code UpdateResource} body after its scope and identifiers:
     * {@code [reset_count:u8][reset_key]*[options to end]}.
     */
    private static ByteBuf updateResource(ByteBuf payload, List<String> reset, Map<String, HeaderValue> set) {
        payload.writeByte(reset.size());
        for (String key : reset) {
            writeAndRelease(payload, toBytes(key, "reset key"));
        }
        writeAndRelease(payload, toOptionsBlock(set));
        return payload;
    }

    private static void writeAndRelease(ByteBuf payload, ByteBuf part) {
        try {
            payload.writeBytes(part);
        } finally {
            part.release();
        }
    }

    private static byte[] readAllBytes(ByteBuf buffer) {
        try {
            var bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        } finally {
            buffer.release();
        }
    }

    /**
     * Rejects a key or value the TLV codec cannot express.
     *
     * <p>The {@code HeaderKey} / {@code HeaderValue} factories bound what they build, but both are
     * records whose canonical constructor is public and unchecked. A field out of range would
     * encode here and come back as a generic server error naming neither the key nor the bound it
     * broke.
     *
     * <p>The message names the key, so it is built only on failure: this runs for every header of
     * every message sent.
     */
    private static void checkFieldLength(int length, String field, HeaderKey key) {
        if (length < 1 || length > MAX_HEADER_FIELD_LENGTH) {
            throw new IggyInvalidArgumentException("Invalid header " + field + " '" + key + "' length: " + length
                    + " bytes, must be between 1 and " + MAX_HEADER_FIELD_LENGTH);
        }
    }

    /**
     * The batch-header values a set of messages implies. Measured before a byte is written so an
     * input the wire cannot carry is refused with the output buffer untouched.
     */
    private record BatchExtent(long originTimestamp, long length) {}
}
