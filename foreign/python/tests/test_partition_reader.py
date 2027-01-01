# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import asyncio
from datetime import timedelta

import pytest

from apache_iggy import (
    AutoCommit,
    CommitAfter,
    CommitEvery,
    CommitPolicy,
    Consumer,
    IggyClient,
    IggyError,
    PartitionReader,
    PolledMessages,
    PollingStrategy,
    PollOptions,
    ReadError,
    ReceiveMessage,
    TopicOptions,
)
from apache_iggy import SendMessage as Message

from .utils import (
    HoldableTcpRelay,
    read_offsets_with_cancels,
    wait_for_consumer_group_assignment,
)

INVALID_COMMAND = 3
FEATURE_UNAVAILABLE = 5
HISTORY_UNAVAILABLE = 87
CONSUMER_OFFSET_NOT_FOUND = 3021
READ_TIMEOUT_SECONDS = 10
CONSUMER_ID = 1
PARTITION_ID = 0
PARTITIONS = [0, 1, 2]
MESSAGES_PER_PARTITION = 5
# Below MESSAGES_PER_PARTITION, so each partition arrives in several batches.
SMALL_BATCH = 2
# A reader without a wait polls an idle topic in a busy loop.
POLL_WAIT = timedelta(seconds=1)
# One message per batch and one batch of prefetch, so most reads wait for the server.
ONE_MESSAGE = 1
CANCELLED_READS_MESSAGES = 100
LAST_CANCELLED_READS_OFFSET = CANCELLED_READS_MESSAGES - 1


async def _create_topic(
    iggy_client: IggyClient, unique_name, partitions_count: int = 1
) -> tuple[str, str]:
    stream_name = unique_name()
    topic_name = unique_name()
    await iggy_client.create_stream(stream_name)
    await iggy_client.create_topic(
        stream=stream_name,
        name=topic_name,
        options=TopicOptions(partitions_count=partitions_count),
    )
    return stream_name, topic_name


async def _send(
    iggy_client: IggyClient,
    stream_name: str,
    topic_name: str,
    partitions: list[int],
    label: str = "message",
    count: int = MESSAGES_PER_PARTITION,
) -> dict[int, list[tuple[int, str]]]:
    """Sends messages to empty partitions and returns them as `_by_partition` does."""
    sent: dict[int, list[tuple[int, str]]] = {}
    for partition_id in partitions:
        payloads = [
            f"{label} {index} of partition {partition_id}" for index in range(count)
        ]
        await iggy_client.send_messages(
            stream_name,
            topic_name,
            partition_id,
            [Message(payload) for payload in payloads],
        )
        sent[partition_id] = list(enumerate(payloads))
    return sent


async def _next(reader: PartitionReader) -> PolledMessages:
    """`next()` has no time limit, so each read is bounded here."""
    return await asyncio.wait_for(reader.next(), READ_TIMEOUT_SECONDS)


async def _read(reader: PartitionReader, count: int) -> list[ReceiveMessage]:
    """Reads batches until they hold `count` messages, and returns the messages."""
    messages: list[ReceiveMessage] = []
    while len(messages) < count:
        batch = await _next(reader)
        assert batch.messages, "A reader never returns an empty batch"
        messages.extend(batch.messages)
    return messages


async def _batch_offsets(reader: PartitionReader) -> list[int]:
    return [message.offset() for message in (await reader.next()).messages]


def _by_partition(messages: list[ReceiveMessage]) -> dict[int, list[tuple[int, str]]]:
    """The offset and payload of each message by partition, in the order read."""
    received: dict[int, list[tuple[int, str]]] = {}
    for message in messages:
        received.setdefault(message.partition_id(), []).append(
            (message.offset(), message.payload().decode())
        )
    return received


class TestPartitionReader:
    """Test the partition reader built by IggyClient.reader()."""

    @pytest.mark.asyncio
    async def test_reader_reads_every_message_of_its_partitions(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a reader reads each of its partitions whole and in offset order."""
        stream_name, topic_name = await _create_topic(
            iggy_client, unique_name, partitions_count=len(PARTITIONS)
        )
        sent = await _send(iggy_client, stream_name, topic_name, PARTITIONS)

        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=PARTITIONS,
            options=PollOptions(count=SMALL_BATCH, max_wait=POLL_WAIT),
        )
        try:
            partitions = await reader.partitions()
            messages = await _read(reader, len(PARTITIONS) * MESSAGES_PER_PARTITION)
        finally:
            await reader.close()

        assert partitions == PARTITIONS
        assert _by_partition(messages) == sent

    @pytest.mark.asyncio
    async def test_reader_resumes_after_the_committed_checkpoint(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a new reader at Next reads on after the committed checkpoint."""
        committed_offset = 2
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        sent = await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])

        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        try:
            delivered = await _read(reader, MESSAGES_PER_PARTITION)
            await reader.commit(delivered[committed_offset].checkpoint())
        finally:
            await reader.close()
        resumed = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
            start=PollingStrategy.Next(),
        )
        try:
            messages = await _read(
                resumed, MESSAGES_PER_PARTITION - committed_offset - 1
            )
        finally:
            await resumed.close()

        assert _by_partition(messages) == {
            PARTITION_ID: sent[PARTITION_ID][committed_offset + 1 :]
        }

    @pytest.mark.asyncio
    async def test_async_with_and_async_for_read_until_the_reader_closes(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test async for reads batches, and async with closes the reader on exit."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        sent = await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])

        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        messages: list[ReceiveMessage] = []
        entry = asyncio.ensure_future(reader.__aenter__())
        assert entry.done() and entry.result() is reader
        async with reader as entered:
            async with asyncio.timeout(READ_TIMEOUT_SECONDS):
                async for batch in entered:
                    messages.extend(batch.messages)
                    if len(messages) == MESSAGES_PER_PARTITION:
                        break

        assert entered is reader
        assert _by_partition(messages) == sent
        assert [batch async for batch in reader] == []
        with pytest.raises(RuntimeError, match="reader has been closed"):
            await reader.next()

    @pytest.mark.asyncio
    async def test_auto_commit_stores_the_marked_checkpoint_when_the_reader_closes(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a reader with CommitAfter.Marked stores what mark() counted on close."""
        marked_index = 1
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        sent = await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])
        consumer = Consumer.Single(CONSUMER_ID)

        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=consumer,
            partitions=[PARTITION_ID],
            start=PollingStrategy.First(),
            options=PollOptions(
                max_wait=POLL_WAIT,
                commit=CommitPolicy.Auto(
                    AutoCommit(every=CommitEvery.Batch(), after=CommitAfter.Marked)
                ),
            ),
        )
        async with reader:
            batch = await _next(reader)
            checkpoint = batch.checkpoint_at(marked_index)
            assert checkpoint is not None
            await reader.mark(checkpoint)
        resumed = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=consumer,
            partitions=[PARTITION_ID],
            start=PollingStrategy.Next(),
        )
        async with resumed:
            messages = await _read(resumed, MESSAGES_PER_PARTITION - marked_index - 1)

        assert _by_partition(messages) == {
            PARTITION_ID: sent[PARTITION_ID][marked_index + 1 :]
        }

    @pytest.mark.asyncio
    async def test_deleted_position_lets_a_new_reader_start_over(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test delete_consumer_position removes the offset a reader committed."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        sent = await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])
        consumer = Consumer.Single(CONSUMER_ID)

        reader = await iggy_client.reader(
            stream_name, topic_name, consumer=consumer, partitions=[PARTITION_ID]
        )
        try:
            checkpoint = (await _read(reader, MESSAGES_PER_PARTITION))[-1].checkpoint()
            await reader.commit(checkpoint)
        finally:
            await reader.close()
        await iggy_client.delete_consumer_position(
            stream_name, topic_name, consumer=consumer, checkpoint=checkpoint
        )
        with pytest.raises(IggyError) as missing:
            await iggy_client.delete_consumer_position(
                stream_name, topic_name, consumer=consumer, checkpoint=checkpoint
            )
        resumed = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=consumer,
            partitions=[PARTITION_ID],
            start=PollingStrategy.Next(),
        )
        try:
            messages = await _read(resumed, MESSAGES_PER_PARTITION)
        finally:
            await resumed.close()

        assert missing.value.code == CONSUMER_OFFSET_NOT_FOUND
        assert _by_partition(messages) == sent

    @pytest.mark.asyncio
    async def test_seek_reads_the_partition_again_from_the_new_start(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test seek moves the next read of a partition back to the new start."""
        seek_offset = 1
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        sent = await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])

        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        try:
            await _read(reader, MESSAGES_PER_PARTITION)
            await reader.seek(PARTITION_ID, PollingStrategy.Offset(value=seek_offset))
            messages = await _read(reader, MESSAGES_PER_PARTITION - seek_offset)
        finally:
            await reader.close()

        assert _by_partition(messages) == {
            PARTITION_ID: sent[PARTITION_ID][seek_offset:]
        }

    @pytest.mark.asyncio
    async def test_seek_refuses_a_partition_the_reader_does_not_read(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test seek of another partition of the topic raises InvalidCommand."""
        other_partition_id = 1
        stream_name, topic_name = await _create_topic(
            iggy_client, unique_name, partitions_count=2
        )
        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        try:
            with pytest.raises(IggyError) as refusal:
                await reader.seek(other_partition_id, PollingStrategy.First())
        finally:
            await reader.close()

        assert refusal.value.code == INVALID_COMMAND

    @pytest.mark.asyncio
    async def test_commit_and_close_resolve_to_none(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test an awaitable without a result resolves to None, as its stub says."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])

        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        try:
            checkpoint = (await _read(reader, MESSAGES_PER_PARTITION))[-1].checkpoint()
            committed = await reader.commit(checkpoint)
        finally:
            closed = await reader.close()

        assert committed is None
        assert closed is None

    @pytest.mark.asyncio
    async def test_close_is_safe_twice_and_ends_the_reader(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a second close does nothing and a read after close fails."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )

        await reader.close()
        await reader.close()

        with pytest.raises(RuntimeError, match="reader has been closed"):
            await _next(reader)

    @pytest.mark.asyncio
    async def test_cancelled_reader_close_still_rewinds_and_leaves_group(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a cancelled close() rewinds OnRead offsets and leaves the group."""
        group_name = unique_name()
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await iggy_client.create_consumer_group(stream_name, topic_name, group_name)
        await _send(iggy_client, stream_name, topic_name, [PARTITION_ID], count=5)

        async with HoldableTcpRelay() as relay:
            client = await relay.connect_client()
            reader = await client.reader(
                stream_name,
                topic_name,
                consumer=Consumer.Group(group_name),
                options=PollOptions(
                    count=ONE_MESSAGE,
                    max_wait=POLL_WAIT,
                    commit=CommitPolicy.OnRead(),
                ),
            )
            await wait_for_consumer_group_assignment(
                iggy_client, stream_name, topic_name, group_name, members_count=1
            )
            first_batch = await asyncio.wait_for(reader.next(), READ_TIMEOUT_SECONDS)
            delivered_last = first_batch.messages[-1].offset()
            # Drain to the end, then cancel a long-polling next() and send more
            # messages so the in-flight OnRead poll commits an undelivered batch.
            while delivered_last < 4:
                batch = await asyncio.wait_for(reader.next(), READ_TIMEOUT_SECONDS)
                delivered_last = batch.messages[-1].offset()
            pending = asyncio.ensure_future(reader.next())
            await asyncio.sleep(0.05)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await _send(iggy_client, stream_name, topic_name, [PARTITION_ID], count=5)
            # Wait until the in-flight OnRead poll stores past delivered_last.
            async with asyncio.timeout(5):
                while True:
                    info = await iggy_client.get_consumer_offset(
                        stream_name,
                        topic_name,
                        consumer=Consumer.Group(group_name),
                        partition_id=PARTITION_ID,
                    )
                    if info is not None and info.stored_offset > delivered_last:
                        break
                    await asyncio.sleep(0.01)

            relay.hold_replies()
            first = asyncio.ensure_future(reader.close())
            await relay.wait_until_reply_held()
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first

            second = asyncio.ensure_future(reader.close())
            await asyncio.sleep(0.05)
            assert not second.done(), (
                "second close() returned before the first finished closing"
            )
            relay.release_replies()
            await asyncio.wait_for(second, timeout=5)
            await client.disconnect()

        group = await iggy_client.get_consumer_group(
            stream_name, topic_name, group_name
        )
        assert group is not None
        assert group.members_count == 0
        offset = await iggy_client.get_consumer_offset(
            stream_name,
            topic_name,
            consumer=Consumer.Group(group_name),
            partition_id=PARTITION_ID,
        )
        assert offset is not None
        assert offset.stored_offset == delivered_last

    @pytest.mark.asyncio
    async def test_concurrent_reader_closes_wait_for_offset_store_and_share_errors(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test concurrent close() calls wait for offset storage and share failures."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(iggy_client, stream_name, topic_name, [PARTITION_ID], count=10)

        async with HoldableTcpRelay() as relay:
            client = await relay.connect_client()
            reader = await client.reader(
                stream_name,
                topic_name,
                consumer=Consumer.Single(CONSUMER_ID),
                partitions=[PARTITION_ID],
                options=PollOptions(
                    count=5,
                    max_wait=POLL_WAIT,
                    commit=CommitPolicy.Auto(
                        AutoCommit(
                            interval=timedelta(minutes=10),
                            after=CommitAfter.Processing,
                        )
                    ),
                ),
            )
            batch = await asyncio.wait_for(reader.next(), READ_TIMEOUT_SECONDS)
            last_delivered = batch.messages[-1].offset()

            relay.hold_replies()
            first = asyncio.ensure_future(reader.close())
            second = asyncio.ensure_future(reader.close())
            await relay.wait_until_reply_held()
            await asyncio.sleep(0.05)
            assert not first.done() and not second.done(), (
                "a concurrent close() returned before the offset store completed"
            )
            relay.release_replies()
            assert await asyncio.gather(first, second) == [None, None]
            await client.disconnect()

        stored = await iggy_client.get_consumer_offset(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partition_id=PARTITION_ID,
        )
        assert stored is not None
        assert stored.stored_offset == last_delivered

        # Concurrent closes must also both receive the error when offset store fails.
        err_stream, err_topic = await _create_topic(iggy_client, unique_name)
        await _send(iggy_client, err_stream, err_topic, [PARTITION_ID], count=5)
        failing_reader = await iggy_client.reader(
            err_stream,
            err_topic,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
            options=PollOptions(
                count=5,
                max_wait=POLL_WAIT,
                commit=CommitPolicy.Auto(
                    AutoCommit(
                        interval=timedelta(minutes=10),
                        after=CommitAfter.Processing,
                    )
                ),
            ),
        )
        await asyncio.wait_for(failing_reader.next(), READ_TIMEOUT_SECONDS)
        await iggy_client.delete_topic(err_stream, err_topic)
        results = await asyncio.gather(
            failing_reader.close(),
            failing_reader.close(),
            return_exceptions=True,
        )
        with pytest.raises(IggyError) as later:
            await failing_reader.close()
        for result in results:
            assert isinstance(result, IggyError)
            assert result.code == later.value.code

    @pytest.mark.asyncio
    async def test_group_reader_rejects_partitions_before_network_access(self):
        client = IggyClient()
        with pytest.raises(IggyError) as refused:
            await client.reader("s", "t", consumer=Consumer.Group("g"), partitions=[0])
        assert refused.value.code == INVALID_COMMAND

    @pytest.mark.asyncio
    async def test_reader_refuses_an_invalid_configuration(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test reader() refuses wrong partitions and a continuation as start."""
        consumer = Consumer.Single(CONSUMER_ID)
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])
        polled = await iggy_client.poll_messages(
            stream_name,
            topic_name,
            partition_id=PARTITION_ID,
            consumer=consumer,
            polling_strategy=PollingStrategy.First(),
        )

        with pytest.raises(IggyError) as without_partitions:
            await iggy_client.reader(stream_name, topic_name, consumer=consumer)
        with pytest.raises(IggyError) as empty_partitions:
            await iggy_client.reader(
                stream_name, topic_name, consumer=consumer, partitions=[]
            )
        with pytest.raises(IggyError) as group_partitions:
            await iggy_client.reader(
                stream_name,
                topic_name,
                consumer=Consumer.Group(unique_name()),
                partitions=[PARTITION_ID],
            )
        with pytest.raises(IggyError) as continuation_start:
            await iggy_client.reader(
                stream_name,
                topic_name,
                consumer=consumer,
                partitions=[PARTITION_ID],
                start=polled.continuation(),
            )

        assert without_partitions.value.code == INVALID_COMMAND
        assert empty_partitions.value.code == INVALID_COMMAND
        assert group_partitions.value.code == INVALID_COMMAND
        assert continuation_start.value.code == INVALID_COMMAND

    @pytest.mark.asyncio
    async def test_commit_refuses_a_checkpoint_it_cannot_store(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test commit refuses a polled or foreign checkpoint, and any under OnRead."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(iggy_client, stream_name, topic_name, [PARTITION_ID])
        polled = await iggy_client.poll_messages(
            stream_name,
            topic_name,
            partition_id=PARTITION_ID,
            consumer=Consumer.Single(CONSUMER_ID),
            polling_strategy=PollingStrategy.First(),
        )
        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        on_read_reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
            options=PollOptions(max_wait=POLL_WAIT, commit=CommitPolicy.OnRead()),
        )
        try:
            delivered = (await _read(on_read_reader, 1))[0].checkpoint()
            with pytest.raises(IggyError) as polled_refusal:
                await reader.commit(polled.messages[0].checkpoint())
            with pytest.raises(IggyError) as other_reader_refusal:
                await reader.commit(delivered)
            with pytest.raises(IggyError) as on_read_refusal:
                await on_read_reader.commit(delivered)
        finally:
            await reader.close()
            await on_read_reader.close()

        assert polled_refusal.value.code == INVALID_COMMAND
        assert other_reader_refusal.value.code == INVALID_COMMAND
        assert on_read_refusal.value.code == INVALID_COMMAND

    @pytest.mark.asyncio
    async def test_group_reader_reads_its_assignment_and_leaves_in_close(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a group reader owns every partition alone and leaves in close."""
        group_name = unique_name()
        stream_name, topic_name = await _create_topic(
            iggy_client, unique_name, partitions_count=len(PARTITIONS)
        )
        await iggy_client.create_consumer_group(stream_name, topic_name, group_name)
        sent = await _send(iggy_client, stream_name, topic_name, PARTITIONS)

        reader = await iggy_client.reader(
            stream_name, topic_name, consumer=Consumer.Group(group_name)
        )
        try:
            await wait_for_consumer_group_assignment(
                iggy_client, stream_name, topic_name, group_name, members_count=1
            )
            joined = await iggy_client.get_consumer_group(
                stream_name, topic_name, group_name
            )
            messages = await _read(reader, len(PARTITIONS) * MESSAGES_PER_PARTITION)
            assigned = await reader.partitions()
        finally:
            await reader.close()
        left = await iggy_client.get_consumer_group(stream_name, topic_name, group_name)

        assert joined is not None
        assert [sorted(member.partitions) for member in joined.members] == [PARTITIONS]
        assert assigned == PARTITIONS
        assert _by_partition(messages) == sent
        assert left is not None
        assert left.members_count == 0
        assert left.members == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reader", [True, False])
    async def test_cancelled_open_preserves_an_explicit_group_join(
        self, iggy_client: IggyClient, unique_name, reader: bool
    ):
        stream, topic = await _create_topic(iggy_client, unique_name)
        group = unique_name()
        await iggy_client.create_consumer_group(stream, topic, group)
        await _send(iggy_client, stream, topic, [0], count=1)
        async with HoldableTcpRelay() as relay:
            client = await relay.connect_client()
            try:
                await client.join_consumer_group(stream, topic, group)
                relay.hold_replies()
                opening = asyncio.ensure_future(
                    client.reader(stream, topic, consumer=Consumer.Group(group))
                    if reader
                    else client.consumer_group(group, stream, topic)
                )
                await relay.wait_until_reply_held()
                opening.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await opening
                relay.release_replies()
                await asyncio.sleep(0.2)
                batch = await client.poll_messages(
                    stream,
                    topic,
                    consumer=Consumer.Group(group),
                    partition_id=0,
                    polling_strategy=PollingStrategy.First(),
                    options=PollOptions(count=1),
                )
                assert len(batch.messages) == 1
                await client.leave_consumer_group(stream, topic, group)
            finally:
                await client.disconnect()

    @pytest.mark.asyncio
    async def test_cancelled_group_reader_open_leaves_no_stranded_member(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a cancelled group reader() open cleans up its group membership."""
        group_name = unique_name()
        stream_name, topic_name = await _create_topic(
            iggy_client, unique_name, partitions_count=len(PARTITIONS)
        )
        await iggy_client.create_consumer_group(stream_name, topic_name, group_name)

        async with HoldableTcpRelay() as relay:
            client = await relay.connect_client()

            async def joined_on_server() -> bool:
                details = await iggy_client.get_consumer_group(
                    stream_name, topic_name, group_name
                )
                return details is not None and details.members_count == 1

            relay.hold_replies_when(joined_on_server)
            opening = asyncio.ensure_future(
                client.reader(
                    stream_name,
                    topic_name,
                    consumer=Consumer.Group(group_name),
                )
            )
            await relay.wait_until_reply_held()
            opening.cancel()
            with pytest.raises(asyncio.CancelledError):
                await opening

            relay.release_replies()
            await wait_for_consumer_group_assignment(
                iggy_client,
                stream_name,
                topic_name,
                group_name,
                members_count=0,
                timeout=5,
            )

            reopened = await client.reader(
                stream_name,
                topic_name,
                consumer=Consumer.Group(group_name),
            )
            await reopened.close()
            await client.disconnect()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("transport_client", ["http"], indirect=True)
    async def test_group_reader_is_unavailable_over_http(
        self, iggy_client: IggyClient, transport_client: IggyClient, unique_name
    ):
        """Test a group reader over HTTP raises FeatureUnavailable."""
        group_name = unique_name()
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await iggy_client.create_consumer_group(stream_name, topic_name, group_name)

        with pytest.raises(IggyError) as refusal:
            await transport_client.reader(
                stream_name, topic_name, consumer=Consumer.Group(group_name)
            )

        assert refusal.value.code == FEATURE_UNAVAILABLE

    @pytest.mark.asyncio
    async def test_partition_created_again_is_refused_until_seek(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a partition created again raises HistoryUnavailable until seek."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(iggy_client, stream_name, topic_name, [PARTITION_ID], "old")
        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        refusals: list[ReadError] = []
        messages: list[ReceiveMessage] = []
        try:
            await _read(reader, MESSAGES_PER_PARTITION)
            await iggy_client.delete_partitions(
                stream_name, topic_name, partitions_count=1
            )
            await iggy_client.create_partitions(
                stream_name, topic_name, partitions_count=1
            )
            sent = await _send(
                iggy_client, stream_name, topic_name, [PARTITION_ID], "new"
            )
            while len(messages) < MESSAGES_PER_PARTITION:
                try:
                    batch = await _next(reader)
                except ReadError as error:
                    # A read while the partition did not exist fails with another
                    # error, and the reader retries it.
                    if error.code == HISTORY_UNAVAILABLE:
                        refusals.append(error)
                        await reader.seek(PARTITION_ID, PollingStrategy.First())
                    continue
                assert refusals, "A batch came before the refusal of the old history"
                messages.extend(batch.messages)
        finally:
            await reader.close()

        assert [(refusal.partition_id, refusal.error.code) for refusal in refusals] == [
            (PARTITION_ID, HISTORY_UNAVAILABLE)
        ]
        assert _by_partition(messages) == sent

    @pytest.mark.asyncio
    async def test_cancelled_reads_lose_and_repeat_no_batch(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test reads cancelled at short deadlines return each offset once, in order."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(
            iggy_client,
            stream_name,
            topic_name,
            [PARTITION_ID],
            count=CANCELLED_READS_MESSAGES,
        )
        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
            options=PollOptions(count=ONE_MESSAGE, max_wait=POLL_WAIT),
            prefetch_messages=ONE_MESSAGE,
        )
        try:
            offsets = await read_offsets_with_cancels(
                lambda: _batch_offsets(reader), LAST_CANCELLED_READS_OFFSET
            )
        finally:
            await reader.close()

        assert offsets == list(range(CANCELLED_READS_MESSAGES))

    @pytest.mark.asyncio
    async def test_on_read_close_after_a_cancelled_read_resumes_after_the_last_batch(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a new reader starts after the last batch that an OnRead reader returned
        before a cancelled read and close."""
        stream_name, topic_name = await _create_topic(iggy_client, unique_name)
        await _send(
            iggy_client,
            stream_name,
            topic_name,
            [PARTITION_ID],
            count=CANCELLED_READS_MESSAGES,
        )
        reader = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
            options=PollOptions(
                count=ONE_MESSAGE,
                max_wait=POLL_WAIT,
                commit=CommitPolicy.OnRead(),
            ),
            prefetch_messages=ONE_MESSAGE,
        )
        try:
            offsets = await read_offsets_with_cancels(
                lambda: _batch_offsets(reader), LAST_CANCELLED_READS_OFFSET // 2
            )
            pending = asyncio.ensure_future(reader.next())
            # One step polls the read: it returns a queued batch or waits for a reply.
            await asyncio.sleep(0)
            pending.cancel()
            await asyncio.wait([pending])
            if not pending.cancelled():
                offsets.extend(
                    message.offset() for message in pending.result().messages
                )
        finally:
            await reader.close()
        resumed = await iggy_client.reader(
            stream_name,
            topic_name,
            consumer=Consumer.Single(CONSUMER_ID),
            partitions=[PARTITION_ID],
        )
        try:
            offsets.extend(
                await read_offsets_with_cancels(
                    lambda: _batch_offsets(resumed), LAST_CANCELLED_READS_OFFSET
                )
            )
        finally:
            await resumed.close()

        assert offsets == list(range(CANCELLED_READS_MESSAGES))
