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
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio

from apache_iggy import (
    CommitPolicy,
    Consumer,
    GeoMode,
    GeoSources,
    IggyClient,
    IggyError,
    PollingStrategy,
    PollOptions,
    SendMessage,
    TopicOptions,
    TopicType,
)

from .test_producer import (
    discover_server_address,
    spawn_restartable_server,
    stop_restartable_server,
)
from .utils import HoldableTcpRelay, wait_for_server

INVALID_CONFIGURATION = 2


class TestGeoConsumerGroup:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("sources", [None, GeoSources.Both, GeoSources.LocalOnly])
    async def test_topic_that_is_not_a_geo_topic_is_refused(
        self, iggy_client: IggyClient, unique_name, sources: GeoSources | None
    ):
        stream, topic = unique_name(), unique_name()
        await iggy_client.create_stream(stream)
        await iggy_client.create_topic(stream, topic)

        with pytest.raises(IggyError) as refused:
            await iggy_client.geo_consumer_group(
                "billing", stream, topic, sources=sources
            )

        assert refused.value.code == INVALID_CONFIGURATION
        assert await iggy_client.get_consumer_groups(stream, topic) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("interval", [timedelta(0), timedelta(seconds=-1)])
    async def test_discovery_interval_that_is_not_positive_raises_value_error(
        self, iggy_client: IggyClient, interval: timedelta
    ):
        with pytest.raises(ValueError):
            await iggy_client.geo_consumer_group(
                "billing", "orders", "payments", discovery_interval=interval
            )

    @pytest.mark.asyncio
    async def test_cancelled_geo_shutdown_still_rewinds_and_leaves_group(
        self, geo_topic: tuple[IggyClient, HoldableTcpRelay]
    ):
        client, relay = geo_topic
        consumer = await client.geo_consumer_group(
            "billing",
            "orders",
            "created",
            sources=GeoSources.LocalOnly,
            polling_strategy=PollingStrategy.Next(),
            poll_options=PollOptions(
                count=3,
                max_wait=timedelta(seconds=1),
                commit=CommitPolicy.OnRead(),
            ),
        )
        message = await asyncio.wait_for(anext(consumer.iter_messages()), 5)
        assert message.message.offset() == 0
        relay.hold_replies()
        first = asyncio.ensure_future(consumer.shutdown())
        await relay.wait_until_reply_held()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = asyncio.ensure_future(consumer.shutdown())
        await asyncio.sleep(0.05)
        assert not second.done()
        relay.release_replies()
        assert await asyncio.wait_for(second, 5) is None
        assert await consumer.shutdown() is None
        group = await client.get_consumer_group("orders", "created", "billing")
        assert group is not None and group.members_count == 0
        offset = await client.get_consumer_offset(
            "orders",
            "created",
            consumer=Consumer.Group("billing"),
            partition_id=0,
        )
        assert offset is not None and offset.stored_offset == 0

    @pytest.mark.asyncio
    async def test_stopped_geo_iteration_behind_seek_does_not_block_shutdown(
        self, geo_topic: tuple[IggyClient, HoldableTcpRelay]
    ):
        client, relay = geo_topic
        consumer = await client.geo_consumer_group(
            "billing",
            "orders",
            "created",
            poll_options=PollOptions(commit=CommitPolicy.OnRead()),
        )
        iterator = consumer.iter_messages()
        first = await asyncio.wait_for(anext(iterator), 5)
        loop = asyncio.new_event_loop()

        async def behind_seek():
            pending = asyncio.ensure_future(anext(iterator))
            await asyncio.sleep(0)
            return pending

        relay.hold_replies()
        seeking = asyncio.ensure_future(
            consumer.seek(first.origin, 0, PollingStrategy.First())
        )
        await relay.wait_until_reply_held()
        pending = await asyncio.to_thread(loop.run_until_complete, behind_seek())
        try:
            assert not pending.done() and not seeking.done()
            relay.release_replies()
            await asyncio.wait_for(seeking, 5)
            await asyncio.wait_for(consumer.shutdown(), 5)
        finally:
            relay.release_replies()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.to_thread(loop.run_until_complete, pending)
            loop.close()
            await asyncio.wait_for(consumer.shutdown(), 5)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("already_joined", [True, False])
    async def test_cancelled_geo_open_preserves_only_existing_membership(
        self, geo_topic: tuple[IggyClient, HoldableTcpRelay], already_joined: bool
    ):
        client, relay = geo_topic
        await client.create_consumer_group("orders", "created", "billing")
        if already_joined:
            await client.join_consumer_group("orders", "created", "billing")
        relay.hold_replies()
        opening = asyncio.ensure_future(
            client.geo_consumer_group("billing", "orders", "created")
        )
        await relay.wait_until_reply_held()
        opening.cancel()
        with pytest.raises(asyncio.CancelledError):
            await opening
        relay.release_replies()
        if already_joined:
            await client.leave_consumer_group("orders", "created", "billing")
        else:
            with pytest.raises(IggyError):
                await client.leave_consumer_group("orders", "created", "billing")


@pytest_asyncio.fixture(loop_scope="function")
async def geo_topic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[IggyClient, HoldableTcpRelay]]:
    monkeypatch.setenv("IGGY_GEO_ORIGIN", "dc-a")
    data = tmp_path / "geo"
    server = spawn_restartable_server(data, "127.0.0.1:0")
    try:
        host, port = await discover_server_address(data, server)
        await asyncio.to_thread(wait_for_server, host, port, 15, 1)
        monkeypatch.setenv("IGGY_SERVER_HOST", host)
        monkeypatch.setenv("IGGY_SERVER_TCP_PORT", str(port))
        async with HoldableTcpRelay() as relay:
            client = await relay.connect_client()
            await client.create_stream("orders")
            await client.create_topic(
                "orders",
                "created",
                options=TopicOptions(
                    topic_type=TopicType.Geo, geo_mode=GeoMode.GeoLink
                ),
            )
            await client.send_messages(
                "orders", "created", 0, SendMessage.batch(["one", "two", "three"])
            )
            try:
                yield client, relay
            finally:
                relay.release_replies()
                await client.disconnect()
    finally:
        await stop_restartable_server(server)
