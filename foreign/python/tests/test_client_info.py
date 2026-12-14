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

import pytest

from apache_iggy import (
    ClientInfo,
    ClientInfoDetails,
    GlobalPermissions,
    IggyClient,
    IggyError,
    Permissions,
)

from .utils import (
    get_server_config,
    login_fresh_client,
    unique_credentials,
    wait_for_ping,
    wait_for_server,
)

FEATURE_UNAVAILABLE = 5
UNAUTHORIZED = 41
DISCONNECTED = 8
UNAUTHENTICATED = 40

# Client ids count up from 1 on each server boot, so a test server never
# reaches the top of the u32 range.
UNKNOWN_CLIENT_ID = 2**32 - 1
EXPECTED_TRANSPORT = {"tcp": "TCP", "quic": "QUIC", "websocket": "WebSocket"}


class TestClientInfo:
    """Test client info retrieval: get_me, get_client and get_clients."""

    @pytest.mark.asyncio
    async def test_get_me_describes_this_connection(self, iggy_client: IggyClient):
        """get_me reports the logged-in user and TCP transport of this connection."""
        me = await iggy_client.get_me()
        root = await iggy_client.get_user("iggy")
        assert root is not None
        assert isinstance(me, ClientInfoDetails)
        assert me.user_id == root.id
        assert me.transport == EXPECTED_TRANSPORT["tcp"]
        assert me.address

    @pytest.mark.asyncio
    async def test_get_me_reports_each_transport(
        self, transport_client: IggyClient, request: pytest.FixtureRequest
    ):
        """get_me reports the transport of each binary connection and is
        unavailable over HTTP."""
        assert isinstance(request.node, pytest.Function)
        transport = request.node.callspec.params["transport_client"]
        assert isinstance(transport, str)
        if transport == "http":
            with pytest.raises(IggyError) as refusal:
                await transport_client.get_me()
            assert refusal.value.code == FEATURE_UNAVAILABLE
            return
        me = await transport_client.get_me()
        assert me.transport == EXPECTED_TRANSPORT[transport]

    @pytest.mark.asyncio
    async def test_get_me_requires_connection_and_login(self):
        """get_me fails before connecting and before login, and works after login."""
        host, port = get_server_config()
        wait_for_server(host, port)

        client = IggyClient(f"{host}:{port}")
        with pytest.raises(IggyError) as refusal:
            await client.get_me()
        assert refusal.value.code == DISCONNECTED

        await client.connect()

        with pytest.raises(IggyError) as refusal:
            await client.get_me()
        assert refusal.value.code == UNAUTHENTICATED

        await client.login_user("iggy", "iggy")
        me = await client.get_me()
        assert me.user_id is not None

    @pytest.mark.asyncio
    async def test_get_clients_includes_this_client(self, iggy_client: IggyClient):
        """get_clients lists this connection with the fields get_me reports."""
        me = await iggy_client.get_me()
        clients = await iggy_client.get_clients()
        # get_clients is best-effort. The server asks every shard for its
        # clients and leaves out a shard that misses the gather deadline
        # (LIST_CLIENTS_GATHER_TIMEOUT), so a connected client can be missing.
        # It lists this client here: the test server is one node under no load,
        # so every shard answers well within the deadline.
        mine = next((c for c in clients if c.client_id == me.client_id), None)
        assert mine is not None
        assert isinstance(mine, ClientInfo)
        assert mine.user_id == me.user_id
        assert mine.address == me.address
        assert mine.consumer_groups_count == me.consumer_groups_count
        assert mine.transport == EXPECTED_TRANSPORT["tcp"]

    @pytest.mark.asyncio
    async def test_get_client_matches_get_me(self, iggy_client: IggyClient):
        """get_client returns the same details for this connection as get_me."""
        me = await iggy_client.get_me()
        # get_client skips a shard that misses LIST_CLIENTS_GATHER_TIMEOUT. It
        # finds this client here: the test server is one node under no load,
        # so every shard answers in time.
        details = await iggy_client.get_client(me.client_id)
        assert details is not None
        assert isinstance(details, ClientInfoDetails)
        assert details.client_id == me.client_id
        assert details.user_id == me.user_id
        assert details.address == me.address
        assert details.transport == EXPECTED_TRANSPORT["tcp"]
        assert details.consumer_groups_count == me.consumer_groups_count

    @pytest.mark.asyncio
    async def test_get_client_unknown_id_returns_none(self, iggy_client: IggyClient):
        """get_client returns None for an id no connected client has."""
        assert await iggy_client.get_client(UNKNOWN_CLIENT_ID) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("client_id", [-1, 2**32], ids=["negative", "above_u32"])
    async def test_get_client_rejects_out_of_range_id(
        self, iggy_client: IggyClient, client_id: int
    ):
        """get_client raises OverflowError for an id outside the u32 range."""
        with pytest.raises(OverflowError):
            await iggy_client.get_client(client_id)

    @pytest.mark.asyncio
    async def test_joined_consumer_group_is_reported(
        self, iggy_client: IggyClient, unique_name
    ):
        """A joined group is reported with its ids by get_me and get_client, and
        counted by get_clients."""
        stream = await iggy_client.create_stream(unique_name())
        # A new stream numbers its topics, and a new topic its groups, from the
        # same start, so a single topic and group would share an id and a
        # swapped field would still pass. Create more until all three differ.
        topic = await iggy_client.create_topic(stream=stream.id, name=unique_name())
        while topic.id == stream.id:
            topic = await iggy_client.create_topic(stream=stream.id, name=unique_name())
        group = await iggy_client.create_consumer_group(
            stream.id, topic.id, unique_name()
        )
        while group.id in (stream.id, topic.id):
            group = await iggy_client.create_consumer_group(
                stream.id, topic.id, unique_name()
            )
        expected = (stream.id, topic.id, group.id)

        # A fresh client is in this group only, whatever other tests did with
        # the shared one. Read through it too: a connection's reads wait for
        # its own writes, so they see the join.
        member = await login_fresh_client("iggy", "iggy")
        await member.join_consumer_group(stream.id, topic.id, group.id)

        me = await member.get_me()
        groups = me.consumer_groups
        assert me.consumer_groups_count == 1
        assert len(groups) == 1
        joined = groups[0]
        assert (joined.stream_id, joined.topic_id, joined.group_id) == expected

        # get_client and get_clients skip a shard that misses
        # LIST_CLIENTS_GATHER_TIMEOUT. Both find the member here: the test server
        # is one node under no load, so every shard answers in time.
        details = await member.get_client(me.client_id)
        assert details is not None
        groups = details.consumer_groups
        assert details.consumer_groups_count == 1
        assert len(groups) == 1
        joined = groups[0]
        assert (joined.stream_id, joined.topic_id, joined.group_id) == expected

        clients = await member.get_clients()
        listed = next((c for c in clients if c.client_id == me.client_id), None)
        assert listed is not None
        assert listed.consumer_groups_count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("flag", ["read_servers", "manage_servers"])
    async def test_listing_clients_requires_server_permission(
        self, iggy_client: IggyClient, unique_name, flag
    ):
        """Without read_servers or manage_servers a user can call get_me but not
        get_client or get_clients, and either permission grants both."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        try:
            denied = await login_fresh_client(username, password)
            me = await denied.get_me()
            assert me.user_id == created.id

            with pytest.raises(IggyError) as refusal:
                await denied.get_clients()
            assert refusal.value.code == UNAUTHORIZED
            with pytest.raises(IggyError) as refusal:
                await denied.get_client(me.client_id)
            assert refusal.value.code == UNAUTHORIZED

            await iggy_client.update_permissions(
                created.id,
                Permissions(global_permissions=GlobalPermissions(**{flag: True})),
            )

            granted = await login_fresh_client(username, password)
            granted_me = await granted.get_me()
            # get_clients and get_client skip a shard that misses
            # LIST_CLIENTS_GATHER_TIMEOUT. Both find this client here: the test
            # server is one node under no load, so every shard answers in time.
            clients = await granted.get_clients()
            assert any(c.client_id == granted_me.client_id for c in clients)
            assert await granted.get_client(granted_me.client_id) is not None
        finally:
            await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_get_clients_reports_no_user_before_login(
        self, iggy_client: IggyClient
    ):
        """A connection that has not logged in is listed with user_id None."""
        before = {c.client_id for c in await iggy_client.get_clients()}

        host, port = get_server_config()
        anonymous = IggyClient(f"{host}:{port}")
        await anonymous.connect()
        await wait_for_ping(anonymous)

        # get_clients leaves out a shard that misses LIST_CLIENTS_GATHER_TIMEOUT.
        # It lists the anonymous client here: the test server is one node under
        # no load, so every shard answers in time.
        new_clients = [
            c for c in await iggy_client.get_clients() if c.client_id not in before
        ]
        assert any(c.user_id is None for c in new_clients)
