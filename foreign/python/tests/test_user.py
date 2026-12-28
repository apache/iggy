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
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import timedelta

import pytest

from apache_iggy import (
    GlobalPermissions,
    HttpConfig,
    IdentityInfo,
    IggyClient,
    IggyError,
    IggyExpiry,
    Permissions,
    QuicConfig,
    QuicReconnectionConfig,
    UserInfoDetails,
    UserStatus,
    WebSocketConfig,
    WebSocketReconnectionConfig,
)

from .utils import (
    MAX_PASSWORD_BYTES,
    MAX_USERNAME_BYTES,
    MIN_PASSWORD_BYTES,
    MIN_USERNAME_BYTES,
    NEVER_EXPIRE,
    create_personal_access_token,
    get_http_server_config,
    get_quic_server_config,
    get_server_config,
    get_websocket_server_config,
    unique_credentials,
    wait_for_ping,
    wait_for_server,
)


def _transport_endpoint(transport: str) -> tuple[str, str, int, str]:
    """Return (scheme, host, port, query) for a transport name, as conftest does."""
    scheme, (host, port), query = {
        "tcp": ("tcp", get_server_config(), ""),
        "quic": ("quic", get_quic_server_config(), "?reconnection_max_retries=0"),
        "http": ("http", get_http_server_config(), ""),
        "websocket": ("ws", get_websocket_server_config(), ""),
    }[transport]
    return scheme, host, port, query


async def _connect_on_transport(transport: str) -> IggyClient:
    """Open a new client on the named transport, logged in as root."""
    scheme, host, port, query = _transport_endpoint(transport)
    if scheme != "quic":
        wait_for_server(host, port)
    client = IggyClient.from_connection_string(
        f"iggy+{scheme}://iggy:iggy@{host}:{port}{query}"
    )
    await client.connect()
    await wait_for_ping(client)
    return client


def _delete_personal_access_token(api: str, jwt: str, name: str) -> None:
    delete_req = urllib.request.Request(  # noqa: S310
        f"{api}/personal-access-tokens/{name}",
        headers={"Authorization": f"Bearer {jwt}"},
        method="DELETE",
    )
    with urllib.request.urlopen(delete_req, timeout=10):  # noqa: S310
        pass


class TestCreateUser:
    """Test user creation via create_user."""

    @pytest.mark.asyncio
    async def test_create_and_get_user(self, iggy_client: IggyClient, unique_name):
        """Test user creation returns details and the user is retrievable."""
        username, password = unique_credentials(unique_name)

        created = await iggy_client.create_user(username, password, UserStatus.Active)
        assert isinstance(created, UserInfoDetails)
        assert isinstance(created.id, int)
        assert created.username == username
        assert created.status == UserStatus.Active
        assert created.permissions is None

        user_by_name = await iggy_client.get_user(username)
        assert user_by_name is not None
        assert user_by_name.id == created.id
        assert user_by_name.username == username
        assert user_by_name.status == UserStatus.Active
        assert user_by_name.permissions is None

        user_by_id = await iggy_client.get_user(created.id)
        assert user_by_id is not None
        assert user_by_id.id == created.id
        assert user_by_id.username == username

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_create_user_defaults_to_active_status(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test create_user without an explicit status creates an active user."""
        username, password = unique_credentials(unique_name)

        created = await iggy_client.create_user(username, password)
        assert created.status == UserStatus.Active

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_create_inactive_user(self, iggy_client: IggyClient, unique_name):
        """Test create_user with UserStatus.Inactive creates an inactive user."""
        username, password = unique_credentials(unique_name)

        created = await iggy_client.create_user(username, password, UserStatus.Inactive)
        assert created.status == UserStatus.Inactive

        user = await iggy_client.get_user(username)
        assert user is not None
        assert user.status == UserStatus.Inactive

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_duplicate_username_fails(self, iggy_client: IggyClient, unique_name):
        """Test create_user rejects an already taken username."""
        username, password = unique_credentials(unique_name)

        created = await iggy_client.create_user(username, password)

        with pytest.raises(RuntimeError):
            await iggy_client.create_user(username, password)

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_created_user_can_login(self, iggy_client: IggyClient, unique_name):
        """Test a freshly created user can authenticate with its credentials."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()
        await wait_for_ping(client)
        identity = await client.login_user(username, password)
        assert isinstance(identity, IdentityInfo)
        assert identity.user_id == created.id
        assert identity.access_token is None

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_inactive_user_cannot_login(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test an inactive user is denied login even with correct credentials."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password, UserStatus.Inactive)

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()
        with pytest.raises(RuntimeError):
            await client.login_user(username, password)

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_deleted_user_cannot_login(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a deleted user cannot start a fresh authenticated session."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)
        await iggy_client.delete_user(created.id)

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()
        with pytest.raises(RuntimeError):
            await client.login_user(username, password)

    @pytest.mark.parametrize(
        "username",
        ["a" * (MIN_USERNAME_BYTES - 1), "a" * (MAX_USERNAME_BYTES + 1)],
        ids=["too-short", "too-long"],
    )
    @pytest.mark.asyncio
    async def test_create_user_rejects_out_of_bounds_username(
        self, iggy_client: IggyClient, unique_name, username
    ):
        """Test create_user rejects usernames outside the 3-50 byte range."""
        with pytest.raises(RuntimeError):
            await iggy_client.create_user(
                username, unique_name(max_bytes=MAX_PASSWORD_BYTES)
            )

    @pytest.mark.parametrize(
        "password",
        ["a" * (MIN_PASSWORD_BYTES - 1), "a" * (MAX_PASSWORD_BYTES + 1)],
        ids=["too-short", "too-long"],
    )
    @pytest.mark.asyncio
    async def test_create_user_rejects_out_of_bounds_password(
        self, iggy_client: IggyClient, unique_name, password
    ):
        """Test create_user rejects passwords outside the 3-100 byte range."""
        with pytest.raises(RuntimeError):
            await iggy_client.create_user(
                unique_name(max_bytes=MAX_USERNAME_BYTES), password
            )

    @pytest.mark.parametrize(
        "prefix",
        ["ユーザー", "사용자", "ผู้ใช้", "🦀🚀"],
        ids=["japanese", "korean", "thai", "emoji"],
    )
    @pytest.mark.asyncio
    async def test_create_user_accepts_multibyte_credentials(
        self, iggy_client: IggyClient, unique_name, prefix
    ):
        """Test non-ascii credentials within the byte limits are accepted."""
        username = f"{prefix}{unique_name(min_bytes=4, max_bytes=8)}"
        password = f"{prefix}{unique_name(min_bytes=4, max_bytes=8)}"
        assert len(username.encode()) <= MAX_USERNAME_BYTES

        created = await iggy_client.create_user(username, password)
        assert created.username == username

        fetched = await iggy_client.get_user(username)
        assert fetched is not None
        assert fetched.id == created.id

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()
        await client.login_user(username, password)

        await iggy_client.delete_user(created.id)


class TestLoginIdentity:
    """Test login returns IdentityInfo with transport-specific access_token."""

    @pytest.mark.parametrize(
        "create_client",
        [
            lambda: IggyClient(f"{get_server_config()[0]}:{get_server_config()[1]}"),
            lambda: IggyClient(
                QuicConfig(
                    server_address=(
                        f"{get_quic_server_config()[0]}:{get_quic_server_config()[1]}"
                    ),
                    reconnection=QuicReconnectionConfig(enabled=False),
                )
            ),
            lambda: IggyClient(
                WebSocketConfig(
                    server_address=(
                        f"{get_websocket_server_config()[0]}:"
                        f"{get_websocket_server_config()[1]}"
                    ),
                    reconnection=WebSocketReconnectionConfig(enabled=False),
                )
            ),
        ],
        ids=["tcp", "quic", "websocket"],
    )
    @pytest.mark.asyncio
    async def test_binary_login_returns_identity_without_access_token(
        self, iggy_client: IggyClient, create_client: Callable[[], IggyClient]
    ):
        """Test binary transports return user_id and no HTTP access token."""
        root = await iggy_client.get_user("iggy")
        assert root is not None

        client = create_client()
        await client.connect()
        await wait_for_ping(client)
        identity = await client.login_user("iggy", "iggy")

        assert isinstance(identity, IdentityInfo)
        assert identity.user_id == root.id
        assert identity.access_token is None

    @pytest.mark.asyncio
    async def test_http_login_returns_access_token(self, iggy_client: IggyClient):
        """Test HTTP login returns user_id and a session TokenInfo."""
        host, port = get_http_server_config()
        client = IggyClient(HttpConfig(api_url=f"http://{host}:{port}"))
        await client.connect()
        await wait_for_ping(client)

        identity = await client.login_user("iggy", "iggy")
        root = await iggy_client.get_user("iggy")
        assert root is not None

        assert isinstance(identity, IdentityInfo)
        assert identity.user_id == root.id
        assert identity.access_token is not None
        assert identity.access_token.token
        assert identity.access_token.expiry > 0
        assert identity.access_token.token not in repr(identity)
        assert identity.access_token.token not in repr(identity.access_token)

    @pytest.mark.asyncio
    async def test_login_with_personal_access_token(self, unique_name):
        """Test PAT login using a token created directly through HTTP."""
        name = unique_name(min_bytes=16, max_bytes=30)
        http_host, http_port = get_http_server_config()
        api = f"http://{http_host}:{http_port}"
        jwt, personal_access_token = create_personal_access_token(
            api, "iggy", "iggy", name, NEVER_EXPIRE
        )

        try:
            host, port = get_server_config()
            client = IggyClient(f"{host}:{port}")
            await client.connect()
            identity = await client.login_with_personal_access_token(
                personal_access_token
            )

            assert isinstance(identity, IdentityInfo)
            assert identity.access_token is None
            user = await client.get_user("iggy")
            assert user is not None
            assert identity.user_id == user.id
            assert personal_access_token not in repr(identity)
        finally:
            _delete_personal_access_token(api, jwt, name)

    @pytest.mark.asyncio
    async def test_create_personal_access_token(
        self,
        iggy_client: IggyClient,
        transport_client: IggyClient,
        unique_name,
        request: pytest.FixtureRequest,
    ):
        """Test the returned token logs in as the same user on this transport."""
        transport = request.node.callspec.params["transport_client"]
        name = unique_name(min_bytes=16, max_bytes=30)
        personal_access_token = await transport_client.create_personal_access_token(
            name, IggyExpiry.NeverExpire()
        )
        try:
            client = await _connect_on_transport(transport)
            try:
                identity = await client.login_with_personal_access_token(
                    personal_access_token
                )
                user = await iggy_client.get_user("iggy")
                assert user is not None
                assert identity.user_id == user.id
                assert personal_access_token not in repr(identity)
                if transport == "http":
                    assert identity.access_token is not None
                else:
                    assert identity.access_token is None
            finally:
                await client.shutdown()
        finally:
            await iggy_client.delete_personal_access_token(name)

    @pytest.mark.asyncio
    async def test_create_personal_access_token_refuses_empty_name_on_every_transport(
        self, transport_client: IggyClient, request: pytest.FixtureRequest
    ):
        """Test that every transport refuses an empty token name with its code."""
        transport = request.node.callspec.params["transport_client"]
        with pytest.raises(IggyError) as refusal:
            await transport_client.create_personal_access_token(
                "", IggyExpiry.NeverExpire()
            )
        assert refusal.value.code == (300 if transport == "http" else 4)
        if transport == "http":
            assert "invalid_personal_access_token_name" in str(refusal.value)

    @pytest.mark.asyncio
    async def test_create_personal_access_token_refuses_duplicate_on_every_transport(
        self,
        iggy_client: IggyClient,
        transport_client: IggyClient,
        unique_name,
        request: pytest.FixtureRequest,
    ):
        """Test that every transport refuses a second token with the same name."""
        transport = request.node.callspec.params["transport_client"]
        name = unique_name(min_bytes=16, max_bytes=30)
        await transport_client.create_personal_access_token(
            name, IggyExpiry.NeverExpire()
        )
        try:
            with pytest.raises(IggyError) as clash:
                await transport_client.create_personal_access_token(
                    name, IggyExpiry.NeverExpire()
                )
            assert clash.value.code == (300 if transport == "http" else 51)
            if transport == "http":
                assert "personal_access_token_already_exists" in str(clash.value)
        finally:
            await iggy_client.delete_personal_access_token(name)

    @pytest.mark.asyncio
    async def test_finite_expiry_personal_access_token_expires(
        self,
        iggy_client: IggyClient,
        transport_client: IggyClient,
        unique_name,
        request: pytest.FixtureRequest,
    ):
        """Test that a token created with a short finite expiry stops logging in."""
        transport = request.node.callspec.params["transport_client"]
        name = unique_name(min_bytes=16, max_bytes=30)
        # Connect before starting the five-second lifetime, so a slow connection
        # cannot consume it before the first login.
        client = await _connect_on_transport(transport)
        try:
            await client.ping()
            personal_access_token = await transport_client.create_personal_access_token(
                name, IggyExpiry.ExpireDuration(timedelta(seconds=5))
            )
            identity = await client.login_with_personal_access_token(
                personal_access_token
            )
            if transport == "http":
                assert identity.access_token is not None
            else:
                assert identity.access_token is None
            await asyncio.sleep(6)
            with pytest.raises(IggyError) as expired:
                await client.login_with_personal_access_token(personal_access_token)
            # HTTP maps an expired token's 401 to Unauthenticated (40), so the
            # binary transports' InvalidToken (53) does not apply there.
            expected_code = 40 if transport == "http" else 53
            assert expired.value.code == expected_code
        finally:
            await client.shutdown()
            # The server's expiry cleaner may remove the token first, which makes
            # this delete fail with code 20. Only that case is expected.
            try:
                await iggy_client.delete_personal_access_token(name)
            except IggyError as cleanup:
                if cleanup.code != 20:
                    raise

    @pytest.mark.parametrize(
        "token",
        ["unknown-personal-access-token", "%%%garbled-token%%%"],
        ids=["unknown", "garbled"],
    )
    @pytest.mark.asyncio
    async def test_invalid_personal_access_token_fails(self, token):
        """Test unknown and garbled PAT values are rejected."""
        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()

        with pytest.raises(RuntimeError):
            await client.login_with_personal_access_token(token)

    @pytest.mark.asyncio
    async def test_expired_personal_access_token_fails(self, unique_name):
        """Test an expired PAT cannot authenticate."""
        name = unique_name(min_bytes=16, max_bytes=30)
        http_host, http_port = get_http_server_config()
        api = f"http://{http_host}:{http_port}"
        jwt, personal_access_token = create_personal_access_token(
            api, "iggy", "iggy", name, 1
        )

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()

        try:
            with pytest.raises(RuntimeError):
                await client.login_with_personal_access_token(personal_access_token)
        finally:
            try:
                _delete_personal_access_token(api, jwt, name)
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise

    @pytest.mark.asyncio
    async def test_deleted_personal_access_token_fails(self, unique_name):
        """Test a deleted PAT cannot authenticate."""
        name = unique_name(min_bytes=16, max_bytes=30)
        http_host, http_port = get_http_server_config()
        api = f"http://{http_host}:{http_port}"
        jwt, personal_access_token = create_personal_access_token(
            api, "iggy", "iggy", name, NEVER_EXPIRE
        )
        _delete_personal_access_token(api, jwt, name)

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()

        with pytest.raises(RuntimeError):
            await client.login_with_personal_access_token(personal_access_token)

    @pytest.mark.asyncio
    async def test_inactive_pat_owner_cannot_login(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a PAT cannot authenticate after its owner becomes inactive."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)
        name = unique_name(min_bytes=16, max_bytes=30)
        http_host, http_port = get_http_server_config()
        api = f"http://{http_host}:{http_port}"
        _, personal_access_token = create_personal_access_token(
            api, username, password, name, NEVER_EXPIRE
        )

        await iggy_client.update_user(created.id, status=UserStatus.Inactive)
        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()

        try:
            with pytest.raises(RuntimeError):
                await client.login_with_personal_access_token(personal_access_token)
        finally:
            await iggy_client.update_user(created.id, status=UserStatus.Active)
            await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_deleted_pat_owner_cannot_login(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a PAT cannot authenticate after its owner is deleted."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)
        name = unique_name(min_bytes=16, max_bytes=30)
        http_host, http_port = get_http_server_config()
        api = f"http://{http_host}:{http_port}"
        _, personal_access_token = create_personal_access_token(
            api, username, password, name, NEVER_EXPIRE
        )

        await iggy_client.delete_user(created.id)
        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()

        with pytest.raises(RuntimeError):
            await client.login_with_personal_access_token(personal_access_token)


class TestGetUser:
    """Test user retrieval via get_user."""

    @pytest.mark.asyncio
    async def test_get_root_user(self, iggy_client: IggyClient):
        """Test the default root user is retrievable by username."""
        user = await iggy_client.get_user("iggy")
        assert user is not None
        assert user.username == "iggy"
        assert user.status == UserStatus.Active

    @pytest.mark.asyncio
    async def test_get_nonexistent_user_returns_none(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test getting a non-existent user by name or numeric id returns None."""
        user_by_name = await iggy_client.get_user(
            unique_name(max_bytes=MAX_USERNAME_BYTES)
        )
        assert user_by_name is None

        # Deleting a freshly created user guarantees its id is vacant.
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)
        await iggy_client.delete_user(created.id)

        user_by_id = await iggy_client.get_user(created.id)
        assert user_by_id is None

    @pytest.mark.asyncio
    async def test_get_user_rejects_empty_identifier_locally(
        self, iggy_client: IggyClient
    ):
        """Test the empty string is rejected client-side before any server call."""
        with pytest.raises(ValueError):
            iggy_client.get_user("")

    @pytest.mark.parametrize("user_id", [-1, 2**32], ids=["negative", "above-u32"])
    @pytest.mark.asyncio
    async def test_get_user_rejects_out_of_range_numeric_id(
        self, iggy_client: IggyClient, user_id
    ):
        """Test numeric ids outside the u32 range are rejected client-side."""
        with pytest.raises(TypeError):
            iggy_client.get_user(user_id)

    @pytest.mark.asyncio
    async def test_get_user_returns_same_result_when_called_repeatedly(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test repeated get_user calls return the same user view."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        first = await iggy_client.get_user(username)
        second = await iggy_client.get_user(username)
        assert first is not None
        assert second is not None
        assert first.id == second.id
        assert first.username == second.username
        assert first.status == second.status

        await iggy_client.delete_user(created.id)


class TestGetUsers:
    """Test listing users via get_users."""

    @pytest.mark.asyncio
    async def test_get_users_lists_root_and_created_users(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test get_users returns the root user and newly created users."""
        first_username, first_password = unique_credentials(unique_name)
        second_username, second_password = unique_credentials(unique_name)

        first = await iggy_client.create_user(first_username, first_password)
        second = await iggy_client.create_user(second_username, second_password)

        users = await iggy_client.get_users()
        usernames = [user.username for user in users]
        assert "iggy" in usernames
        assert first_username in usernames
        assert second_username in usernames
        assert all(isinstance(user.id, int) for user in users)
        assert all(isinstance(user.status, UserStatus) for user in users)

        user_ids = [user.id for user in users]
        assert user_ids == sorted(set(user_ids)), (
            "get_users must return users in strictly ascending id order"
        )

        await iggy_client.delete_user(first.id)
        await iggy_client.delete_user(second.id)


class TestUpdateUser:
    """Test user updates via update_user."""

    @pytest.mark.asyncio
    async def test_update_username(self, iggy_client: IggyClient, unique_name):
        """Test update_user renames a user."""
        username, password = unique_credentials(unique_name)
        new_username = unique_name(max_bytes=MAX_USERNAME_BYTES)

        created = await iggy_client.create_user(username, password)

        await iggy_client.update_user(username, username=new_username)

        assert await iggy_client.get_user(username) is None
        renamed = await iggy_client.get_user(new_username)
        assert renamed is not None
        assert renamed.id == created.id
        assert renamed.username == new_username

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_status(self, iggy_client: IggyClient, unique_name):
        """Test update_user changes the user status."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)
        assert created.status == UserStatus.Active

        await iggy_client.update_user(created.id, status=UserStatus.Inactive)

        user = await iggy_client.get_user(created.id)
        assert user is not None
        assert user.status == UserStatus.Inactive
        assert user.username == username

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_username_and_status_together(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test update_user applies a new username and status in one call."""
        username, password = unique_credentials(unique_name)
        new_username = unique_name(max_bytes=MAX_USERNAME_BYTES)
        created = await iggy_client.create_user(username, password)

        await iggy_client.update_user(
            created.id, username=new_username, status=UserStatus.Inactive
        )

        user = await iggy_client.get_user(created.id)
        assert user is not None
        assert user.username == new_username
        assert user.status == UserStatus.Inactive

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_user_with_empty_options_succeeds(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test update_user accepts an empty options map."""
        username, password = unique_credentials(unique_name)
        new_username = unique_name(max_bytes=MAX_USERNAME_BYTES)
        created = await iggy_client.create_user(username, password)

        await iggy_client.update_user(created.id, username=new_username, options={})

        user = await iggy_client.get_user(created.id)
        assert user is not None
        assert user.username == new_username

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_user_forwards_options(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test update_user forwards option keys to the server."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        with pytest.raises(RuntimeError) as rejection:
            await iggy_client.update_user(
                created.id,
                options={"unknown": "value"},
            )

        # Binary transports carry the code alone, so the key itself is empty.
        assert "Unsupported option key" in str(rejection.value)

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_user_with_no_fields_is_refused_before_sending(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test an update that changes nothing is refused and leaves the user."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        with pytest.raises(RuntimeError, match="Invalid command"):
            await iggy_client.update_user(created.id)

        user = await iggy_client.get_user(created.id)
        assert user is not None
        assert user.username == username
        assert user.status == UserStatus.Active

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_user_applied_repeatedly_is_idempotent(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test applying the same update twice succeeds and keeps the state."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        await iggy_client.update_user(created.id, status=UserStatus.Inactive)
        await iggy_client.update_user(created.id, status=UserStatus.Inactive)

        user = await iggy_client.get_user(created.id)
        assert user is not None
        assert user.status == UserStatus.Inactive
        assert user.username == username

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_username_to_existing_username_fails(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test update_user rejects renaming to a username another user holds."""
        first_username, first_password = unique_credentials(unique_name)
        second_username, second_password = unique_credentials(unique_name)
        first = await iggy_client.create_user(first_username, first_password)
        second = await iggy_client.create_user(second_username, second_password)

        with pytest.raises(RuntimeError):
            await iggy_client.update_user(first.id, username=second_username)

        unchanged = await iggy_client.get_user(first.id)
        assert unchanged is not None
        assert unchanged.username == first_username
        assert unchanged.status == UserStatus.Active

        await iggy_client.delete_user(first.id)
        await iggy_client.delete_user(second.id)

    @pytest.mark.asyncio
    async def test_update_nonexistent_user_fails(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test update_user raises for a non-existent user."""
        with pytest.raises(RuntimeError):
            await iggy_client.update_user(
                unique_name(max_bytes=MAX_USERNAME_BYTES),
                status=UserStatus.Inactive,
            )

    @pytest.mark.parametrize(
        "new_username",
        ["a" * (MIN_USERNAME_BYTES - 1), "a" * (MAX_USERNAME_BYTES + 1), "あ" * 17],
        ids=["too-short", "too-long", "multibyte-51-bytes"],
    )
    @pytest.mark.asyncio
    async def test_update_user_rejects_out_of_bounds_username(
        self, iggy_client: IggyClient, unique_name, new_username
    ):
        """Test update_user rejects usernames outside the 3-50 byte range."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        with pytest.raises(RuntimeError):
            await iggy_client.update_user(created.id, username=new_username)

        unchanged = await iggy_client.get_user(created.id)
        assert unchanged is not None
        assert unchanged.username == username
        assert unchanged.status == UserStatus.Active

        await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_update_user_accepts_multibyte_username(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test update_user accepts a non-ascii username within the byte limit."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        new_username = f"사용자{unique_name(min_bytes=4, max_bytes=8)}"
        await iggy_client.update_user(created.id, username=new_username)

        renamed = await iggy_client.get_user(created.id)
        assert renamed is not None
        assert renamed.username == new_username

        await iggy_client.delete_user(created.id)


class TestDeleteUser:
    """Test user deletion via delete_user."""

    @pytest.mark.asyncio
    async def test_delete_user_by_name(self, iggy_client: IggyClient, unique_name):
        """Test delete_user removes a user addressed by username."""
        username, password = unique_credentials(unique_name)
        await iggy_client.create_user(username, password)

        await iggy_client.delete_user(username)

        assert await iggy_client.get_user(username) is None

    @pytest.mark.asyncio
    async def test_delete_user_by_numeric_id(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test delete_user removes a user addressed by numeric id."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        await iggy_client.delete_user(created.id)

        assert await iggy_client.get_user(created.id) is None

    @pytest.mark.asyncio
    async def test_delete_nonexistent_user_fails(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test delete_user raises for a non-existent user."""
        with pytest.raises(RuntimeError):
            await iggy_client.delete_user(unique_name(max_bytes=MAX_USERNAME_BYTES))

    @pytest.mark.parametrize("root_identifier", ["iggy", 0], ids=["by-name", "by-id"])
    @pytest.mark.asyncio
    async def test_delete_root_user_fails(
        self, iggy_client: IggyClient, root_identifier
    ):
        """Test the root user cannot be deleted by username or numeric id."""
        with pytest.raises(RuntimeError):
            await iggy_client.delete_user(root_identifier)

        root = await iggy_client.get_user("iggy")
        assert root is not None
        assert root.status == UserStatus.Active

    @pytest.mark.asyncio
    async def test_delete_user_twice_fails(self, iggy_client: IggyClient, unique_name):
        """Test deleting the same user twice fails on the second call."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        await iggy_client.delete_user(created.id)

        with pytest.raises(RuntimeError):
            await iggy_client.delete_user(created.id)

    @pytest.mark.asyncio
    async def test_delete_inactive_user(self, iggy_client: IggyClient, unique_name):
        """Test an inactive user can be deleted."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password, UserStatus.Inactive)

        await iggy_client.delete_user(created.id)

        assert await iggy_client.get_user(created.id) is None

    @pytest.mark.asyncio
    async def test_deleted_user_disappears_from_listings(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a deleted user is absent from both get_user and get_users."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(username, password)

        await iggy_client.delete_user(created.id)

        assert await iggy_client.get_user(username) is None
        assert await iggy_client.get_user(created.id) is None
        users = await iggy_client.get_users()
        assert created.id not in [user.id for user in users]
        assert username not in [user.username for user in users]

    @pytest.mark.asyncio
    async def test_deleted_user_live_session_loses_identity(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a session owned by a deleted user can no longer act as that user."""
        username, password = unique_credentials(unique_name)
        created = await iggy_client.create_user(
            username,
            password,
            permissions=Permissions(
                global_permissions=GlobalPermissions(read_users=True)
            ),
        )

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()
        await wait_for_ping(client)
        await client.login_user(username, password)
        users_before = await client.get_users()
        assert any(user.id == created.id for user in users_before)

        await iggy_client.delete_user(created.id)

        with pytest.raises(RuntimeError):
            await client.get_users()

    @pytest.mark.asyncio
    async def test_deleted_username_is_reusable_with_fresh_credentials(
        self, iggy_client: IggyClient, unique_name
    ):
        """Test a deleted username can be recreated without old password state."""
        username = unique_name(max_bytes=MAX_USERNAME_BYTES)
        password = unique_name(max_bytes=MAX_USERNAME_BYTES)
        new_password = f"{password}x"

        first = await iggy_client.create_user(username, password)
        await iggy_client.delete_user(first.id)

        recreated = await iggy_client.create_user(username, new_password)

        host, port = get_server_config()
        client = IggyClient(f"{host}:{port}")
        await client.connect()
        with pytest.raises(RuntimeError):
            await client.login_user(username, password)
        await client.login_user(username, new_password)

        await iggy_client.delete_user(recreated.id)


@pytest.mark.parametrize(
    "method_name",
    [
        "get_user",
        "get_users",
        "create_user",
        "update_user",
        "delete_user",
        "update_permissions",
        "change_password",
        "logout_user",
    ],
)
@pytest.mark.asyncio
async def test_user_management_requires_connection_and_auth(method_name, unique_name):
    """Test user management methods fail before connecting and before login."""
    host, port = get_server_config()
    wait_for_server(host, port)

    client = IggyClient(f"{host}:{port}")
    username = unique_name(max_bytes=MAX_USERNAME_BYTES)
    args_by_method = {
        "get_user": (username,),
        "get_users": (),
        "create_user": (username, "secret"),
        "update_user": (username, username),
        "delete_user": (username,),
        "update_permissions": (username, None),
        "change_password": (username, "secret", "secret2"),
        "logout_user": (),
    }
    method = getattr(client, method_name)
    args = args_by_method[method_name]

    with pytest.raises(RuntimeError):
        await method(*args)

    await client.connect()
    with pytest.raises(RuntimeError):
        await method(*args)
