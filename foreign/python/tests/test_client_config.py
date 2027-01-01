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

"""
Tests for the TCP client configuration surface.

`TcpConfig`, `TcpReconnectionConfig` and `AutoLogin` mirror the Rust SDK
types, so most of these assert that a value set from Python survives to the
getters and that unset fields fall back to the Rust defaults. The last class
proves the point of the configuration: with `auto_login` set, credentials are
replayed on connect and no manual `login_user()` is needed.
"""

import ast
from collections.abc import Callable
from datetime import timedelta

import pytest

from apache_iggy import (
    AutoCommit,
    AutoLogin,
    CommitAfter,
    CommitEvery,
    CommitPolicy,
    IggyClient,
    IggyError,
    IggyExpiry,
    PendingOperationsConfig,
    PollOptions,
    QuicConfig,
    TcpConfig,
    TcpReconnectionConfig,
    TopicOptions,
    WebSocketConfig,
)

from .utils import get_server_config, wait_for_ping, wait_for_server


@pytest.mark.unit
class TestAutoLogin:
    """Test the credentials carried into the client."""

    def test_disabled_has_no_username(self):
        """Test that the disabled variant carries no credentials."""
        auto_login = AutoLogin.disabled()

        assert auto_login.enabled is False
        assert auto_login.username is None

    def test_username_password_exposes_username_only(self):
        """Test that the username is readable back but the password is not."""
        auto_login = AutoLogin.username_password("iggy", "secret")

        assert auto_login.enabled is True
        assert auto_login.username == "iggy"
        assert "secret" not in repr(auto_login)

    def test_personal_access_token_hides_the_token(self):
        """Test that a token login exposes neither a username nor the token."""
        auto_login = AutoLogin.personal_access_token("secret-token")

        assert auto_login.enabled is True
        assert auto_login.username is None
        assert "secret-token" not in repr(auto_login)


@pytest.mark.unit
class TestTcpReconnectionConfig:
    """Test the reconnection policy."""

    def test_defaults_match_the_rust_sdk(self):
        """Test that an unconfigured policy reconnects forever, one second apart."""
        reconnection = TcpReconnectionConfig()

        assert reconnection.enabled is True
        assert reconnection.max_retries is None
        assert reconnection.interval == timedelta(seconds=1)
        assert reconnection.reestablish_after == timedelta(seconds=5)

    def test_every_field_round_trips(self):
        """Test that each configured field is readable back unchanged."""
        reconnection = TcpReconnectionConfig(
            enabled=False,
            max_retries=10,
            interval=timedelta(milliseconds=250),
            reestablish_after=timedelta(seconds=30),
        )

        assert reconnection.enabled is False
        assert reconnection.max_retries == 10
        assert reconnection.interval == timedelta(milliseconds=250)
        assert reconnection.reestablish_after == timedelta(seconds=30)

    def test_arguments_are_keyword_only(self):
        """Test that the adjacent flags cannot be passed positionally."""
        with pytest.raises(TypeError):
            # pyrefly: ignore  # bad-argument-count
            TcpReconnectionConfig(True)

    @pytest.mark.parametrize(
        "construct",
        [
            lambda duration: TcpReconnectionConfig(interval=duration),
            lambda duration: TcpReconnectionConfig(reestablish_after=duration),
        ],
        ids=["interval", "reestablish_after"],
    )
    @pytest.mark.parametrize(
        "negative",
        [timedelta(microseconds=-1), timedelta(seconds=-1), timedelta(days=-1)],
    )
    def test_negative_duration_is_rejected(
        self,
        construct: Callable[[timedelta], TcpReconnectionConfig],
        negative: timedelta,
    ):
        """Test that a negative duration fails at construction, not at connect."""
        with pytest.raises(ValueError, match="negative"):
            construct(negative)

    @pytest.mark.parametrize("out_of_range", [-1, 2**32])
    def test_out_of_range_max_retries_is_rejected(self, out_of_range: int):
        """Test that a retry count outside the wire range names the argument.

        The conversion pyo3 does on its own raises OverflowError, which is not a
        ValueError and so escapes the handler a caller wraps construction in.
        """
        with pytest.raises(ValueError, match="max_retries"):
            TcpReconnectionConfig(max_retries=out_of_range)

    def test_zero_reestablish_after_is_allowed(self):
        """Test that a zero cooldown is legal and readable back."""
        reconnection = TcpReconnectionConfig(reestablish_after=timedelta(0))

        assert reconnection.reestablish_after == timedelta(0)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {},
            {"max_retries": 5},
            {"enabled": False},
        ],
        ids=["unlimited_retries", "bounded_retries", "reconnection_disabled"],
    )
    def test_zero_interval_is_rejected(self, kwargs: dict):
        """Test that a zero interval fails whatever the retry policy is.

        The interval is a delay between attempts, so zero reconnects in a
        continuous loop.
        """
        with pytest.raises(ValueError, match="zero"):
            TcpReconnectionConfig(interval=timedelta(0), **kwargs)

    def test_very_long_interval_round_trips(self):
        """Test that an interval beyond 68 years survives the i32 boundary."""
        reconnection = TcpReconnectionConfig(interval=timedelta(days=30_000))

        assert reconnection.interval == timedelta(days=30_000)

    def test_maximum_interval_round_trips(self):
        """Test that the largest timedelta survives the day conversion."""
        reconnection = TcpReconnectionConfig(interval=timedelta(days=999_999_999))

        assert reconnection.interval == timedelta(days=999_999_999)


@pytest.mark.unit
class TestTcpConfig:
    """Test the transport configuration."""

    def test_defaults_match_the_rust_sdk(self):
        """Test that an unconfigured transport matches the Rust SDK defaults."""
        config = TcpConfig()

        assert config.server_address == "127.0.0.1:8090"
        assert config.auto_login.enabled is False
        assert config.reconnection.enabled is True
        assert config.heartbeat_interval == timedelta(seconds=5)
        assert config.tls_enabled is False
        assert config.tls_domain == ""
        assert config.tls_ca_file is None
        assert config.tls_validate_certificate is True
        assert config.nodelay is False
        assert config.client_rack is None

    def test_every_field_round_trips(self):
        """Test that each configured field is readable back unchanged."""
        config = TcpConfig(
            server_address="localhost:8090",
            auto_login=AutoLogin.username_password("iggy", "iggy"),
            reconnection=TcpReconnectionConfig(max_retries=3),
            heartbeat_interval=timedelta(seconds=15),
            tls_enabled=True,
            tls_domain="localhost",
            tls_ca_file="ca.pem",
            tls_validate_certificate=False,
            nodelay=True,
            client_rack="zone-a",
        )

        assert config.server_address == "localhost:8090"
        assert config.auto_login.username == "iggy"
        assert config.reconnection.max_retries == 3
        assert config.heartbeat_interval == timedelta(seconds=15)
        assert config.tls_enabled is True
        assert config.tls_domain == "localhost"
        assert config.tls_ca_file == "ca.pem"
        assert config.tls_validate_certificate is False
        assert config.nodelay is True
        assert config.client_rack == "zone-a"

    @pytest.mark.parametrize("client_rack", ["", " ", "\t\n"])
    def test_blank_client_rack_is_refused(self, client_rack):
        """Test that a blank rack fails as it does in a connection string."""
        with pytest.raises(ValueError, match="client_rack"):
            TcpConfig(client_rack=client_rack)

    def test_arguments_are_keyword_only(self):
        """Test that the address cannot be passed positionally."""
        with pytest.raises(TypeError):
            # pyrefly: ignore  # bad-argument-count
            TcpConfig("127.0.0.1:8090")

    def test_repr_hides_the_password(self):
        """Test that the password does not leak through repr."""
        config = TcpConfig(auto_login=AutoLogin.username_password("iggy", "secret"))

        assert "secret" not in repr(config)

    def test_repr_shows_every_field_as_python(self):
        """Test that repr covers the TLS fields and parses as Python.

        The TLS fields are the ones a handshake is debugged with, and a repr is
        only worth printing if it can be pasted back into a constructor.
        """
        config = TcpConfig(
            heartbeat_interval=timedelta(seconds=15),
            tls_enabled=True,
            tls_domain="localhost",
            tls_ca_file="ca.pem",
            tls_validate_certificate=False,
            nodelay=True,
            client_rack="zone-a",
        )

        printed = repr(config)

        assert 'tls_domain="localhost"' in printed
        assert 'tls_ca_file="ca.pem"' in printed
        assert "tls_validate_certificate=False" in printed
        assert "nodelay=True" in printed
        assert 'client_rack="zone-a"' in printed
        assert "heartbeat_interval=datetime.timedelta(seconds=15)" in printed
        ast.parse(printed)

    @pytest.mark.parametrize(
        "invalid_address",
        ["", "127.0.0.1", "127.0.0.1:not-a-port", "127.0.0.1:70000", "::1:8090"],
    )
    def test_invalid_server_address_is_rejected(self, invalid_address: str):
        """Test that a malformed address fails at construction, naming itself."""
        with pytest.raises(ValueError, match="server_address"):
            TcpConfig(server_address=invalid_address)

    def test_negative_heartbeat_interval_is_rejected(self):
        """Test that a negative heartbeat interval fails at construction."""
        with pytest.raises(ValueError, match="negative"):
            TcpConfig(heartbeat_interval=timedelta(seconds=-3))

    def test_zero_heartbeat_interval_is_rejected(self):
        """Test that a zero heartbeat interval fails at construction.

        Nothing downstream reads zero as "disabled"; it heartbeats in a
        continuous loop for as long as the client lives.
        """
        with pytest.raises(ValueError, match="zero"):
            TcpConfig(heartbeat_interval=timedelta(0))


@pytest.mark.unit
class TestClientConstruction:
    """Test what the client constructor accepts."""

    def test_accepts_a_config(self):
        """Test that a client can be built from a config object."""
        assert IggyClient(TcpConfig(server_address="127.0.0.1:8090")) is not None

    def test_accepts_an_address(self):
        """Test that the address form still works."""
        assert IggyClient("127.0.0.1:8090") is not None

    def test_accepts_nothing(self):
        """Test that the default address is used when no argument is given."""
        assert IggyClient() is not None

    def test_rejects_an_invalid_address(self):
        """Test that a malformed address is rejected."""
        with pytest.raises(RuntimeError):
            IggyClient("nonsense")

    @pytest.mark.parametrize("client_rack", ["", "   "])
    def test_connection_string_with_a_blank_client_rack_raises_iggy_error(
        self, client_rack
    ):
        """Test that a blank rack in a connection string fails as an IggyError."""
        with pytest.raises(IggyError):
            IggyClient.from_connection_string(
                f"iggy+tcp://iggy:iggy@127.0.0.1:8090?client_rack={client_rack}"
            )

    def test_negative_message_expiry_is_rejected(self):
        """Test that the negative-duration rule reaches create_topic.

        The check runs at the call, before any I/O.
        """
        client = IggyClient()

        with pytest.raises(ValueError, match="negative"):
            client.create_topic(
                stream="stream",
                name="topic",
                options=TopicOptions(
                    message_expiry=IggyExpiry.ExpireDuration(timedelta(seconds=-1))
                ),
            )

    @pytest.mark.parametrize(
        "interval_kwargs",
        [
            {"polling_retry_interval": timedelta(0)},
            {"init_retries": 3, "init_retry_interval": timedelta(0)},
        ],
        ids=[
            "polling_retry_interval",
            "init_retry_interval",
        ],
    )
    def test_zero_consumer_interval_is_rejected(self, interval_kwargs: dict):
        """Test that a zero retry interval fails at the call.

        Zero spins the retry loop or panics inside the runtime timer, and
        neither names the argument that caused it.
        """
        client = IggyClient()

        with pytest.raises(ValueError, match="zero"):
            _ = client.consumer_group(
                name="group",
                stream="stream",
                topic="topic",
                **interval_kwargs,
            )

    def test_arguments_after_topic_are_keyword_only(self):
        """Test that a positional argument after topic fails.

        The removed partition_id was the fourth argument. A positional None
        written for it would otherwise pass as polling_strategy.
        """
        client = IggyClient()

        with pytest.raises(TypeError, match="positional arguments"):
            _ = client.consumer_group(
                "group",
                "stream",
                "topic",
                # pyrefly: ignore  # bad-argument-count
                None,
            )


@pytest.mark.unit
class TestCommitPolicy:
    """Test when reads store their offsets."""

    def test_default_options_store_nothing(self):
        """Test that the default commit policy leaves every store to the caller."""
        assert PollOptions().commit == CommitPolicy.Manual()

    def test_auto_commit_default_stores_every_10000_messages_or_5_seconds(self):
        """Test the default of an automatic commit and that options keep it."""
        auto = AutoCommit.default()
        options = PollOptions(commit=CommitPolicy.Auto(auto))

        assert auto == AutoCommit(
            interval=timedelta(seconds=5),
            every=CommitEvery.Messages(10_000),
            after=CommitAfter.Processing,
        )
        assert options.commit == CommitPolicy.Auto(auto)
        assert repr(options.commit) == repr(CommitPolicy.Auto(auto))
        assert (
            "CommitPolicy.Auto(AutoCommit(interval=datetime.timedelta(seconds=5)"
            in (repr(options))
        )

    @pytest.mark.parametrize(
        ("interval", "every", "message"),
        [
            (timedelta(0), None, "zero"),
            (None, CommitEvery.Messages(0), "above zero"),
            (None, None, "'interval' or an 'every'"),
        ],
        ids=["zero_interval", "zero_messages", "neither"],
    )
    def test_auto_commit_that_never_stores_is_rejected(
        self, interval: timedelta | None, every: CommitEvery | None, message: str
    ):
        """Test that an automatic commit storing only on close fails at once."""
        with pytest.raises(ValueError, match=message):
            AutoCommit(interval=interval, every=every)


@pytest.mark.integration
class TestAutoLoginAgainstServer:
    """Test that configured credentials are actually replayed on connect."""

    @pytest.mark.asyncio
    async def test_auto_login_authenticates_without_login_user(self, unique_name):
        """Test that a privileged call succeeds without a manual login_user()."""
        host, port = get_server_config()
        wait_for_server(host, port)

        client = IggyClient(
            TcpConfig(
                server_address=f"{host}:{port}",
                auto_login=AutoLogin.username_password("iggy", "iggy"),
            )
        )
        await client.connect()
        await wait_for_ping(client)

        stream_name = unique_name()
        await client.create_stream(stream_name)
        assert await client.get_stream(stream_name) is not None

    @pytest.mark.asyncio
    async def test_without_auto_login_a_privileged_call_is_unauthenticated(
        self, unique_name
    ):
        """Test that the same call fails when no credentials are configured."""
        host, port = get_server_config()
        wait_for_server(host, port)

        client = IggyClient(TcpConfig(server_address=f"{host}:{port}"))
        await client.connect()
        await wait_for_ping(client)

        with pytest.raises(RuntimeError):
            await client.create_stream(unique_name())

    @pytest.mark.asyncio
    async def test_config_and_connection_string_both_authenticate(self, unique_name):
        """Test that either form of configuring credentials logs the client in.

        The reconnection policy is set on both sides to mirror the connection
        string, but the client exposes no getter for it, so this asserts only
        what is observable: both clients reach an authenticated session.
        """
        host, port = get_server_config()
        wait_for_server(host, port)

        from_config = IggyClient(
            TcpConfig(
                server_address=f"{host}:{port}",
                auto_login=AutoLogin.username_password("iggy", "iggy"),
                reconnection=TcpReconnectionConfig(
                    max_retries=3, interval=timedelta(seconds=1)
                ),
            )
        )
        from_string = IggyClient.from_connection_string(
            f"iggy+tcp://iggy:iggy@{host}:{port}"
            "?reconnection_max_retries=3&reconnection_interval=1s"
        )

        stream_name = unique_name()
        for client in (from_config, from_string):
            await client.connect()
            await wait_for_ping(client)
            assert await client.get_stream(stream_name) is None

    @pytest.mark.asyncio
    async def test_wrong_auto_login_credentials_fail(self):
        """Test that bad configured credentials surface as a connect failure."""
        host, port = get_server_config()
        wait_for_server(host, port)

        client = IggyClient(
            TcpConfig(
                server_address=f"{host}:{port}",
                auto_login=AutoLogin.username_password("iggy", "invalid-password"),
                reconnection=TcpReconnectionConfig(enabled=False),
            )
        )

        with pytest.raises(RuntimeError):
            await client.connect()


@pytest.mark.unit
class TestPendingOperationsConfig:
    @pytest.mark.parametrize("config_type", [TcpConfig, QuicConfig, WebSocketConfig])
    def test_shared_limits_round_trip(self, config_type):
        defaults = config_type().pending_operations
        assert defaults.max_operations == 256
        assert defaults.max_bytes == 64 * 1024 * 1024
        limits = PendingOperationsConfig(max_operations=3, max_bytes=4096)
        config = config_type(pending_operations=limits)
        assert config.pending_operations.max_operations == 3
        assert config.pending_operations.max_bytes == 4096
        assert repr(limits) in repr(config)
        with pytest.raises(AttributeError):
            # pyrefly: ignore  # read-only
            limits.max_operations = 4

    @pytest.mark.parametrize("field", ["max_operations", "max_bytes"])
    @pytest.mark.parametrize(
        "value,exception",
        [(0, ValueError), (-1, OverflowError), (2**128, OverflowError)],
    )
    def test_invalid_limits_are_rejected(self, field, value, exception):
        with pytest.raises(exception):
            PendingOperationsConfig(**{field: value})
