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
Utility functions for tests.
"""

import asyncio
import contextlib
import itertools
import json
import os
import socket
import time
import urllib.request
from collections.abc import Awaitable, Callable

from apache_iggy import (
    IggyClient,
    MetadataChangeCursor,
    MetadataChangeGroup,
    MetadataChangeRecord,
    MetadataChangeStart,
    MetadataChangeStatus,
)

# Server-side limits: usernames are 3-50 bytes, passwords 3-100 bytes.
MIN_USERNAME_BYTES = 3
MAX_USERNAME_BYTES = 50
MIN_PASSWORD_BYTES = 3
MAX_PASSWORD_BYTES = 100

# IggyExpiry::NeverExpire serializes as u64::MAX.
NEVER_EXPIRE = 18446744073709551615

DEFAULT_TCP_PORT = 8090
DEFAULT_QUIC_PORT = 8080
DEFAULT_HTTP_PORT = 3000
DEFAULT_WEBSOCKET_PORT = 8092

METADATA_CHANGES_PAGE_LIMIT = 1000
# A two phase delete commits its record after the call returns.
METADATA_FOLLOW_ATTEMPTS = 100
METADATA_FOLLOW_INTERVAL_SECONDS = 0.1

# Deadlines around a local round trip, so a cancel lands before, at or after a reply.
CANCEL_DEADLINES_SECONDS = (0.0001, 0.0005, 0.001, 0.002)
# Bounds a whole read loop, so a lost last message fails the test instead of hanging it.
CANCELLED_READS_TIMEOUT_SECONDS = 10


def get_transport_config(port_env_var: str, default_port: int) -> tuple[str, int]:
    """
    Get transport-specific server configuration from environment variables or defaults.

    Args:
        port_env_var: Name of the environment variable holding the port.
        default_port: Port to use if the environment variable is not set.

    Returns:
        tuple: (host, port) for the Iggy server
    """
    host = os.environ.get("IGGY_SERVER_HOST", "127.0.0.1")
    port = int(os.environ.get(port_env_var, str(default_port)))

    # Convert hostname to IP address for the Rust client
    if host not in ("127.0.0.1", "localhost"):
        try:
            # Resolve hostname to IP address
            host_ip = socket.gethostbyname(host)
            host = host_ip
        except socket.gaierror:
            # If resolution fails, keep the original host
            pass
    elif host == "localhost":
        host = "127.0.0.1"

    return host, port


def get_server_config() -> tuple[str, int]:
    """
    Get TCP server configuration from environment variables or defaults.

    Returns:
        tuple: (host, port) for the Iggy server
    """
    return get_transport_config("IGGY_SERVER_TCP_PORT", DEFAULT_TCP_PORT)


def get_quic_server_config() -> tuple[str, int]:
    """
    Get QUIC server configuration from environment variables or defaults.

    Returns:
        tuple: (host, port) for the Iggy server
    """
    return get_transport_config("IGGY_SERVER_QUIC_PORT", DEFAULT_QUIC_PORT)


def get_http_server_config() -> tuple[str, int]:
    """
    Get HTTP server configuration from environment variables or defaults.

    Returns:
        tuple: (host, port) for the Iggy HTTP API
    """
    return get_transport_config("IGGY_SERVER_HTTP_PORT", DEFAULT_HTTP_PORT)


def get_websocket_server_config() -> tuple[str, int]:
    """
    Get WebSocket server configuration from environment variables or defaults.

    Returns:
        tuple: (host, port) for the Iggy server
    """
    return get_transport_config("IGGY_SERVER_WS_PORT", DEFAULT_WEBSOCKET_PORT)


def wait_for_server(host: str, port: int, timeout: int = 60, interval: int = 2) -> None:
    """
    Wait for the server to become available.

    Args:
        host: Server hostname or IP
        port: Server port
        timeout: Maximum time to wait in seconds
        interval: Time between connection attempts in seconds

    Raises:
        TimeoutError: If server doesn't become available within timeout
    """
    start_time = time.time()

    while True:
        try:
            with socket.create_connection((host, port), timeout=interval):
                return
        except (TimeoutError, ConnectionRefusedError, OSError) as err:
            elapsed_time = time.time() - start_time
            if elapsed_time >= timeout:
                raise TimeoutError(
                    f"Server not available at {host}:{port} after {timeout}s"
                ) from err
            time.sleep(interval)


async def wait_for_ping(
    client: IggyClient, timeout: int = 30, interval: int = 2
) -> None:
    """
    Wait for the server to respond to ping requests.

    Args:
        client: Iggy client instance
        timeout: Maximum time to wait in seconds
        interval: Time between ping attempts in seconds

    Raises:
        TimeoutError: If server doesn't respond to ping within timeout
    """
    start_time = time.time()

    while True:
        try:
            await client.ping()
            return
        except Exception as err:
            elapsed_time = time.time() - start_time
            if elapsed_time >= timeout:
                raise TimeoutError(
                    f"Server not responding to ping after {timeout}s"
                ) from err
            await asyncio.sleep(interval)


async def wait_for_consumer_group_assignment(
    client: IggyClient,
    stream: str | int,
    topic: str | int,
    group: str | int,
    members_count: int,
    timeout: float = 10,
    interval: float = 0.1,
) -> None:
    """
    Wait until the consumer group has the expected members and they own every partition.

    A join commits the membership at once, but a member's partitions become active
    only after each partition installs the new owner. Until then, the member owns no
    partitions, so group polls and offset operations come back empty or fail. The
    wait also requires a balanced assignment: one owner per partition, and member
    partition counts that differ by at most one.

    Args:
        client: Iggy client instance
        stream: Stream identifier
        topic: Topic identifier
        group: Consumer group identifier
        members_count: Number of members the group must have
        timeout: Maximum time to wait in seconds
        interval: Time between checks in seconds

    Raises:
        AssertionError: If the group does not exist or a partition has two owners
        TimeoutError: If the assignment does not converge within timeout
    """
    deadline = time.monotonic() + timeout

    while True:
        details = await client.get_consumer_group(stream, topic, group)
        assert details is not None, f"Consumer group {group!r} does not exist"
        owners = [(member.id, member.partitions) for member in details.members]
        owned = [partition for _, partitions in owners for partition in partitions]
        assert len(owned) == len(set(owned)), f"Duplicate partition owner: {owners}"
        counts = [len(partitions) for _, partitions in owners]
        if (
            details.members_count == members_count
            and (members_count == 0 or len(owned) == details.partitions_count)
            and max(counts, default=0) - min(counts, default=0) <= 1
        ):
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Consumer group {group!r} did not converge to {members_count} "
                f"member(s) owning its {details.partitions_count} partitions within "
                f"{timeout}s. Last (member id, partitions): {owners}"
            )
        await asyncio.sleep(interval)


async def read_offsets_with_cancels(
    read_offsets: Callable[[], Awaitable[list[int]]], last_offset: int
) -> list[int]:
    """
    Read offsets up to `last_offset` with reads that time out at short deadlines.

    Args:
        read_offsets: Reads the offsets of the next batch or message
        last_offset: The offset that ends the reading

    Returns:
        The offsets in the order read
    """
    offsets: list[int] = []
    deadlines = itertools.cycle(CANCEL_DEADLINES_SECONDS)
    async with asyncio.timeout(CANCELLED_READS_TIMEOUT_SECONDS):
        while not offsets or offsets[-1] < last_offset:
            with contextlib.suppress(TimeoutError):
                offsets.extend(await asyncio.wait_for(read_offsets(), next(deadlines)))
    return offsets


def unique_credentials(unique_name) -> tuple[str, str]:
    """Return a unique (username, password) pair within the server limits."""
    username = unique_name(max_bytes=MAX_USERNAME_BYTES)
    password = unique_name(max_bytes=MAX_PASSWORD_BYTES)
    return username, password


def create_personal_access_token(
    api: str,
    username: str,
    password: str,
    name: str,
    expiry: int,
) -> tuple[str, str]:
    """Create a token over HTTP and return the (JWT, token) pair."""
    login_req = urllib.request.Request(  # noqa: S310
        f"{api}/users/login",
        data=json.dumps({"username": username, "password": password}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(login_req, timeout=10) as response:  # noqa: S310
        jwt = json.loads(response.read())["access_token"]["token"]
    create_req = urllib.request.Request(  # noqa: S310
        f"{api}/personal-access-tokens",
        data=json.dumps({"name": name, "expiry": expiry}).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {jwt}",
        },
        method="POST",
    )
    with urllib.request.urlopen(create_req, timeout=10) as response:  # noqa: S310
        personal_access_token = json.loads(response.read())["token"]
    return jwt, personal_access_token


def get_personal_access_tokens_over_http(api: str, jwt: str) -> list[dict]:
    """List the tokens of the JWT's user over HTTP, as the server's JSON."""
    list_req = urllib.request.Request(  # noqa: S310
        f"{api}/personal-access-tokens",
        headers={"Authorization": f"Bearer {jwt}"},
        method="GET",
    )
    with urllib.request.urlopen(list_req, timeout=10) as response:  # noqa: S310
        return json.loads(response.read())


async def login_fresh_client(username: str, password: str) -> IggyClient:
    """Connect a new client to the configured server and log in."""
    host, port = get_server_config()
    client = IggyClient(f"{host}:{port}")
    await client.connect()
    await wait_for_ping(client)
    await client.login_user(username, password)
    return client


async def latest_metadata_cursor(
    client: IggyClient, groups: list[MetadataChangeGroup]
) -> MetadataChangeCursor:
    """Return the cursor at the newest retained change of the groups."""
    page = await client.get_metadata_changes(
        MetadataChangeStart.Latest(), groups=groups
    )
    assert page.status == MetadataChangeStatus.Ok, page
    assert page.next is not None
    return page.next


async def follow_stream_changes(
    client: IggyClient,
    cursor: MetadataChangeCursor,
    groups: list[MetadataChangeGroup],
    stream_id: int,
    count: int,
) -> list[MetadataChangeRecord]:
    """
    Follow the changes after `cursor` until `count` of them name the stream.

    Returns every followed record, so callers can check the ones of other
    streams too.
    """
    records: list[MetadataChangeRecord] = []
    for _ in range(METADATA_FOLLOW_ATTEMPTS):
        page = await client.get_metadata_changes(
            MetadataChangeStart.After(cursor),
            groups=groups,
            limit=METADATA_CHANGES_PAGE_LIMIT,
        )
        assert page.status == MetadataChangeStatus.Ok, page
        assert page.next is not None
        cursor = page.next
        records.extend(page.records)
        if page.has_more:
            continue
        if len(stream_records(records, stream_id)) >= count:
            break
        await asyncio.sleep(METADATA_FOLLOW_INTERVAL_SECONDS)
    return records


def stream_records(
    records: list[MetadataChangeRecord], stream_id: int
) -> list[MetadataChangeRecord]:
    """The records whose body names the stream."""
    return [
        record
        for record in records
        if getattr(record.change, "stream_id", None) == stream_id
    ]


class HoldableTcpRelay:
    """In-process TCP relay that can hold server replies on demand."""

    def __init__(self) -> None:
        self._release = asyncio.Event()
        self._release.set()
        self._reply_held = asyncio.Event()
        self._hold_predicate: Callable[[], Awaitable[bool]] | None = None
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._writers: set[asyncio.StreamWriter] = set()
        self.address: str = ""

    async def __aenter__(self) -> "HoldableTcpRelay":
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        port = self._server.sockets[0].getsockname()[1]
        self.address = f"127.0.0.1:{port}"
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        self.release_replies()
        for writer in list(self._writers):
            writer.close()
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    def hold_replies(self) -> None:
        """Hold every server-to-client reply until `release_replies()`."""
        self._hold_predicate = None
        self._reply_held.clear()
        self._release.clear()

    def hold_replies_when(self, predicate: Callable[[], Awaitable[bool]]) -> None:
        """Hold server replies as soon as `predicate()` returns True."""
        self._reply_held.clear()
        self._release.set()
        self._hold_predicate = predicate

    def release_replies(self) -> None:
        """Release any held server-to-client replies."""
        self._hold_predicate = None
        self._release.set()

    async def wait_until_reply_held(self, timeout: float = 10.0) -> None:
        """Wait until at least one server reply chunk is held."""
        await asyncio.wait_for(self._reply_held.wait(), timeout=timeout)

    async def connect_client(self) -> IggyClient:
        """Connect a root client through this relay."""
        client = IggyClient(self.address)
        await client.connect()
        await wait_for_ping(client)
        await client.login_user("iggy", "iggy")
        return client

    async def _accept(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        host, port = get_server_config()
        server_reader, server_writer = await asyncio.open_connection(host, port)
        self._writers.add(client_writer)
        self._writers.add(server_writer)

        async def pump(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
            *,
            holdable: bool,
        ) -> None:
            try:
                while data := await reader.read(65536):
                    if holdable:
                        predicate = self._hold_predicate
                        if predicate is not None and await predicate():
                            self._hold_predicate = None
                            self._release.clear()
                        if not self._release.is_set():
                            self._reply_held.set()
                            await self._release.wait()
                    writer.write(data)
                    await writer.drain()
            except (ConnectionError, OSError, asyncio.CancelledError):
                pass
            finally:
                writer.close()

        for task in (
            asyncio.create_task(pump(client_reader, server_writer, holdable=False)),
            asyncio.create_task(pump(server_reader, client_writer, holdable=True)),
        ):
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
