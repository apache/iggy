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
Exits with an atexit handler that was registered before the import of the SDK.

Python runs atexit handlers in reverse order of registration, and the SDK
registers its handler at import. So the earlier handler runs after the SDK
stopped handing results to Python. A daemon thread runs the event loop, as in
a sync facade over the SDK. Pass a scenario name as the first argument.
"""

import asyncio
import atexit
import importlib
import os
import select
import socket
import subprocess
import sys
import threading
import time
import tracemalloc
import types
from collections.abc import Callable
from datetime import timedelta

STDOUT = 1
# No server listens here. The call must fail before it connects.
UNUSED_SERVER = "iggy+tcp://iggy:iggy@127.0.0.1:1?reconnection_retries=0"
GROUP = "exiting"
POLL_COUNT = 10
POLL_WAIT = timedelta(seconds=1)
CALLBACKS_BEFORE_EXIT = 3
CALLBACK_TIMEOUT_SECONDS = 10
# Paces the callbacks, so that most of the backlog is unread at exit.
CALLBACK_SECONDS = 0.01
# Enough for a run that goes on after the handler of the SDK to pass the backlog.
SECONDS_AFTER_SDK_HANDLER = 1.0
LATE_CALL = "late-call"
LATE_MAIN_AND_DAEMON = "late-main-and-daemon"
SNAPSHOT_AFTER_GATE = "snapshot-after-gate"
SNAPSHOT_PROXY = "snapshot-proxy"
# Takes the address of a server, a stream and a topic after its name.
CONSUMING = "consuming"


def import_sdk_after(handler: Callable[[], None]) -> types.ModuleType:
    atexit.register(handler)
    return importlib.import_module("apache_iggy")


def start_loop_thread() -> asyncio.AbstractEventLoop:
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_forever, daemon=True).start()
    return loop


def exit_with_call_in_handler() -> None:
    loop = start_loop_thread()

    def wait_for_connect() -> None:
        try:
            asyncio.run_coroutine_threadsafe(connect(), loop).result()
        except RuntimeError as error:
            os.write(STDOUT, str(error).encode())

    sdk = import_sdk_after(wait_for_connect)

    async def connect() -> None:
        await sdk.IggyClient.from_connection_string(UNUSED_SERVER).connect()


def exit_while_consuming(address: str, stream: str, topic: str) -> None:
    loop = start_loop_thread()
    sdk = import_sdk_after(lambda: time.sleep(SECONDS_AFTER_SDK_HANDLER))
    callbacks = 0
    enough_callbacks = threading.Event()

    async def record(message) -> None:
        nonlocal callbacks
        os.write(STDOUT, f"{message.offset()}\n".encode())
        callbacks += 1
        if callbacks == CALLBACKS_BEFORE_EXIT:
            enough_callbacks.set()
        await asyncio.sleep(CALLBACK_SECONDS)

    async def consume() -> None:
        client = sdk.IggyClient(address)
        await client.connect()
        await client.login_user("iggy", "iggy")
        # Stores each message that the run hands to the callback.
        commit = sdk.CommitPolicy.Auto(
            sdk.AutoCommit(
                every=sdk.CommitEvery.Message(), after=sdk.CommitAfter.Delivery
            )
        )
        consumer = await client.consumer_group(
            GROUP,
            stream,
            topic,
            poll_options=sdk.PollOptions(
                count=POLL_COUNT, max_wait=POLL_WAIT, commit=commit
            ),
        )
        await consumer.consume_messages(record, None)

    consuming = asyncio.run_coroutine_threadsafe(consume(), loop)
    if not enough_callbacks.wait(CALLBACK_TIMEOUT_SECONDS):
        failure = consuming.exception(timeout=0) if consuming.done() else None
        sys.exit(f"{callbacks} callbacks ran: {failure!r}")


def exit_with_main_and_daemon_calls_in_handler() -> None:
    loop = start_loop_thread()
    results: list[str] = []

    def late_handler() -> None:
        try:
            asyncio.run(connect())
            results.append("main:ok")
        except RuntimeError as error:
            results.append(f"main:{error}")
        try:
            asyncio.run_coroutine_threadsafe(connect(), loop).result(timeout=5)
            results.append("daemon:ok")
        except RuntimeError as error:
            results.append(f"daemon:{error}")
        os.write(STDOUT, "\n".join(results).encode())

    sdk = import_sdk_after(late_handler)

    async def connect() -> None:
        await sdk.IggyClient.from_connection_string(UNUSED_SERVER).connect()


def run_snapshot_proxy(address: str) -> None:
    host, port_text = address.rsplit(":", 1)
    listener = socket.create_server(("127.0.0.1", 0))
    os.write(STDOUT, f"{listener.getsockname()[1]}\n".encode())
    client_sock, _ = listener.accept()
    server_sock = socket.create_connection((host, int(port_text)))
    control_fd = sys.stdin.fileno()
    holding = False
    reported = False
    held_bytes = bytearray()
    socks: list[socket.socket | int] = [client_sock, server_sock, control_fd]
    try:
        while True:
            readable, _, _ = select.select(socks, [], [])
            for item in readable:
                if item == control_fd:
                    data = os.read(control_fd, 64)
                    if data:
                        holding = True
                        os.write(STDOUT, b"holding\n")
                    else:
                        holding = False
                        socks.remove(control_fd)
                        if held_bytes:
                            client_sock.sendall(held_bytes)
                            held_bytes.clear()
                elif item is client_sock:
                    data = client_sock.recv(65536)
                    if not data:
                        return
                    server_sock.sendall(data)
                else:
                    data = server_sock.recv(65536)
                    if not data:
                        return
                    if holding:
                        held_bytes.extend(data)
                        if not reported:
                            reported = True
                            os.write(STDOUT, b"held\n")
                    else:
                        client_sock.sendall(data)
    except OSError:
        return
    finally:
        client_sock.close()
        server_sock.close()
        listener.close()


def exit_with_snapshot_reply_after_gate(address: str) -> object:
    read_fd, write_fd = os.pipe()
    proxy = subprocess.Popen(  # noqa: S603
        [sys.executable, __file__, SNAPSHOT_PROXY, address],
        stdin=read_fd,
        stdout=subprocess.PIPE,
    )
    os.close(read_fd)
    assert proxy.stdout is not None
    proxy_port = int(proxy.stdout.readline())

    def check_no_python_entry_after_gate() -> None:
        tracemalloc.start()
        tracemalloc.reset_peak()
        os.close(write_fd)
        time.sleep(0.3)
        _current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        os.write(STDOUT, f"peak={peak}\n".encode())

    sdk = import_sdk_after(check_no_python_entry_after_gate)

    async def start_snapshot() -> object:
        client = sdk.IggyClient(f"127.0.0.1:{proxy_port}")
        await client.connect()
        await client.login_user("iggy", "iggy")
        os.write(write_fd, b"hold\n")
        assert proxy.stdout is not None
        assert proxy.stdout.readline().strip() == b"holding"
        pending = client.snapshot(
            sdk.SnapshotCompression.Deflated, [sdk.SystemSnapshotType.Test]
        )
        line = await asyncio.to_thread(proxy.stdout.readline)
        assert line.strip() == b"held", line
        return client, pending, proxy

    return asyncio.run(start_snapshot())


SCENARIOS = {
    LATE_CALL: exit_with_call_in_handler,
    LATE_MAIN_AND_DAEMON: exit_with_main_and_daemon_calls_in_handler,
    SNAPSHOT_AFTER_GATE: exit_with_snapshot_reply_after_gate,
    SNAPSHOT_PROXY: run_snapshot_proxy,
    CONSUMING: exit_while_consuming,
}

if __name__ == "__main__":
    scenario, *arguments = sys.argv[1:]
    kept = SCENARIOS[scenario](*arguments)
