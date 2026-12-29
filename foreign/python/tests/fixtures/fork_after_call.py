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
Tests SDK behavior across os.fork() before and after the first SDK call.
"""

import asyncio
import contextlib
import os
import sys
import time
import uuid

from apache_iggy import (
    IggyClient,
    PollingStrategy,
    PollOptions,
    ReceiveMessage,
    SendMessage,
)

CHILD_TIMEOUT_SECONDS = 5.0


async def connect_and_ping(address: str) -> IggyClient:
    client = IggyClient(address)
    await client.connect()
    await client.login_user("iggy", "iggy")
    await client.ping()
    return client


def wait_for_child(pid: int, read_fd: int) -> tuple[int, float, str]:
    started = time.monotonic()
    while True:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            output = os.read(read_fd, 4096).decode(errors="replace").strip()
            os.close(read_fd)
            exit_code = os.waitstatus_to_exitcode(status)
            return exit_code, time.monotonic() - started, output
        if time.monotonic() - started > CHILD_TIMEOUT_SECONDS:
            os.kill(pid, 9)
            os.waitpid(pid, 0)
            os.close(read_fd)
            return -9, time.monotonic() - started, "HUNG"
        time.sleep(0.02)


def run_control_fork_before_call(address: str) -> None:
    client = IggyClient(address)
    unopened = client.consumer_group("group", "stream", "topic")
    with contextlib.suppress(RuntimeError):
        _ = client.consumer_group("group", "stream", "topic", init_retries=1)
    del unopened
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        try:

            async def run() -> None:
                client = await connect_and_ping(address)
                await client.disconnect()

            asyncio.run(run())
            os.write(write_fd, b"control-ok")
        except BaseException as error:  # noqa: BLE001
            os.write(write_fd, f"error:{type(error).__name__}:{error}".encode())
            os._exit(1)
        os.close(write_fd)
        sys.exit(0)
    os.close(write_fd)
    code, _elapsed, output = wait_for_child(pid, read_fd)
    if code != 0 or output != "control-ok":
        sys.exit(f"control fork failed: code={code} output={output!r}")


def run_fork_after_call(address: str) -> None:
    client = asyncio.run(connect_and_ping(address))
    stream = f"fork-{uuid.uuid4().hex}"

    async def buffered_consumer():
        async with await client.producer(stream, "topic") as producer:
            await producer.send(SendMessage.batch(["first", "second"]))
        consumer = await client.consumer(
            "reader",
            stream,
            "topic",
            partitions=[0],
            polling_strategy=PollingStrategy.First(),
            poll_options=PollOptions(count=2),
        )
        iterator = consumer.iter_messages()
        assert (await anext(iterator)).payload() == b"first"
        return consumer, iterator

    async def take(_message: ReceiveMessage) -> None:
        pass

    consumer, iterator = asyncio.run(buffered_consumer())

    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        results: list[str] = []
        for label, call in (
            ("inherited", client.ping),
            ("new", lambda: IggyClient(address).connect()),
            ("buffered", lambda: anext(iterator)),
            ("run", lambda: consumer.consume_messages(take, None)),
        ):
            try:

                async def invoke(fn=call) -> None:
                    await asyncio.wait_for(fn(), timeout=2.0)

                asyncio.run(invoke())
                results.append(f"{label}:ok")
            except RuntimeError as error:
                results.append(f"{label}:RuntimeError:{error}")
            except BaseException as error:  # noqa: BLE001
                results.append(f"{label}:{type(error).__name__}:{error}")
        os.write(write_fd, "\n".join(results).encode())
        os.close(write_fd)
        sys.exit(0)

    os.close(write_fd)
    code, elapsed, output = wait_for_child(pid, read_fd)

    # Parent runtime must remain usable after the fork.
    async def verify_parent() -> None:
        assert (await anext(iterator)).payload() == b"second"
        await consumer.shutdown()
        await client.delete_stream(stream)
        await client.ping()
        await client.disconnect()

    asyncio.run(verify_parent())
    if code != 0:
        sys.exit(
            f"forked child failed: code={code} elapsed={elapsed:.2f}s output={output!r}"
        )
    sys.stdout.write(f"elapsed={elapsed:.3f}\n{output}\n")


if __name__ == "__main__":
    scenario, address = sys.argv[1], sys.argv[2]
    if scenario == "control":
        run_control_fork_before_call(address)
        sys.stdout.write("control-ok\n")
    elif scenario == "after-call":
        run_fork_after_call(address)
    else:
        sys.exit(f"unknown scenario: {scenario}")
