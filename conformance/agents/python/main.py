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

"""The conformance agent of the Python SDK. It reads JSON requests from stdin, calls the
SDK and writes one JSON answer per request to stdout. It never judges a result. See
conformance/README.md for the protocol."""

import asyncio
import functools
import json
import logging
import os
import sys
import time
from collections.abc import Coroutine
from dataclasses import dataclass
from importlib.metadata import version
from typing import Any, TextIO

from apache_iggy import IggyClient, TcpConfig

import calls
from replies import Failure, SdkObject, Unsupported, reply

PROTOCOL_VERSION = 1
CAPABILITIES = [
    "reader",
    "consumer",
    "resolve_operation",
    "abandon_operation",
    "raw_command",
    "raw_command_replica",
    "describe_options",
    "metadata_changes",
    "connection_info",
    "cluster_metadata",
    "cluster_scaling",
    "wire_operation_ids",
    "client_rack",
]
# A request line carries a whole batch of messages.
LINE_LIMIT = 256 * 1024 * 1024
# How long a reset waits for the calls that it cancels to end.
CANCEL_GRACE_SECONDS = 5

log = logging.getLogger("iggy-agent")


class Agent:
    def __init__(self, output: TextIO):
        self.output = output
        self.clients: dict[str, calls.Client] = {}
        self.readers: dict[str, SdkObject] = {}
        self.consumers: dict[str, SdkObject] = {}
        self.tasks: dict[str, Started] = {}
        self.requests: set[asyncio.Task] = set()
        # The next calls in flight of each reader and consumer.
        self.reads: dict[str, set[asyncio.Task]] = {}

    def receive(self, request: dict[str, Any]) -> None:
        # Each request runs as a task of its own, so a long call never delays a reset or
        # a cancellation behind it. The answer is written when the task ends, also when
        # a reset cancels it before it starts.
        running = asyncio.create_task(self.answer(request))
        self.requests.add(running)
        running.add_done_callback(functools.partial(self.answered, request.get("id")))

    def answered(self, request_id: int, running: asyncio.Task) -> None:
        self.requests.discard(running)
        if running.cancelled():
            fields = {"failure": "the request was cancelled"}
        elif (error := running.exception()) is not None:
            fields = {"failure": f"{type(error).__name__}: {error}"}
        else:
            fields = running.result()
        try:
            line = json.dumps({"id": request_id} | fields)
        except (TypeError, ValueError) as error:
            line = json.dumps(
                {"id": request_id, "failure": f"cannot encode the answer: {error}"}
            )
        self.write(line)

    def write(self, line: str) -> None:
        try:
            self.output.write(line + "\n")
            self.output.flush()
        except OSError as error:
            log.error("cannot write an answer: %s", error)

    async def answer(self, request: dict[str, Any]) -> dict[str, Any]:
        if request["op"] != "await":
            return await reply(self.handle(request))
        started = self.tasks.pop(request["task"], None)
        if started is None:
            return {"failure": f"no task {request['task']!r}"}
        fields = await started.task
        for polled in started.polls:
            polled.keep()
        return fields

    async def handle(self, request: dict[str, Any]) -> Any:
        match request["op"]:
            case "create":
                if request["kind"] != "client":
                    raise Unsupported(f"creating a {request['kind']} with create")
                await self.create_client(request["entity"], **request["args"])
            case "call":
                polls: list[calls.Polled] = []
                result = await calls.call(
                    self,
                    request["entity"],
                    request["method"],
                    request["args"],
                    request.get("save_as"),
                    polls,
                )
                for polled in polls:
                    polled.keep()
                return result
            case "start":
                polls = []
                call = calls.call(
                    self,
                    request["entity"],
                    request["method"],
                    request["args"],
                    None,
                    polls,
                )
                previous = self.tasks.get(request["task"])
                if previous is not None:
                    previous.task.cancel()
                self.tasks[request["task"]] = Started(
                    asyncio.create_task(timed(call)), polls
                )
            case "cancel":
                started = self.tasks.pop(request["task"], None)
                if started is None:
                    raise Failure(f"no task {request['task']!r}")
                started.task.cancel()
            case "close":
                await self.close(request["entity"])
            case "reset":
                await self.reset()
            case op:
                raise Failure(f"unknown op {op!r}")
        return None

    async def create_client(
        self, entity: str, *, transport, address, login, rack=None
    ) -> None:
        if transport != "tcp":
            raise Unsupported(f"the {transport} transport")
        config = TcpConfig(server_address=address, client_rack=rack)
        client = calls.Client(IggyClient(config))
        try:
            await client.connect()
            if login is not None:
                await client.login_user(**login)
        except BaseException:
            # Also when a reset cancels the call. It does not find the client, which is
            # not registered yet.
            await self.shut_down(entity, client.shutdown())
            raise
        self.clients[entity] = client

    async def read(self, entity: str, reading: Coroutine[Any, Any, Any]) -> Any:
        """Runs a next call of a reader or a consumer as a task of its own, which a
        close of the entity cancels."""
        running = asyncio.create_task(reading)
        reads = self.reads.setdefault(entity, set())
        reads.add(running)
        try:
            return await running
        except asyncio.CancelledError:
            # A cancel or a reset of the request itself, and not a close.
            if asyncio.current_task().cancelling():
                raise
            raise Failure(f"the close of {entity!r} ended the call") from None
        finally:
            reads.discard(running)

    async def close(self, entity: str) -> None:
        consumer = self.consumers.pop(entity, None)
        reader = self.readers.pop(entity, None)
        # The reader of the binding holds its lock for the whole next call, and its
        # close waits for that lock, so the reads in flight end first.
        await self.end_reads(entity)
        if consumer is not None:
            await self.shut_down(entity, consumer.shutdown())
        if reader is not None:
            await self.shut_down(entity, reader.close())
        client = self.clients.pop(entity, None)
        if client is not None:
            await self.shut_down(entity, client.shutdown())

    async def end_reads(self, entity: str) -> None:
        reads = list(self.reads.pop(entity, ()))
        for running in reads:
            running.cancel()
        if reads:
            await asyncio.wait(reads, timeout=CANCEL_GRACE_SECONDS)

    async def reset(self) -> None:
        current = asyncio.current_task()
        cancelled = [
            task
            for task in (
                *self.requests,
                *(started.task for started in self.tasks.values()),
            )
            if task is not current
        ]
        self.tasks.clear()
        for task in cancelled:
            task.cancel()
        if cancelled:
            await asyncio.wait(cancelled, timeout=CANCEL_GRACE_SECONDS)
        # A consumer and a reader share the connection of their client, so they close
        # first.
        for entity in [*self.consumers, *self.readers, *self.clients]:
            await self.close(entity)

    @staticmethod
    async def shut_down(entity: str, closing) -> None:
        try:
            await closing
        except Exception as error:
            log.warning("cannot close %s: %s", entity, error)


@dataclass
class Started:
    """A started call, and the polls that it made. Its await keeps them, and a cancel
    drops them, so a cancelled poll changes no checkpoint."""

    task: asyncio.Task
    polls: list[calls.Polled]


async def timed(call) -> dict[str, Any]:
    """The answer of a started call, with the milliseconds from its start to its end,
    which the time bounds of its await count."""
    began = time.monotonic()
    fields = await reply(call)
    return fields | {"elapsed_ms": int((time.monotonic() - began) * 1000)}


async def serve_stdio(output: TextIO) -> None:
    agent = Agent(output)
    hello = {
        "sdk": "python",
        "sdk_version": version("apache-iggy"),
        "protocol": PROTOCOL_VERSION,
        "transports": ["tcp"],
        "capabilities": CAPABILITIES,
    }
    agent.write(json.dumps({"hello": hello}))
    loop = asyncio.get_running_loop()
    lines = asyncio.StreamReader(limit=LINE_LIMIT)
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(lines), sys.stdin)
    while line := await lines.readline():
        if not line.strip():
            continue
        try:
            request = json.loads(line)
        except ValueError as error:
            log.error("cannot read the request %r: %s", line, error)
            continue
        agent.receive(request)
    await agent.reset()


def main() -> None:
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING)
    # The answers own the stdout of the process. Anything else that writes to stdout,
    # such as a log line of the SDK, goes to stderr, so it cannot break the protocol.
    output = os.fdopen(os.dup(sys.stdout.fileno()), "w", encoding="utf-8")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    asyncio.run(serve_stdio(output))


if __name__ == "__main__":
    main()
