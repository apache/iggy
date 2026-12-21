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

"""The methods of the agent: decode the arguments, call the SDK and return the canonical
form of the result. The keyword parameters of a method are its arguments, so an argument
that the agent does not know fails the call instead of being ignored."""

from typing import Any

from apache_iggy import PolledMessages, PollOptions, StreamOptions, TopicOptions

import args
import canonical
import cluster
import metadata
from replies import Failure, SdkObject, Unsupported, sdk_call


class Client(SdkObject):
    """A client, with the last poll_messages answer of it that the orchestrator took,
    whose checkpoints the position methods take."""

    def __init__(self, target: Any):
        super().__init__(target)
        self.last_poll: PolledMessages | None = None


class Polled:
    """The batch of a poll_messages call. It becomes the last poll of its client when
    the orchestrator takes the answer: at once for a call, and at the await for a
    started call. A cancelled call keeps nothing, and the batch of a closed client does
    not reach a new client of the same name."""

    def __init__(self, client: Client, batch: PolledMessages):
        self.client = client
        self.batch = batch

    def keep(self) -> None:
        self.client.last_poll = self.batch


async def call(
    agent,
    entity: str,
    method: str,
    arguments: dict[str, Any],
    save_as: str | None,
    polls: list[Polled],
):
    """Runs a method of an entity. A poll_messages call adds its batch to polls, which
    the caller keeps when it answers."""
    if method == "next":
        if arguments:
            raise Failure(f"next takes no arguments, got {sorted(arguments)}")
        return await _next(agent, entity)
    client = agent.clients.get(entity)
    if client is None:
        raise Failure(f"no client {entity!r}")
    if method in ("build_reader", "build_consumer") and save_as is None:
        raise Failure(f"{method} needs save_as")
    if method == "build_reader":
        agent.readers[save_as] = SdkObject(await build_reader(client, **arguments))
        return None
    if method == "build_consumer":
        agent.consumers[save_as] = SdkObject(await build_consumer(client, **arguments))
        return None
    if method == "poll_messages":
        polled = await poll_messages(client, **arguments)
        polls.append(Polled(client, polled))
        return canonical.polled(polled)
    if method in POSITIONS:
        return await POSITIONS[method](client, client.last_poll, **arguments)
    if method in cluster.MUTATIONS:
        return await cluster.mutate(client, method, **arguments)
    if method not in METHODS:
        raise Unsupported(f"the method {method}")
    return await METHODS[method](client, **arguments)


async def _next(agent, entity: str):
    reader = agent.readers.get(entity)
    if reader is not None:
        return canonical.polled(await agent.read(entity, reader.next()))
    consumer = agent.consumers.get(entity)
    if consumer is None:
        raise Failure(f"no reader or consumer {entity!r}")
    messages = SdkObject(await consumer.iter_messages())
    try:
        received = await agent.read(entity, messages.__anext__())
    except StopAsyncIteration:
        raise Failure("the consumer stream ended") from None
    return {
        "partition_id": received.partition_id(),
        "message": canonical.message(received),
    }


async def connect(client: SdkObject):
    await client.connect()


async def disconnect(client: SdkObject):
    await client.disconnect()


async def ping(client: SdkObject):
    await client.ping()


async def login_user(client: SdkObject, *, username, password):
    identity = await client.login_user(username, password)
    return canonical.identity(identity)


async def logout_user(client: SdkObject):
    await client.logout_user()


async def get_stream(client: SdkObject, *, stream_id):
    stream = await client.get_stream(stream_id)
    return None if stream is None else canonical.stream_details(stream)


async def get_streams(client: SdkObject):
    return [canonical.stream(stream) for stream in await client.get_streams()]


async def get_streams_page(
    client: SdkObject,
    *,
    order="id",
    descending=False,
    limit=None,
    cursor=None,
    name=None,
):
    page = await client.get_streams_page(
        order=args.page_order(order),
        descending=descending,
        limit=limit,
        cursor=cursor,
        name=name,
    )
    return canonical.page(page, canonical.stream)


async def create_stream(client: SdkObject, *, name, encryption_key_hex=None):
    options = None
    if encryption_key_hex is not None:
        key = bytes.fromhex(encryption_key_hex)
        with sdk_call():
            options = StreamOptions(encryption_key=key)
    return canonical.stream_details(await client.create_stream(name, options))


async def update_stream(client: SdkObject, *, stream_id, name=None, reset=()):
    await client.update_stream(stream_id, name=name, raw_reset=list(reset))


async def delete_stream(client: SdkObject, *, stream_id):
    await client.delete_stream(stream_id)


async def get_topic(client: SdkObject, *, stream_id, topic_id):
    topic = await client.get_topic(stream_id, topic_id)
    return None if topic is None else canonical.topic_details(topic)


async def get_topics(client: SdkObject, *, stream_id):
    return [canonical.topic(topic) for topic in await client.get_topics(stream_id)]


async def get_topics_page(
    client: SdkObject,
    *,
    stream_id,
    order="id",
    descending=False,
    limit=None,
    cursor=None,
    name=None,
):
    page = await client.get_topics_page(
        stream_id,
        order=args.page_order(order),
        descending=descending,
        limit=limit,
        cursor=cursor,
        name=name,
    )
    return canonical.page(page, canonical.topic)


async def create_topic(
    client: SdkObject,
    *,
    stream_id,
    name,
    partitions_count=None,
    message_expiry=None,
    max_topic_size=None,
):
    options = {}
    if partitions_count is not None:
        options["partitions_count"] = partitions_count
    if message_expiry is not None:
        options["message_expiry"] = args.expiry(message_expiry)
    if max_topic_size is not None:
        options["max_topic_size"] = args.topic_size(max_topic_size)
    with sdk_call():
        topic_options = TopicOptions(**options)
    topic = await client.create_topic(stream_id, name, topic_options)
    return canonical.topic_details(topic)


async def update_topic(
    client: SdkObject,
    *,
    stream_id,
    topic_id,
    name=None,
    message_expiry=None,
    max_topic_size=None,
    reset=(),
):
    await client.update_topic(
        stream_id,
        topic_id,
        name=name,
        message_expiry=None if message_expiry is None else args.expiry(message_expiry),
        max_topic_size=None
        if max_topic_size is None
        else args.topic_size(max_topic_size),
        raw_reset=list(reset),
    )


async def delete_topic(client: SdkObject, *, stream_id, topic_id):
    await client.delete_topic(stream_id, topic_id)


async def create_partitions(
    client: SdkObject, *, stream_id, topic_id, partitions_count
):
    await client.create_partitions(stream_id, topic_id, partitions_count)


async def delete_partitions(
    client: SdkObject, *, stream_id, topic_id, partitions_count
):
    await client.delete_partitions(stream_id, topic_id, partitions_count)


async def delete_segments(
    client: SdkObject, *, stream_id, topic_id, partition_id, segments_count
):
    await client.delete_segments(stream_id, topic_id, partition_id, segments_count)


async def get_partitions_page(
    client: SdkObject,
    *,
    stream_id,
    topic_id,
    order="id",
    descending=False,
    limit=None,
    cursor=None,
):
    page = await client.get_partitions_page(
        stream_id,
        topic_id,
        order=args.page_order(order),
        descending=descending,
        limit=limit,
        cursor=cursor,
    )
    return canonical.page(page, canonical.partition)


async def send_messages(
    client: SdkObject, *, stream_id, topic_id, partitioning, messages
):
    batch = [args.message(message) for message in messages]
    await client.send_messages(
        stream_id, topic_id, args.partitioning(partitioning), batch
    )


async def poll_messages(
    client: SdkObject,
    *,
    stream_id,
    topic_id,
    partition_id,
    strategy,
    count,
    consumer=None,
    commit="manual",
    max_wait_ms=None,
    min_count=None,
):
    options = {
        "count": count,
        "max_wait": args.milliseconds(max_wait_ms),
        "commit": args.commit(commit),
    }
    if min_count is not None:
        options["min_count"] = min_count
    return await client.poll_messages(
        stream_id,
        topic_id,
        partition_id=partition_id,
        consumer=args.consumer(consumer),
        polling_strategy=args.strategy(strategy),
        options=PollOptions(**options),
    )


async def create_consumer_group(client: SdkObject, *, stream_id, topic_id, name):
    group = await client.create_consumer_group(stream_id, topic_id, name)
    return canonical.consumer_group(group)


async def get_consumer_group(client: SdkObject, *, stream_id, topic_id, group_id):
    group = await client.get_consumer_group(stream_id, topic_id, group_id)
    return None if group is None else canonical.consumer_group(group)


async def delete_consumer_group(client: SdkObject, *, stream_id, topic_id, group_id):
    await client.delete_consumer_group(stream_id, topic_id, group_id)


async def get_consumer_groups(client: SdkObject, *, stream_id, topic_id):
    return [
        canonical.consumer_group_summary(group)
        for group in await client.get_consumer_groups(stream_id, topic_id)
    ]


async def get_consumer_groups_page(
    client: SdkObject,
    *,
    stream_id,
    topic_id,
    order="id",
    descending=False,
    limit=None,
    cursor=None,
    name=None,
):
    page = await client.get_consumer_groups_page(
        stream_id,
        topic_id,
        order=args.page_order(order),
        descending=descending,
        limit=limit,
        cursor=cursor,
        name=name,
    )
    return canonical.page(page, canonical.consumer_group_summary)


async def join_consumer_group(client: SdkObject, *, stream_id, topic_id, group_id):
    await client.join_consumer_group(stream_id, topic_id, group_id)


async def leave_consumer_group(client: SdkObject, *, stream_id, topic_id, group_id):
    await client.leave_consumer_group(stream_id, topic_id, group_id)


async def store_consumer_offset(
    client: SdkObject, *, consumer, stream_id, topic_id, partition_id, offset
):
    await client.store_consumer_offset(
        stream_id,
        topic_id,
        consumer=args.consumer(consumer),
        partition_id=partition_id,
        offset=args.u64(offset),
    )


async def get_consumer_offset(
    client: SdkObject, *, consumer, stream_id, topic_id, partition_id
):
    offset = await client.get_consumer_offset(
        stream_id, topic_id, consumer=args.consumer(consumer), partition_id=partition_id
    )
    return None if offset is None else canonical.consumer_offset(offset)


async def delete_consumer_offset(
    client: SdkObject, *, consumer, stream_id, topic_id, partition_id
):
    await client.delete_consumer_offset(
        stream_id, topic_id, consumer=args.consumer(consumer), partition_id=partition_id
    )


async def store_consumer_position(
    client: SdkObject,
    last_poll: PolledMessages | None,
    *,
    consumer,
    stream_id,
    topic_id,
    checkpoint,
):
    await client.store_consumer_position(
        stream_id,
        topic_id,
        consumer=args.consumer(consumer),
        checkpoint=args.checkpoint(checkpoint, last_poll),
    )


async def delete_consumer_position(
    client: SdkObject,
    last_poll: PolledMessages | None,
    *,
    consumer,
    stream_id,
    topic_id,
    checkpoint,
):
    await client.delete_consumer_position(
        stream_id,
        topic_id,
        consumer=args.consumer(consumer),
        checkpoint=args.checkpoint(checkpoint, last_poll),
    )


async def build_reader(
    client: SdkObject,
    *,
    stream_id,
    topic_id,
    consumer=None,
    partitions=None,
    start=None,
    max_wait_ms=None,
    commit="manual",
):
    return await client.reader(
        stream_id,
        topic_id,
        consumer=args.consumer(consumer),
        partitions=partitions,
        start=None if start is None else args.strategy(start),
        options=PollOptions(
            max_wait=args.milliseconds(max_wait_ms), commit=args.commit(commit)
        ),
    )


async def build_consumer(
    client: SdkObject,
    *,
    stream_id,
    topic_id,
    group,
    max_wait_ms=None,
    count=None,
    commit="manual",
):
    options = {
        "max_wait": args.milliseconds(max_wait_ms),
        "commit": args.commit(commit),
    }
    if count is not None:
        options["count"] = count
    return await client.consumer_group(
        group,
        stream_id,
        topic_id,
        poll_options=PollOptions(**options),
        create_consumer_group_if_not_exists=False,
    )


async def resolve_operation(client: SdkObject, *, operation_id, deadline_ms=None):
    await client.resolve_operation(
        args.u64(operation_id), timeout=args.milliseconds(deadline_ms)
    )


async def abandon_operation(client: SdkObject, *, operation_id):
    await client.abandon_operation(args.u64(operation_id))


async def send_binary_request(client: SdkObject, *, code, payload_hex=""):
    answer = await client.send_binary_request(code, bytes.fromhex(payload_hex))
    return {"payload_hex": answer.hex()}


async def send_binary_request_to_replica(
    client: SdkObject, *, code, replica, payload_hex=""
):
    answer = await client.send_binary_request_to_replica(
        code, bytes.fromhex(payload_hex), replica
    )
    return {"payload_hex": answer.hex()}


async def get_connection_info(client: SdkObject):
    info = await client.get_connection_info()
    return {"server_address": info.server_address}


async def describe_options(client: SdkObject, *, scope):
    return [
        canonical.option_spec(spec) for spec in await client.describe_options(scope)
    ]


async def get_me(client: SdkObject):
    return canonical.client_info_details(await client.get_me())


async def get_client(client: SdkObject, *, client_id):
    found = await client.get_client(client_id)
    return None if found is None else canonical.client_info_details(found)


async def get_clients(client: SdkObject):
    return [canonical.client_info(info) for info in await client.get_clients()]


async def get_stats(client: SdkObject):
    return canonical.stats(await client.get_stats())


async def snapshot(client: SdkObject, *, compression, snapshot_types):
    archive = await client.snapshot(
        args.snapshot_compression(compression),
        [args.snapshot_type(snapshot_type) for snapshot_type in snapshot_types],
    )
    return {"payload_hex": archive.hex()}


async def create_user(
    client: SdkObject, *, username, password, status="active", permissions=None
):
    user = await client.create_user(
        username, password, args.user_status(status), args.permissions(permissions)
    )
    return canonical.user_details(user)


async def get_user(client: SdkObject, *, user_id):
    user = await client.get_user(user_id)
    return None if user is None else canonical.user_details(user)


async def update_user(client: SdkObject, *, user_id, username=None, status=None):
    status = None if status is None else args.user_status(status)
    await client.update_user(user_id, username=username, status=status)


async def delete_user(client: SdkObject, *, user_id):
    await client.delete_user(user_id)


async def get_users(client: SdkObject):
    return [canonical.user(user) for user in await client.get_users()]


async def get_users_page(
    client: SdkObject,
    *,
    order="id",
    descending=False,
    limit=None,
    cursor=None,
    name=None,
):
    page = await client.get_users_page(
        order=args.page_order(order),
        descending=descending,
        limit=limit,
        cursor=cursor,
        name=name,
    )
    return canonical.page(page, canonical.user)


async def update_permissions(client: SdkObject, *, user_id, permissions=None):
    await client.update_permissions(user_id, args.permissions(permissions))


async def change_password(
    client: SdkObject, *, user_id, current_password, new_password
):
    await client.change_password(user_id, current_password, new_password)


async def get_personal_access_tokens(client: SdkObject):
    return [
        canonical.personal_access_token(token)
        for token in await client.get_personal_access_tokens()
    ]


async def delete_personal_access_token(client: SdkObject, *, name):
    await client.delete_personal_access_token(name)


async def login_with_personal_access_token(client: SdkObject, *, token):
    identity = await client.login_with_personal_access_token(token)
    return canonical.identity(identity)


async def get_metadata_changes(client: SdkObject, *, start, groups=(), limit=None):
    page = await client.get_metadata_changes(
        args.metadata_start(start),
        groups=[args.metadata_group(group) for group in groups],
        limit=limit,
    )
    return metadata.changes(page)


METHODS = {
    method.__name__: method
    for method in (
        connect,
        disconnect,
        ping,
        login_user,
        logout_user,
        get_stream,
        get_streams,
        get_streams_page,
        create_stream,
        update_stream,
        delete_stream,
        get_topic,
        get_topics,
        get_topics_page,
        create_topic,
        update_topic,
        delete_topic,
        create_partitions,
        delete_partitions,
        delete_segments,
        get_partitions_page,
        send_messages,
        create_consumer_group,
        get_consumer_group,
        delete_consumer_group,
        get_consumer_groups,
        get_consumer_groups_page,
        join_consumer_group,
        leave_consumer_group,
        store_consumer_offset,
        get_consumer_offset,
        delete_consumer_offset,
        resolve_operation,
        abandon_operation,
        send_binary_request,
        send_binary_request_to_replica,
        get_connection_info,
        describe_options,
        get_me,
        get_client,
        get_clients,
        get_stats,
        snapshot,
        create_user,
        get_user,
        update_user,
        delete_user,
        get_users,
        get_users_page,
        update_permissions,
        change_password,
        get_personal_access_tokens,
        delete_personal_access_token,
        login_with_personal_access_token,
        get_metadata_changes,
        cluster.get_cluster_metadata,
        cluster.get_cluster_identity,
        cluster.retire_geo_origin,
        cluster.get_cluster_members_page,
        cluster.get_cluster_operation,
    )
}

POSITIONS = {
    method.__name__: method
    for method in (store_consumer_position, delete_consumer_position)
}
