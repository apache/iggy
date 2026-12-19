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

"""The argument forms of conformance/README.md as SDK values. Identifiers need no
conversion: the SDK takes a number as an id and text as a name, as the arguments carry
them."""

import re
from datetime import timedelta
from typing import Any

from apache_iggy import (
    AutoCommit,
    Checkpoint,
    CommitAfter,
    CommitEvery,
    CommitPolicy,
    Consumer,
    GlobalPermissions,
    IggyExpiry,
    MaxTopicSize,
    MetadataChangeCursor,
    MetadataChangeGroup,
    MetadataChangeStart,
    MetadataCurrentPageToken,
    PageOrder,
    Partitioning,
    Permissions,
    PolledMessages,
    PollingStrategy,
    SendMessage,
    SnapshotCompression,
    SystemSnapshotType,
    UserStatus,
)

from canonical import header_key, header_value
from replies import Failure, Unsupported, sdk_call

# The SDK has no default consumer, so a call without one names the default consumer of
# the Rust SDK, which the contract refers to.
DEFAULT_CONSUMER = Consumer.Single(0)

METADATA_GROUPS = {
    str(group): group
    for group in vars(MetadataChangeGroup).values()
    if isinstance(group, MetadataChangeGroup)
}

_DECIMAL = re.compile("0|[1-9][0-9]*")


def keyed(value: Any) -> tuple[str, Any]:
    """A bare keyword such as "first", which has no value, or a one-key object such as
    {"offset": 3}."""
    if isinstance(value, str):
        return value, None
    if isinstance(value, dict) and len(value) == 1:
        return next(iter(value.items()))
    raise Failure(f"expected a keyword or a one-key object, got {value!r}")


def strategy(value: Any) -> PollingStrategy:
    match keyed(value):
        case "first", None:
            return PollingStrategy.First()
        case "last", None:
            return PollingStrategy.Last()
        case "next", None:
            return PollingStrategy.Next()
        case "offset", int() | str() as offset:
            return PollingStrategy.Offset(u64(offset))
        case "timestamp", int() | str() as micros:
            return PollingStrategy.Timestamp(u64(micros))
    raise Failure(f"unknown strategy {value!r}")


def partitioning(value: Any) -> Partitioning:
    match keyed(value):
        case "balanced", None:
            return Partitioning.balanced()
        case "partition_id", int(partition_id):
            return Partitioning.partition_id(partition_id)
        case "messages_key", str(key):
            with sdk_call():
                return Partitioning.messages_key(key)
    raise Failure(f"unknown partitioning {value!r}")


def consumer(value: Any) -> Consumer:
    if value is None:
        return DEFAULT_CONSUMER
    match keyed(value):
        case "consumer", int() | str() as consumer_id:
            return Consumer.Single(consumer_id)
        case "group", int() | str() as group_id:
            return Consumer.Group(group_id)
    raise Failure(f"unknown consumer {value!r}")


def checkpoint(value: Any, last_poll: PolledMessages | None) -> Checkpoint:
    """The checkpoint of a message of the last poll_messages answer of the client, by
    the index of the message in that answer."""
    match keyed(value):
        case "message", int(index):
            if last_poll is None:
                raise Failure(f"no poll_messages answer to take message {index} from")
            if (found := last_poll.checkpoint_at(index)) is None:
                raise Failure(f"the last poll_messages answer has no message {index}")
            return found
    raise Failure(f"unknown checkpoint {value!r}")


def expiry(value: Any) -> IggyExpiry:
    match value:
        case "never":
            return IggyExpiry.NeverExpire()
        case "server_default":
            return IggyExpiry.ServerDefault()
        case int() | str():
            return IggyExpiry.ExpireDuration(duration(microseconds=u64(value)))
    raise Failure(f"unknown message expiry {value!r}")


def topic_size(value: Any) -> MaxTopicSize:
    match value:
        case "unlimited":
            return MaxTopicSize.Unlimited()
        case "server_default":
            return MaxTopicSize.ServerDefault()
        case int() | str():
            return MaxTopicSize.Custom(u64(value))
    raise Failure(f"unknown max topic size {value!r}")


def commit(value: str) -> CommitPolicy:
    match value:
        case "manual":
            return CommitPolicy.Manual()
        case "on_read":
            return CommitPolicy.OnRead()
        case "after_processing":
            # Each message once the caller takes the next one, and the last one on
            # close, with no timer.
            return CommitPolicy.Auto(
                AutoCommit(every=CommitEvery.Message(), after=CommitAfter.Processing)
            )
    raise Failure(f"unknown commit policy {value!r}")


def milliseconds(value: int | str | None) -> timedelta | None:
    return None if value is None else duration(milliseconds=u64(value))


def duration(**amount: int) -> timedelta:
    try:
        return timedelta(**amount)
    except OverflowError:
        raise Unsupported(f"a timedelta of {amount}") from None


def snapshot_compression(value: str) -> SnapshotCompression:
    match value:
        case "stored":
            return SnapshotCompression.Stored
        case "deflated":
            return SnapshotCompression.Deflated
        case "bzip2":
            return SnapshotCompression.Bzip2
        case "zstd":
            return SnapshotCompression.Zstd
        case "xz":
            return SnapshotCompression.Xz
        case "lzma":
            raise Unsupported("the lzma snapshot compression")
    raise Failure(f"unknown snapshot compression {value!r}")


def snapshot_type(value: str) -> SystemSnapshotType:
    match value:
        case "filesystem_overview":
            return SystemSnapshotType.FilesystemOverview
        case "process_list":
            return SystemSnapshotType.ProcessList
        case "resource_usage":
            return SystemSnapshotType.ResourceUsage
        case "test":
            return SystemSnapshotType.Test
        case "server_logs":
            return SystemSnapshotType.ServerLogs
        case "server_config":
            return SystemSnapshotType.ServerConfig
        case "all":
            return SystemSnapshotType.All
    raise Failure(f"unknown snapshot type {value!r}")


def page_order(value: str) -> PageOrder:
    match value:
        case "id":
            return PageOrder.Id
        case "created":
            return PageOrder.Created
    raise Failure(f"unknown page order {value!r}")


def user_status(value: str) -> UserStatus:
    match value:
        case "active":
            return UserStatus.Active
        case "inactive":
            return UserStatus.Inactive
    raise Failure(f"unknown user status {value!r}")


def permissions(value: dict[str, Any] | None) -> Permissions | None:
    """Global permissions only, as format 1 has them."""
    if value is None:
        return None
    unknown = value.keys() - {"global"}
    if unknown:
        raise Failure(f"unknown permissions {sorted(unknown)}")
    return Permissions(global_permissions=GlobalPermissions(**value.get("global", {})))


def metadata_start(value: Any) -> MetadataChangeStart:
    match keyed(value):
        case "earliest", None:
            return MetadataChangeStart.Earliest()
        case "latest", None:
            return MetadataChangeStart.Latest()
        case "after", str(cursor):
            with sdk_call():
                position = MetadataChangeCursor.parse(cursor)
            return MetadataChangeStart.After(position)
        case "current", None:
            return MetadataChangeStart.Current()
        case "current", str(token):
            with sdk_call():
                page = MetadataCurrentPageToken.parse(token)
            return MetadataChangeStart.Current(page)
    raise Failure(f"unknown metadata start {value!r}")


def metadata_group(name: str) -> MetadataChangeGroup:
    if name not in METADATA_GROUPS:
        raise Failure(f"unknown metadata group {name!r}")
    return METADATA_GROUPS[name]


def message(value: dict[str, Any]) -> SendMessage:
    return _message(**value)


def _message(*, id=None, payload=None, payload_hex=None, headers=None) -> SendMessage:
    if (payload is None) == (payload_hex is None):
        raise Failure("a message needs exactly one of payload and payload_hex")
    data = payload.encode() if payload is not None else bytes.fromhex(payload_hex)
    user_headers = None
    if headers:
        user_headers = dict(_header(**header) for header in headers)
    number = None if id is None else message_id(id)
    with sdk_call():
        return SendMessage(data, user_headers, number)


def _header(*, key, value):
    return header_key(**key), header_value(**value)


def u64(value: int | str) -> int:
    """A u64 from its decimal text, without a sign, padding or leading zeros, or from a
    number."""
    match value:
        case str() if _DECIMAL.fullmatch(value) and int(value) < 1 << 64:
            return int(value)
        case int() if 0 <= value < 1 << 64:
            return value
    raise Failure(f"expected a u64 as decimal text, got {value!r}")


def message_id(text: str) -> int:
    """A u128 id from its decimal text."""
    if not (text.isascii() and text.isdigit()) or int(text) >= 1 << 128:
        raise Failure(f"the message id {text!r} is not a u128")
    return int(text)
