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

"""The canonical result forms of core/conformance/src/canonical.rs. The orchestrator
decodes each result into its form and refuses any field that the form does not have.
Every u64 is decimal text, because JavaScript and PHP round a JSON number above 2^53."""

import base64
import contextlib
import struct
from datetime import timedelta
from typing import Any

from apache_iggy import HeaderKey, HeaderValue, UserStatus

from replies import Failure, Unsupported

# Each typed header variant with its kind name, and the struct format of a fixed-size
# value.
_VARIANTS = {
    "Raw": ("raw", None),
    "String": ("string", None),
    "Bool": ("bool", "<?"),
    "Int8": ("int8", "<b"),
    "Int16": ("int16", "<h"),
    "Int32": ("int32", "<i"),
    "Int64": ("int64", "<q"),
    "Int128": ("int128", None),
    "UnsignedInt8": ("uint8", "<B"),
    "UnsignedInt16": ("uint16", "<H"),
    "UnsignedInt32": ("uint32", "<I"),
    "UnsignedInt64": ("uint64", "<Q"),
    "UnsignedInt128": ("uint128", None),
    "Float32": ("float32", "<f"),
    "Float64": ("float64", "<d"),
}
_KEY_KINDS = {
    getattr(HeaderKey, variant): kind for variant, (kind, _) in _VARIANTS.items()
}
_VALUE_KINDS = {
    getattr(HeaderValue, variant): kind for variant, (kind, _) in _VARIANTS.items()
}
_KEY_VARIANTS = {
    kind: getattr(HeaderKey, variant) for variant, (kind, _) in _VARIANTS.items()
}
_VALUE_VARIANTS = {
    kind: getattr(HeaderValue, variant) for variant, (kind, _) in _VARIANTS.items()
}
_FORMATS = dict(_VARIANTS.values())

GLOBAL_PERMISSIONS = (
    "manage_servers",
    "read_servers",
    "manage_users",
    "read_users",
    "manage_streams",
    "read_streams",
    "manage_topics",
    "read_topics",
    "poll_messages",
    "send_messages",
)


def stream(value) -> dict[str, Any]:
    return {
        "id": value.id,
        "name": value.name,
        "created_at": str(value.created_at),
        "size_bytes": str(value.size),
        "messages_count": str(value.messages_count),
        "topics_count": value.topics_count,
        "options": options(value),
    }


def stream_details(value) -> dict[str, Any]:
    return stream(value) | {"topics": [topic(item) for item in value.topics]}


def topic(value) -> dict[str, Any]:
    return {
        "id": value.id,
        "name": value.name,
        "created_at": str(value.created_at),
        "size_bytes": str(value.size),
        "messages_count": str(value.messages_count),
        "partitions_count": value.partitions_count,
        "options": options(value),
    }


def topic_details(value) -> dict[str, Any]:
    return topic(value) | {"partitions": [partition(item) for item in value.partitions]}


def partition(value) -> dict[str, Any]:
    return {
        "id": value.id,
        "created_at": str(value.created_at),
        "segments_count": value.segments_count,
        "current_offset": str(value.current_offset),
        "size_bytes": str(value.size),
        "messages_count": str(value.messages_count),
    }


def polled(value) -> dict[str, Any]:
    messages = value.messages
    # The SDK keeps the messages of a batch, not their count.
    return {
        "partition_id": value.partition_id,
        "current_offset": str(value.current_offset),
        "count": len(messages),
        "messages": [message(item) for item in messages],
    }


def message(value) -> dict[str, Any]:
    payload = value.payload()
    view = {
        "offset": str(value.offset()),
        "id": str(value.id()),
        "timestamp": str(value.timestamp()),
        "origin_timestamp": str(value.origin_timestamp()),
        "checksum": str(value.checksum()),
        "payload_hex": payload.hex(),
    }
    with contextlib.suppress(UnicodeDecodeError):
        view["payload"] = payload.decode()
    # A key has a kind of its own, so a raw key and a string key with the same bytes
    # are two headers.
    view["headers"] = [
        {
            "key": _header_text(*header_key_text(key)),
            "value": _header_text(*value_text(header)),
        }
        for key, header in (value.user_headers() or {}).items()
    ]
    return view


def _header_text(kind: str, text: str) -> dict[str, str]:
    return {"kind": kind, "value": text}


def consumer_group_summary(value) -> dict[str, Any]:
    return {
        "id": value.id,
        "name": value.name,
        "partitions_count": value.partitions_count,
        "members_count": value.members_count,
    }


def consumer_group(value) -> dict[str, Any]:
    return consumer_group_summary(value) | {
        "members": [
            {
                "id": member.id,
                "partitions_count": member.partitions_count,
                "partitions": list(member.partitions),
            }
            for member in value.members
        ],
    }


def consumer_offset(value) -> dict[str, Any]:
    return {
        "partition_id": value.partition_id,
        "current_offset": str(value.current_offset),
        "stored_offset": str(value.stored_offset),
    }


def option_spec(value) -> dict[str, Any]:
    return {
        "key": value.key,
        "kind": value.kind,
        "updatable": value.updatable,
        "resettable": value.resettable,
        "secret": value.secret,
        "read_only": value.read_only,
        "critical": value.critical,
    }


def identity(value) -> dict[str, Any]:
    return {"user_id": value.user_id}


def user(value) -> dict[str, Any]:
    return {
        "id": value.id,
        "username": value.username,
        "status": status_name(value.status),
        "created_at": str(value.created_at),
        "options": options(value),
    }


def user_details(value) -> dict[str, Any]:
    permissions = value.permissions
    return user(value) | {
        "permissions": None
        if permissions is None
        else {"global": global_permissions(permissions.global_permissions)},
    }


def personal_access_token(value) -> dict[str, Any]:
    return {
        "name": value.name,
        "expiry_at": None if value.expiry is None else str(value.expiry),
    }


def client_info(value) -> dict[str, Any]:
    return {
        "client_id": value.client_id,
        "user_id": value.user_id,
        "address": value.address,
        "transport": value.transport,
        "consumer_groups_count": value.consumer_groups_count,
    }


def client_info_details(value) -> dict[str, Any]:
    return client_info(value) | {
        "consumer_groups": [
            {
                "stream_id": group.stream_id,
                "topic_id": group.topic_id,
                "group_id": group.group_id,
            }
            for group in value.consumer_groups
        ],
    }


def stats(value) -> dict[str, Any]:
    return {
        "process_id": value.process_id,
        "cpu_usage": value.cpu_usage,
        "total_cpu_usage": value.total_cpu_usage,
        "memory_usage": str(value.memory_usage),
        "total_memory": str(value.total_memory),
        "available_memory": str(value.available_memory),
        "run_time": str(value.run_time // timedelta(microseconds=1)),
        "start_time": str(value.start_time),
        "read_bytes": str(value.read_bytes),
        "written_bytes": str(value.written_bytes),
        "messages_size_bytes": str(value.messages_size_bytes),
        "streams_count": value.streams_count,
        "topics_count": value.topics_count,
        "partitions_count": value.partitions_count,
        "segments_count": value.segments_count,
        "messages_count": str(value.messages_count),
        "clients_count": value.clients_count,
        "consumer_groups_count": value.consumer_groups_count,
        "hostname": value.hostname,
        "os_name": value.os_name,
        "os_version": value.os_version,
        "kernel_version": value.kernel_version,
        "iggy_server_version": value.iggy_server_version,
        "iggy_server_semver": value.iggy_server_semver,
        "cache_metrics": [
            {
                "stream_id": key.stream_id,
                "topic_id": key.topic_id,
                "partition_id": key.partition_id,
                "hits": str(metrics.hits),
                "misses": str(metrics.misses),
                "hit_ratio": metrics.hit_ratio,
            }
            for key, metrics in value.cache_metrics.items()
        ],
        "threads_count": value.threads_count,
        "free_disk_space": str(value.free_disk_space),
        "total_disk_space": str(value.total_disk_space),
        "open_files_count": str(value.open_files_count),
        "open_files_limit": str(value.open_files_limit),
    }


def page(value, item_form) -> dict[str, Any]:
    """A page of a list, with each item in the form that item_form makes."""
    return {"items": [item_form(item) for item in value.items], "next": value.next}


def global_permissions(value) -> dict[str, bool]:
    return {name: getattr(value, name) for name in GLOBAL_PERMISSIONS}


def status_name(status: UserStatus) -> str:
    return "inactive" if status == UserStatus.Inactive else "active"


def options(resource) -> dict[str, dict[str, Any]]:
    """Joins the options that the client set and those that the server derived into one
    map with the explicit flag of each, as the HTTP JSON form does."""
    view = {}
    for headers, explicit in (
        (resource.derived_options, False),
        (resource.options, True),
    ):
        for key, value in headers.items():
            kind, text = value_text(value)
            view[option_key(key)] = {"value": text, "kind": kind, "explicit": explicit}
    return view


def value_text(value: HeaderValue) -> tuple[str, str]:
    """The kind of a header value and its reversible text: UTF-8 for strings, true or
    false, base-10 integers, padded standard base64 for raw bytes, and 0x with the
    IEEE-754 bits in fixed-width lowercase hex for floats."""
    return _text(_VALUE_KINDS[type(value)], value.value)


def header_key_text(key: HeaderKey) -> tuple[str, str]:
    """The kind of a header key and its reversible text, in the form of value_text."""
    return _text(_KEY_KINDS[type(key)], key.value)


def _text(kind: str, raw) -> tuple[str, str]:
    match kind:
        case "raw":
            return kind, base64.b64encode(raw).decode()
        case "string":
            return kind, raw
        case "bool":
            return kind, "true" if raw else "false"
        case "float32" | "float64":
            bits = struct.pack(_FORMATS[kind], raw)
            return kind, f"0x{int.from_bytes(bits, 'little'):0{2 * len(bits)}x}"
        case _:
            return kind, str(raw)


def header_value(*, kind: str, value: str) -> HeaderValue:
    """Reverses value_text."""
    return _from_text(_VALUE_VARIANTS, kind, value)


def header_key(*, kind: str, value: str) -> HeaderKey:
    """Reverses header_key_text."""
    return _from_text(_KEY_VARIANTS, kind, value)


def _from_text(variants: dict[str, Any], kind: str, value: str):
    if kind not in variants:
        raise Failure(f"unknown header kind {kind!r}")
    variant = variants[kind]
    match kind:
        case "raw":
            return variant(base64.b64decode(value, validate=True))
        case "string":
            return variant(value)
        case "bool" if value in ("true", "false"):
            return variant(value == "true")
        case "float32" | "float64" if value.startswith("0x"):
            size = struct.calcsize(_FORMATS[kind])
            bits = int(value[2:], 16).to_bytes(size, "little")
            built = variant(struct.unpack(_FORMATS[kind], bits)[0])
            # The binding takes a Python float, which has 64 bits. The conversion to a
            # float32 sets the quiet bit of a signaling NaN.
            if struct.pack(_FORMATS[kind], built.value) != bits:
                raise Unsupported(f"a {kind} with the bits {value}")
            return built
        case "bool" | "float32" | "float64":
            raise Failure(f"{value!r} is not the text of a {kind} value")
        case _:
            return variant(int(value))


def option_key(key: HeaderKey) -> str:
    """An option key as text: the UTF-8 of its bytes, with invalid bytes replaced."""
    kind = _KEY_KINDS[type(key)]
    raw = key.value
    match kind:
        case "string":
            return raw
        case "raw":
            data = raw
        case "int128" | "uint128":
            data = raw.to_bytes(16, "little", signed=kind == "int128")
        case _:
            data = struct.pack(_FORMATS[kind], raw)
    return data.decode(errors="replace")
