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

from typing import Any

import apache_iggy as iggy

import args
from replies import Failure, SdkObject, sdk_call

MUTATIONS = {
    "admit_cluster_node",
    "cancel_cluster_operation",
    "move_cluster_partition",
    "evacuate_cluster_node",
    "redistribute_cluster_nodes",
    "replace_cluster_node",
    "maintain_cluster_node",
    "promote_metadata_voters",
    "remove_metadata_voter",
    "activate_release",
}


async def mutate(
    client: SdkObject, method: str, *, request_id, expected_revision, **kw
):
    if method == "admit_cluster_node":
        kw["expires_at"] = args.u64(kw.pop("expires_at_us"))
        with sdk_call():
            kw["endpoint"] = iggy.ClusterNodeEndpoint(**kw["endpoint"])
            kw["grant_verifier"] = iggy.JoinGrantVerifier.from_hex(kw["grant_verifier"])
    elif method == "cancel_cluster_operation":
        kw["operation_id"] = args.u64(kw["operation_id"])
    mutation = await getattr(client, method)(
        request_id=request_id, expected_revision=args.u64(expected_revision), **kw
    )
    return {
        "operation_id": str(mutation.operation_id),
        "revision": str(mutation.revision),
        "node_id": mutation.node_id,
        "existing": mutation.existing,
    }


async def get_cluster_metadata(client: SdkObject):
    metadata = await client.get_cluster_metadata()
    return {
        "name": metadata.name,
        "nodes": [
            {
                **_fields(node, "replica_id", "name", "ip"),
                "endpoints": _fields(
                    node.endpoints, "tcp", "quic", "http", "websocket"
                ),
                "role": str(node.role),
                "status": str(node.status),
            }
            for node in metadata.nodes
        ],
    }


async def get_cluster_identity(client: SdkObject):
    return _fields(
        await client.get_cluster_identity(), "name", "geo_origin", "cluster_uid"
    )


async def get_cluster_members_page(
    client: SdkObject, *, order="id", descending=False, limit=None, cursor=None
):
    page = await client.get_cluster_members_page(
        order=_order(order), descending=descending, limit=limit, cursor=cursor
    )
    return {
        "cluster_id": page.cluster_id,
        "revision": str(page.revision),
        "active_operation": _optional_u64(page.active_operation),
        "observation": _observation(page.observation),
        "members": _page([_member(member) for member in page.members], page.next),
    }


async def get_cluster_operation(
    client: SdkObject,
    *,
    selector,
    order="id",
    descending=False,
    limit=None,
    cursor=None,
):
    match args.keyed(selector):
        case "active", None:
            selection = iggy.ClusterOperationSelector.Active()
        case "operation", operation_id:
            selection = iggy.ClusterOperationSelector.Operation(args.u64(operation_id))
        case "request", request_id:
            selection = iggy.ClusterOperationSelector.Request(request_id)
        case _:
            raise Failure(f"unknown cluster operation selector {selector!r}")
    operation = await client.get_cluster_operation(
        selection,
        order=_order(order),
        descending=descending,
        limit=limit,
        cursor=cursor,
    )
    result = {
        **_fields(operation, "request_id", "node_id", "bound_incarnation"),
        **_text(
            operation,
            "operation_id",
            "revision",
            "kind",
            "state",
            "created_at",
            "expires_at",
            "updated_op",
            "blocker",
        ),
        "observation": _observation(operation.observation),
        "placement": _placement(operation.placement),
        "metadata": _transition(operation.metadata),
        "groups": _page([_group(group) for group in operation.groups], operation.next),
    }
    if operation.activation is not None:
        result["activation"] = _activation(operation.activation)
    return result


def _order(order):
    match order:
        case "id":
            return iggy.PageOrder.Id
        case "created":
            return iggy.PageOrder.Created
    raise Failure(f"unknown page order {order!r}")


def _page(items, cursor):
    return {"items": items} if cursor is None else {"items": items, "next": cursor}


def _fields(value, *names) -> dict[str, Any]:
    return {name: getattr(value, name) for name in names}


def _text(value, *names) -> dict[str, str]:
    return {name: str(getattr(value, name)) for name in names}


def _optional_u64(value: int | None):
    return None if value is None else str(value)


def _observation(value):
    return {
        **_fields(value, "observer", "metadata_view"),
        **_text(value, "observer_role", "configuration_epoch", "served_at"),
    }


def _member(value):
    observation = value.observation
    return {
        **_fields(value, "node_id", "rack", "storage_incarnation"),
        **_text(value, "intent", "committed_role"),
        "endpoint": _fields(
            value.endpoint, "name", "ip", "tcp", "quic", "http", "websocket", "replica"
        ),
        "observation": {
            "reachability": str(observation.reachability),
            "ready": observation.ready,
            "answer_age": _optional_u64(observation.answer_age),
        },
    }


def _placement(value):
    if value is None:
        return None
    stop = value.stop
    if isinstance(stop, iggy.ClusterNodeStop.Removed):
        stop = {
            **_fields(stop, "kind", "node_id", "incarnation"),
            "decided_op": str(stop.decided_op),
        }
    elif isinstance(stop, iggy.ClusterNodeStop.Assessed):
        stop = {
            **_fields(stop, "kind", "node_id", "safe", "primaries"),
            "revision": str(stop.revision),
        }
    return {
        **_fields(
            value,
            "subject_nodes",
            "awaiting_voters",
            "moves_in_flight",
            "blocked_node",
            "cancellable",
        ),
        **_text(
            value,
            "phase",
            "operation_revision",
            "groups_remaining",
            "moves_started",
            "moves_completed",
            "moves_abandoned",
            "last_progress_op",
        ),
        "blocked_group": _optional_u64(value.blocked_group),
        "choices": [str(choice) for choice in value.choices],
        "stop": stop,
    }


def _transition(value):
    if value is None:
        return None
    return {
        **_fields(
            value, "source_voters", "target_voters", "primary_node", "staged_nodes"
        ),
        **_text(value, "phase", "target_epoch", "cut_op", "confirm_op"),
    }


def _activation(value):
    status = {
        **_fields(value, "source_level", "target_level"),
        **_text(
            value,
            "groups_total",
            "groups_crossed",
            "used_entries",
            "reserved_entries",
            "remaining_entries",
            "used_bytes",
            "reserved_bytes",
            "remaining_bytes",
        ),
    }
    if (blocker := value.blocker) is not None:
        status["blocker"] = {
            **_fields(blocker, "node_id", "storage_incarnation"),
            **_text(
                blocker, "reason", "namespace", "incarnation", "configuration_epoch"
            ),
        }
    return status


def _group(value):
    group = {
        **_fields(value, "view", "stale"),
        **_text(value, "namespace", "created_revision", "commit", "age"),
        "movement": _movement(value.movement),
    }
    if (activation := value.activation) is not None:
        group["activation"] = {
            "barrier_op": str(activation.barrier_op),
            "crossed": activation.crossed,
        }
    return group


def _movement(value):
    if value is None:
        return None
    movement = {
        **_fields(
            value,
            "target_nodes",
            "primary_node",
            "witnesses_needed",
            "witnesses_present",
            "missing_nodes",
            "released_nodes",
        ),
        **_text(value, "phase", "operation_id", "target_epoch", "cut_op", "confirm_op"),
    }
    if (blocker := value.store_blocker) is not None:
        reason = blocker.reason
        movement["store_blocker"] = {
            "node": blocker.node,
            "reason": {reason.kind: {"start_offset": str(reason.start_offset)}}
            if isinstance(reason, iggy.PartitionStoreBlocker.UnreadableSegment)
            else reason.kind,
        }
    return movement
