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

import inspect
import json
import re
from collections.abc import Awaitable
from pathlib import Path

import pytest

from apache_iggy import (
    ClusterMutation,
    ClusterNodeEndpoint,
    ClusterNodeStop,
    ClusterOperationKind,
    ClusterOperationSelector,
    IggyClient,
    IggyError,
    JoinGrantSecret,
    JoinGrantVerifier,
    PageOrder,
    PartitionStoreBlocker,
    generate_cluster_request_id,
)

FIXTURE = json.loads(
    (
        Path(__file__).resolve().parents[3]
        / "core/common/fixtures/cluster_scaling.json"
    ).read_text()
)
GRANT = FIXTURE["join_grant"]
ERRORS = FIXTURE["protocol"]["errors"]
U64_MAX = (1 << 64) - 1
FEATURE_UNAVAILABLE = 5


@pytest.mark.unit
def test_given_an_unmodeled_operation_when_rendering_its_kind_should_report_unknown():
    assert str(ClusterOperationKind.Unknown) == "unknown"
    assert str(ClusterOperationKind.ReleaseActivation) == "release_activation"


@pytest.mark.unit
@pytest.mark.parametrize("case", GRANT["cases"])
def test_given_join_secret_when_deriving_should_match_cluster_verifier(case):
    secret_hex = GRANT["secret_hex"]
    cluster_id = case["cluster_id_hex"]
    verifier = case["verifier_hex"]
    secret = JoinGrantSecret.from_hex(secret_hex)
    assert secret.verifier(cluster_id).expose_hex() == verifier
    assert secret.expose_hex() == secret_hex
    assert secret.expose_bytes() == bytes.fromhex(secret_hex)
    assert (
        JoinGrantSecret.from_bytes(secret.expose_bytes())
        .verifier(cluster_id)
        .expose_hex()
        == verifier
    )
    assert str(secret) == repr(secret) == "JoinGrantSecret(<redacted>)"


@pytest.mark.unit
def test_given_invalid_grant_when_parsing_should_redact_input():
    secret = JoinGrantSecret.generate()
    malformed = secret.expose_hex()[:-1] + "z"
    with pytest.raises(ValueError) as error:
        JoinGrantSecret.from_hex(malformed)
    assert malformed[:16] not in str(error.value)
    with pytest.raises(ValueError):
        JoinGrantSecret.from_bytes(secret.expose_bytes()[:-1])
    with pytest.raises(ValueError):
        secret.verifier("+" + "f" * 31)


@pytest.mark.unit
def test_given_upper_bits_when_selecting_should_keep_exact_ids():
    selector = ClusterOperationSelector.Operation(U64_MAX)
    assert selector.operation_id == U64_MAX
    request_id = generate_cluster_request_id()
    assert re.fullmatch("[0-9a-f]{32}", request_id)
    assert int(request_id, 16) != 0
    assert ClusterOperationSelector.Request(request_id).request_id == request_id
    removed = ClusterNodeStop.Removed(31, "f" * 32, U64_MAX)
    assessed = ClusterNodeStop.Assessed(31, True, 0, 1 << 63)
    assert removed.kind == "removed"
    assert removed.decided_op == U64_MAX
    assert assessed.kind == "assessed"
    assert assessed.revision == 1 << 63
    assert PartitionStoreBlocker.UnreadableSegment(U64_MAX).start_offset == U64_MAX


@pytest.mark.unit
def test_given_cluster_reads_when_inspecting_page_arguments_should_require_keywords():
    client = IggyClient()
    for method in (client.get_cluster_members_page, client.get_cluster_operation):
        parameters = inspect.signature(method).parameters
        assert "after" not in parameters
        assert [
            name
            for name, parameter in parameters.items()
            if parameter.kind == inspect.Parameter.KEYWORD_ONLY
        ] == ["order", "descending", "limit", "cursor"]


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["active", "operation", "request"])
def test_given_a_string_selector_when_reading_should_require_a_typed_selector(kind):
    with pytest.raises(ValueError, match="ClusterOperationSelector"):
        IggyClient().get_cluster_operation(selector=kind)


@pytest.mark.unit
@pytest.mark.parametrize("raw_verifier", ["f" * 64, bytes(32)])
def test_given_untyped_verifier_when_admitting_should_reject_before_io(raw_verifier):
    endpoint = ClusterNodeEndpoint("spare", "::1", replica=8091)
    with pytest.raises(TypeError):
        IggyClient().admit_cluster_node("f" * 32, 0, endpoint, raw_verifier, U64_MAX)


@pytest.mark.unit
def test_given_invalid_scaling_arguments_when_calling_should_refuse_before_io():
    client = IggyClient()
    request_id = "f" * 32
    endpoint = ClusterNodeEndpoint("spare", "::1", replica=8091)
    assert endpoint.replica_endpoint() == "[::1]:8091"
    with pytest.raises(ValueError, match="32 hex digits and cannot be all zero"):
        client.maintain_cluster_node("0" * 32, U64_MAX, 31)
    with pytest.raises(ValueError):
        JoinGrantVerifier.from_hex("z" * 64)
    verifier = JoinGrantVerifier.from_hex("f" * 64)
    with pytest.raises(ValueError, match="endpoint.replica"):
        client.admit_cluster_node(
            request_id, 0, ClusterNodeEndpoint("spare", "::1"), verifier, U64_MAX
        )
    with pytest.raises(ValueError, match="target_nodes.*32"):
        client.move_cluster_partition(request_id, 0, 3, 4, 5, [1, 32], 1)
    with pytest.raises(OverflowError):
        client.cancel_cluster_operation(request_id, U64_MAX + 1, 1)
    with pytest.raises(IggyError):
        client.get_cluster_members_page(cursor="invalid")
    for slot in [-1, 256]:
        with pytest.raises(OverflowError):
            client.maintain_cluster_node(request_id, 0, slot)
    with pytest.raises(ValueError):
        client.get_cluster_operation(operation_id=1, request_id=request_id)
    with pytest.raises(ValueError):
        client.get_cluster_operation(ClusterOperationSelector.Active(), operation_id=1)
    with pytest.raises(IggyError):
        client.get_cluster_operation(cursor="invalid")


@pytest.mark.integration
async def test_given_stale_revision_when_mutating_should_preserve_membership(
    transport_client: IggyClient,
):
    client = transport_client
    metadata = await client.get_cluster_metadata()
    identity = await client.get_cluster_identity()
    assert metadata.nodes[0] is metadata.nodes[0]
    assert identity.name == metadata.name
    assert identity.cluster_uid is not None
    assert len(identity.cluster_uid) == 32
    before = await client.get_cluster_members_page(order=PageOrder.Id)
    assert before.members[0] is before.members[0]
    assert len(before.cluster_id) == 32
    assert before.revision < U64_MAX
    with pytest.raises(IggyError) as missing:
        await client.get_cluster_operation(ClusterOperationSelector.Operation(U64_MAX))
    assert missing.value.code == ERRORS["operation_not_found"]

    endpoint = ClusterNodeEndpoint("spare", "127.0.0.1", tcp=26002, replica=26001)
    verifier = JoinGrantSecret.generate().verifier(before.cluster_id)
    stale = ERRORS["revision_changed"]
    requires_cluster = FEATURE_UNAVAILABLE if len(metadata.nodes) == 1 else stale

    async def assert_refused(call: Awaitable[ClusterMutation], code: int = stale):
        with pytest.raises(IggyError) as refused:
            await call
        assert refused.value.code == code

    def request() -> tuple[str, int]:
        return generate_cluster_request_id(), U64_MAX

    await assert_refused(
        client.admit_cluster_node(*request(), endpoint, verifier, 1 << 63, 31),
        requires_cluster,
    )
    await assert_refused(client.cancel_cluster_operation(*request(), U64_MAX))
    await assert_refused(
        client.move_cluster_partition(*request(), 3, 4, 5, [31, 1, 2], 31)
    )
    await assert_refused(client.evacuate_cluster_node(*request(), 31))
    await assert_refused(client.redistribute_cluster_nodes(*request(), [3, 31]))
    await assert_refused(client.replace_cluster_node(*request(), 1, 31))
    await assert_refused(client.maintain_cluster_node(*request(), 31))
    await assert_refused(client.promote_metadata_voters(*request(), [31, 4], 31))
    await assert_refused(client.remove_metadata_voter(*request(), 31, 1))
    await assert_refused(client.activate_release(*request(), 1, 2), requires_cluster)

    after = await client.get_cluster_members_page()
    assert after.revision == before.revision
    assert after.active_operation == before.active_operation
    assert [member.node_id for member in after.members] == [
        member.node_id for member in before.members
    ]
