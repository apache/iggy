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

"""A sign-in on a node that cannot reach quorum.

CI starts such a node and names it in IGGY_SERVER_NO_QUORUM_ADDRESS.
Without the variable the test skips.
"""

import os

import pytest

from apache_iggy import IggyClient, IggyError


# The default timeout of 30 seconds starts before the sign-in deadline of the SDK,
# which is also 30 seconds, so it could stop the test before the expected error.
@pytest.mark.timeout(60)
@pytest.mark.asyncio
async def test_sign_in_without_quorum_fails_as_transiently_not_accepted():
    """The node never commits a sign-in, so the call fails at its deadline."""
    address = os.environ.get("IGGY_SERVER_NO_QUORUM_ADDRESS")
    if not address:
        pytest.skip("set IGGY_SERVER_NO_QUORUM_ADDRESS to sign in without quorum")
    client = IggyClient(address)
    await client.connect()

    with pytest.raises(IggyError, match="Request transiently not accepted") as raised:
        await client.login_user("iggy", "iggy")
    assert raised.value.code == 58
