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

from datetime import timedelta

import pytest

from apache_iggy import GeoSources, IggyClient, IggyError

INVALID_CONFIGURATION = 2


class TestGeoConsumerGroup:
    """The refusals of `geo_consumer_group()`. The test server has no geo peer, so no
    test here reads a geo topic."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sources", [None, GeoSources.Both, GeoSources.LocalOnly])
    async def test_topic_that_is_not_a_geo_topic_is_refused(
        self, iggy_client: IggyClient, unique_name, sources: GeoSources | None
    ):
        stream, topic = unique_name(), unique_name()
        await iggy_client.create_stream(stream)
        await iggy_client.create_topic(stream, topic)

        with pytest.raises(IggyError) as refused:
            await iggy_client.geo_consumer_group(
                "billing", stream, topic, sources=sources
            )

        assert refused.value.code == INVALID_CONFIGURATION
        assert await iggy_client.get_consumer_groups(stream, topic) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("interval", [timedelta(0), timedelta(seconds=-1)])
    async def test_discovery_interval_that_is_not_positive_raises_value_error(
        self, iggy_client: IggyClient, interval: timedelta
    ):
        with pytest.raises(ValueError):
            await iggy_client.geo_consumer_group(
                "billing", "orders", "payments", discovery_interval=interval
            )
