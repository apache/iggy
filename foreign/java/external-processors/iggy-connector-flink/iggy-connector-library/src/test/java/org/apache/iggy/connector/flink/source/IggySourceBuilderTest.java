/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.connector.flink.source;

import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.serialization.StringDeserializationSchema;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggySourceBuilderTest {

    @Test
    void withoutShadowsTheSourceReadsTheTopicAlone() {
        IggySource<String> source = builder().build();

        assertThat(source.getGeoSources()).isEmpty();
    }

    @Test
    void withShadowsReadsBothByDefaultEveryFiveSeconds() {
        IggySource<String> source = builder().withShadows().build();

        assertThat(source.getGeoSources()).hasValue(GeoSources.BOTH);
        assertThat(source.getDiscoveryInterval()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void withShadowsTakesTheSourcesAndTheInterval() {
        IggySource<String> source = builder()
                .withShadows()
                .setGeoSources(GeoSources.SHADOWS_ONLY)
                .setDiscoveryInterval(Duration.ofMillis(250))
                .build();

        assertThat(source.getGeoSources()).hasValue(GeoSources.SHADOWS_ONLY);
        assertThat(source.getDiscoveryInterval()).isEqualTo(Duration.ofMillis(250));
    }

    @Test
    void geoOptionsWithoutShadowsAreRefused() {
        IggySourceBuilder<String> builder = builder().setGeoSources(GeoSources.LOCAL_ONLY);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("withShadows()");
    }

    @Test
    void discoveryIntervalBelowOneMillisecondIsRefused() {
        IggySourceBuilder<String> builder = builder().withShadows();

        assertThatThrownBy(() -> builder.setDiscoveryInterval(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.setDiscoveryInterval(Duration.ofNanos(10)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static IggySourceBuilder<String> builder() {
        return IggySource.<String>builder()
                .setConnectionConfig(IggyConnectionConfig.builder()
                        .serverAddress("localhost:8090")
                        .username("iggy")
                        .password("iggy")
                        .build())
                .setStreamId("orders")
                .setTopicId("payments")
                .setConsumerGroup("billing")
                .setDeserializer(new StringDeserializationSchema());
    }
}
