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

package org.apache.iggy.connector.flink.table;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.iggy.client.async.reader.GeoSources;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggyDynamicTableSourceFactoryTest {

    private static final ResolvedSchema SCHEMA = ResolvedSchema.of(
            Column.physical("id", DataTypes.BIGINT()),
            Column.physical("name", DataTypes.STRING()),
            Column.metadata("origin", DataTypes.STRING(), "origin", true));

    @Test
    void flinkFindsTheFactoryByItsIdentifier() {
        DynamicTableSource source = createSource(options());

        assertThat(source).isInstanceOf(IggyDynamicTableSource.class);
        assertThat(FactoryUtil.discoverFactory(
                        getClass().getClassLoader(),
                        DynamicTableSourceFactory.class,
                        IggyDynamicTableFactory.IDENTIFIER))
                .isInstanceOf(IggyDynamicTableFactory.class);
    }

    @Test
    void theOptionsConfigureTheSource() {
        Map<String, String> options = options();
        options.put("tls", "true");
        options.put("request.timeout", "7 s");
        options.put("retries", "5");
        options.put("scan.poll.batch-size", "42");

        ScanSettings settings = createIggySource(options).settings();

        assertThat(settings.connectionConfig().getServerAddress()).isEqualTo("localhost:8090");
        assertThat(settings.connectionConfig().getUsername()).isEqualTo("iggy");
        assertThat(settings.connectionConfig().isEnableTls()).isTrue();
        assertThat(settings.connectionConfig().getRequestTimeout()).isEqualTo(Duration.ofSeconds(7));
        assertThat(settings.connectionConfig().getMaxRetries()).isEqualTo(5);
        assertThat(settings.stream()).isEqualTo("orders");
        assertThat(settings.topic()).isEqualTo("payments");
        assertThat(settings.consumerGroup()).isEqualTo("billing");
        assertThat(settings.pollBatchSize()).isEqualTo(42L);
        assertThat(settings.geoSources()).isNull();
    }

    @Test
    void shadowsReadsBothSourcesByDefault() {
        Map<String, String> options = options();
        options.put("shadows", "true");

        ScanSettings settings = createIggySource(options).settings();

        assertThat(settings.geoSources()).isEqualTo(GeoSources.BOTH);
        assertThat(settings.discoveryInterval()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void theShadowsOptionsChooseTheSourcesAndTheDiscoveryInterval() {
        Map<String, String> options = options();
        options.put("shadows", "true");
        options.put("shadows.sources", "shadows-only");
        options.put("shadows.discovery-interval", "2 s");

        ScanSettings settings = createIggySource(options).settings();

        assertThat(settings.geoSources()).isEqualTo(GeoSources.SHADOWS_ONLY);
        assertThat(settings.discoveryInterval()).isEqualTo(Duration.ofSeconds(2));

        options.put("shadows.sources", "local-only");
        assertThat(createIggySource(options).settings().geoSources()).isEqualTo(GeoSources.LOCAL_ONLY);
    }

    @Test
    void theShadowsOptionsAreRefusedWithoutShadows() {
        Map<String, String> sources = options();
        sources.put("shadows.sources", "both");
        Map<String, String> interval = options();
        interval.put("shadows", "false");
        interval.put("shadows.discovery-interval", "1 s");

        assertThatThrownBy(() -> createSource(sources)).hasStackTraceContaining("apply only with 'shadows' = 'true'");
        assertThatThrownBy(() -> createSource(interval)).hasStackTraceContaining("apply only with 'shadows' = 'true'");
    }

    @Test
    void anUnknownShadowsSourceIsRefused() {
        Map<String, String> options = options();
        options.put("shadows", "true");
        options.put("shadows.sources", "everything");

        assertThatThrownBy(() -> createSource(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("shadows.sources");
    }

    @Test
    void aMissingRequiredOptionIsNamed() {
        for (String required : List.of("address", "username", "password", "stream", "topic", "format")) {
            Map<String, String> options = options();
            options.remove(required);

            assertThatThrownBy(() -> createSource(options))
                    .as(required)
                    .isInstanceOf(ValidationException.class)
                    .hasStackTraceContaining(required);
        }
    }

    @Test
    void readingRequiresAConsumerGroup() {
        Map<String, String> options = options();
        options.remove("consumer-group");

        assertThatThrownBy(() -> createSource(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("'consumer-group' is required");
    }

    @Test
    void badValuesAreRefused() {
        assertRefused("address", "http://localhost:3000", "is not a TCP address");
        assertRefused("stream", " ", "'stream' must not be blank");
        assertRefused("scan.poll.batch-size", "0", "must be between 1 and 4294967295, got 0");
        assertRefused("scan.poll.batch-size", "4294967296", "must be between 1 and 4294967295, got 4294967296");
        assertRefused("retries", "-1", "must not be negative");
        assertRefused("tls", "maybe", "tls");
    }

    @Test
    void aPollBatchSizeThatFitsInAU32IsAccepted() {
        Map<String, String> options = options();
        options.put("scan.poll.batch-size", "4294967295");

        assertThat(createIggySource(options).settings().pollBatchSize()).isEqualTo(4_294_967_295L);
    }

    @Test
    void anUnknownOptionIsRefused() {
        Map<String, String> options = options();
        options.put("startup-mode", "earliest");

        assertThatThrownBy(() -> createSource(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("Unsupported options")
                .hasStackTraceContaining("startup-mode");
    }

    @Test
    void theWatermarkOptionsOfFlinkAreAccepted() {
        Map<String, String> options = options();
        options.put("scan.watermark.idle-timeout", "30 s");

        assertThat(createSource(options)).isInstanceOf(IggyDynamicTableSource.class);
    }

    @Test
    void aChangelogFormatIsRefused() {
        Map<String, String> options = options();
        options.put("format", "debezium-json");

        assertThatThrownBy(() -> createSource(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("insert-only");
    }

    @Test
    void theSourceIsInsertOnly() {
        assertThat(createIggySource(options()).getChangelogMode()).isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void theSourceListsEachMetadataColumnWithItsType() {
        Map<String, DataType> metadata = createIggySource(options()).listReadableMetadata();

        assertThat(metadata)
                .containsExactly(
                        Map.entry("origin", DataTypes.STRING().nullable()),
                        Map.entry("stream", DataTypes.STRING().notNull()),
                        Map.entry("topic", DataTypes.STRING().notNull()),
                        Map.entry("partition", DataTypes.INT().notNull()),
                        Map.entry("offset", DataTypes.BIGINT().notNull()),
                        Map.entry("timestamp", DataTypes.TIMESTAMP_LTZ(3).notNull()),
                        Map.entry(
                                "headers",
                                DataTypes.MAP(
                                                DataTypes.STRING().nullable(),
                                                DataTypes.BYTES().nullable())
                                        .notNull()));
    }

    @Test
    void theSourceReadsTheMetadataColumnsInTheOrderOfTheQuery() {
        IggyDynamicTableSource source = createIggySource(options());

        source.applyReadableMetadata(
                List.of("offset", "origin"),
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("offset", DataTypes.BIGINT()),
                        DataTypes.FIELD("origin", DataTypes.STRING())));

        assertThat(source.metadataColumns()).containsExactly(ReadableMetadata.OFFSET, ReadableMetadata.ORIGIN);
        assertThat(((IggyDynamicTableSource) source.copy()).metadataColumns())
                .containsExactly(ReadableMetadata.OFFSET, ReadableMetadata.ORIGIN);
    }

    static Map<String, String> options() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "iggy");
        options.put("address", "localhost:8090");
        options.put("username", "iggy");
        options.put("password", "secret");
        options.put("stream", "orders");
        options.put("topic", "payments");
        options.put("consumer-group", "billing");
        options.put("format", "json");
        return options;
    }

    private void assertRefused(String key, String value, String message) {
        Map<String, String> options = options();
        options.put(key, value);

        assertThatThrownBy(() -> createSource(options))
                .as(key)
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining(message);
    }

    private static IggyDynamicTableSource createIggySource(Map<String, String> options) {
        return (IggyDynamicTableSource) createSource(options);
    }

    static DynamicTableSource createSource(Map<String, String> options) {
        return FactoryUtil.createDynamicTableSource(
                null,
                ObjectIdentifier.of("default", "default", "payments"),
                catalogTable(options),
                Map.of(),
                new Configuration(),
                IggyDynamicTableSourceFactoryTest.class.getClassLoader(),
                false);
    }

    static ResolvedCatalogTable catalogTable(Map<String, String> options) {
        CatalogTable table = CatalogTable.newBuilder()
                .schema(Schema.newBuilder().fromResolvedSchema(SCHEMA).build())
                .options(options)
                .build();
        return new ResolvedCatalogTable(table, SCHEMA);
    }
}
