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

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.flink.sink.IggySinkWriter;
import org.apache.iggy.connector.flink.source.FakeIggy;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowDataSerializationSchemaTest {

    /** Encodes the one STRING column as UTF-8 and a NULL value as null, as Flink's raw format does. */
    private static final SerializationSchema<RowData> RAW =
            row -> row.isNullAt(0) ? null : row.getString(0).toBytes();

    @Test
    void aRowThatTheFormatEncodesAsNullFailsTheWriteThatTakesIt() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 1);
        IggySinkWriter<RowData> writer = new IggySinkWriter<>(
                iggy.blockingClient(),
                "orders",
                "payments",
                new RowDataSerializationSchema(RAW, null),
                10,
                Duration.ofHours(1),
                IggySinkWriter.PartitioningStrategy.BALANCED);

        writer.write(GenericRowData.of(StringData.fromString("card")), null);
        assertThatThrownBy(() -> writer.write(GenericRowData.of((Object) null), null))
                .isInstanceOfSatisfying(ConnectorException.class, failure -> {
                    assertThat(failure.getErrorCode()).isEqualTo(ConnectorException.ErrorCode.SERIALIZATION_ERROR);
                    assertThat(failure.isRetryable()).isFalse();
                });
        writer.close();

        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("card");
    }

    @Test
    void theWriterBuffersTheBytesOfARowNotTheRow() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 1);
        IggySinkWriter<RowData> writer = new IggySinkWriter<>(
                iggy.blockingClient(),
                "orders",
                "payments",
                new RowDataSerializationSchema(RAW, null),
                10,
                Duration.ofHours(1),
                IggySinkWriter.PartitioningStrategy.BALANCED);
        GenericRowData reused = GenericRowData.of(StringData.fromString("card"));

        writer.write(reused, null);
        reused.setField(0, null);
        writer.close();

        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("card");
    }
}
