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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.PolicyViolationException;

/**
 * Creates a geo topic as {@code core/server/docs/GEO_TOPICS.md} shows. Usage:
 * {@code CreateGeoTopic <bootstrap> <topic> <partitions>}.
 */
public final class CreateGeoTopic {
    private CreateGeoTopic() {}

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        String topic = args[1];
        int partitions = Integer.parseInt(args[2]);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            NewTopic geo = new NewTopic(topic, Optional.of(partitions), Optional.empty())
                    .configs(Map.of("iggy.topic.type", "geo"));
            // A cluster takes geo topics once its store identity check passes.
            long until = System.nanoTime() + 60_000_000_000L;
            while (true) {
                try {
                    admin.createTopics(List.of(geo)).all().get();
                    System.out.println("created " + topic);
                    return;
                } catch (ExecutionException error) {
                    boolean early = error.getCause() instanceof PolicyViolationException;
                    if (!early || System.nanoTime() > until) {
                        throw error;
                    }
                    Thread.sleep(500);
                }
            }
        }
    }
}
