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

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Kafka 4 consumer probe for a group member whose subscription and assignment carry large user
 * data, as the members of a large Kafka Streams application do. Its assignor adds the given bytes
 * to both, and gives every partition to the first member. Prints {@code JOINED partitions=<n>
 * assignment_user_data=<bytes>} once the member holds its partitions, or {@code JOIN_FAILED
 * <error>} when the join fails.
 *
 * <p>Arguments: bootstrap server, topic, group id, subscription user data bytes, assignment user
 * data bytes.
 */
public final class LargeAssignmentProbe {
    private static final Duration JOIN_LIMIT = Duration.ofSeconds(30);

    private static int subscriptionBytes;
    private static int assignmentBytes;
    private static volatile int receivedAssignmentBytes = -1;

    private LargeAssignmentProbe() {}

    /** The consumer builds the assignor from its class name, so the sizes are static fields. */
    public static final class LargeUserDataAssignor implements ConsumerPartitionAssignor {
        @Override
        public ByteBuffer subscriptionUserData(Set<String> topics) {
            return ByteBuffer.wrap(new byte[subscriptionBytes]);
        }

        @Override
        public GroupAssignment assign(Cluster metadata, GroupSubscription groupSubscription) {
            Map<String, Subscription> subscriptions = groupSubscription.groupSubscription();
            List<String> members = new ArrayList<>(subscriptions.keySet());
            members.sort(null);
            Map<String, Assignment> assignments = new HashMap<>();
            for (String member : members) {
                List<TopicPartition> partitions = new ArrayList<>();
                if (member.equals(members.get(0))) {
                    for (String topic : subscriptions.get(member).topics()) {
                        Integer count = metadata.partitionCountForTopic(topic);
                        for (int partition = 0; count != null && partition < count; partition++) {
                            partitions.add(new TopicPartition(topic, partition));
                        }
                    }
                }
                ByteBuffer userData = ByteBuffer.wrap(new byte[assignmentBytes]);
                assignments.put(member, new Assignment(partitions, userData));
            }
            return new GroupAssignment(assignments);
        }

        @Override
        public void onAssignment(Assignment assignment, ConsumerGroupMetadata metadata) {
            ByteBuffer userData = assignment.userData();
            receivedAssignmentBytes = userData == null ? 0 : userData.remaining();
        }

        @Override
        public String name() {
            return "large-user-data";
        }
    }

    public static void main(String[] args) {
        subscriptionBytes = Integer.parseInt(args[3]);
        assignmentBytes = Integer.parseInt(args[4]);
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, args[2]);
        props.put(
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                LargeUserDataAssignor.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        int exitCode = 0;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(args[1]));
            long deadline = System.nanoTime() + JOIN_LIMIT.toNanos();
            while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200));
            }
            if (consumer.assignment().isEmpty()) {
                System.out.println("JOIN_TIMED_OUT");
                exitCode = 1;
            } else {
                System.out.println(
                        "JOINED partitions="
                                + consumer.assignment().size()
                                + " assignment_user_data="
                                + receivedAssignmentBytes);
            }
        } catch (KafkaException error) {
            System.out.println(
                    "JOIN_FAILED " + error.getClass().getSimpleName() + ": " + error.getMessage());
        }
        System.exit(exitCode);
    }
}
