// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

/// What a geo consumer needs of the ``IggyConsumer`` of one topic.
protocol GeoLogConsumer: Sendable {
    func hold() async throws -> Bool
    func takeHeld() async -> ReceivedMessage?
    func countUnprocessed() async
    func commit(_ checkpoint: Checkpoint) async throws
    func mark(_ checkpoint: Checkpoint) async throws
    func seek(partitionID: UInt32, to start: PollingStrategy) async throws
    func shutdown() async
}

extension IggyConsumer: GeoLogConsumer {}

struct GeoTopicNames: Sendable, Equatable {
    let stream: String
    let topic: String
}

struct LocalGeoTopic: Sendable {
    let names: GeoTopicNames
    /// Set when the stream is a shadow stream.
    let shadowOrigin: String?
    let isGeo: Bool
}

struct ShadowStream: Sendable {
    let id: UInt32
    let name: String
    let origin: String
}

/// Tells a topic from another one that took its name or its id.
struct ShadowTopic: Sendable, Equatable {
    let id: UInt32
    let createdAt: IggyTimestamp
}

/// Finds and opens the topics of a geo consumer.
protocol GeoCatalog: Sendable {
    func findLocal() async throws -> LocalGeoTopic
    func openLocal() async throws -> any GeoLogConsumer
    /// The current names of the stream and the topic.
    func findNames() async throws -> GeoTopicNames
    /// Every shadow stream that the user may list.
    func shadowStreams() async throws -> [ShadowStream]
    /// The topic named `topic` in a shadow stream, nil when it holds none.
    func findTopic(streamID: UInt32, topic: String) async throws -> ShadowTopic?
    func openShadow(streamID: UInt32, topicID: UInt32) async throws -> any GeoLogConsumer
}

struct ClientGeoCatalog: GeoCatalog {
    let client: IggyClient
    let local: IggyConsumer
    let configuration: ConsumerConfiguration

    func findLocal() async throws -> LocalGeoTopic {
        try await local.waitForStreamAndTopic()
        let stream = try await lookUpStream()
        let topic = try await lookUpTopic()
        return LocalGeoTopic(
            names: GeoTopicNames(stream: stream.name, topic: topic.name), shadowOrigin: stream.shadowOrigin, isGeo: topic.topicType == .geo)
    }

    func openLocal() async throws -> any GeoLogConsumer {
        try await local.initialize()
        return local
    }

    func findNames() async throws -> GeoTopicNames {
        var streamName = local.streamID.name
        if streamName == nil {
            streamName = try await lookUpStream().name
        }
        var topicName = local.topicID.name
        if topicName == nil {
            topicName = try await lookUpTopic().name
        }
        return GeoTopicNames(stream: streamName ?? "", topic: topicName ?? "")
    }

    func shadowStreams() async throws -> [ShadowStream] {
        var query = NamedPageQuery(page: PageQuery(limit: PageQuery.maxLimit), name: IggyGeoConsumer.shadowStreamPrefix)
        var shadows: [ShadowStream] = []
        while true {
            let page = try await client.getStreamsPage(query)
            for stream in page.items {
                if let origin = stream.shadowOrigin {
                    shadows.append(ShadowStream(id: stream.id, name: stream.name, origin: origin))
                }
            }
            guard let next = page.next else {
                return shadows
            }
            query.page.cursor = next
        }
    }

    func findTopic(streamID: UInt32, topic: String) async throws -> ShadowTopic? {
        guard let found = try await client.getTopic(streamID: Identifier(numeric: streamID), topicID: Identifier(named: topic)) else {
            return nil
        }
        return ShadowTopic(id: found.id, createdAt: found.createdAt)
    }

    /// The ids let the reader leave its group after the peer renames the
    /// stream or the topic.
    func openShadow(streamID: UInt32, topicID: UInt32) async throws -> any GeoLogConsumer {
        var configuration = configuration
        // An application cannot create the group before the shadow topic
        // appears.
        configuration.createConsumerGroupIfNotExists = true
        configuration.initRetries = nil
        let consumer = try client.consumerGroup(
            name: local.name, streamID: Identifier(numeric: streamID), topicID: Identifier(numeric: topicID), configuration: configuration)
        try await consumer.initialize()
        return consumer
    }

    private func lookUpStream() async throws -> StreamDetails {
        guard let stream = try await client.getStream(local.streamID) else {
            throw IggyError(.streamIdNotFound, context: "stream \(local.streamID) was not found")
        }
        return stream
    }

    private func lookUpTopic() async throws -> TopicDetails {
        guard let topic = try await client.getTopic(streamID: local.streamID, topicID: local.topicID) else {
            throw IggyError(.topicIdNotFound, context: "topic \(local.topicID) was not found in stream \(local.streamID)")
        }
        return topic
    }
}
