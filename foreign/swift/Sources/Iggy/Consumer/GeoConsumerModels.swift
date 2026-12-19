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

/// The topics of a geo topic that an ``IggyGeoConsumer`` reads.
public enum GeoSources: Sendable, Hashable, CaseIterable {
    /// The topic in this cluster and each of its shadow topics.
    case both
    /// Only the messages written in this datacenter.
    case localOnly
    /// Only the messages written in the other datacenters.
    case shadowsOnly
}

/// Where a message of an ``IggyGeoConsumer`` was written.
public enum GeoOrigin: Sendable, Hashable, CustomStringConvertible {
    /// The topic in this cluster. A client cannot read the origin of its
    /// cluster, so it has no name.
    case local
    /// The shadow topic that serves the log of another datacenter, with the
    /// ``StreamInfo/shadowOrigin`` of its stream.
    case shadow(String)

    public var description: String {
        switch self {
        case .local: "local"
        case .shadow(let name): name
        }
    }
}

/// The position after one message of an ``IggyGeoConsumer``, in the topic
/// that handed it over.
public struct GeoCheckpoint: Sendable {
    public let origin: GeoOrigin
    /// The position in the topic of ``origin``.
    public let checkpoint: Checkpoint
    /// Keeps the checkpoint off the topics of another consumer, and off the
    /// new reader of a shadow topic that was dropped and joined again.
    let log: GeoLogToken
}

/// One message handed over by an ``IggyGeoConsumer``.
public struct GeoReceivedMessage: Sendable {
    /// Where the message was written. Offsets and order hold within one
    /// origin and partition.
    public let origin: GeoOrigin
    public let message: IggyMessage
    /// The newest offset the partition had when the batch was read.
    public let currentOffset: UInt64
    /// The partition of the message in the topic of ``origin``.
    public let partitionID: UInt32
    /// The position after this message, for ``IggyGeoConsumer/commit(_:)``
    /// or ``IggyGeoConsumer/mark(_:)``.
    public let checkpoint: GeoCheckpoint
}

/// An error of one topic of an ``IggyGeoConsumer``, or of its search for
/// shadow topics. The consumer stays usable after it.
public struct GeoReadError: Error, Sendable, CustomStringConvertible {
    /// The origin of the topic, nil for an error of the consumer itself, such
    /// as a listing of the streams that failed.
    public let origin: GeoOrigin?
    /// The stream of the topic, nil without ``origin``.
    public let stream: String?
    /// The error itself, a ``ReadError`` for an error of a read.
    public let error: any Error

    /// The error of the reader of the topic, nil for any other error.
    public var readError: ReadError? {
        error as? ReadError
    }

    public var description: String {
        guard let origin, let stream else {
            return "geo consumer: \(error)"
        }
        return "stream \(stream) of origin \(origin): \(error)"
    }
}

/// The identity of one topic that a geo consumer reads.
final class GeoLogToken: Sendable {}
