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

package iggcon

import "encoding/binary"

// TopicOptionKey names a topic option of the server catalog.
type TopicOptionKey string

// Topic option keys. TopicOptionName, TopicOptionMessageExpiry,
// TopicOptionMaxTopicSize, TopicOptionLocalRetentionAge and
// TopicOptionLocalRetentionSize are updatable, and all but the name
// resettable. TopicOptionTieredStorage is enable-only: an update may turn it
// on, never off, and may not reset it. The six durations of a geo topic,
// TopicOptionFreshUploadInterval to TopicOptionLongTermRewriteMaxInterval,
// are updatable and never resettable, and so are TopicOptionGeoMode,
// TopicOptionReadCacheSize and TopicOptionReadAhead. Every other key is
// create-only, so an update refuses it by name.
// DescribeOptions enumerates the catalog one server serves, with the bounds
// each value is checked against.
const (
	TopicOptionName                         TopicOptionKey = "name"
	TopicOptionCompressionAlgorithm         TopicOptionKey = "compression_algorithm"
	TopicOptionMessageExpiry                TopicOptionKey = "message_expiry"
	TopicOptionMaxTopicSize                 TopicOptionKey = "max_topic_size"
	TopicOptionSegmentSize                  TopicOptionKey = "segment_size"
	TopicOptionDurability                   TopicOptionKey = "durability"
	TopicOptionConsumerOffsetDurability     TopicOptionKey = "consumer_offset_durability"
	TopicOptionPartitionResizePolicy        TopicOptionKey = "partition_resize_policy"
	TopicOptionMessagesRequiredToSave       TopicOptionKey = "messages_required_to_save"
	TopicOptionSizeOfMessagesRequiredToSave TopicOptionKey = "size_of_messages_required_to_save"
	TopicOptionPreallocateSegments          TopicOptionKey = "preallocate_segments"
	TopicOptionReplicationFactor            TopicOptionKey = "replication_factor"
	TopicOptionSegmentMaxAge                TopicOptionKey = "segment_max_age"
	TopicOptionTieredStorage                TopicOptionKey = "tiered_storage"
	TopicOptionLocalRetentionAge            TopicOptionKey = "local_retention_age"
	TopicOptionLocalRetentionSize           TopicOptionKey = "local_retention_size"
	TopicOptionTopicType                    TopicOptionKey = "topic_type"
	TopicOptionGeoMode                      TopicOptionKey = "geo_mode"
	TopicOptionFreshUploadInterval          TopicOptionKey = "fresh_upload_interval"
	TopicOptionConsumerOffsetUploadInterval TopicOptionKey = "consumer_offset_upload_interval"
	TopicOptionPositionsPublishInterval     TopicOptionKey = "positions_publish_interval"
	TopicOptionTombstoneGrace               TopicOptionKey = "tombstone_grace"
	TopicOptionPositionsResumeTimeout       TopicOptionKey = "positions_resume_timeout"
	TopicOptionLongTermRewriteMaxInterval   TopicOptionKey = "long_term_rewrite_max_interval"
	TopicOptionReadCacheSize                TopicOptionKey = "read_cache_size"
	TopicOptionReadAhead                    TopicOptionKey = "read_ahead"
)

// TopicOptions are the options CreateTopic may carry. A nil *TopicOptions
// selects the defaults, and so does a nil field.
//
// The constructors below build the same entries for Raw, the escape hatch
// for keys newer than this build. A typed field wins on collision.
type TopicOptions struct {
	// PartitionsCount is how many partitions the topic starts with, 1 when
	// nil. It is an argument of the create, not a stored option.
	PartitionsCount *uint32
	// CompressionAlgorithm is a create-only label the server stores and
	// reports. CompressionAlgorithmNone and the default leave it derived.
	CompressionAlgorithm *CompressionAlgorithm
	// MessageExpiry in microseconds. IggyExpiryServerDefault leaves it derived.
	MessageExpiry *Duration
	// MaxTopicSize in bytes, math.MaxUint64 for unlimited. Zero leaves it
	// derived.
	MaxTopicSize *uint64
	// SegmentSize, see SegmentSizeOption.
	SegmentSize *uint64
	// Durability of messages, replicated when nil.
	Durability *Durability
	// ConsumerOffsetDurability of explicit offset writes, replicated when nil.
	ConsumerOffsetDurability *Durability
	// PartitionResizePolicy, mutable when nil.
	PartitionResizePolicy *PartitionResizePolicy
	// MessagesRequiredToSave, see MessagesRequiredToSaveOption.
	MessagesRequiredToSave *uint32
	// SizeOfMessagesRequiredToSave, see SizeOfMessagesRequiredToSaveOption.
	SizeOfMessagesRequiredToSave *uint64
	// PreallocateSegments, see PreallocateSegmentsOption.
	PreallocateSegments *bool
	// ReplicationFactor, see ReplicationFactorOption.
	ReplicationFactor *uint32
	// SegmentMaxAge in microseconds rolls the active segment once a batch is
	// stamped this long after the segment's first batch, IggyExpiryNeverExpire
	// for never. IggyExpiryServerDefault leaves it derived. The server refuses
	// values under 10 minutes, and the key alongside PreallocateSegments true.
	SegmentMaxAge *Duration
	// TieredStorage, see TieredStorageOption.
	TieredStorage *bool
	// LocalRetentionAge in microseconds is how long a tiered topic keeps an
	// uploaded segment on local disk, IggyExpiryNeverExpire for never.
	// IggyExpiryServerDefault leaves it derived. The server refuses a value
	// above a finite MessageExpiry.
	LocalRetentionAge *Duration
	// LocalRetentionSize in bytes caps the uploaded segments a tiered topic
	// keeps on local disk, split across all partitions, math.MaxUint64 for
	// unlimited. Zero leaves it derived. The server refuses a value above a
	// finite MaxTopicSize.
	LocalRetentionSize *uint64
	// TopicType, normal when nil. See TopicTypeOption.
	TopicType *TopicType
	// GeoMode, see GeoModeOption. A geo topic resolves nil to GeoModeGeo.
	GeoMode *GeoMode
	// FreshUploadInterval to LongTermRewriteMaxInterval are the durations of
	// a geo topic, in microseconds. Each overrides the server setting of the
	// same name on every node, and nil leaves that setting. Zero is a value
	// here, not the server-default sentinel of MessageExpiry, so it is sent.
	// A normal topic refuses them with InvalidOptionValue.
	//
	// FreshUploadInterval is the longest time a send waits for the upload of
	// its fresh object to start, at most 10 seconds.
	FreshUploadInterval *Duration
	// ConsumerOffsetUploadInterval is the shortest time between two uploads
	// of the positions that an offset the consumer group stores itself waits
	// for, at most 1 second. Zero answers such a store at its local commit.
	ConsumerOffsetUploadInterval *Duration
	// PositionsPublishInterval is how often a node uploads the changed
	// positions of the topic's consumer groups. The server refuses zero.
	PositionsPublishInterval *Duration
	// TombstoneGrace is how long the tombstone and the objects of the deleted
	// topic stay in the object store. The server refuses zero.
	TombstoneGrace *Duration
	// PositionsResumeTimeout is how long, after a node starts, the group polls
	// of the topic's partitions wait for the positions of the geo peers. Zero
	// does not wait.
	PositionsResumeTimeout *Duration
	// LongTermRewriteMaxInterval is the longest wait between two long-term
	// rewrites of a partition, at least 1 second.
	LongTermRewriteMaxInterval *Duration
	// ReadCacheSize and ReadAhead in bytes set how a normal or geo topic reads
	// from the object store. Each overrides the [tiered_storage] server setting
	// of the same name on every node, and nil leaves that setting. Zero is a
	// value here, not the server-default sentinel of MaxTopicSize, so it is
	// sent.
	//
	// ReadCacheSize is the memory each node keeps for what the topic's reads
	// fetch, divided between its partitions. A partition's share is a limit
	// within the read cache of its shard, not a reservation. Zero keeps
	// nothing, any other value is at least 512 KiB.
	ReadCacheSize *uint64
	// ReadAhead is the most bytes that readahead fetches in front of a
	// sequential reader of the topic. Zero turns readahead off, any other
	// value is at least 128 KiB. With a nonzero ReadCacheSize, the server
	// refuses a ReadAhead above one eighth of it.
	ReadAhead *uint64
	// Raw carries keys newer than this build.
	Raw []HeaderEntry
}

// TopicUpdate is a patch of a topic's options. Absent keys keep their stored
// values. Create-only settings, compression included, have no field here.
type TopicUpdate struct {
	// Name renames the topic when set.
	Name *string
	// MessageExpiry sets the expiry in microseconds. IggyExpiryServerDefault
	// changes nothing, Reset returns the key to its default.
	MessageExpiry *Duration
	// MaxTopicSize sets the size cap in bytes. Zero changes nothing, Reset
	// returns the key to its default.
	MaxTopicSize *uint64
	// TieredStorage turns tiering on when true. False is refused with
	// OptionNotUpdatable before sending, as is a Reset of the key: the local
	// segments tiering removed cannot come back.
	TieredStorage *bool
	// LocalRetentionAge sets the local retention in microseconds.
	// IggyExpiryServerDefault changes nothing, Reset returns the key to its
	// default.
	LocalRetentionAge *Duration
	// LocalRetentionSize sets the local size cap in bytes. Zero changes
	// nothing, Reset returns the key to its default.
	LocalRetentionSize *uint64
	// FreshUploadInterval to LongTermRewriteMaxInterval set the durations of
	// a geo topic in microseconds, see TopicOptions. A normal topic refuses
	// them. Zero is a value and is sent. None of them can be reset.
	FreshUploadInterval          *Duration
	ConsumerOffsetUploadInterval *Duration
	PositionsPublishInterval     *Duration
	TombstoneGrace               *Duration
	PositionsResumeTimeout       *Duration
	LongTermRewriteMaxInterval   *Duration
	// GeoMode switches a geo topic's mode. The server switches only between
	// GeoModeGeo and GeoModeGeoTiered, and into GeoModeGeo only when the
	// topic's Durability and ConsumerOffsetDurability are both
	// DurabilityPersisted. It refuses any other change, and a mode on a
	// normal topic, with InvalidOptionValue. The mode cannot be reset.
	GeoMode *GeoMode
	// ReadCacheSize and ReadAhead set the read cache of any topic in bytes,
	// see TopicOptions. Zero is a value and is sent. Neither can be reset.
	// They, the mode, the local retention and the durations above are the
	// only keys an update may change on a geo topic.
	ReadCacheSize *uint64
	ReadAhead     *uint64
	// Reset names keys to return to their defaults: TopicOptionMessageExpiry,
	// TopicOptionMaxTopicSize, TopicOptionLocalRetentionAge or
	// TopicOptionLocalRetentionSize.
	Reset []TopicOptionKey
	// RawReset names keys to reset that this build may not know. The server
	// decides whether each one may be reset, and a patch that carries any raw
	// name or Options entry is checked by the server alone.
	RawReset []string
	// Options carries updatable keys newer than this build. A typed field wins
	// on collision.
	Options []HeaderEntry
}

// SegmentSizeOption sets how large a partition segment grows before it rotates.
// The server takes a 512-byte multiple inside the bounds its catalog reports.
// Zero is not refused: it leaves the key to the server default.
func SegmentSizeOption(bytes uint64) HeaderEntry {
	return uint64Option(TopicOptionSegmentSize, bytes)
}

type Durability string

const (
	DurabilityReplicated Durability = "replicated"
	DurabilityPersisted  Durability = "persisted"
)

func DurabilityOption(value Durability) HeaderEntry {
	return stringOption(TopicOptionDurability, string(value))
}

func ConsumerOffsetDurabilityOption(value Durability) HeaderEntry {
	return stringOption(TopicOptionConsumerOffsetDurability, string(value))
}

// PartitionResizePolicy says whether a topic may add and delete partitions.
type PartitionResizePolicy string

const (
	PartitionResizePolicyMutable PartitionResizePolicy = "mutable"
	PartitionResizePolicyFixed   PartitionResizePolicy = "fixed"
)

// PartitionResizePolicyOption fixes the policy at create. A fixed topic keeps
// the partitions it was created with.
func PartitionResizePolicyOption(value PartitionResizePolicy) HeaderEntry {
	return stringOption(TopicOptionPartitionResizePolicy, string(value))
}

// MessagesRequiredToSaveOption flushes the journal once it holds this many
// messages. Zero is refused. Pairs with SizeOfMessagesRequiredToSaveOption:
// whichever threshold trips first flushes.
func MessagesRequiredToSaveOption(messages uint32) HeaderEntry {
	return uint32Option(TopicOptionMessagesRequiredToSave, messages)
}

// SizeOfMessagesRequiredToSaveOption flushes the journal once it holds this many
// bytes. A threshold above the largest a segment may be is refused, since it
// could never trip. Zero leaves the key to the server default.
func SizeOfMessagesRequiredToSaveOption(bytes uint64) HeaderEntry {
	return uint64Option(TopicOptionSizeOfMessagesRequiredToSave, bytes)
}

// PreallocateSegmentsOption reserves each segment's bytes on disk up front. A
// topic reserves segment_size for every partition it has, and the server refuses
// a create whose product crosses its preallocation cap.
func PreallocateSegmentsOption(enabled bool) HeaderEntry {
	return boolOption(TopicOptionPreallocateSegments, enabled)
}

// ReplicationFactorOption sets how many nodes store each partition of the
// topic: 1 to 32 and at most the cluster's node count. Omitted, the server's
// [cluster] default_replication_factor applies: every node unless an operator
// set a number. A write commits on a quorum of those nodes, so 2 keeps two
// copies but stops taking writes while either node is down, like Kafka with
// min.insync.replicas=2. A value out of range is refused with
// InvalidReplicationFactor.
func ReplicationFactorOption(nodes uint32) HeaderEntry {
	return uint32Option(TopicOptionReplicationFactor, nodes)
}

// TieredStorageOption moves sealed segments to the object store and keeps only
// the local retention on disk. The server does not offer tiering yet and
// refuses true with FeatureUnavailable, on create and on update.
func TieredStorageOption(enabled bool) HeaderEntry {
	return boolOption(TopicOptionTieredStorage, enabled)
}

// TopicType says what a topic is. It is fixed at create and never changes.
type TopicType string

const (
	// TopicTypeNormal keeps the topic's messages in this cluster.
	TopicTypeNormal TopicType = "normal"
	// TopicTypeGeo also makes the topic's messages readable in the other
	// datacenters, through the object store.
	TopicTypeGeo TopicType = "geo"
)

// TopicTypeOption fixes the type at create. A geo topic needs an object store
// on every node of the cluster: while one is not ready, the server refuses
// TopicTypeGeo with FeatureUnavailable. A geo topic refuses an encrypted
// stream, keeps its name and options, and can add partitions but never delete
// one. Its mode fixes tiered storage, see GeoModeOption.
func TopicTypeOption(value TopicType) HeaderEntry {
	return stringOption(TopicOptionTopicType, string(value))
}

// GeoMode says how a geo topic writes its messages.
type GeoMode string

const (
	// GeoModeGeo uploads a batch to the object store before it commits.
	GeoModeGeo GeoMode = "geo"
	// GeoModeGeoTiered replicates a batch first and uploads sealed segments
	// later.
	GeoModeGeoTiered GeoMode = "geo_tiered"
	// GeoModeGeoLink replicates a batch first and tiers sealed segments into
	// the cluster's own object store later. The other datacenters pull the
	// committed messages over a link between the clusters.
	GeoModeGeoLink GeoMode = "geo_link"
)

// GeoModeOption sets a geo topic's mode. A topic update switches a geo topic
// between GeoModeGeo and GeoModeGeoTiered, into GeoModeGeo only with both
// durabilities DurabilityPersisted. GeoModeGeoLink needs a
// cluster that sets a geo origin. A normal topic takes no mode, so the server
// refuses one there with InvalidOptionValue.
//
// The mode fixes tiered storage: true for GeoModeGeoLink, false for the other
// modes. The server refuses a TieredStorage that says otherwise with
// InvalidOptionValue. GeoModeGeoLink also fixes Durability and
// ConsumerOffsetDurability to DurabilityPersisted and ignores what the create
// names for them.
func GeoModeOption(value GeoMode) HeaderEntry {
	return stringOption(TopicOptionGeoMode, string(value))
}

func stringOption(key TopicOptionKey, value string) HeaderEntry {
	return HeaderEntry{
		Key:   HeaderKey{Kind: String, Value: []byte(key)},
		Value: HeaderValue{Kind: String, Value: []byte(value)},
	}
}

func uint64Option(key TopicOptionKey, value uint64) HeaderEntry {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, value)
	return HeaderEntry{
		Key:   HeaderKey{Kind: String, Value: []byte(key)},
		Value: HeaderValue{Kind: Uint64, Value: buf},
	}
}

func uint32Option(key TopicOptionKey, value uint32) HeaderEntry {
	buf := make([]byte, 4)
	binary.LittleEndian.PutUint32(buf, value)
	return HeaderEntry{
		Key:   HeaderKey{Kind: String, Value: []byte(key)},
		Value: HeaderValue{Kind: Uint32, Value: buf},
	}
}

func boolOption(key TopicOptionKey, value bool) HeaderEntry {
	encoded := byte(0)
	if value {
		encoded = 1
	}
	return HeaderEntry{
		Key:   HeaderKey{Kind: String, Value: []byte(key)},
		Value: HeaderValue{Kind: Bool, Value: []byte{encoded}},
	}
}
