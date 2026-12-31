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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "iggy.hpp"

static_assert(std::is_base_of_v<std::runtime_error, iggy::IggyException>,
              "Client exceptions must support standard runtime error handling");
static_assert(std::is_nothrow_copy_constructible_v<iggy::IggyException>,
              "Copying an exception while it propagates must not throw");

TEST(ConnectionStringTest, ConstructsQuicClient) {
    EXPECT_NO_THROW((void)iggy::IggyBlockingClient::FromConnectionString("iggy+quic://iggy:iggy@127.0.0.1:8080"));
}

TEST(CompressionAlgorithmTest, ReturnsExpectedValues) {
    EXPECT_EQ(iggy::CompressionAlgorithm::None().Value(), "none");
    EXPECT_EQ(iggy::CompressionAlgorithm::Gzip().Value(), "gzip");
}

TEST(SnapshotCompressionTest, ReturnsExpectedValues) {
    EXPECT_EQ(iggy::SnapshotCompression::Stored().Value(), "stored");
    EXPECT_EQ(iggy::SnapshotCompression::Deflated().Value(), "deflated");
    EXPECT_EQ(iggy::SnapshotCompression::Bzip2().Value(), "bzip2");
    EXPECT_EQ(iggy::SnapshotCompression::Zstd().Value(), "zstd");
    EXPECT_EQ(iggy::SnapshotCompression::Lzma().Value(), "lzma");
    EXPECT_EQ(iggy::SnapshotCompression::Xz().Value(), "xz");
}

TEST(SystemSnapshotTypeTest, ReturnsExpectedValues) {
    EXPECT_EQ(iggy::SystemSnapshotType::FilesystemOverview().SnapshotTypeValue(), "filesystem_overview");
    EXPECT_EQ(iggy::SystemSnapshotType::ProcessList().SnapshotTypeValue(), "process_list");
    EXPECT_EQ(iggy::SystemSnapshotType::ResourceUsage().SnapshotTypeValue(), "resource_usage");
    EXPECT_EQ(iggy::SystemSnapshotType::Test().SnapshotTypeValue(), "test");
    EXPECT_EQ(iggy::SystemSnapshotType::ServerLogs().SnapshotTypeValue(), "server_logs");
    EXPECT_EQ(iggy::SystemSnapshotType::ServerConfig().SnapshotTypeValue(), "server_config");
    EXPECT_EQ(iggy::SystemSnapshotType::All().SnapshotTypeValue(), "all");
}

TEST(MaxTopicSizeTest, ReturnsExpectedValues) {
    EXPECT_EQ(iggy::MaxTopicSize::ServerDefault().Value(), "server_default");
    EXPECT_EQ(iggy::MaxTopicSize::Unlimited().Value(), "unlimited");
    EXPECT_EQ(iggy::MaxTopicSize::FromBytes(0).Value(), "server_default");
    EXPECT_EQ(iggy::MaxTopicSize::FromBytes(std::numeric_limits<std::uint64_t>::max()).Value(), "unlimited");
    EXPECT_EQ(iggy::MaxTopicSize::FromBytes(1024).Value(), "1024");
}

TEST(PollingStrategyTest, ReturnsExpectedKindAndValue) {
    const auto offset = iggy::PollingStrategy::Offset(7);
    EXPECT_EQ(offset.Kind(), "offset");
    EXPECT_EQ(offset.Value(), 7u);

    const auto timestamp = iggy::PollingStrategy::Timestamp(42);
    EXPECT_EQ(timestamp.Kind(), "timestamp");
    EXPECT_EQ(timestamp.Value(), 42u);

    const auto first = iggy::PollingStrategy::First();
    EXPECT_EQ(first.Kind(), "first");
    EXPECT_EQ(first.Value(), 0u);

    const auto last = iggy::PollingStrategy::Last();
    EXPECT_EQ(last.Kind(), "last");
    EXPECT_EQ(last.Value(), 0u);

    const auto next = iggy::PollingStrategy::Next();
    EXPECT_EQ(next.Kind(), "next");
    EXPECT_EQ(next.Value(), 0u);
}

TEST(PartitionContextTest, ReturnsConstructedValues) {
    const iggy::PartitionContext context(3, 5, 7);
    EXPECT_EQ(context.Incarnation(), 3u);
    EXPECT_EQ(context.OwnerGeneration(), 5u);
    EXPECT_EQ(context.MetadataOp(), 7u);
}

TEST(ExpiryTest, ReturnsExpectedKindAndValue) {
    const auto server_default = iggy::Expiry::ServerDefault();
    EXPECT_EQ(server_default.Kind(), "server_default");
    EXPECT_EQ(server_default.Value(), static_cast<std::uint64_t>(0));

    const auto never_expire = iggy::Expiry::NeverExpire();
    EXPECT_EQ(never_expire.Kind(), "never_expire");
    EXPECT_EQ(never_expire.Value(), std::numeric_limits<std::uint64_t>::max());

    const auto duration = iggy::Expiry::Duration(15);
    EXPECT_EQ(duration.Kind(), "duration");
    EXPECT_EQ(duration.Value(), static_cast<std::uint64_t>(15));
    EXPECT_THROW(iggy::Expiry::Duration(0), std::invalid_argument);
}

TEST(TopicCreateOptionsTest, DefaultHasNoValues) {
    const iggy::TopicCreateOptions options;
    EXPECT_FALSE(options.PartitionsCount().has_value());
    EXPECT_FALSE(options.CompressionAlgorithm().has_value());
    EXPECT_FALSE(options.MessageExpiry().has_value());
    EXPECT_FALSE(options.MaxTopicSize().has_value());
    EXPECT_FALSE(options.SegmentSize().has_value());
    EXPECT_FALSE(options.Durability().has_value());
    EXPECT_FALSE(options.ConsumerOffsetDurability().has_value());
    EXPECT_FALSE(options.MessagesRequiredToSave().has_value());
    EXPECT_FALSE(options.SizeOfMessagesRequiredToSave().has_value());
    EXPECT_FALSE(options.PreallocateSegments().has_value());
    EXPECT_FALSE(options.ReplicationFactor().has_value());
    EXPECT_FALSE(options.SegmentMaxAge().has_value());
    EXPECT_FALSE(options.TieredStorage().has_value());
    EXPECT_FALSE(options.LocalRetentionAge().has_value());
    EXPECT_FALSE(options.LocalRetentionSize().has_value());
    EXPECT_FALSE(options.TopicType().has_value());
    EXPECT_FALSE(options.GeoMode().has_value());
    EXPECT_FALSE(options.FreshUploadInterval().has_value());
    EXPECT_FALSE(options.ConsumerOffsetUploadInterval().has_value());
    EXPECT_FALSE(options.PositionsPublishInterval().has_value());
    EXPECT_FALSE(options.TombstoneGrace().has_value());
    EXPECT_FALSE(options.PositionsResumeTimeout().has_value());
    EXPECT_FALSE(options.LongTermRewriteMaxInterval().has_value());
    EXPECT_FALSE(options.ReadCacheSize().has_value());
    EXPECT_FALSE(options.ReadAhead().has_value());
    EXPECT_TRUE(options.RawEntries().empty());
}

TEST(TopicCreateOptionsTest, PartitionsCountStoresValue) {
    iggy::TopicCreateOptions options;
    options.SetPartitionsCount(3);
    ASSERT_TRUE(options.PartitionsCount().has_value());
    EXPECT_EQ(*options.PartitionsCount(), 3u);
    options.SetPartitionsCount(1000);
    EXPECT_EQ(*options.PartitionsCount(), 1000u);
}

TEST(TopicCreateOptionsTest, SegmentSizeStoresValue) {
    iggy::TopicCreateOptions options;
    options.SetSegmentSize(0x0102030405060708ULL);
    ASSERT_TRUE(options.SegmentSize().has_value());
    EXPECT_EQ(*options.SegmentSize(), 0x0102030405060708ULL);
}

TEST(TopicCreateOptionsTest, DurabilityStoresPolicy) {
    iggy::TopicCreateOptions persisted;
    persisted.SetDurability(iggy::Durability::Persisted);
    ASSERT_TRUE(persisted.Durability().has_value());
    EXPECT_EQ(*persisted.Durability(), iggy::Durability::Persisted);

    iggy::TopicCreateOptions replicated;
    replicated.SetDurability(iggy::Durability::Replicated);
    ASSERT_TRUE(replicated.Durability().has_value());
    EXPECT_EQ(*replicated.Durability(), iggy::Durability::Replicated);

    iggy::TopicCreateOptions offset;
    offset.SetConsumerOffsetDurability(iggy::Durability::Persisted);
    ASSERT_TRUE(offset.ConsumerOffsetDurability().has_value());
    EXPECT_EQ(*offset.ConsumerOffsetDurability(), iggy::Durability::Persisted);
}

TEST(TopicCreateOptionsTest, MessagesRequiredToSaveStoresValue) {
    iggy::TopicCreateOptions options;
    options.SetMessagesRequiredToSave(0x01020304U);
    ASSERT_TRUE(options.MessagesRequiredToSave().has_value());
    EXPECT_EQ(*options.MessagesRequiredToSave(), 0x01020304U);
}

TEST(TopicCreateOptionsTest, SizeOfMessagesRequiredToSaveStoresValue) {
    iggy::TopicCreateOptions options;
    options.SetSizeOfMessagesRequiredToSave(1024ULL * 1024ULL);
    ASSERT_TRUE(options.SizeOfMessagesRequiredToSave().has_value());
    EXPECT_EQ(*options.SizeOfMessagesRequiredToSave(), 1024ULL * 1024ULL);
}

TEST(TopicCreateOptionsTest, PreallocateSegmentsStoresBool) {
    iggy::TopicCreateOptions enabled;
    enabled.SetPreallocateSegments(true);
    ASSERT_TRUE(enabled.PreallocateSegments().has_value());
    EXPECT_EQ(*enabled.PreallocateSegments(), true);

    iggy::TopicCreateOptions disabled;
    disabled.SetPreallocateSegments(false);
    ASSERT_TRUE(disabled.PreallocateSegments().has_value());
    EXPECT_EQ(*disabled.PreallocateSegments(), false);
}

TEST(TopicCreateOptionsTest, ReplicationFactorStoresValue) {
    iggy::TopicCreateOptions options;
    options.SetReplicationFactor(3);
    ASSERT_TRUE(options.ReplicationFactor().has_value());
    EXPECT_EQ(*options.ReplicationFactor(), 3u);
}

TEST(TopicCreateOptionsTest, MaximumValuesPreserved) {
    iggy::TopicCreateOptions options;
    options.SetSegmentSize(std::numeric_limits<std::uint64_t>::max());
    ASSERT_TRUE(options.SegmentSize().has_value());
    EXPECT_EQ(*options.SegmentSize(), std::numeric_limits<std::uint64_t>::max());

    options.SetMessagesRequiredToSave(std::numeric_limits<std::uint32_t>::max());
    ASSERT_TRUE(options.MessagesRequiredToSave().has_value());
    EXPECT_EQ(*options.MessagesRequiredToSave(), std::numeric_limits<std::uint32_t>::max());

    options.SetSizeOfMessagesRequiredToSave(std::numeric_limits<std::uint64_t>::max());
    ASSERT_TRUE(options.SizeOfMessagesRequiredToSave().has_value());
    EXPECT_EQ(*options.SizeOfMessagesRequiredToSave(), std::numeric_limits<std::uint64_t>::max());
}

TEST(TopicCreateOptionsTest, ChainingAndOverwrite) {
    iggy::TopicCreateOptions options;
    options.SetSegmentSize(1024).SetDurability(iggy::Durability::Persisted).SetMessagesRequiredToSave(512);
    EXPECT_EQ(*options.SegmentSize(), 1024ULL);
    EXPECT_EQ(*options.Durability(), iggy::Durability::Persisted);
    EXPECT_EQ(*options.MessagesRequiredToSave(), 512u);
    options.SetSegmentSize(2048);
    EXPECT_EQ(*options.SegmentSize(), 2048ULL);
}

TEST(TopicCreateOptionsTest, CompressionAlgorithmAndExpiryAndMaxTopicSize) {
    iggy::TopicCreateOptions options;
    options.SetCompressionAlgorithm(iggy::CompressionAlgorithm::Gzip())
        .SetMessageExpiry(iggy::Expiry::Duration(15))
        .SetMaxTopicSize(iggy::MaxTopicSize::FromBytes(1024));
    ASSERT_TRUE(options.CompressionAlgorithm().has_value());
    EXPECT_EQ(options.CompressionAlgorithm()->Value(), "gzip");
    ASSERT_TRUE(options.MessageExpiry().has_value());
    EXPECT_EQ(options.MessageExpiry()->Kind(), "duration");
    EXPECT_EQ(options.MessageExpiry()->Value(), 15u);
    ASSERT_TRUE(options.MaxTopicSize().has_value());
    EXPECT_EQ(options.MaxTopicSize()->Value(), "1024");
}

TEST(TopicCreateOptionsTest, ServerDefaultSentinelsClearValues) {
    iggy::TopicCreateOptions options;
    options.SetMessageExpiry(iggy::Expiry::Duration(15))
        .SetMaxTopicSize(iggy::MaxTopicSize::FromBytes(1024))
        .SetSegmentMaxAge(iggy::Expiry::Duration(600000000))
        .SetLocalRetentionAge(iggy::Expiry::Duration(1800000000))
        .SetLocalRetentionSize(iggy::MaxTopicSize::FromBytes(512));
    ASSERT_TRUE(options.MessageExpiry().has_value());
    ASSERT_TRUE(options.MaxTopicSize().has_value());
    ASSERT_TRUE(options.SegmentMaxAge().has_value());
    EXPECT_EQ(options.SegmentMaxAge()->Kind(), "duration");
    EXPECT_EQ(options.SegmentMaxAge()->Value(), 600000000u);
    ASSERT_TRUE(options.LocalRetentionAge().has_value());
    EXPECT_EQ(options.LocalRetentionAge()->Kind(), "duration");
    EXPECT_EQ(options.LocalRetentionAge()->Value(), 1800000000u);
    ASSERT_TRUE(options.LocalRetentionSize().has_value());
    EXPECT_EQ(options.LocalRetentionSize()->Value(), "512");

    options.SetMessageExpiry(iggy::Expiry::ServerDefault())
        .SetMaxTopicSize(iggy::MaxTopicSize::ServerDefault())
        .SetSegmentMaxAge(iggy::Expiry::ServerDefault())
        .SetLocalRetentionAge(iggy::Expiry::ServerDefault())
        .SetLocalRetentionSize(iggy::MaxTopicSize::ServerDefault());
    EXPECT_FALSE(options.MessageExpiry().has_value());
    EXPECT_FALSE(options.MaxTopicSize().has_value());
    EXPECT_FALSE(options.SegmentMaxAge().has_value());
    EXPECT_FALSE(options.LocalRetentionAge().has_value());
    EXPECT_FALSE(options.LocalRetentionSize().has_value());
}

TEST(TopicCreateOptionsTest, GeoDurationsKeepZeroAndRefuseNegative) {
    iggy::TopicCreateOptions options;
    options.SetFreshUploadInterval(std::chrono::milliseconds(50))
        .SetConsumerOffsetUploadInterval(std::chrono::microseconds::zero())
        .SetPositionsPublishInterval(std::chrono::seconds(2))
        .SetTombstoneGrace(std::chrono::hours(1))
        .SetPositionsResumeTimeout(std::chrono::microseconds::zero())
        .SetLongTermRewriteMaxInterval(std::chrono::seconds(20));
    EXPECT_EQ(options.FreshUploadInterval(), std::chrono::microseconds(50000));
    EXPECT_EQ(options.ConsumerOffsetUploadInterval(), std::chrono::microseconds::zero());
    EXPECT_EQ(options.PositionsPublishInterval(), std::chrono::microseconds(2000000));
    EXPECT_EQ(options.TombstoneGrace(), std::chrono::microseconds(3600000000));
    EXPECT_EQ(options.PositionsResumeTimeout(), std::chrono::microseconds::zero());
    EXPECT_EQ(options.LongTermRewriteMaxInterval(), std::chrono::microseconds(20000000));

    EXPECT_THROW(options.SetTombstoneGrace(std::chrono::microseconds(-1)), std::invalid_argument);
    EXPECT_EQ(options.TombstoneGrace(), std::chrono::microseconds(3600000000));
}

TEST(TopicCreateOptionsTest, ReadCacheKeepsZero) {
    iggy::TopicCreateOptions options;
    options.SetReadCacheSize(16777216).SetReadAhead(0);
    EXPECT_EQ(options.ReadCacheSize(), std::optional<std::uint64_t>(16777216));
    EXPECT_EQ(options.ReadAhead(), std::optional<std::uint64_t>(0));

    options.SetReadCacheSize(0).SetReadAhead(1048576);
    EXPECT_EQ(options.ReadCacheSize(), std::optional<std::uint64_t>(0));
    EXPECT_EQ(options.ReadAhead(), std::optional<std::uint64_t>(1048576));
}

TEST(TopicCreateOptionsTest, TieredStorageKeepsAnExplicitFalse) {
    iggy::TopicCreateOptions options;
    options.SetTieredStorage(false);
    EXPECT_EQ(options.TieredStorage(), std::optional<bool>(false));
    options.SetTieredStorage(true);
    EXPECT_EQ(options.TieredStorage(), std::optional<bool>(true));
}

TEST(TopicCreateOptionsTest, RawMapStoresForwardCompatibleKeys) {
    iggy::TopicCreateOptions options;
    options.SetRawEntries({{"custom_key", "custom_value"}});
    EXPECT_EQ(options.RawEntries().count("custom_key"), 1u);
    EXPECT_EQ(options.RawEntries().at("custom_key"), "custom_value");
    options.SetRawEntries(std::map<std::string, std::string>{{"a", "1"}, {"b", "2"}});
    EXPECT_EQ(options.RawEntries().size(), 3u);
    EXPECT_EQ(options.RawEntries().at("a"), "1");
}

TEST(TopicCreateOptionsTest, RawMapReplacesDuplicateKeys) {
    iggy::TopicCreateOptions options;
    const std::map<std::string, std::string> first_entries{{"message_expiry", "7 days"}};
    const std::map<std::string, std::string> second_entries{{"message_expiry", "1 day"}};

    options.SetRawEntries(first_entries).SetRawEntries(second_entries);

    EXPECT_EQ(options.RawEntries().at("message_expiry"), "1 day");
}

TEST(TopicCreateOptionsTest, RawMapReplacesDuplicateKeysWhenMoved) {
    iggy::TopicCreateOptions options;
    std::map<std::string, std::string> first_entries{{"message_expiry", "7 days"}};
    std::map<std::string, std::string> second_entries{{"message_expiry", "1 day"}};

    options.SetRawEntries(std::move(first_entries)).SetRawEntries(std::move(second_entries));

    EXPECT_EQ(options.RawEntries().at("message_expiry"), "1 day");
}

TEST(TopicUpdateOptionsTest, DefaultHasNoValues) {
    const iggy::TopicUpdateOptions options;
    EXPECT_FALSE(options.Name().has_value());
    EXPECT_FALSE(options.MessageExpiry().has_value());
    EXPECT_FALSE(options.MaxTopicSize().has_value());
    EXPECT_FALSE(options.TieredStorage().has_value());
    EXPECT_FALSE(options.LocalRetentionAge().has_value());
    EXPECT_FALSE(options.LocalRetentionSize().has_value());
    EXPECT_FALSE(options.FreshUploadInterval().has_value());
    EXPECT_FALSE(options.ConsumerOffsetUploadInterval().has_value());
    EXPECT_FALSE(options.PositionsPublishInterval().has_value());
    EXPECT_FALSE(options.TombstoneGrace().has_value());
    EXPECT_FALSE(options.PositionsResumeTimeout().has_value());
    EXPECT_FALSE(options.LongTermRewriteMaxInterval().has_value());
    EXPECT_FALSE(options.ReadCacheSize().has_value());
    EXPECT_FALSE(options.ReadAhead().has_value());
    EXPECT_TRUE(options.RawEntries().empty());
    EXPECT_TRUE(options.ResetKeys().empty());
}

TEST(TopicUpdateOptionsTest, GeoDurationsAreSetOnlyAndKeepZero) {
    iggy::TopicUpdateOptions options;
    options.SetFreshUploadInterval(std::chrono::microseconds::zero())
        .SetConsumerOffsetUploadInterval(std::chrono::milliseconds(20))
        .SetPositionsPublishInterval(std::chrono::seconds(2))
        .SetTombstoneGrace(std::chrono::hours(1))
        .SetPositionsResumeTimeout(std::chrono::seconds(30))
        .SetLongTermRewriteMaxInterval(std::chrono::seconds(20));
    EXPECT_EQ(options.FreshUploadInterval(), std::chrono::microseconds::zero());
    EXPECT_EQ(options.ConsumerOffsetUploadInterval(), std::chrono::microseconds(20000));
    EXPECT_EQ(options.PositionsPublishInterval(), std::chrono::microseconds(2000000));
    EXPECT_EQ(options.TombstoneGrace(), std::chrono::microseconds(3600000000));
    EXPECT_EQ(options.PositionsResumeTimeout(), std::chrono::microseconds(30000000));
    EXPECT_EQ(options.LongTermRewriteMaxInterval(), std::chrono::microseconds(20000000));
    EXPECT_TRUE(options.ResetKeys().empty());

    EXPECT_THROW(options.SetPositionsResumeTimeout(std::chrono::seconds(-1)), std::invalid_argument);
    EXPECT_EQ(options.PositionsResumeTimeout(), std::chrono::microseconds(30000000));
}

TEST(TopicUpdateOptionsTest, ReadCacheIsSetOnlyAndKeepsZero) {
    iggy::TopicUpdateOptions options;
    options.SetReadCacheSize(0).SetReadAhead(1048576);
    EXPECT_EQ(options.ReadCacheSize(), std::optional<std::uint64_t>(0));
    EXPECT_EQ(options.ReadAhead(), std::optional<std::uint64_t>(1048576));
    EXPECT_TRUE(options.ResetKeys().empty());
}

TEST(TopicUpdateOptionsTest, StoresUpdatableFields) {
    iggy::TopicUpdateOptions options;
    options.SetName("renamed")
        .SetMessageExpiry(iggy::Expiry::NeverExpire())
        .SetMaxTopicSize(iggy::MaxTopicSize::Unlimited())
        .SetTieredStorage(true)
        .SetLocalRetentionAge(iggy::Expiry::Duration(1800000000))
        .SetLocalRetentionSize(iggy::MaxTopicSize::FromBytes(512));
    EXPECT_EQ(options.Name(), std::optional<std::string>("renamed"));
    ASSERT_TRUE(options.MessageExpiry().has_value());
    EXPECT_EQ(options.MessageExpiry()->Kind(), "never_expire");
    ASSERT_TRUE(options.MaxTopicSize().has_value());
    EXPECT_EQ(options.MaxTopicSize()->Value(), "unlimited");
    EXPECT_EQ(options.TieredStorage(), std::optional<bool>(true));
    ASSERT_TRUE(options.LocalRetentionAge().has_value());
    EXPECT_EQ(options.LocalRetentionAge()->Value(), 1800000000u);
    ASSERT_TRUE(options.LocalRetentionSize().has_value());
    EXPECT_EQ(options.LocalRetentionSize()->Value(), "512");
}

TEST(TopicUpdateOptionsTest, ServerDefaultSentinelsClearValues) {
    iggy::TopicUpdateOptions options;
    options.SetMessageExpiry(iggy::Expiry::Duration(15))
        .SetMaxTopicSize(iggy::MaxTopicSize::FromBytes(1024))
        .SetLocalRetentionAge(iggy::Expiry::Duration(10))
        .SetLocalRetentionSize(iggy::MaxTopicSize::FromBytes(512));
    ASSERT_TRUE(options.MessageExpiry().has_value());
    ASSERT_TRUE(options.MaxTopicSize().has_value());
    ASSERT_TRUE(options.LocalRetentionAge().has_value());
    ASSERT_TRUE(options.LocalRetentionSize().has_value());

    options.SetMessageExpiry(iggy::Expiry::ServerDefault())
        .SetMaxTopicSize(iggy::MaxTopicSize::ServerDefault())
        .SetLocalRetentionAge(iggy::Expiry::ServerDefault())
        .SetLocalRetentionSize(iggy::MaxTopicSize::ServerDefault());
    EXPECT_FALSE(options.MessageExpiry().has_value());
    EXPECT_FALSE(options.MaxTopicSize().has_value());
    EXPECT_FALSE(options.LocalRetentionAge().has_value());
    EXPECT_FALSE(options.LocalRetentionSize().has_value());
}

TEST(TopicUpdateOptionsTest, RawMapStoresKeys) {
    iggy::TopicUpdateOptions options;
    options.SetRawEntries({{"message_expiry", "7 days"}});
    EXPECT_EQ(options.RawEntries().count("message_expiry"), 1u);
    options.SetRawEntries(std::map<std::string, std::string>{{"compression_algorithm", "gzip"}});
    EXPECT_EQ(options.RawEntries().size(), 2u);
}

TEST(TopicUpdateOptionsTest, RawMapReplacesDuplicateKeys) {
    iggy::TopicUpdateOptions options;
    const std::map<std::string, std::string> first_entries{{"message_expiry", "7 days"}};
    const std::map<std::string, std::string> second_entries{{"message_expiry", "1 day"}};
    std::map<std::string, std::string> third_entries{{"message_expiry", "7 days"}};
    std::map<std::string, std::string> fourth_entries{{"message_expiry", "1 day"}};

    options.SetRawEntries(first_entries).SetRawEntries(second_entries);
    EXPECT_EQ(options.RawEntries().at("message_expiry"), "1 day");

    options.SetRawEntries(std::move(third_entries)).SetRawEntries(std::move(fourth_entries));

    EXPECT_EQ(options.RawEntries().at("message_expiry"), "1 day");
}

TEST(TopicUpdateOptionsTest, ResetCollectsTypedKeysOnce) {
    iggy::TopicUpdateOptions options;
    options.Reset(iggy::TopicOptionKey::MaxTopicSize)
        .Reset(iggy::TopicOptionKey::MessageExpiry)
        .Reset(iggy::TopicOptionKey::MaxTopicSize);
    EXPECT_EQ(options.ResetKeys(), (std::set<iggy::TopicOptionKey>{iggy::TopicOptionKey::MessageExpiry,
                                                                   iggy::TopicOptionKey::MaxTopicSize}));
}

TEST(OptionKeyTest, ReturnsCatalogNames) {
    EXPECT_EQ(iggy::to_string(iggy::StreamOptionKey::Name), "name");
    EXPECT_EQ(iggy::to_string(iggy::StreamOptionKey::EncryptionKey), "encryption_key");
    EXPECT_EQ(iggy::to_string(iggy::StreamOptionKey::EncryptionKekFingerprint), "encryption_kek_fingerprint");
    EXPECT_EQ(iggy::to_string(iggy::StreamOptionKey::ShadowOrigin), "shadow_origin");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::SizeOfMessagesRequiredToSave), "size_of_messages_required_to_save");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::SegmentMaxAge), "segment_max_age");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::TieredStorage), "tiered_storage");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::LocalRetentionAge), "local_retention_age");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::LocalRetentionSize), "local_retention_size");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::TopicType), "topic_type");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::GeoMode), "geo_mode");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::FreshUploadInterval), "fresh_upload_interval");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::ConsumerOffsetUploadInterval), "consumer_offset_upload_interval");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::PositionsPublishInterval), "positions_publish_interval");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::TombstoneGrace), "tombstone_grace");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::PositionsResumeTimeout), "positions_resume_timeout");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::LongTermRewriteMaxInterval), "long_term_rewrite_max_interval");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::ReadCacheSize), "read_cache_size");
    EXPECT_EQ(iggy::to_string(iggy::TopicOptionKey::ReadAhead), "read_ahead");
    EXPECT_EQ(iggy::to_string(iggy::TopicType::Normal), "normal");
    EXPECT_EQ(iggy::to_string(iggy::TopicType::Geo), "geo");
    EXPECT_EQ(iggy::to_string(iggy::GeoMode::Geo), "geo");
    EXPECT_EQ(iggy::to_string(iggy::GeoMode::GeoTiered), "geo_tiered");
    EXPECT_EQ(iggy::to_string(iggy::GeoMode::GeoLink), "geo_link");
    EXPECT_EQ(iggy::to_string(iggy::UserOptionKey::Status), "status");
    EXPECT_EQ(iggy::to_string(iggy::Durability::Replicated), "replicated");
    EXPECT_EQ(iggy::to_string(iggy::Durability::Persisted), "persisted");
    EXPECT_EQ(iggy::to_string(iggy::OptionsScope::User), "user");
    EXPECT_EQ(iggy::to_string(iggy::StreamEncryptionSource::Server), "server");
}

TEST(StreamCreateOptionsTest, LastKeySetterWins) {
    iggy::StreamCreateOptions options;
    EXPECT_FALSE(options.HasEncryptionKey());
    options.SetEncryptionKey(std::vector<std::uint8_t>(32, 7));
    EXPECT_TRUE(options.HasEncryptionKey());
    options.SetEncryptionKeyBase64("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=");
    EXPECT_TRUE(options.HasEncryptionKey());
    options.SetRawEntries({{"future_key", "future_value"}});
    EXPECT_EQ(options.RawEntries().at("future_key"), "future_value");
}

TEST(StreamUpdateOptionsTest, StoresNameAndReset) {
    iggy::StreamUpdateOptions options;
    EXPECT_FALSE(options.Name().has_value());
    options.SetName("renamed").Reset(iggy::StreamOptionKey::EncryptionKey);
    EXPECT_EQ(options.Name(), std::optional<std::string>("renamed"));
    EXPECT_EQ(options.ResetKeys(), (std::set<iggy::StreamOptionKey>{iggy::StreamOptionKey::EncryptionKey}));
}

TEST(UserUpdateOptionsTest, StoresUsernameStatusAndReset) {
    iggy::UserUpdateOptions options;
    EXPECT_FALSE(options.Username().has_value());
    EXPECT_FALSE(options.Status().has_value());
    options.SetUsername("renamed").SetStatus(iggy::UserStatus::Inactive).Reset(iggy::UserOptionKey::Status);
    EXPECT_EQ(options.Username(), std::optional<std::string>("renamed"));
    EXPECT_EQ(options.Status(), std::optional<iggy::UserStatus>(iggy::UserStatus::Inactive));
    EXPECT_EQ(options.ResetKeys(), (std::set<iggy::UserOptionKey>{iggy::UserOptionKey::Status}));
}

TEST(UserCreateOptionsTest, RawMapStoresKeys) {
    iggy::UserCreateOptions options;
    EXPECT_TRUE(options.RawEntries().empty());
    options.SetRawEntries({{"future_key", "future_value"}});
    EXPECT_EQ(options.RawEntries().at("future_key"), "future_value");
}

TEST(EncryptionKeyFingerprintTest, AcceptsOnlyThirtyTwoBytes) {
    const auto fingerprint = iggy::EncryptionKeyFingerprint(std::vector<std::uint8_t>(32, 7));
    EXPECT_EQ(fingerprint.size(), 16u);
    EXPECT_EQ(fingerprint, iggy::EncryptionKeyFingerprint(std::vector<std::uint8_t>(32, 7)));
    for (const std::size_t length : {std::size_t{0}, std::size_t{31}, std::size_t{33}}) {
        SCOPED_TRACE(length);
        try {
            (void)iggy::EncryptionKeyFingerprint(std::vector<std::uint8_t>(length, 7));
            ADD_FAILURE() << "A key that is not 32 bytes must be refused";
        } catch (const iggy::IggyException &error) {
            EXPECT_EQ(error.Kind(), "invalid_encryption_key");
            EXPECT_EQ(error.Code(), std::optional<std::uint32_t>(70));
        }
    }
}

TEST(StreamUpdateOptionsTest, RawMapStoresKeys) {
    iggy::StreamUpdateOptions options;
    EXPECT_TRUE(options.RawEntries().empty());
    options.SetRawEntries({{"future_key", "future_value"}});
    EXPECT_EQ(options.RawEntries().count("future_key"), 1u);
    EXPECT_EQ(options.RawEntries().at("future_key"), "future_value");
}

TEST(StreamUpdateOptionsTest, RawMapReplacesDuplicateKeys) {
    iggy::StreamUpdateOptions options;
    std::map<std::string, std::string> first_entries{{"future_key", "first_value"}};
    std::map<std::string, std::string> second_entries{{"future_key", "second_value"}};
    const std::map<std::string, std::string> third_entries{{"future_key", "first_value"}};
    const std::map<std::string, std::string> fourth_entries{{"future_key", "second_value"}};

    options.SetRawEntries(std::move(first_entries)).SetRawEntries(std::move(second_entries));
    EXPECT_EQ(options.RawEntries().at("future_key"), "second_value");

    options.SetRawEntries(third_entries).SetRawEntries(fourth_entries);

    EXPECT_EQ(options.RawEntries().at("future_key"), "second_value");
}

TEST(IggyExceptionTest, StoresMessage) {
    const iggy::IggyException from_cstr("boom");
    EXPECT_EQ(std::string(from_cstr.what()), "boom");

    const std::string message = "boom2";
    const iggy::IggyException from_string(message);
    EXPECT_EQ(std::string(from_string.what()), message);
    EXPECT_FALSE(from_string.Code().has_value());
    EXPECT_TRUE(from_string.Kind().empty());
    EXPECT_FALSE(from_string.OperationId().has_value());
}

TEST(IggyExceptionTest, CopyKeepsKindAfterOriginalIsDestroyed) {
    auto client = iggy::IggyBlockingClient::Builder().Build();
    std::optional<iggy::IggyException> original;
    try {
        client.ResolveOperation(1);
    } catch (const iggy::IggyException &error) {
        original.emplace(error);
    }
    ASSERT_TRUE(original.has_value());

    const iggy::IggyException copy = *original;
    original.reset();
    EXPECT_EQ(copy.Kind(), "operation_not_retained");
}

namespace iggy {

// ReadException names this class as a friend, because only a failed read against a server builds one.
class ReadExceptionTestPeer {
  public:
    static ReadException FromBridge(ffi::ReadErrorInfo &error) { return ReadException("read failed", error); }
    static GeoReadException FromBridge(ffi::GeoReadErrorInfo &error) { return GeoReadException("read failed", error); }
};

}  // namespace iggy

TEST(ReadExceptionTest, IsLastingRefusalFollowsTheBridgeFlag) {
    for (const bool lasting_refusal : {true, false}) {
        SCOPED_TRACE(lasting_refusal);
        iggy::ffi::ReadErrorInfo read_error{};
        read_error.lasting_refusal = lasting_refusal;

        const auto error = iggy::ReadExceptionTestPeer::FromBridge(read_error);

        EXPECT_EQ(error.IsLastingRefusal(), lasting_refusal);
    }
}

TEST(ReadExceptionTest, RevokedReadCanHaveAnUnknownOrZeroFirstMissingOffset) {
    iggy::ffi::ReadErrorInfo read_error{};
    read_error.revoked = true;
    const auto unknown = iggy::ReadExceptionTestPeer::FromBridge(read_error);
    EXPECT_TRUE(unknown.Revoked());
    EXPECT_FALSE(unknown.FirstMissing().has_value());
    read_error.has_first_missing = true;
    const auto known             = iggy::ReadExceptionTestPeer::FromBridge(read_error);
    EXPECT_EQ(known.FirstMissing(), 0U);
}

TEST(GeoReadExceptionTest, ErrorOfTheSearchIsAReadExceptionWithoutAnOrigin) {
    iggy::ffi::GeoReadErrorInfo read_error{};
    read_error.read.has_partition_id = true;
    read_error.read.partition_id     = 7;

    try {
        throw iggy::ReadExceptionTestPeer::FromBridge(read_error);
    } catch (const iggy::ReadException &error) {
        EXPECT_EQ(error.PartitionId(), 7u);
        const auto *geo_error = dynamic_cast<const iggy::GeoReadException *>(&error);
        ASSERT_NE(geo_error, nullptr);
        EXPECT_EQ(geo_error->Origin(), nullptr);
        EXPECT_EQ(geo_error->Stream(), nullptr);
    }
}

TEST(GeoConsumerOptionsTest, DiscoveryIntervalMustBePositive) {
    EXPECT_NO_THROW(iggy::GeoConsumerOptions().SetDiscoveryInterval(std::chrono::microseconds(1)));
    for (const auto interval : {std::chrono::microseconds::zero(), std::chrono::microseconds(-1)}) {
        EXPECT_THROW(iggy::GeoConsumerOptions().SetDiscoveryInterval(interval), iggy::IggyException);
    }
}

TEST(IggyBlockingClientTest, RecoveryErrorsPreserveFullWidthOperationIds) {
    auto client                      = iggy::IggyBlockingClient::Builder().Build();
    const std::uint64_t operations[] = {(std::uint64_t{1} << 53) + 7, std::numeric_limits<std::uint64_t>::max()};
    for (const auto operation : operations) {
        for (const bool abandon : {false, true}) {
            try {
                if (abandon) {
                    client.AbandonOperation(operation);
                } else {
                    client.ResolveOperation(operation);
                }
                FAIL() << "An unknown operation must not resolve or be abandoned";
            } catch (const iggy::IggyException &error) {
                EXPECT_EQ(error.Code(), 14008u);
                EXPECT_EQ(error.Kind(), "operation_not_retained");
                EXPECT_EQ(error.OperationId(), operation);
            }
        }
    }
}

TEST(IggyBlockingClientTest, RecoveryTimeoutMustBePositive) {
    auto client = iggy::IggyBlockingClient::Builder().Build();
    for (const auto timeout : {std::chrono::microseconds::zero(), std::chrono::microseconds(-1)}) {
        try {
            client.ResolveOperation(1, timeout);
            FAIL() << "A non-positive resolution timeout must be rejected";
        } catch (const iggy::IggyException &error) {
            EXPECT_STREQ(error.what(), "Resolution timeout must be positive");
            EXPECT_FALSE(error.Code().has_value());
            EXPECT_TRUE(error.Kind().empty());
            EXPECT_FALSE(error.OperationId().has_value());
        }
    }
}

TEST(IggyBlockingClientBuilderTest, PendingOperationLimitsMustBePositive) {
    EXPECT_NO_THROW((void)iggy::IggyBlockingClient::Builder().WithPendingOperations(1, 4096).Build());
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithPendingOperations(0, 4096), iggy::IggyException);
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithPendingOperations(1, 0), iggy::IggyException);
}

TEST(IggyBlockingClientTest, PerCallExceptionsKeepIndependentErrorDetails) {
    auto client          = iggy::IggyBlockingClient::Builder().Build();
    const auto operation = std::numeric_limits<std::uint64_t>::max();
    std::optional<iggy::IggyException> recovery_error;
    try {
        client.ResolveOperation(operation, std::chrono::microseconds(1000));
        FAIL() << "An unknown operation must not resolve";
    } catch (const iggy::IggyException &error) {
        recovery_error.emplace(error);
    }
    ASSERT_TRUE(recovery_error.has_value());
    EXPECT_EQ(recovery_error->Code(), 14008u);
    EXPECT_EQ(recovery_error->Kind(), "operation_not_retained");
    EXPECT_EQ(recovery_error->OperationId(), operation);

    try {
        client.StoreConsumerOffset(iggy::Consumer::Single(iggy::Identifier::Numeric(1)), iggy::Identifier::Numeric(1),
                                   iggy::Identifier::Numeric(1), std::numeric_limits<std::uint32_t>::max(), 0);
        FAIL() << "The reserved partition ID must be rejected";
    } catch (const iggy::IggyException &error) {
        EXPECT_STREQ(error.what(), "partition_id cannot be the maximum std::uint32_t value");
        EXPECT_FALSE(error.Code().has_value());
        EXPECT_TRUE(error.Kind().empty());
        EXPECT_FALSE(error.OperationId().has_value());
        EXPECT_FALSE(error.BlockedPartitionId().has_value());
    }
    EXPECT_EQ(recovery_error->Code(), 14008u);
    EXPECT_EQ(recovery_error->Kind(), "operation_not_retained");
    EXPECT_EQ(recovery_error->OperationId(), operation);
}

TEST(IggyBlockingClientTest, MovedFromOperationsThrow) {
    auto client   = iggy::IggyBlockingClient::Builder().Build();
    auto moved_to = std::move(client);
    (void)moved_to;

    const auto stream   = iggy::Identifier::String("stream");
    const auto topic    = iggy::Identifier::String("topic");
    const auto group    = iggy::Identifier::String("group");
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(1));

    // Exercising the moved-from guard requires invoking every operation on the valid but empty source object.
    EXPECT_THROW(client.Connect(), iggy::IggyException);
    EXPECT_THROW(client.Disconnect(), iggy::IggyException);
    EXPECT_THROW(client.Shutdown(), iggy::IggyException);
    EXPECT_THROW(client.Login("iggy", "iggy"), iggy::IggyException);
    EXPECT_THROW(client.LoginWithPersonalAccessToken("token"), iggy::IggyException);
    EXPECT_THROW(client.Logout(), iggy::IggyException);
    EXPECT_THROW((void)client.GetUser(stream), iggy::IggyException);
    EXPECT_THROW((void)client.GetUsers(), iggy::IggyException);
    EXPECT_THROW((void)client.CreateUser("user", "secret123", iggy::UserStatus::Active), iggy::IggyException);
    EXPECT_THROW(client.DeleteUser(stream), iggy::IggyException);
    EXPECT_THROW(client.UpdateUser(
                     stream, iggy::UserUpdateOptions().SetUsername("updated-user").SetStatus(iggy::UserStatus::Active)),
                 iggy::IggyException);
    EXPECT_THROW(client.CreateStream("stream"), iggy::IggyException);
    EXPECT_THROW(client.UpdateStream(stream, iggy::StreamUpdateOptions().SetName("updated-stream")),
                 iggy::IggyException);
    EXPECT_THROW(client.GetStreams(), iggy::IggyException);
    EXPECT_THROW(client.GetStream(stream), iggy::IggyException);
    EXPECT_THROW(client.DeleteStream(stream), iggy::IggyException);
    EXPECT_THROW(client.CreateTopic(stream, "topic", iggy::TopicCreateOptions().SetPartitionsCount(1)),
                 iggy::IggyException);
    EXPECT_THROW(client.UpdateTopic(stream, topic, iggy::TopicUpdateOptions().SetName("updated-topic")),
                 iggy::IggyException);
    EXPECT_THROW(client.GetTopics(stream), iggy::IggyException);
    EXPECT_THROW(client.GetTopic(stream, topic), iggy::IggyException);
    EXPECT_THROW(client.DeleteTopic(stream, topic), iggy::IggyException);
    EXPECT_THROW(client.CreatePartitions(stream, topic, 1), iggy::IggyException);
    EXPECT_THROW(client.DeletePartitions(stream, topic, 1), iggy::IggyException);
    EXPECT_THROW(client.DeleteSegments(stream, topic, 0, 1), iggy::IggyException);
    EXPECT_THROW(client.CreateConsumerGroup(stream, topic, "group"), iggy::IggyException);
    EXPECT_THROW(client.GetConsumerGroup(stream, topic, group), iggy::IggyException);
    EXPECT_THROW(client.GetConsumerGroups(stream, topic), iggy::IggyException);
    EXPECT_THROW(client.DeleteConsumerGroup(stream, topic, group), iggy::IggyException);
    EXPECT_THROW(client.JoinConsumerGroup(stream, topic, group), iggy::IggyException);
    EXPECT_THROW(client.LeaveConsumerGroup(stream, topic, group), iggy::IggyException);
    EXPECT_THROW(client.StoreConsumerOffset(consumer, stream, topic, 0, 0), iggy::IggyException);
    EXPECT_THROW(client.GetConsumerOffset(consumer, stream, topic, 0), iggy::IggyException);
    EXPECT_THROW(client.DeleteConsumerOffset(consumer, stream, topic, 0), iggy::IggyException);
    EXPECT_THROW((void)client.DescribeOptions(iggy::OptionsScope::Stream), iggy::IggyException);
    EXPECT_THROW((void)client.GetStats(), iggy::IggyException);
    EXPECT_THROW((void)client.GetMe(), iggy::IggyException);
    EXPECT_THROW((void)client.GetClient(1), iggy::IggyException);
    EXPECT_THROW((void)client.GetClients(), iggy::IggyException);
}

TEST(IggyBlockingClientTest, ConsumerOffsetOperationsRejectMaximumPartitionId) {
    auto client                  = iggy::IggyBlockingClient::Builder().Build();
    const auto stream            = iggy::Identifier::String("stream");
    const auto topic             = iggy::Identifier::String("topic");
    const auto consumer          = iggy::Consumer::Single(iggy::Identifier::Numeric(1));
    const auto maximum_partition = std::numeric_limits<std::uint32_t>::max();
    const auto expect_rejection  = [](auto &&operation) {
        try {
            operation();
            FAIL() << "Expected the maximum std::uint32_t partition_id to be rejected";
        } catch (const iggy::IggyException &error) {
            EXPECT_STREQ(error.what(), "partition_id cannot be the maximum std::uint32_t value");
        }
    };

    expect_rejection([&] { client.StoreConsumerOffset(consumer, stream, topic, maximum_partition, 0); });
    expect_rejection([&] { (void)client.GetConsumerOffset(consumer, stream, topic, maximum_partition); });
    expect_rejection([&] { client.DeleteConsumerOffset(consumer, stream, topic, maximum_partition); });
}

TEST(IggyBlockingClientBuilderTest, BuildsWithEachAutoLoginKind) {
    EXPECT_NO_THROW((void)iggy::IggyBlockingClient::Builder().Build());
    EXPECT_NO_THROW((void)iggy::IggyBlockingClient::Builder().WithAutoLogin("iggy", "iggy").Build());
    EXPECT_NO_THROW((void)iggy::IggyBlockingClient::Builder().WithPersonalAccessToken("token").Build());
}

TEST(IggyBlockingClientBuilderTest, RejectsEmptyServerAddress) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithServerAddress(""), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsEmptyAutoLoginCredentials) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithAutoLogin("", "password"), iggy::IggyException);
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithAutoLogin("username", ""), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsEmptyPersonalAccessToken) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithPersonalAccessToken(""), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsTlsDomainWhenTlsIsDisabled) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithTlsDomain("localhost").Build(), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsTlsCaFileWhenTlsIsDisabled) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithTlsCaFile("ca.pem").Build(), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsTlsValidationWhenTlsIsDisabled) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithTlsCertificateValidation().Build(), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, BuildsWithClientRack) {
    EXPECT_NO_THROW((void)iggy::IggyBlockingClient::Builder().WithClientRack("zone-a").Build());
}

TEST(IggyBlockingClientBuilderTest, RejectsEmptyClientRack) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithClientRack(""), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsWhitespaceOnlyClientRack) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithClientRack("   "), iggy::IggyException);
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithClientRack("\t\n"), iggy::IggyException);
}

TEST(IggyBlockingClientBuilderTest, RejectsEmptyTlsSettings) {
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithTlsDomain(""), iggy::IggyException);
    EXPECT_THROW((void)iggy::IggyBlockingClient::Builder().WithTlsCaFile(""), iggy::IggyException);
}
