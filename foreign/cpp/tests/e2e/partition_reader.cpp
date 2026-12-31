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

#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "iggy.hpp"
#include "tests/e2e/test_helpers.hpp"

namespace {

constexpr auto kReadTimeout            = std::chrono::seconds(10);
constexpr auto kIdleReadTimeout        = std::chrono::milliseconds(200);
constexpr std::uint32_t kMessagesCount = 10;
constexpr std::uint32_t kBatchCount    = 4;

std::vector<std::uint64_t> offsets_of(const iggy::PolledMessages &batch) {
    std::vector<std::uint64_t> offsets;
    for (const auto &message : batch.Messages()) {
        offsets.push_back(message.Offset());
    }
    return offsets;
}

iggy::ReaderOptions reader_options(const iggy::PollOptions &poll_options) {
    return iggy::ReaderOptions()
        .SetPartitions({0})
        .SetStart(iggy::PollingStrategy::Offset(0))
        .SetPollOptions(poll_options);
}

}  // namespace

class E2E_PartitionReader : public E2ETestFixture {
  protected:
    // One topic with one partition. The messages go to partition 0 and carry their index as payload.
    iggy::Identifier CreateTopicWithMessages(const std::uint32_t messages_count) {
        auto client = GetLoggedInHighLevelClient();
        stream_id_  = client.CreateStream(GetRandomName()).Id();
        TrackStream(stream_id_);
        client.CreateTopic(iggy::Identifier::Numeric(stream_id_), GetRandomName(),
                           iggy::TopicCreateOptions().SetPartitionsCount(1));
        SendMessages(messages_count);
        return iggy::Identifier::Numeric(stream_id_);
    }

    void SendMessages(const std::uint32_t messages_count) {
        if (messages_count == 0) {
            return;
        }
        auto client = GetLoggedInHighLevelClient();
        std::vector<iggy::IggyMessageToSend> messages;
        messages.reserve(messages_count);
        for (std::uint32_t index = 0; index < messages_count; ++index) {
            messages.push_back(iggy::IggyMessageToSend::Create(std::to_string(index)));
        }
        client.SendMessages(iggy::Identifier::Numeric(stream_id_), iggy::Identifier::Numeric(0),
                            iggy::Partitioning::PartitionId(0), messages);
    }

  private:
    std::uint32_t stream_id_ = 0;
};

TEST_F(E2E_PartitionReader, PollMessagesReadsOnFromTheContinuationOfABatch) {
    RecordProperty("description",
                   "Polls a batch, reads on from its continuation and checks its checkpoints. An empty batch has no "
                   "checkpoint.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(1));
    const auto stream   = CreateTopicWithMessages(kMessagesCount);
    const auto topic    = iggy::Identifier::Numeric(0);
    const auto options  = iggy::PollOptions().SetCount(kBatchCount);

    const auto first = client.PollMessages(consumer, stream, topic, 0, iggy::PollingStrategy::Offset(0), options);
    EXPECT_EQ(first.PartitionId(), 0u);
    EXPECT_EQ(first.CurrentOffset(), kMessagesCount - 1);
    EXPECT_EQ(offsets_of(first), (std::vector<std::uint64_t>{0, 1, 2, 3}));
    EXPECT_EQ(first.Checkpoint().Offset(), 3u);
    EXPECT_EQ(first.CheckpointAt(1).Offset(), 1u);
    EXPECT_EQ(first.CheckpointAt(1).PartitionId(), 0u);
    EXPECT_THROW((void)first.CheckpointAt(kBatchCount), iggy::IggyException);

    const auto continuation = first.Continuation();
    EXPECT_EQ(continuation.Kind(), "offset");
    EXPECT_EQ(continuation.Value(), 4u);
    const auto second = client.PollMessages(consumer, stream, topic, 0, continuation, options);
    EXPECT_EQ(offsets_of(second), (std::vector<std::uint64_t>{4, 5, 6, 7}));

    const auto empty =
        client.PollMessages(consumer, stream, topic, 0, iggy::PollingStrategy::Offset(kMessagesCount), options);
    EXPECT_TRUE(empty.Messages().empty());
    EXPECT_THROW((void)empty.Checkpoint(), iggy::IggyException);
}

TEST_F(E2E_PartitionReader, PollMessagesRefusesAutoCommit) {
    RecordProperty("description", "A one-shot poll refuses the auto commit policy, which only a reader runs.");
    auto client       = GetLoggedInHighLevelClient();
    const auto stream = CreateTopicWithMessages(1);

    try {
        (void)client.PollMessages(iggy::Consumer::Single(iggy::Identifier::Numeric(1)), stream,
                                  iggy::Identifier::Numeric(0), 0, iggy::PollingStrategy::Offset(0),
                                  iggy::PollOptions().SetAutoCommit(iggy::AutoCommit()));
        FAIL() << "a one-shot poll must refuse CommitPolicy::Auto";
    } catch (const iggy::IggyException &error) {
        EXPECT_EQ(error.Kind(), "invalid_configuration");
    }
}

TEST_F(E2E_PartitionReader, ReaderReadsEveryMessageAndCommitStoresTheOffset) {
    RecordProperty("description",
                   "Reads every message of one partition with a reader, commits the last checkpoint and reads the "
                   "stored offset back. Every call but Close throws after Close.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(2));
    const auto stream   = CreateTopicWithMessages(kMessagesCount);
    const auto topic    = iggy::Identifier::Numeric(0);
    auto reader = client.Reader(consumer, stream, topic, reader_options(iggy::PollOptions().SetCount(kBatchCount)));
    EXPECT_EQ(reader.Partitions(), (std::vector<std::uint32_t>{0}));

    std::vector<std::uint64_t> offsets;
    std::optional<iggy::Checkpoint> last;
    while (offsets.size() < kMessagesCount) {
        auto batch = reader.Next(kReadTimeout);
        ASSERT_TRUE(batch.has_value()) << "the reader must deliver every message";
        EXPECT_EQ(batch->PartitionId(), 0u);
        for (const auto offset : offsets_of(*batch)) {
            offsets.push_back(offset);
        }
        last.emplace(batch->Checkpoint());
    }
    EXPECT_EQ(offsets, (std::vector<std::uint64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
    EXPECT_FALSE(reader.Next(kIdleReadTimeout).has_value());

    reader.Commit(*last);
    EXPECT_EQ(client.GetConsumerOffset(consumer, stream, topic, 0).value().StoredOffset(), kMessagesCount - 1);

    reader.Close();
    reader.Close();
    EXPECT_THROW((void)reader.Next(kIdleReadTimeout), iggy::IggyException);
    EXPECT_THROW(reader.Commit(*last), iggy::IggyException);
}

TEST_F(E2E_PartitionReader, SeekReadsThePartitionAgain) {
    RecordProperty("description",
                   "Seeks a partition back to its first message, then to the continuation of a batch, and reads from "
                   "each new start.");
    auto client       = GetLoggedInHighLevelClient();
    const auto stream = CreateTopicWithMessages(kMessagesCount);
    auto reader =
        client.Reader(iggy::Consumer::Single(iggy::Identifier::Numeric(3)), stream, iggy::Identifier::Numeric(0),
                      reader_options(iggy::PollOptions().SetCount(kBatchCount)));

    auto first = reader.Next(kReadTimeout);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(offsets_of(*first), (std::vector<std::uint64_t>{0, 1, 2, 3}));

    reader.Seek(0, iggy::PollingStrategy::First());
    auto again = reader.Next(kReadTimeout);
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(offsets_of(*again), (std::vector<std::uint64_t>{0, 1, 2, 3}));

    reader.Seek(0, again->Continuation());
    auto next = reader.Next(kReadTimeout);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(offsets_of(*next), (std::vector<std::uint64_t>{4, 5, 6, 7}));
    reader.Close();
}

TEST_F(E2E_PartitionReader, CommitIsRefusedWhenTheServerCommitsOnRead) {
    RecordProperty("description", "A reader with the on read policy refuses a commit, and Mark needs auto commit.");
    auto client       = GetLoggedInHighLevelClient();
    const auto stream = CreateTopicWithMessages(kMessagesCount);
    auto reader =
        client.Reader(iggy::Consumer::Single(iggy::Identifier::Numeric(4)), stream, iggy::Identifier::Numeric(0),
                      reader_options(iggy::PollOptions().SetCount(kBatchCount).SetCommit(iggy::CommitPolicy::OnRead)));

    auto batch = reader.Next(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    EXPECT_THROW(reader.Commit(batch->Checkpoint()), iggy::IggyException);
    EXPECT_THROW(reader.Mark(batch->Checkpoint()), iggy::IggyException);
    reader.Close();
}

TEST_F(E2E_PartitionReader, OnReadCloseMovesTheOffsetBackAndASecondSessionResumesAfterIt) {
    RecordProperty("description",
                   "A reader with the on read policy that delivered one batch of a prefetched partition moves the "
                   "stored offset back to that batch in Close, and a reader of another session resumes after it.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(9));
    const auto stream   = CreateTopicWithMessages(kMessagesCount);
    const auto topic    = iggy::Identifier::Numeric(0);
    const auto on_read  = iggy::PollOptions().SetCount(kBatchCount).SetCommit(iggy::CommitPolicy::OnRead);
    auto reader         = client.Reader(consumer, stream, topic, reader_options(on_read));

    const auto batch = reader.Next(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(offsets_of(*batch), (std::vector<std::uint64_t>{0, 1, 2, 3}));
    reader.Close();
    EXPECT_EQ(client.GetConsumerOffset(consumer, stream, topic, 0).value().StoredOffset(), kBatchCount - 1);

    auto second_session = GetLoggedInHighLevelClient();
    auto resumed        = second_session.Reader(consumer, stream, topic,
                                                iggy::ReaderOptions().SetPartitions({0}).SetPollOptions(on_read));
    const auto next     = resumed.Next(kReadTimeout);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(offsets_of(*next), (std::vector<std::uint64_t>{4, 5, 6, 7}));
    resumed.Close();
}

TEST_F(E2E_PartitionReader, OnReadTimeoutStopsFurtherReadsUntilTheNextCall) {
    RecordProperty("description",
                   "With CommitPolicy::OnRead, a Next() timeout (non-zero or zero) cancels parked committing reads "
                   "and stores no offset for later messages until the next Next() call.");
    auto client                  = GetLoggedInHighLevelClient();
    const auto stream            = CreateTopicWithMessages(0);
    const auto topic             = iggy::Identifier::Numeric(0);
    const std::string group_name = GetRandomName();
    client.CreateConsumerGroup(stream, topic, group_name);
    const auto group   = iggy::Consumer::Group(iggy::Identifier::String(group_name));
    const auto on_read = iggy::PollOptions().SetCount(kBatchCount).SetCommit(iggy::CommitPolicy::OnRead);

    auto reader = client.Reader(group, stream, topic, iggy::ReaderOptions().SetPollOptions(on_read));
    EXPECT_FALSE(reader.Next(kIdleReadTimeout).has_value());
    EXPECT_FALSE(reader.Next(std::chrono::microseconds(0)).has_value());

    SendMessages(kBatchCount);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    EXPECT_FALSE(client.GetConsumerOffset(group, stream, topic, 0).has_value());

    const auto batch = reader.Next(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(offsets_of(*batch), (std::vector<std::uint64_t>{0, 1, 2, 3}));
    reader.Close();

    const std::string consumer_group_name = GetRandomName();
    const auto consumer_group             = iggy::Consumer::Group(iggy::Identifier::String(consumer_group_name));
    auto consumer =
        client.GroupConsumer(consumer_group_name, stream, topic, iggy::ConsumerOptions().SetPollOptions(on_read));
    // Consume the existing 4 messages so the partition is caught up and empty.
    for (std::uint32_t index = 0; index < kBatchCount; ++index) {
        ASSERT_TRUE(consumer.Next(kReadTimeout).has_value());
    }
    EXPECT_FALSE(consumer.Next(kIdleReadTimeout).has_value());
    EXPECT_FALSE(consumer.Next(std::chrono::microseconds(0)).has_value());

    SendMessages(kBatchCount);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    EXPECT_EQ(client.GetConsumerOffset(consumer_group, stream, topic, 0).value().StoredOffset(), kBatchCount - 1);

    const auto next = consumer.Next(kReadTimeout);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(next->Message().Offset(), kBatchCount);
    consumer.Close();
}

TEST_F(E2E_PartitionReader, ConcurrentCloseOfGroupReaderAndConsumerWaitsForGroupLeave) {
    RecordProperty("description",
                   "Two threads calling Close() concurrently on a live group reader and on a live group consumer "
                   "that consumed only one message from a larger batch both wait until offsets are rewound and the "
                   "member has left its consumer group.");
    auto client        = GetLoggedInHighLevelClient();
    auto observer1     = GetLoggedInHighLevelClient();
    auto observer2     = GetLoggedInHighLevelClient();
    const auto stream  = CreateTopicWithMessages(kMessagesCount);
    const auto topic   = iggy::Identifier::Numeric(0);
    const auto on_read = iggy::PollOptions().SetCount(kBatchCount).SetCommit(iggy::CommitPolicy::OnRead);

    // 1. Live group reader.
    {
        const std::string group_name = GetRandomName();
        client.CreateConsumerGroup(stream, topic, group_name);
        const auto group = iggy::Consumer::Group(iggy::Identifier::String(group_name));
        auto reader      = client.Reader(group, stream, topic, iggy::ReaderOptions().SetPollOptions(on_read));
        const auto batch = reader.Next(kReadTimeout);
        ASSERT_TRUE(batch.has_value());
        ASSERT_EQ(
            observer1.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(), 1u);

        std::atomic<bool> start{false};
        std::atomic<std::uint32_t> members_seen_by_t1{99};
        std::atomic<std::uint32_t> members_seen_by_t2{99};
        std::thread t1([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            reader.Close();
            members_seen_by_t1.store(
                observer1.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(),
                std::memory_order_release);
        });
        std::thread t2([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            reader.Close();
            members_seen_by_t2.store(
                observer2.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(),
                std::memory_order_release);
        });
        start.store(true, std::memory_order_release);
        t1.join();
        t2.join();

        EXPECT_EQ(members_seen_by_t1.load(), 0u);
        EXPECT_EQ(members_seen_by_t2.load(), 0u);
        EXPECT_EQ(observer1.GetConsumerOffset(group, stream, topic, 0).value().StoredOffset(), kBatchCount - 1);
    }

    // 2. Live group consumer that delivered only one message from a 4-message OnRead batch (must rewind to 0 before
    // leaving its group).
    {
        const std::string group_name = GetRandomName();
        const auto group             = iggy::Consumer::Group(iggy::Identifier::String(group_name));
        auto consumer =
            client.GroupConsumer(group_name, stream, topic, iggy::ConsumerOptions().SetPollOptions(on_read));
        const auto first = consumer.Next(kReadTimeout);
        ASSERT_TRUE(first.has_value());
        EXPECT_EQ(first->Message().Offset(), 0u);
        ASSERT_EQ(
            observer1.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(), 1u);

        std::atomic<bool> start{false};
        std::atomic<std::uint32_t> members_seen_by_t1{99};
        std::atomic<std::uint32_t> members_seen_by_t2{99};
        std::atomic<std::uint64_t> offset_seen_by_t1{99};
        std::atomic<std::uint64_t> offset_seen_by_t2{99};
        std::thread t1([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            consumer.Close();
            members_seen_by_t1.store(
                observer1.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(),
                std::memory_order_release);
            offset_seen_by_t1.store(observer1.GetConsumerOffset(group, stream, topic, 0).value().StoredOffset(),
                                    std::memory_order_release);
        });
        std::thread t2([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            consumer.Close();
            members_seen_by_t2.store(
                observer2.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(),
                std::memory_order_release);
            offset_seen_by_t2.store(observer2.GetConsumerOffset(group, stream, topic, 0).value().StoredOffset(),
                                    std::memory_order_release);
        });
        start.store(true, std::memory_order_release);
        t1.join();
        t2.join();

        EXPECT_EQ(members_seen_by_t1.load(), 0u);
        EXPECT_EQ(members_seen_by_t2.load(), 0u);
        EXPECT_EQ(offset_seen_by_t1.load(), 0u);
        EXPECT_EQ(offset_seen_by_t2.load(), 0u);
    }
}

TEST_F(E2E_PartitionReader, CommitAndSeekDoNotWaitForLongNextTimeout) {
    RecordProperty("description",
                   "Commit(), Seek() and Close() do not block behind a long-running Next() waiting on an empty "
                   "partition.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(11));
    const auto stream   = CreateTopicWithMessages(1);
    const auto topic    = iggy::Identifier::Numeric(0);
    auto reader         = client.Reader(consumer, stream, topic, reader_options(iggy::PollOptions().SetCount(1)));

    const auto batch = reader.Next(kReadTimeout);
    ASSERT_TRUE(batch.has_value());

    std::thread waiter([&] {
        try {
            (void)reader.Next(std::chrono::seconds(15));
        } catch (const iggy::IggyException &) {
            // Expected once Close() terminates the reader while Next() is waiting.
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    const auto commit_start = std::chrono::steady_clock::now();
    reader.Commit(batch->Checkpoint());
    EXPECT_LT(std::chrono::steady_clock::now() - commit_start, std::chrono::seconds(2));

    const auto seek_start = std::chrono::steady_clock::now();
    reader.Seek(0, iggy::PollingStrategy::Offset(1));
    EXPECT_LT(std::chrono::steady_clock::now() - seek_start, std::chrono::seconds(2));

    const auto close_start = std::chrono::steady_clock::now();
    reader.Close();
    EXPECT_LT(std::chrono::steady_clock::now() - close_start, std::chrono::seconds(2));
    waiter.join();
}

TEST_F(E2E_PartitionReader, AutoCommitStoresTheMarkedPositionWhenTheReaderCloses) {
    RecordProperty("description",
                   "Under auto commit after marked, Close stores the latest marked checkpoint and nothing past it.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(5));
    const auto stream   = CreateTopicWithMessages(kMessagesCount);
    const auto topic    = iggy::Identifier::Numeric(0);
    const auto options =
        iggy::PollOptions()
            .SetCount(kBatchCount)
            .SetAutoCommit(iggy::AutoCommit().SetEvery(std::nullopt).SetAfter(iggy::CommitAfter::Marked));
    auto reader = client.Reader(consumer, stream, topic, reader_options(options));

    auto batch = reader.Next(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    reader.Mark(batch->CheckpointAt(1));
    reader.Close();

    EXPECT_EQ(client.GetConsumerOffset(consumer, stream, topic, 0).value().StoredOffset(), 1u);
}

TEST_F(E2E_PartitionReader, ConsumerGroupReaderReadsItsAssignment) {
    RecordProperty("description",
                   "A consumer group reader joins in Reader, reads the assigned partition and leaves in Close.");
    auto client                  = GetLoggedInHighLevelClient();
    const auto stream            = CreateTopicWithMessages(kMessagesCount);
    const auto topic             = iggy::Identifier::Numeric(0);
    const std::string group_name = GetRandomName();
    client.CreateConsumerGroup(stream, topic, group_name);
    const auto consumer = iggy::Consumer::Group(iggy::Identifier::String(group_name));

    auto reader = client.Reader(consumer, stream, topic,
                                iggy::ReaderOptions()
                                    .SetStart(iggy::PollingStrategy::Offset(0))
                                    .SetPollOptions(iggy::PollOptions().SetCount(kMessagesCount)));
    auto batch  = reader.Next(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(batch->Messages().size(), kMessagesCount);
    // The assignment arrives with the reads, so it is checked after the first batch.
    EXPECT_EQ(reader.Partitions(), (std::vector<std::uint32_t>{0}));
    reader.Commit(batch->Checkpoint());
    reader.Close();

    EXPECT_EQ(client.GetConsumerOffset(consumer, stream, topic, 0).value().StoredOffset(), kMessagesCount - 1);
    EXPECT_EQ(client.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(), 0u);
}

TEST_F(E2E_PartitionReader, PendingPollReturnsTheBatchOfAParkedPollWhenAMessageArrives) {
    RecordProperty("description",
                   "A deferred poll started in the background stays parked on an empty partition and returns the "
                   "message that arrives. A second wait is refused.");
    auto client       = GetLoggedInHighLevelClient();
    const auto stream = CreateTopicWithMessages(0);
    auto poll         = client.StartPollMessages(iggy::Consumer::Single(iggy::Identifier::Numeric(6)), stream,
                                                 iggy::Identifier::Numeric(0), 0, iggy::PollingStrategy::Offset(0),
                                                 iggy::PollOptions().SetMaxWait(kReadTimeout));

    EXPECT_FALSE(poll.Wait(kIdleReadTimeout).has_value());
    SendMessages(1);
    const auto batch = poll.Wait(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(offsets_of(*batch), (std::vector<std::uint64_t>{0}));
    EXPECT_THROW((void)poll.Wait(kIdleReadTimeout), iggy::IggyException);
}

TEST_F(E2E_PartitionReader, CancelledPollThatCommitsOnReadStoresNoOffset) {
    RecordProperty("description",
                   "A parked deferred poll with the on read policy that is cancelled before it answers stores no "
                   "offset, and a wait after the cancel is refused.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(7));
    const auto stream   = CreateTopicWithMessages(1);
    const auto topic    = iggy::Identifier::Numeric(0);
    auto poll           = client.StartPollMessages(
        consumer, stream, topic, 0, iggy::PollingStrategy::Next(),
        iggy::PollOptions().SetMinCount(2).SetMaxWait(std::chrono::seconds(1)).SetCommit(iggy::CommitPolicy::OnRead));

    EXPECT_FALSE(poll.Wait(kIdleReadTimeout).has_value());
    poll.Cancel();
    poll.Cancel();
    EXPECT_THROW((void)poll.Wait(kIdleReadTimeout), iggy::IggyException);

    // Past the max wait, after which an uncancelled poll would have stored its offset.
    std::this_thread::sleep_for(std::chrono::seconds(2));
    EXPECT_FALSE(client.GetConsumerOffset(consumer, stream, topic, 0).has_value());
}

TEST_F(E2E_PartitionReader, CancelledPollThatAlreadyAnsweredStillReturnsItsBatchOnWait) {
    RecordProperty("description",
                   "Cancelling a CommitPolicy::OnRead background poll after the server has already answered keeps "
                   "its batch for one subsequent Wait() instead of skipping the committed messages.");
    auto client         = GetLoggedInHighLevelClient();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(12));
    const auto stream   = CreateTopicWithMessages(kBatchCount);
    const auto topic    = iggy::Identifier::Numeric(0);
    auto poll           = client.StartPollMessages(
        consumer, stream, topic, 0, iggy::PollingStrategy::Next(),
        iggy::PollOptions().SetCount(kBatchCount).SetMaxWait(kReadTimeout).SetCommit(iggy::CommitPolicy::OnRead));

    // Wait until the server has stored the offset, proving the poll answered.
    const auto deadline = std::chrono::steady_clock::now() + kReadTimeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (const auto offset = client.GetConsumerOffset(consumer, stream, topic, 0);
            offset.has_value() && offset->StoredOffset() == kBatchCount - 1) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_EQ(client.GetConsumerOffset(consumer, stream, topic, 0).value().StoredOffset(), kBatchCount - 1);

    poll.Cancel();
    poll.Cancel();
    const auto batch = poll.Wait(kReadTimeout);
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(offsets_of(*batch), (std::vector<std::uint64_t>{0, 1, 2, 3}));
    EXPECT_THROW((void)poll.Wait(kIdleReadTimeout), iggy::IggyException);
}

TEST_F(E2E_PartitionReader, CommittingPollLostByADisconnectBlocksItsPartitionUntilAbandoned) {
    RecordProperty("description",
                   "A disconnect while a poll with the on read policy waits fails it with fetch_progress_uncertain "
                   "(14010). After Connect signs in again, a committing poll of the partition fails with "
                   "partition_lane_blocked (14009), naming the partition and the operation, until AbandonOperation.");
    constexpr std::uint32_t fetch_progress_uncertain_code = 14010;
    constexpr std::uint32_t partition_lane_blocked_code   = 14009;
    auto client = iggy::IggyBlockingClient::Builder().WithAutoLogin("iggy", "iggy").Build();
    client.Connect();
    const auto consumer = iggy::Consumer::Single(iggy::Identifier::Numeric(10));
    const auto stream   = CreateTopicWithMessages(0);
    const auto topic    = iggy::Identifier::Numeric(0);
    const auto on_read  = iggy::PollOptions().SetCount(1).SetCommit(iggy::CommitPolicy::OnRead);

    // A read that waits for nothing routes the partition, so the committing poll leaves at once.
    (void)client.PollMessages(consumer, stream, topic, 0, iggy::PollingStrategy::Offset(0), iggy::PollOptions());
    auto poll = client.StartPollMessages(consumer, stream, topic, 0, iggy::PollingStrategy::Next(),
                                         iggy::PollOptions(on_read).SetMaxWait(kReadTimeout));
    ASSERT_FALSE(poll.Wait(kIdleReadTimeout).has_value()) << "the poll must wait on the server";
    client.Disconnect();

    std::optional<std::uint64_t> lost;
    try {
        (void)poll.Wait(kReadTimeout);
        FAIL() << "the poll must fail as uncertain";
    } catch (const iggy::IggyException &error) {
        EXPECT_EQ(error.Code(), fetch_progress_uncertain_code) << error.what();
        EXPECT_EQ(error.Kind(), "fetch_progress_uncertain");
        lost = error.OperationId();
    }
    ASSERT_TRUE(lost.has_value());

    client.Connect();
    try {
        (void)client.PollMessages(consumer, stream, topic, 0, iggy::PollingStrategy::Next(), on_read);
        FAIL() << "the partition must refuse a committing poll until the abandon";
    } catch (const iggy::IggyException &error) {
        EXPECT_EQ(error.Code(), partition_lane_blocked_code) << error.what();
        EXPECT_EQ(error.Kind(), "partition_lane_blocked");
        EXPECT_EQ(error.BlockedPartitionId(), 0u);
        EXPECT_EQ(error.OperationId(), lost);
    }

    client.AbandonOperation(*lost);
    SendMessages(1);
    const auto after = client.PollMessages(consumer, stream, topic, 0, iggy::PollingStrategy::Next(), on_read);
    EXPECT_EQ(offsets_of(after), (std::vector<std::uint64_t>{0}));
}

TEST_F(E2E_PartitionReader, StandaloneConsumerHandsOverEveryMessageAndStoresTheLastOneOnClose) {
    RecordProperty("description",
                   "A standalone consumer under auto commit after processing hands over every message and Close "
                   "stores the last one. Every call but Close throws after Close.");
    auto client            = GetLoggedInHighLevelClient();
    const auto stream      = CreateTopicWithMessages(kMessagesCount);
    const auto topic       = iggy::Identifier::Numeric(0);
    const std::string name = GetRandomName();
    auto consumer          = client.StandaloneConsumer(
        name, stream, topic,
        iggy::ConsumerOptions()
            .SetPartitions({0})
            .SetStart(iggy::PollingStrategy::Offset(0))
            .SetPollOptions(iggy::PollOptions().SetCount(kBatchCount).SetAutoCommit(iggy::AutoCommit())));

    std::vector<std::uint64_t> offsets;
    while (offsets.size() < kMessagesCount) {
        const auto received = consumer.Next(kReadTimeout);
        ASSERT_TRUE(received.has_value()) << "the consumer must hand over every message";
        EXPECT_EQ(received->PartitionId(), 0u);
        EXPECT_EQ(received->Checkpoint().Offset(), received->Message().Offset());
        offsets.push_back(received->Message().Offset());
    }
    EXPECT_EQ(offsets, (std::vector<std::uint64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
    consumer.Close();
    consumer.Close();
    EXPECT_THROW((void)consumer.Next(kIdleReadTimeout), iggy::IggyException);

    EXPECT_EQ(client.GetConsumerOffset(iggy::Consumer::Single(iggy::Identifier::String(name)), stream, topic, 0)
                  .value()
                  .StoredOffset(),
              kMessagesCount - 1);
}

TEST_F(E2E_PartitionReader, GroupConsumerReadsItsAssignmentAndLeavesTheGroupOnClose) {
    RecordProperty("description",
                   "A group consumer creates and joins its group, commits a checkpoint it handed over and leaves the "
                   "group in Close. Mark needs auto commit.");
    auto client                  = GetLoggedInHighLevelClient();
    const auto stream            = CreateTopicWithMessages(kMessagesCount);
    const auto topic             = iggy::Identifier::Numeric(0);
    const std::string group_name = GetRandomName();
    auto consumer                = client.GroupConsumer(group_name, stream, topic,
                                                        iggy::ConsumerOptions().SetStart(iggy::PollingStrategy::Offset(0)));
    EXPECT_EQ(client.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(), 1u);

    std::optional<iggy::ReceivedMessage> last;
    for (std::uint32_t i = 0; i < kMessagesCount; i++) {
        last = consumer.Next(kReadTimeout);
        ASSERT_TRUE(last.has_value()) << "the consumer must hand over every message";
    }
    EXPECT_EQ(last->Message().Offset(), kMessagesCount - 1);
    EXPECT_THROW(consumer.Mark(last->Checkpoint()), iggy::IggyException);
    consumer.Commit(last->Checkpoint());
    consumer.Close();

    const auto group = iggy::Consumer::Group(iggy::Identifier::String(group_name));
    EXPECT_EQ(client.GetConsumerOffset(group, stream, topic, 0).value().StoredOffset(), kMessagesCount - 1);
    EXPECT_EQ(client.GetConsumerGroup(stream, topic, iggy::Identifier::String(group_name)).value().MembersCount(), 0u);
}

TEST_F(E2E_PartitionReader, GeoGroupConsumerRefusesATopicThatIsNotAGeoTopic) {
    RecordProperty("description",
                   "A geo consumer refuses an ordinary topic with invalid_configuration and creates no group on it.");
    auto client       = GetLoggedInHighLevelClient();
    const auto stream = CreateTopicWithMessages(kMessagesCount);
    const auto topic  = iggy::Identifier::Numeric(0);

    try {
        auto consumer = client.GeoGroupConsumer(GetRandomName(), stream, topic);
        FAIL() << "a topic that is not a geo topic must be refused";
    } catch (const iggy::IggyException &error) {
        EXPECT_EQ(error.Code(), 2u);
        EXPECT_EQ(error.Kind(), "invalid_configuration");
    }
    EXPECT_TRUE(client.GetConsumerGroups(stream, topic).empty());
}

TEST_F(E2E_PartitionReader, GroupConsumerWithoutGroupCreationJoinsOnlyAGroupThatExists) {
    RecordProperty("description",
                   "A group consumer that does not create its group fails with consumer_group_name_not_found (5003) "
                   "for a missing group and creates none. It joins a group that exists.");
    auto client                  = GetLoggedInHighLevelClient();
    const auto stream            = CreateTopicWithMessages(kMessagesCount);
    const auto topic             = iggy::Identifier::Numeric(0);
    const std::string group_name = GetRandomName();
    const auto group             = iggy::Identifier::String(group_name);
    const auto options = iggy::ConsumerOptions().SetStart(iggy::PollingStrategy::Offset(0)).SetCreateGroup(false);

    try {
        auto consumer = client.GroupConsumer(group_name, stream, topic, options);
        consumer.Close();
        ADD_FAILURE() << "a group consumer without group creation must refuse a missing group";
    } catch (const iggy::IggyException &error) {
        constexpr std::uint32_t consumer_group_name_not_found_code = 5003;
        EXPECT_EQ(error.Code(), consumer_group_name_not_found_code) << error.what();
    }
    EXPECT_FALSE(client.GetConsumerGroup(stream, topic, group).has_value());

    client.CreateConsumerGroup(stream, topic, group_name);
    auto consumer = client.GroupConsumer(group_name, stream, topic, options);
    EXPECT_EQ(client.GetConsumerGroup(stream, topic, group).value().MembersCount(), 1u);
    const auto received = consumer.Next(kReadTimeout);
    ASSERT_TRUE(received.has_value()) << "the consumer must read the group's assignment";
    EXPECT_EQ(received->Message().Offset(), 0u);
    consumer.Close();
}

TEST_F(E2E_PartitionReader, ConsumerSeeksToAContinuationAndRefusesAnotherPartition) {
    auto client       = GetLoggedInHighLevelClient();
    const auto stream = CreateTopicWithMessages(kMessagesCount);
    const auto topic  = iggy::Identifier::Numeric(0);
    const auto batch  = client.PollMessages(iggy::Consumer::Single(iggy::Identifier::Numeric(8)), stream, topic, 0,
                                            iggy::PollingStrategy::Offset(0), iggy::PollOptions().SetCount(2));
    const auto continuation = batch.Continuation();
    auto consumer           = client.StandaloneConsumer(
        GetRandomName(), stream, topic,
        iggy::ConsumerOptions().SetPartitions({0}).SetStart(iggy::PollingStrategy::Offset(0)));

    consumer.Seek(0, continuation);
    const auto received = consumer.Next(kReadTimeout);
    ASSERT_TRUE(received.has_value());
    EXPECT_EQ(received->Message().Offset(), 2u);
    EXPECT_THROW(consumer.Seek(1, continuation), iggy::IggyException);
    consumer.Close();
}
