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

#include "iggy.hpp"

namespace iggy {

using detail::RethrowAsIggyException;

namespace {

std::optional<CommitEvery> CommitEveryFromFfi(const ffi::PollOptions &options) {
    if (!options.has_auto_every) {
        return std::nullopt;
    }
    switch (options.auto_every) {
        case ffi::CommitEvery::Message:
            return CommitEvery::Message();
        case ffi::CommitEvery::Messages:
            return CommitEvery::Messages(options.auto_every_messages);
        case ffi::CommitEvery::Batch:
            return CommitEvery::Batch();
    }
    return std::nullopt;
}

AutoCommit AutoCommitFromFfi(const ffi::PollOptions &options) {
    AutoCommit auto_commit;
    auto_commit.SetInterval(options.has_auto_interval
                                ? std::optional(std::chrono::microseconds(options.auto_interval_micros))
                                : std::nullopt);
    auto_commit.SetEvery(CommitEveryFromFfi(options));
    auto_commit.SetAfter(static_cast<CommitAfter>(options.auto_after));
    return auto_commit;
}

ffi::PollingStrategy ToFfiStrategy(const PollingStrategy &strategy) {
    const auto kind = strategy.Kind();
    return ffi::PollingStrategy{rust::String(kind.data(), kind.size()), strategy.Value()};
}

}  // namespace

AutoCommit::AutoCommit() {
    const auto defaults = ffi::default_poll_options();
    if (defaults.has_auto_interval) {
        interval_ = std::chrono::microseconds(defaults.auto_interval_micros);
    }
    every_ = CommitEveryFromFfi(defaults);
    after_ = static_cast<CommitAfter>(defaults.auto_after);
}

PollOptions::PollOptions() : options_(ffi::default_poll_options()) {}

AutoCommit PollOptions::AutoCommitSettings() const {
    return AutoCommitFromFfi(options_);
}

PollOptions &PollOptions::SetAutoCommit(const AutoCommit &auto_commit) {
    const auto interval        = auto_commit.Interval();
    const auto &every          = auto_commit.Every();
    options_.commit            = ffi::CommitPolicy::Auto;
    options_.has_auto_interval = interval.has_value();
    options_.auto_interval_micros =
        interval && interval->count() > 0 ? static_cast<std::uint64_t>(interval->count()) : 0;
    options_.has_auto_every      = every.has_value();
    options_.auto_every          = every ? static_cast<ffi::CommitEvery>(every->GetKind()) : ffi::CommitEvery::Message;
    options_.auto_every_messages = every ? every->Count() : 0;
    options_.auto_after          = static_cast<ffi::CommitAfter>(auto_commit.After());
    return *this;
}

PolledMessages::PolledMessages(rust::Box<ffi::PolledBatch> batch)
    : partition_id_(batch->partition_id()),
      current_offset_(batch->current_offset()),
      batch_(std::make_shared<rust::Box<ffi::PolledBatch>>(std::move(batch))) {
    const auto &handle = **batch_;
    const auto count   = handle.len();
    messages_.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        const auto header = handle.message_header(i);
        rust::Vec<ffi::HeaderEntry> user_headers;
        if (header.user_headers_length > 0) {
            user_headers = handle.message_user_headers(i);
        }
        messages_.push_back(
            IggyMessagePolled::FromHeaderSlice(header, batch_, handle.message_payload(i), std::move(user_headers)));
    }
}

::iggy::Checkpoint PolledMessages::Checkpoint() const {
    return ::iggy::Checkpoint(RethrowAsIggyException([this] { return (*batch_)->checkpoint(); }));
}

::iggy::Checkpoint PolledMessages::CheckpointAt(std::size_t index) const {
    return ::iggy::Checkpoint(RethrowAsIggyException([this, index] { return (*batch_)->checkpoint_at(index); }));
}

::iggy::Continuation PolledMessages::Continuation() const {
    return ::iggy::Continuation((*batch_)->continuation());
}

ReadException::ReadException(const std::string &message, ffi::ReadErrorInfo &error)
    : IggyException(message, error.error), lasting_refusal_(error.lasting_refusal), revoked_(error.revoked) {
    if (error.has_partition_id) {
        partition_id_ = error.partition_id;
    }
    if (!error.skip.empty()) {
        skip_ = std::shared_ptr<const ::iggy::Continuation>(new ::iggy::Continuation(error.skip[0]->copy()));
    }
    if (error.has_lost) {
        lost_.emplace(error.lost_first, error.lost_last);
    }
    if (error.has_first_missing) {
        first_missing_ = error.first_missing;
    }
}

ffi::ReaderOptions ReaderOptions::ToFfi() const {
    ffi::ReaderOptions options{};
    options.partitions.reserve(partitions_.size());
    for (const auto partition_id : partitions_) {
        options.partitions.push_back(partition_id);
    }
    if (start_) {
        options.has_start = true;
        options.start     = ToFfiStrategy(*start_);
    }
    options.has_poll_options      = poll_options_.has_value();
    options.poll_options          = poll_options_ ? poll_options_->options_ : ffi::default_poll_options();
    options.has_prefetch_bytes    = prefetch_bytes_.has_value();
    options.prefetch_bytes        = prefetch_bytes_.value_or(0);
    options.has_prefetch_messages = prefetch_messages_.has_value();
    options.prefetch_messages     = prefetch_messages_.value_or(0);
    return options;
}

std::optional<PolledMessages> PartitionReader::Next(std::chrono::microseconds timeout) {
    const auto timeout_micros = timeout.count() > 0 ? static_cast<std::uint64_t>(timeout.count()) : 0;
    ffi::ReadErrorInfo error{};
    auto batch = [this, timeout_micros, &error] {
        try {
            return reader_->next(timeout_micros, error);
        } catch (const std::exception &failure) {
            throw ReadException(failure.what(), error);
        }
    }();
    if (!batch->is_present() || batch->len() == 0) {
        return std::nullopt;
    }
    return PolledMessages(std::move(batch));
}

void PartitionReader::Commit(const Checkpoint &checkpoint) {
    RethrowAsIggyException(
        [this, &checkpoint](ffi::ErrorInfo &error_info) { reader_->commit(*checkpoint.inner_, error_info); });
}

void PartitionReader::Mark(const Checkpoint &checkpoint) {
    RethrowAsIggyException(
        [this, &checkpoint](ffi::ErrorInfo &error_info) { reader_->mark(*checkpoint.inner_, error_info); });
}

void PartitionReader::Seek(std::uint32_t partition_id, const PollingStrategy &start) {
    RethrowAsIggyException([this, partition_id, &start](ffi::ErrorInfo &error_info) {
        reader_->seek(partition_id, ToFfiStrategy(start), error_info);
    });
}

void PartitionReader::Seek(std::uint32_t partition_id, const Continuation &continuation) {
    RethrowAsIggyException([this, partition_id, &continuation](ffi::ErrorInfo &error_info) {
        reader_->seek(partition_id, *continuation.inner_, error_info);
    });
}

std::vector<std::uint32_t> PartitionReader::Partitions() const {
    const auto partitions = RethrowAsIggyException([this] { return reader_->partitions(); });
    return std::vector<std::uint32_t>(partitions.begin(), partitions.end());
}

void PartitionReader::Close() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { reader_->close(error_info); });
}

std::optional<PolledMessages> PendingPoll::Wait(std::chrono::microseconds timeout) {
    const auto timeout_micros = timeout.count() > 0 ? static_cast<std::uint64_t>(timeout.count()) : 0;
    auto batch                = RethrowAsIggyException(
        [this, timeout_micros](ffi::ErrorInfo &error_info) { return poll_->wait(timeout_micros, error_info); });
    if (!batch->is_present()) {
        return std::nullopt;
    }
    return PolledMessages(std::move(batch));
}

void PendingPoll::Cancel() {
    poll_->cancel();
}

ReceivedMessage::ReceivedMessage(const ffi::ReceivedMessageInfo &info, rust::Box<ffi::ReceivedMessageHandle> received)
    : partition_id_(info.partition_id),
      current_offset_(info.current_offset),
      message_([&info, &received] {
          auto owner      = std::make_shared<rust::Box<ffi::ReceivedMessageHandle>>(std::move(received));
          const auto &ref = **owner;
          rust::Vec<ffi::HeaderEntry> user_headers;
          if (info.header.user_headers_length > 0) {
              user_headers = ref.user_headers();
          }
          return IggyMessagePolled::FromHeaderSlice(info.header, owner, ref.payload(), std::move(user_headers));
      }()),
      checkpoint_(RethrowAsIggyException([this] {
          const auto *owner = static_cast<const rust::Box<ffi::ReceivedMessageHandle> *>(message_.owner_.get());
          return (*owner)->checkpoint();
      })) {}

ffi::ConsumerOptions ConsumerOptions::ToFfi() const {
    ffi::ConsumerOptions options{};
    options.partitions.reserve(partitions_.size());
    for (const auto partition_id : partitions_) {
        options.partitions.push_back(partition_id);
    }
    if (start_) {
        options.has_start = true;
        options.start     = ToFfiStrategy(*start_);
    }
    options.has_poll_options      = poll_options_.has_value();
    options.poll_options          = poll_options_ ? poll_options_->options_ : ffi::default_poll_options();
    options.has_prefetch_bytes    = prefetch_bytes_.has_value();
    options.prefetch_bytes        = prefetch_bytes_.value_or(0);
    options.has_prefetch_messages = prefetch_messages_.has_value();
    options.prefetch_messages     = prefetch_messages_.value_or(0);
    options.allow_replay          = allow_replay_;
    options.do_not_create_group   = !create_group_;
    return options;
}

std::optional<ReceivedMessage> IggyConsumer::Next(std::chrono::microseconds timeout) {
    const auto timeout_micros = timeout.count() > 0 ? static_cast<std::uint64_t>(timeout.count()) : 0;
    ffi::ReceivedMessageInfo info{};
    ffi::ReadErrorInfo error{};
    auto received = [this, timeout_micros, &info, &error] {
        try {
            return consumer_->next(timeout_micros, info, error);
        } catch (const std::exception &failure) {
            throw ReadException(failure.what(), error);
        }
    }();
    if (!info.present) {
        return std::nullopt;
    }
    return ReceivedMessage(info, std::move(received));
}

void IggyConsumer::Commit(const Checkpoint &checkpoint) {
    RethrowAsIggyException(
        [this, &checkpoint](ffi::ErrorInfo &error_info) { consumer_->commit(*checkpoint.inner_, error_info); });
}

void IggyConsumer::Mark(const Checkpoint &checkpoint) {
    RethrowAsIggyException(
        [this, &checkpoint](ffi::ErrorInfo &error_info) { consumer_->mark(*checkpoint.inner_, error_info); });
}

void IggyConsumer::Seek(std::uint32_t partition_id, const PollingStrategy &start) {
    RethrowAsIggyException([this, partition_id, &start](ffi::ErrorInfo &error_info) {
        consumer_->seek(partition_id, ToFfiStrategy(start), error_info);
    });
}

void IggyConsumer::Seek(std::uint32_t partition_id, const Continuation &continuation) {
    RethrowAsIggyException([this, partition_id, &continuation](ffi::ErrorInfo &error_info) {
        consumer_->seek(partition_id, *continuation.inner_, error_info);
    });
}

void IggyConsumer::Close() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { consumer_->close(error_info); });
}

GeoReadException::GeoReadException(const std::string &message, ffi::GeoReadErrorInfo &error)
    : ReadException(message, error.read) {
    if (!error.origin.empty()) {
        origin_ = std::shared_ptr<const GeoOrigin>(new GeoOrigin(error.origin[0]->copy()));
        stream_ = std::make_shared<const std::string>(error.stream);
    }
}

GeoReceivedMessage::GeoReceivedMessage(rust::Box<ffi::GeoReceivedMessageHandle> received)
    : received_([&received] {
          auto owner              = std::make_shared<rust::Box<ffi::GeoReceivedMessageHandle>>(std::move(received));
          const auto &ref         = **owner;
          const auto partition_id = ref.partition_id();
          const auto cur_offset   = ref.current_offset();
          const auto header       = ref.header();
          rust::Vec<ffi::HeaderEntry> user_headers;
          if (header.user_headers_length > 0) {
              user_headers = ref.user_headers();
          }
          auto msg        = IggyMessagePolled::FromHeaderSlice(header, owner, ref.payload(), std::move(user_headers));
          auto checkpoint = ::iggy::Checkpoint(RethrowAsIggyException([&ref] { return ref.checkpoint(); }));
          return ReceivedMessage(partition_id, cur_offset, std::move(msg), std::move(checkpoint));
      }()),
      origin_(RethrowAsIggyException([this] {
          const auto *owner =
              static_cast<const rust::Box<ffi::GeoReceivedMessageHandle> *>(received_.Message().owner_.get());
          return (*owner)->origin();
      })) {}

ffi::GeoConsumerOptions GeoConsumerOptions::ToFfi() const {
    ffi::GeoConsumerOptions options{};
    switch (sources_) {
        case GeoSources::Both:
            options.sources = ffi::GeoSources::Both;
            break;
        case GeoSources::LocalOnly:
            options.sources = ffi::GeoSources::LocalOnly;
            break;
        case GeoSources::ShadowsOnly:
            options.sources = ffi::GeoSources::ShadowsOnly;
            break;
        default:
            throw IggyException("Invalid geo sources");
    }
    options.has_discovery_interval = discovery_interval_.has_value();
    options.discovery_interval_micros =
        discovery_interval_ ? static_cast<std::uint64_t>(discovery_interval_->count()) : 0;
    return options;
}

std::optional<GeoReceivedMessage> IggyGeoConsumer::Next(std::chrono::microseconds timeout) {
    const auto timeout_micros = timeout.count() > 0 ? static_cast<std::uint64_t>(timeout.count()) : 0;
    ffi::GeoReadErrorInfo error{};
    auto received = [this, timeout_micros, &error] {
        try {
            return consumer_->next(timeout_micros, error);
        } catch (const std::exception &failure) {
            throw GeoReadException(failure.what(), error);
        }
    }();
    if (!received->is_present()) {
        return std::nullopt;
    }
    return GeoReceivedMessage(std::move(received));
}

void IggyGeoConsumer::Commit(const Checkpoint &checkpoint) {
    RethrowAsIggyException(
        [this, &checkpoint](ffi::ErrorInfo &error_info) { consumer_->commit(*checkpoint.inner_, error_info); });
}

void IggyGeoConsumer::Mark(const Checkpoint &checkpoint) {
    RethrowAsIggyException(
        [this, &checkpoint](ffi::ErrorInfo &error_info) { consumer_->mark(*checkpoint.inner_, error_info); });
}

void IggyGeoConsumer::Seek(const GeoOrigin &origin, std::uint32_t partition_id, const PollingStrategy &start) {
    RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        consumer_->seek(*origin.inner_, partition_id, ToFfiStrategy(start), error_info);
    });
}

void IggyGeoConsumer::Seek(const GeoOrigin &origin, std::uint32_t partition_id, const Continuation &continuation) {
    RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        consumer_->seek(*origin.inner_, partition_id, *continuation.inner_, error_info);
    });
}

void IggyGeoConsumer::Close() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { consumer_->close(error_info); });
}

PolledMessages IggyBlockingClient::PollMessages(const Consumer &consumer,
                                                const Identifier &stream,
                                                const Identifier &topic,
                                                const std::uint32_t partition_id,
                                                const PollingStrategy &strategy,
                                                const PollOptions &options) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        return PolledMessages(Handle()->poll_messages(stream.ToFfi(), topic.ToFfi(), partition_id, consumer.ToFfi(),
                                                      ToFfiStrategy(strategy), options.options_, error_info));
    });
}

PolledMessages IggyBlockingClient::PollMessages(const Consumer &consumer,
                                                const Identifier &stream,
                                                const Identifier &topic,
                                                const std::uint32_t partition_id,
                                                const Continuation &continuation,
                                                const PollOptions &options) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        return PolledMessages(Handle()->poll_messages(stream.ToFfi(), topic.ToFfi(), partition_id, consumer.ToFfi(),
                                                      *continuation.inner_, options.options_, error_info));
    });
}

PartitionReader IggyBlockingClient::Reader(const Consumer &consumer,
                                           const Identifier &stream,
                                           const Identifier &topic,
                                           const ReaderOptions &options) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        return PartitionReader(
            Handle()->reader(stream.ToFfi(), topic.ToFfi(), consumer.ToFfi(), options.ToFfi(), error_info));
    });
}

PendingPoll IggyBlockingClient::StartPollMessages(const Consumer &consumer,
                                                  const Identifier &stream,
                                                  const Identifier &topic,
                                                  const std::uint32_t partition_id,
                                                  const PollingStrategy &strategy,
                                                  const PollOptions &options) {
    return RethrowAsIggyException([&] {
        return PendingPoll(Handle()->start_poll_messages(stream.ToFfi(), topic.ToFfi(), partition_id, consumer.ToFfi(),
                                                         ToFfiStrategy(strategy), options.options_));
    });
}

IggyConsumer IggyBlockingClient::StandaloneConsumer(const std::string &name,
                                                    const Identifier &stream,
                                                    const Identifier &topic,
                                                    const ConsumerOptions &options) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        return IggyConsumer(
            Handle()->consumer(name, stream.ToFfi(), topic.ToFfi(), false, options.ToFfi(), error_info));
    });
}

IggyConsumer IggyBlockingClient::GroupConsumer(const std::string &name,
                                               const Identifier &stream,
                                               const Identifier &topic,
                                               const ConsumerOptions &options) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        return IggyConsumer(Handle()->consumer(name, stream.ToFfi(), topic.ToFfi(), true, options.ToFfi(), error_info));
    });
}

IggyGeoConsumer IggyBlockingClient::GeoGroupConsumer(const std::string &name,
                                                     const Identifier &stream,
                                                     const Identifier &topic,
                                                     const GeoConsumerOptions &geo_options,
                                                     const ConsumerOptions &options) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &error_info) {
        return IggyGeoConsumer(Handle()->geo_consumer(name, stream.ToFfi(), topic.ToFfi(), geo_options.ToFfi(),
                                                      options.ToFfi(), error_info));
    });
}

}  // namespace iggy
