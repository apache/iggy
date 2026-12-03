<?php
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

declare(strict_types=1);

namespace Iggy\Conformance;

use Iggy\MessageIterator;
use Iggy\PartitionReader;
use Iggy\PendingPoll;

/**
 * A call that ends later. PHP runs one thing at a time, so the agent asks each such call for its
 * answer between two requests instead of blocking on it.
 */
abstract class Call
{
    /** The answer once the call ended, or null while it runs. It never waits. */
    public function poll(): ?Reply
    {
        try {
            $result = $this->result();

            return $result === null ? null : Reply::result($result);
        } catch (\Throwable $thrown) {
            return Reply::thrown($thrown);
        }
    }

    /** A reader and a consumer keep what comes after the cancel, so only a poll has work here. */
    public function cancel(): void
    {
    }

    /** The canonical result once the call ended, or null while it runs. */
    abstract protected function result(): ?array;
}

/** A poll on the runtime of the SDK, which drops the request on a cancel. */
final class BackgroundPoll extends Call
{
    public function __construct(private readonly PendingPoll $pending)
    {
    }

    public function cancel(): void
    {
        $this->pending->cancel();
    }

    protected function result(): ?array
    {
        $polled = $this->pending->wait(0);

        return $polled === null ? null : polled_messages($polled);
    }
}

/** The next batch of a reader. */
final class ReaderNext extends Call
{
    public function __construct(private readonly PartitionReader $reader)
    {
    }

    protected function result(): ?array
    {
        $polled = $this->reader->next(0);

        return $polled === null ? null : polled_messages($polled);
    }
}

/** The next message of a consumer, from an iterator with an idle timeout of 0. */
final class ConsumerNext extends Call
{
    public function __construct(private readonly MessageIterator $messages)
    {
    }

    protected function result(): ?array
    {
        $this->messages->next();
        $message = $this->messages->current();

        return $message === null ? null : received_message($message);
    }
}

/** A started call. It keeps its answer for the await, with the time from its start to its end. */
final class Task
{
    /**
     * @param int $startedAt the hrtime() of the start in nanoseconds
     * @param ?Reply $answer the answer of a call that could not start
     */
    public function __construct(
        private readonly ?Call $call,
        private readonly int $startedAt,
        private ?Reply $answer = null,
    ) {
    }

    public function poll(): ?Reply
    {
        return $this->answer ??= $this->call->poll()?->after(
            intdiv(hrtime(true) - $this->startedAt, NANOS_PER_MILLISECOND),
        );
    }

    public function cancel(): void
    {
        $this->call?->cancel();
    }
}
