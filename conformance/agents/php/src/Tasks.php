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

use Iggy\Consumer;
use Iggy\MessageIterator;
use Iggy\PartitionReader;
use Iggy\PendingPoll;
use Iggy\PolledMessages;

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

    /** Tells the call that the agent closed `$entity`. Only a read of a consumer has work here. */
    public function closed(object $entity): void
    {
    }

    /** Keeps what the call read, once the agent answered with it. Only a poll has work here. */
    public function keep(): void
    {
    }

    /** The canonical result once the call ended, or null while it runs. */
    abstract protected function result(): ?array;
}

/**
 * A poll on the SDK runtime. A binary committing poll can outlive cancel(). Its batch
 * becomes the last poll of its client only when the agent answers with it: at once for a call,
 * and at the await for a started call. A cancel that aborted the request leaves wait() throwing
 * "the poll already ended", while a poll that had already finished keeps its result for wait().
 */
final class BackgroundPoll extends Call
{
    private ?PolledMessages $polled = null;

    /** @param \Closure(PolledMessages): void $keep keeps the SDK result for the checkpoints of later calls */
    public function __construct(private readonly PendingPoll $pending, private readonly \Closure $keep)
    {
    }

    public function cancel(): void
    {
        $this->pending->cancel();
    }

    public function keep(): void
    {
        if ($this->polled !== null) {
            ($this->keep)($this->polled);
        }
    }

    protected function result(): ?array
    {
        $this->polled = $this->pending->wait(0);

        return $this->polled === null ? null : polled_messages($this->polled);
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
    private readonly MessageIterator $messages;
    private bool $isClosed = false;

    public function __construct(private readonly Consumer $consumer)
    {
        $this->messages = $consumer->iterMessages(0);
    }

    /**
     * The iterator of a closed consumer ends without a message, as an idle one does, so the
     * read ends here, as a consumer stream that ends does in the Rust agent.
     */
    public function closed(object $entity): void
    {
        $this->isClosed = $this->isClosed || $entity === $this->consumer;
    }

    protected function result(): ?array
    {
        if ($this->isClosed) {
            throw new Failure('the consumer stream ended');
        }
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

    public function closed(object $entity): void
    {
        $this->call?->closed($entity);
    }

    public function keep(): void
    {
        $this->call?->keep();
    }
}
