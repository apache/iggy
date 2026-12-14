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

use Iggy\Exception\IggyException;
use Iggy\Exception\PendingOperationException;
use Iggy\Exception\ReadException;

/** The SDK lacks a method, an argument value or a transport. */
final class Unsupported extends \RuntimeException
{
}

/** A fault of the agent itself, such as an argument that it cannot read. */
final class Failure extends \RuntimeException
{
}

/** Exactly one of a result, an SDK error, an unsupported call and a failure of the agent. */
final readonly class Reply
{
    private function __construct(private string $field, private mixed $value, private ?int $elapsedMs = null)
    {
    }

    public static function result(mixed $value): self
    {
        return new self('result', $value);
    }

    public static function failure(string $reason): self
    {
        return new self('failure', $reason);
    }

    /** The answer for whatever a call threw. */
    public static function thrown(\Throwable $thrown): self
    {
        return match (true) {
            $thrown instanceof Unsupported => new self('unsupported', $thrown->getMessage()),
            $thrown instanceof Failure => self::failure($thrown->getMessage()),
            $thrown instanceof IggyException => new self('error', sdk_error($thrown)),
            default => self::failure($thrown::class . ": {$thrown->getMessage()}"),
        };
    }

    /** The answer of a task, with the milliseconds from its start to its end. */
    public function after(int $elapsedMs): self
    {
        return new self($this->field, $this->value, $elapsedMs);
    }

    /** The JSON line that answers the request `$id`. */
    public function line(int $id): string
    {
        $elapsed = $this->elapsedMs === null ? [] : ['elapsed_ms' => $this->elapsedMs];

        return json(['id' => $id] + $elapsed + [$this->field => $this->value]);
    }
}

/**
 * An SDK error with the operation and the partition that it names. The SDK gives an error
 * without an Iggy code the code 0, and so does the protocol.
 */
function sdk_error(IggyException $error): array
{
    $answer = ['code' => $error->getCode(), 'message' => $error->getMessage()];
    $partition = null;
    $cause = $error;
    if ($error instanceof ReadException) {
        // A failed read wraps the error of its request.
        $partition = $error->partition_id;
        $cause = $error->getPrevious();
    }
    if ($cause instanceof PendingOperationException) {
        $partition = $cause->partition_id ?? $partition;
        $answer['operation_id'] = $cause->operation_id;
    }

    return $partition === null ? $answer : $answer + ['partition_id' => $partition];
}

/** The JSON text of a value. A list is an array, any other array and a stdClass an object. */
function json(mixed $value): string
{
    return json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
}
