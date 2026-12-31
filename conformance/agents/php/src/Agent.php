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

use Iggy\Client;
use Iggy\Consumer;
use Iggy\PartitionReader;
use Iggy\PolledMessages;

const PROTOCOL_VERSION = 1;

const CAPABILITIES = [
    'reader', 'consumer', 'resolve_operation', 'abandon_operation', 'raw_command', 'raw_command_replica',
    'describe_options', 'metadata_changes', 'connection_info', 'cluster_metadata', 'cluster_scaling', 'wire_operation_ids',
    'client_rack',
];

const READ_BYTES = 65_536;

/** How long the agent waits for a request before it looks at the running calls again. */
const CALL_STEP_MICROS = 2_000;

const NANOS_PER_MILLISECOND = 1_000_000;

final class Agent
{
    /** @var array<string, Client|PartitionReader|Consumer> the entities by name */
    private array $entities = [];
    /** @var array<string, Task> the started tasks that no await or cancel took yet, by name */
    private array $tasks = [];
    /** @var array<int, Call|Task> the running calls that answer a request, by its id */
    private array $waiting = [];
    /** @var array<string, PolledMessages> the SDK result of the last poll_messages of each client, by its name */
    private array $lastPolls = [];
    /** @var list<string> the chunks of a request whose end has not arrived */
    private array $partialLine = [];

    /** Serves the requests on stdin until it closes. */
    public function serve(): void
    {
        $version = phpversion('iggy_php') ?: throw new Failure('PHP did not load the iggy_php extension');
        $this->write(json(['hello' => [
            'sdk' => 'php',
            'sdk_version' => $version,
            'protocol' => PROTOCOL_VERSION,
            'transports' => ['tcp'],
            'capabilities' => CAPABILITIES,
        ]]));
        // stream_select() sees only the bytes that PHP has not buffered yet, and a read takes
        // what has arrived without waiting for more.
        stream_set_read_buffer(STDIN, 0);
        stream_set_blocking(STDIN, false);
        do {
            $isRunning = $this->pollCalls();
            $lines = $this->readLines($isRunning ? CALL_STEP_MICROS : null);
            foreach ($lines ?? [] as $line) {
                $this->receive($line);
            }
        } while ($lines !== null);
        $this->reset();
    }

    /** Answers the requests whose call ended. Returns whether a call still runs. */
    private function pollCalls(): bool
    {
        $isRunning = false;
        foreach ($this->tasks as $task) {
            // A task keeps its answer for a later await, with the time of its end.
            $isRunning = $task->poll() === null || $isRunning;
        }
        foreach ($this->waiting as $id => $call) {
            $answer = $call->poll();
            if ($answer === null) {
                $isRunning = true;
                continue;
            }
            unset($this->waiting[$id]);
            $call->keep();
            $this->answer($id, $answer);
        }

        return $isRunning;
    }

    /**
     * The lines that arrived in at most `$micros`, or without a limit when null.
     *
     * @return list<string>|null null once stdin closed
     */
    private function readLines(?int $micros): ?array
    {
        $readable = [STDIN];
        $unused = null;
        if (stream_select($readable, $unused, $unused, $micros === null ? null : 0, $micros) === 0) {
            return [];
        }
        $chunk = (string) fread(STDIN, READ_BYTES);
        if ($chunk === '' && feof(STDIN)) {
            return null;
        }
        // Only the new chunk is scanned, and the chunks of a long request are joined once at its
        // end, so a request of n bytes costs O(n) and not O(n²).
        $lines = explode("\n", $chunk);
        $rest = array_pop($lines);
        if ($lines !== []) {
            $this->partialLine[] = $lines[0];
            $lines[0] = implode('', $this->partialLine);
            $this->partialLine = [];
        }
        if ($rest !== '') {
            $this->partialLine[] = $rest;
        }

        return $lines;
    }

    private function receive(string $line): void
    {
        if (trim($line) === '') {
            return;
        }
        try {
            $request = json_decode($line, true, flags: JSON_THROW_ON_ERROR);
            $id = $request['id'];
        } catch (\Throwable $error) {
            warn("cannot read the request {$line}: {$error->getMessage()}");

            return;
        }
        try {
            $answer = $this->handle($id, $request);
        } catch (\Throwable $thrown) {
            $answer = Reply::thrown($thrown);
        }
        if ($answer !== null) {
            $this->answer($id, $answer);
        }
    }

    /** The answer of a request, or null when a running call answers it later. */
    private function handle(int $id, array $request): ?Reply
    {
        return match ($request['op']) {
            'create' => $this->create($request['kind'], $request['entity'], ...$request['args']),
            'call' => $this->call(
                $id,
                $request['entity'],
                $request['method'],
                $request['args'],
                $request['save_as'] ?? null,
            ),
            'start' => $this->start($request['task'], $request['entity'], $request['method'], $request['args']),
            'await' => $this->wait($id, $this->takeTask($request['task'])),
            'cancel' => $this->cancel($request['task']),
            'close' => $this->close($request['entity']),
            'reset' => $this->reset(),
            default => throw new Failure("unknown op {$request['op']}"),
        };
    }

    private function create(
        string $kind,
        string $name,
        string $transport,
        string $address,
        ?array $login,
        ?string $rack = null,
    ): Reply {
        if ($kind !== 'client') {
            throw new Unsupported("creating a {$kind} with create");
        }
        if ($transport !== 'tcp') {
            throw new Unsupported("the {$transport} transport");
        }
        $client = new Client($address, client_rack: $rack);
        // A reset also closes a client that cannot connect or sign in.
        $this->entities[$name] = $client;
        $client->connect();
        if ($login !== null) {
            $client->loginUser(...$login);
        }

        return Reply::result(null);
    }

    private function call(int $id, string $entity, string $method, array $arguments, ?string $saveAs): ?Reply
    {
        // A poll can wait, so it runs in the background, and the agent still reads a reset meanwhile.
        if ($method === 'next' || $method === 'poll_messages') {
            return $this->wait($id, $this->background($entity, $method, $arguments));
        }
        $result = client_call($this->client($entity), $method, $arguments, $this->lastPolls[$entity] ?? null);
        if ($result instanceof PartitionReader || $result instanceof Consumer) {
            $this->entities[$saveAs ?? throw new Failure("{$method} needs save_as")] = $result;
            $result = null;
        }

        return Reply::result($result);
    }

    /**
     * Starts a task, which keeps its answer, also an error, for its await. A call that the SDK
     * cannot run in the background answers unsupported here and starts no task, so no later
     * cancel or await passes without a call of the SDK.
     */
    private function start(string $name, string $entity, string $method, array $arguments): Reply
    {
        $startedAt = hrtime(true);
        try {
            $task = new Task($this->background($entity, $method, $arguments), $startedAt);
        } catch (Unsupported $unsupported) {
            return Reply::thrown($unsupported);
        } catch (\Throwable $thrown) {
            $task = new Task(null, $startedAt, Reply::thrown($thrown)->after(0));
        }
        if (isset($this->tasks[$name])) {
            $this->cancel($name);
        }
        $this->tasks[$name] = $task;

        return Reply::result(null);
    }

    /**
     * A poll runs on the runtime of the SDK, and the agent itself waits for a next call. Every
     * other method of the SDK blocks PHP until it ends.
     */
    private function background(string $entity, string $method, array $arguments): Call
    {
        return match ($method) {
            'poll_messages' => $this->poll($entity, $arguments),
            'next' => $this->next($entity, ...$arguments),
            default => throw new Unsupported("the SDK blocks in {$method}, so it cannot run in the background"),
        };
    }

    /** The result of a poll becomes the last poll of its client, for the checkpoints of later calls of it. */
    private function poll(string $entity, array $arguments): Call
    {
        $client = $this->client($entity);

        return new BackgroundPoll(
            start_poll($client, $arguments),
            function (PolledMessages $polled) use ($entity, $client): void {
                // A close can drop the client while the poll runs, and a later create can reuse its name.
                if (($this->entities[$entity] ?? null) === $client) {
                    $this->lastPolls[$entity] = $polled;
                }
            },
        );
    }

    private function next(string $name): Call
    {
        $entity = $this->entities[$name] ?? null;

        return match (true) {
            $entity instanceof PartitionReader => new ReaderNext($entity),
            $entity instanceof Consumer => new ConsumerNext($entity),
            default => throw new Failure("no reader or consumer {$name}"),
        };
    }

    private function client(string $name): Client
    {
        $entity = $this->entities[$name] ?? null;

        return $entity instanceof Client ? $entity : throw new Failure("no client {$name}");
    }

    /** Leaves the answer of a request to a running call. */
    private function wait(int $id, Call|Task $call): null
    {
        $this->waiting[$id] = $call;

        return null;
    }

    private function cancel(string $name): Reply
    {
        $this->takeTask($name)->cancel();

        return Reply::result(null);
    }

    private function takeTask(string $name): Task
    {
        $task = $this->tasks[$name] ?? throw new Failure("no task {$name}");
        unset($this->tasks[$name]);

        return $task;
    }

    private function close(string $name): Reply
    {
        $entity = $this->entities[$name] ?? null;
        unset($this->entities[$name], $this->lastPolls[$name]);
        try {
            match (true) {
                $entity instanceof PartitionReader => $entity->close(),
                $entity instanceof Consumer => $entity->shutdown(),
                // The SDK has no shutdown of a client. A disconnect closes its connection, and
                // nothing connects it again.
                $entity instanceof Client => $entity->disconnect(),
                default => null,
            };
        } catch (\Throwable $thrown) {
            warn("cannot close {$name}: {$thrown->getMessage()}");
        }
        if ($entity !== null) {
            foreach ($this->tasks as $task) {
                $task->closed($entity);
            }
            foreach ($this->waiting as $call) {
                $call->closed($entity);
            }
        }

        return Reply::result(null);
    }

    /** Cancels every running call and closes every entity. */
    private function reset(): Reply
    {
        foreach ($this->tasks as $task) {
            $task->cancel();
        }
        foreach ($this->waiting as $id => $call) {
            $call->cancel();
            $this->answer($id, Reply::failure('a reset cancelled the call'));
        }
        $this->tasks = [];
        $this->waiting = [];
        $this->lastPolls = [];
        // Readers and consumers use the connection of their client, so the clients close last.
        uasort($this->entities, static fn (object $left, object $right): int =>
            ($left instanceof Client) <=> ($right instanceof Client));
        foreach (array_keys($this->entities) as $name) {
            $this->close((string) $name);
        }

        return Reply::result(null);
    }

    private function answer(int $id, Reply $answer): void
    {
        try {
            $line = $answer->line($id);
        } catch (\JsonException $error) {
            $line = Reply::failure("cannot encode the answer: {$error->getMessage()}")->line($id);
        }
        $this->write($line);
    }

    private function write(string $line): void
    {
        fwrite(STDOUT, $line . "\n");
    }
}

function warn(string $message): void
{
    fwrite(STDERR, "iggy-php-agent: {$message}\n");
}
