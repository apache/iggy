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

use Iggy\Client as IggyClient;
use Iggy\ReceiveMessage;
use PHPUnit\Framework\Assert;

const READ_UNTIL_POLL_MICROS = 10_000;

function assert_true(bool $condition, string $message = 'expected condition to be true'): void
{
    Assert::assertTrue($condition, $message);
}

function assert_same(mixed $expected, mixed $actual, string $message = ''): void
{
    Assert::assertSame($expected, $actual, $message);
}

function assert_not_null(mixed $value, string $message = 'expected value not to be null'): void
{
    Assert::assertNotNull($value, $message);
}

function assert_instance_of(string $expected, mixed $actual, string $message = ''): void
{
    Assert::assertInstanceOf($expected, $actual, $message);
}

function assert_null(mixed $value, string $message = 'expected value to be null'): void
{
    Assert::assertNull($value, $message);
}

function assert_count(int $expected, array $actual, string $message = ''): void
{
    Assert::assertCount($expected, $actual, $message);
}

function assert_throws(callable $callback, ?string $messageContains = null): Throwable
{
    try {
        $callback();
    } catch (Throwable $throwable) {
        if ($messageContains !== null && !str_contains($throwable->getMessage(), $messageContains)) {
            Assert::fail(
                'expected exception message to contain ' . var_export($messageContains, true)
                . ', got ' . var_export($throwable->getMessage(), true)
            );
        }

        Assert::assertInstanceOf(Throwable::class, $throwable);

        return $throwable;
    }

    Assert::fail('expected callable to throw');
}

function unique_name(string $prefix): string
{
    return $prefix . '-' . bin2hex(random_bytes(4));
}

function env_or_default(string $name, string $default): string
{
    $value = getenv($name);

    return $value === false || $value === '' ? $default : $value;
}

function server_address(): string
{
    return env_or_default('IGGY_TCP_ADDRESS', '127.0.0.1:8090');
}

function server_host(): string
{
    return explode(':', server_address(), 2)[0];
}

function server_port(): int
{
    return (int) (explode(':', server_address(), 2)[1] ?? '8090');
}

function wait_for_server(string $host, int $port, int $timeoutSeconds = 30): void
{
    $deadline = microtime(true) + $timeoutSeconds;
    $lastError = null;

    while (microtime(true) < $deadline) {
        $socket = @fsockopen($host, $port, $errno, $errstr, 1.0);
        if (is_resource($socket)) {
            fclose($socket);

            return;
        }

        $lastError = trim($errstr !== '' ? $errstr : (string) $errno);
        usleep(250_000);
    }

    Assert::fail("Iggy server was not reachable at {$host}:{$port}" . ($lastError !== null ? " ({$lastError})" : ''));
}

function new_client(): IggyClient
{
    $client = new IggyClient(server_address());
    $client->connect();
    $client->loginUser(env_or_default('IGGY_ROOT_USERNAME', 'iggy'), env_or_default('IGGY_ROOT_PASSWORD', 'iggy'));

    return $client;
}

function new_connection_string_client(): IggyClient
{
    $host = server_host();
    $port = server_port();
    $username = rawurlencode(env_or_default('IGGY_ROOT_USERNAME', 'iggy'));
    $password = rawurlencode(env_or_default('IGGY_ROOT_PASSWORD', 'iggy'));

    $client = IggyClient::fromConnectionString("iggy+tcp://{$username}:{$password}@{$host}:{$port}");
    $client->connect();

    return $client;
}

/**
 * Logged-in client for one transport, as root unless credentials are given. QUIC, HTTP and
 * WebSocket addresses default to the server's default ports on the TCP host.
 */
function new_transport_client(string $transport, ?string $username = null, ?string $password = null): IggyClient
{
    $username ??= env_or_default('IGGY_ROOT_USERNAME', 'iggy');
    $password ??= env_or_default('IGGY_ROOT_PASSWORD', 'iggy');
    if ($transport === 'tcp') {
        $client = new IggyClient(server_address());
        $client->connect();
        $client->loginUser($username, $password);

        return $client;
    }

    $schemes = ['quic' => 'iggy+quic', 'http' => 'iggy+http', 'websocket' => 'iggy+ws'];
    $addresses = [
        'quic' => env_or_default('IGGY_QUIC_ADDRESS', server_host() . ':8080'),
        'http' => env_or_default('IGGY_HTTP_ADDRESS', server_host() . ':3000'),
        'websocket' => env_or_default('IGGY_WEBSOCKET_ADDRESS', server_host() . ':8092'),
    ];
    $encodedUsername = rawurlencode($username);
    $encodedPassword = rawurlencode($password);

    $client = IggyClient::fromConnectionString(
        "{$schemes[$transport]}://{$encodedUsername}:{$encodedPassword}@{$addresses[$transport]}",
    );
    $client->connect();
    if ($transport === 'http') {
        $client->loginUser($username, $password);
    }

    return $client;
}

function create_stream_and_topic(object $client, string $stream, string $topic, int $partitions = 1): void
{
    $client->createStream($stream);
    $client->createTopic($stream, $topic, $partitions, null, null, null, null);
}

function cleanup_topic(object $client, string|int $stream, string|int $topic): void
{
    try {
        $client->deleteTopic($stream, $topic);
    } catch (Throwable) {
    }
}

function cleanup_stream(object $client, string|int $stream): void
{
    try {
        $client->deleteStream($stream);
    } catch (Throwable) {
    }
}

function cleanup_stream_with_topics(object $client, string|int $stream, array $topics): void
{
    foreach ($topics as $topic) {
        cleanup_topic($client, $stream, $topic);
    }

    cleanup_stream($client, $stream);
}

/** Stream id to name, read page by page in id order. */
function stream_list(IggyClient $client): array
{
    $streams = [];
    $cursor = null;
    do {
        $page = $client->getStreamsPage(cursor: $cursor);
        foreach ($page->items as $stream) {
            $streams[$stream->id] = $stream->name;
        }
        $cursor = $page->next;
    } while ($cursor !== null);

    return $streams;
}

function collect_payloads(array $messages): array
{
    return array_map(static fn (ReceiveMessage $message): string => $message->payload(), $messages);
}

function collect_offsets(array $messages): array
{
    return array_map(static fn (ReceiveMessage $message): int => $message->offset(), $messages);
}

function micros(int $seconds): int
{
    return $seconds * 1_000_000;
}

/**
 * Calls $read until it returns $expected or the timeout ends, and returns the last value read.
 */
function read_until(callable $read, mixed $expected, float $timeoutSeconds): mixed
{
    $deadline = microtime(true) + $timeoutSeconds;

    while (true) {
        $value = $read();
        if ($value === $expected || microtime(true) >= $deadline) {
            return $value;
        }

        usleep(READ_UNTIL_POLL_MICROS);
    }
}

/**
 * Starts a child PHP process with the extension under test loaded.
 *
 * @param list<string> $args
 * @param array<string, string> $env
 * @return array{process: resource, pid: int, stdout: resource, stderr: resource, script: string}
 */
function start_php_child(string $code, array $args = [], array $env = []): array
{
    $script = tempnam(sys_get_temp_dir(), 'iggy-php-child-');
    if ($script === false) {
        Assert::fail('failed to create temporary child PHP script');
    }
    file_put_contents($script, $code);

    $command = [PHP_BINARY];
    $extension = getenv('PHP_IGGY_EXTENSION');
    if ($extension !== false && $extension !== '') {
        $command[] = '-n';
        $command[] = '-d';
        $command[] = "extension={$extension}";
    }
    $command[] = '-d';
    $command[] = 'display_errors=stderr';
    $command[] = $script;
    foreach ($args as $arg) {
        $command[] = $arg;
    }

    $processEnv = array_merge(getenv(), $env);
    $descriptors = [
        0 => ['pipe', 'r'],
        1 => ['pipe', 'w'],
        2 => ['pipe', 'w'],
    ];
    $process = proc_open($command, $descriptors, $pipes, null, $processEnv);
    if (!is_resource($process)) {
        @unlink($script);
        Assert::fail('failed to start child PHP process');
    }

    fclose($pipes[0]);
    stream_set_blocking($pipes[1], false);
    stream_set_blocking($pipes[2], false);
    $status = proc_get_status($process);

    return [
        'process' => $process,
        'pid' => (int) $status['pid'],
        'stdout' => $pipes[1],
        'stderr' => $pipes[2],
        'script' => $script,
    ];
}

/**
 * Waits for a child PHP process started by start_php_child() to exit, or kills it at the timeout.
 *
 * @param array{process: resource, pid: int, stdout: resource, stderr: resource, script: string} $child
 * @param ?callable(string, int): void $onStdout called with accumulated stdout and child pid
 * @return array{exit_code: int, stdout: string, stderr: string, timed_out: bool, elapsed: float}
 */
function finish_php_child(array $child, float $timeoutSeconds = 15.0, ?callable $onStdout = null): array
{
    $process = $child['process'];
    $pid = $child['pid'];
    $stdoutPipe = $child['stdout'];
    $stderrPipe = $child['stderr'];
    $stdout = '';
    $stderr = '';
    $started = microtime(true);
    $deadline = $started + $timeoutSeconds;
    $timedOut = false;

    try {
        while (true) {
            $chunk = stream_get_contents($stdoutPipe);
            if ($chunk !== false && $chunk !== '') {
                $stdout .= $chunk;
            }
            $errChunk = stream_get_contents($stderrPipe);
            if ($errChunk !== false && $errChunk !== '') {
                $stderr .= $errChunk;
            }
            if ($onStdout !== null) {
                $onStdout($stdout, $pid);
            }

            $status = proc_get_status($process);
            if (!$status['running']) {
                break;
            }
            if (microtime(true) >= $deadline) {
                $timedOut = true;
                proc_terminate($process, 9);
                break;
            }

            $read = [$stdoutPipe, $stderrPipe];
            $write = null;
            $except = null;
            @stream_select($read, $write, $except, 0, 20_000);
        }

        $rest = stream_get_contents($stdoutPipe);
        if ($rest !== false) {
            $stdout .= $rest;
        }
        $restErr = stream_get_contents($stderrPipe);
        if ($restErr !== false) {
            $stderr .= $restErr;
        }
    } catch (Throwable $error) {
        proc_terminate($process, 9);
        throw $error;
    } finally {
        fclose($stdoutPipe);
        fclose($stderrPipe);
        $exitCode = proc_close($process);
        @unlink($child['script']);
    }

    return [
        'exit_code' => $exitCode,
        'stdout' => $stdout,
        'stderr' => $stderr,
        'timed_out' => $timedOut,
        'elapsed' => microtime(true) - $started,
    ];
}

/**
 * Runs a child PHP script to completion and returns its exit code, output and timing.
 *
 * @param list<string> $args
 * @param array<string, string> $env
 * @return array{exit_code: int, stdout: string, stderr: string, timed_out: bool, elapsed: float}
 */
function run_php_child(
    string $code,
    array $args = [],
    float $timeoutSeconds = 15.0,
    array $env = [],
    ?callable $onStdout = null,
): array {
    $child = start_php_child($code, $args, $env);

    return finish_php_child($child, $timeoutSeconds, $onStdout);
}

if (!extension_loaded('iggy_php')) {
    Assert::fail('The iggy_php extension is not loaded.');
}

if (getenv('IGGY_SKIP_SERVER_WAIT') !== '1') {
    wait_for_server(server_host(), server_port());
}
