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
use Iggy\Exception\IggyException;
use Iggy\PollingStrategy;
use Iggy\PollOptions;
use Iggy\SendMessage;
use Iggy\UserHeader;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestDox;
use PHPUnit\Framework\TestCase;

final class MessageFieldsTest extends TestCase
{
    private const TOPIC = 'fields-topic';
    private const PARTITION_ID = 0;
    private const CONSUMER_ID = 1;
    private const ARGUMENT_ERROR_CODE = 0;
    private const CANNOT_PARSE_HEADER_KIND = 209;
    private const INVALID_HEADER_KEY = 4018;
    private const INVALID_HEADER_VALUE = 4019;
    private const MAX_HEADER_LENGTH = 255;
    private const MAX_UINT64 = '18446744073709551615';
    private const MAX_UINT128 = '340282366920938463463374607431768211455';
    // One value of each kind, at an end of its range for the integers.
    private const HEADER_VALUES = [
        'raw' => "\x00\xff\x80",
        'string' => 'grüße',
        'bool' => true,
        'int8' => -128,
        'int16' => -32_768,
        'int32' => -2_147_483_648,
        'int64' => PHP_INT_MIN,
        'int128' => '-170141183460469231731687303715884105728',
        'uint8' => 255,
        'uint16' => 65_535,
        'uint32' => 4_294_967_295,
        'uint64' => self::MAX_UINT64,
        'uint128' => self::MAX_UINT128,
        'float32' => 1.5,
        'float64' => 0.1,
    ];

    private array $createdStreams = [];

    public static function transports(): array
    {
        return [
            'tcp' => ['tcp'],
            'quic' => ['quic'],
            'http' => ['http'],
            'websocket' => ['websocket'],
        ];
    }

    /** A value with its kind, and the value and the kind that the header returns. */
    public static function acceptedValues(): array
    {
        return [
            'a string without a kind' => ['text', null, 'text', 'string'],
            'an int without a kind' => [3, null, 3, 'int64'],
            'a float without a kind' => [0.5, null, 0.5, 'float64'],
            'a bool without a kind' => [false, null, false, 'bool'],
            'a string of the longest length' => [str_repeat('x', self::MAX_HEADER_LENGTH), 'raw', str_repeat('x', self::MAX_HEADER_LENGTH), 'raw'],
            'an int for uint64' => [7, 'uint64', 7, 'uint64'],
            'a decimal string for uint64' => ['7', 'uint64', 7, 'uint64'],
            'an int for uint128' => [7, 'uint128', '7', 'uint128'],
            'an int for int128' => [-7, 'int128', '-7', 'int128'],
            'an int for float32' => [2, 'float32', 2.0, 'float32'],
            'an int for float64' => [2, 'float64', 2.0, 'float64'],
            'a float that float32 rounds' => [0.1, 'float32', 0.10000000149011612, 'float32'],
            'an infinite float32' => [INF, 'float32', INF, 'float32'],
        ];
    }

    /** A value with its kind, and what the error says about it. */
    public static function refusedValues(): array
    {
        return [
            'an int for a string' => [1, 'string', 'a UTF-8 string'],
            'bytes that are not UTF-8 for a string' => ["\xff", 'string', 'a UTF-8 string'],
            'an int for raw' => [1, 'raw', 'a string'],
            'an int for a bool' => [1, 'bool', 'a bool'],
            'an int above int8' => [128, 'int8', 'an int in the range of the kind'],
            'a negative int for uint8' => [-1, 'uint8', 'an int in the range of the kind'],
            'an int above uint32' => [4_294_967_296, 'uint32', 'an int in the range of the kind'],
            'a decimal string for int64' => ['1', 'int64', 'an int in the range of the kind'],
            'a float for int64' => [1.0, 'int64', 'an int in the range of the kind'],
            'a number above uint64' => ['18446744073709551616', 'uint64', 'an int or a decimal string in the range of the kind'],
            'a negative number for uint128' => ['-1', 'uint128', 'an int or a decimal string in the range of the kind'],
            'a plus sign' => ['+1', 'int128', 'an int or a decimal string in the range of the kind'],
            'a hexadecimal number' => ['0x1', 'uint128', 'an int or a decimal string in the range of the kind'],
            'an empty number' => ['', 'uint64', 'an int or a decimal string in the range of the kind'],
            'a float above float32' => [1e39, 'float32', 'a float or an int in the range of the kind'],
            'a string for float64' => ['1.5', 'float64', 'a float or an int'],
            'null without a kind' => [null, null, 'a UTF-8 string'],
            'an array without a kind' => [['text'], null, 'a UTF-8 string'],
        ];
    }

    protected function tearDown(): void
    {
        if ($this->createdStreams !== []) {
            $client = new_client();
            foreach ($this->createdStreams as $stream) {
                cleanup_stream($client, $stream);
            }
        }

        parent::tearDown();
    }

    #[DataProvider('transports')]
    #[TestDox('A header key and a header value of each kind come back with their kind on $transport')]
    public function testGivenHeadersOfEachKindWhenPollingShouldReturnThemWithTheirKinds(string $transport): void
    {
        $expected = [];
        foreach (self::HEADER_VALUES as $kind => $value) {
            $expected[] = ["{$kind} value", 'string', $value, $kind];
            $expected[] = [$value, $kind, "{$kind} key", 'string'];
        }
        $headers = array_map(
            static fn (array $header): UserHeader => new UserHeader($header[0], $header[2], $header[1], $header[3]),
            $expected,
        );
        $sent = new SendMessage('with headers', $headers);

        [$received, $plain] = $this->sendAndPoll(new_transport_client($transport), [$sent, new SendMessage('without headers')]);

        assert_same(self::sorted($expected), self::sorted(self::contents($sent->user_headers)));
        assert_same(self::sorted($expected), self::sorted(self::contents($received->userHeaders())));
        assert_same(['with headers', 'without headers'], [$received->payload(), $plain->payload()]);
        assert_same([], $plain->userHeaders());
    }

    #[DataProvider('acceptedValues')]
    #[TestDox('A header takes $_dataName')]
    public function testGivenAcceptedValueWhenBuildingAHeaderShouldReturnItInTheTypeOfItsKind(
        mixed $value,
        ?string $kind,
        mixed $expectedValue,
        string $expectedKind,
    ): void {
        $header = new UserHeader($value, $value, $kind, $kind);

        assert_same([$expectedValue, $expectedKind], [$header->key, $header->key_kind]);
        assert_same([$expectedValue, $expectedKind], [$header->value, $header->value_kind]);
    }

    #[DataProvider('refusedValues')]
    #[TestDox('A header refuses $_dataName')]
    public function testGivenValueThatDoesNotFitItsKindWhenBuildingAHeaderShouldThrow(
        mixed $value,
        ?string $kind,
        string $accepted,
    ): void {
        $kindText = $kind ?? 'string';

        foreach ([
            "'key' of kind {$kindText} must be {$accepted}" => static fn () => new UserHeader($value, 'value', key_kind: $kind),
            "'value' of kind {$kindText} must be {$accepted}" => static fn () => new UserHeader('key', $value, value_kind: $kind),
        ] as $message => $build) {
            $error = assert_throws($build);

            assert_instance_of(IggyException::class, $error);
            assert_same([$message, self::ARGUMENT_ERROR_CODE], [$error->getMessage(), $error->getCode()]);
        }
    }

    #[TestDox('A header refuses an unknown kind and a string that is empty or longer than 255 bytes')]
    public function testGivenUnknownKindOrWrongLengthWhenBuildingAHeaderShouldThrowItsCode(): void
    {
        $tooLong = str_repeat('x', self::MAX_HEADER_LENGTH + 1);

        foreach ([
            [static fn () => new UserHeader('key', 'value', key_kind: 'text'), self::CANNOT_PARSE_HEADER_KIND],
            [static fn () => new UserHeader('key', 'value', value_kind: 'text'), self::CANNOT_PARSE_HEADER_KIND],
            [static fn () => new UserHeader('', 'value'), self::INVALID_HEADER_KEY],
            [static fn () => new UserHeader($tooLong, 'value', key_kind: 'raw'), self::INVALID_HEADER_KEY],
            [static fn () => new UserHeader('key', ''), self::INVALID_HEADER_VALUE],
            [static fn () => new UserHeader('key', $tooLong, value_kind: 'raw'), self::INVALID_HEADER_VALUE],
        ] as $index => [$build, $code]) {
            $error = assert_throws($build);

            assert_instance_of(IggyException::class, $error);
            assert_same($code, $error->getCode(), "case {$index}");
        }
    }

    #[TestDox('A message refuses a header key that comes twice and keeps the same bytes under another kind')]
    public function testGivenRepeatedHeaderKeyWhenBuildingAMessageShouldRefuseOnlyTheSameKind(): void
    {
        $attempt = new UserHeader('attempt', 1, value_kind: 'uint8');

        $error = assert_throws(
            static fn () => new SendMessage('payload', [$attempt, new UserHeader('attempt', 2, value_kind: 'uint8')]),
            "the user header key 'attempt' of kind string comes twice",
        );
        $message = new SendMessage('payload', [$attempt, new UserHeader('attempt', 2, 'raw', 'uint8')]);

        assert_instance_of(IggyException::class, $error);
        assert_same(
            self::sorted([['attempt', 'string', 1, 'uint8'], ['attempt', 'raw', 2, 'uint8']]),
            self::sorted(self::contents($message->user_headers)),
        );
    }

    #[TestDox('The headers of a message become an array of values by key')]
    public function testGivenStringKeysWhenReadingHeadersShouldFormAnArrayByKey(): void
    {
        [$message] = $this->sendAndPoll(new_client(), [new SendMessage('payload', [
            new UserHeader('content-type', 'application/json'),
            new UserHeader('attempt', 3, value_kind: 'uint8'),
        ])]);

        $values = array_column($message->userHeaders(), 'value', 'key');
        ksort($values);

        assert_same(['attempt' => 3, 'content-type' => 'application/json'], $values);
    }

    #[DataProvider('transports')]
    #[TestDox('A message keeps the id that it is given and gets a random one otherwise on $transport')]
    public function testGivenMessageIdsWhenPollingShouldReturnTheGivenOnesAndRandomOnes(string $transport): void
    {
        $received = $this->sendAndPoll(new_transport_client($transport), [
            new SendMessage('int', id: 42),
            new SendMessage('decimal string', id: self::MAX_UINT128),
            new SendMessage('no id'),
            new SendMessage('zero', id: 0),
        ]);

        [$int, $string, $none, $zero] = array_map(static fn ($message): string => $message->id(), $received);
        assert_same(['42', self::MAX_UINT128], [$int, $string]);
        self::assertNotContains('0', [$none, $zero]);
        self::assertNotSame($none, $zero);
    }

    #[TestDox('A message refuses an id that is not an unsigned 128-bit number')]
    public function testGivenInvalidIdWhenBuildingAMessageShouldThrow(): void
    {
        foreach ([-1, '-1', '340282366920938463463374607431768211456', '', 'id', 1.5, true] as $id) {
            $error = assert_throws(static fn () => new SendMessage('payload', id: $id), "'id' must be a non-negative integer");

            assert_instance_of(IggyException::class, $error);
        }
    }

    #[DataProvider('transports')]
    #[TestDox('The origin timestamp of a message lies between its creation and its poll on $transport')]
    public function testGivenSentMessageWhenPollingShouldReturnItsOriginTimestamp(string $transport): void
    {
        $client = new_transport_client($transport);

        $before = self::nowMicros();
        [$message] = $this->sendAndPoll($client, [new SendMessage('payload')]);
        $after = self::nowMicros();

        self::assertGreaterThanOrEqual($before, $message->originTimestamp());
        self::assertLessThanOrEqual($after, $message->originTimestamp());
    }

    #[TestDox('An empty message polls back with an empty payload and a zero length')]
    public function testEmptyMessageRoundTrip(): void
    {
        [$message] = $this->sendAndPoll(new_client(), [new SendMessage('')]);

        assert_same('', $message->payload());
        assert_same(0, $message->length());
    }

    private function sendAndPoll(IggyClient $client, array $messages): array
    {
        $stream = unique_name('fields-stream');
        $this->createdStreams[] = $stream;
        create_stream_and_topic($client, $stream, self::TOPIC);
        $client->sendMessages($stream, self::TOPIC, self::PARTITION_ID, $messages);

        $received = $client->pollMessages(
            $stream,
            self::TOPIC,
            self::PARTITION_ID,
            self::CONSUMER_ID,
            PollingStrategy::first(),
            new PollOptions(count: count($messages)),
        )->messages;
        assert_count(count($messages), $received);

        return $received;
    }

    private static function contents(array $headers): array
    {
        return array_map(
            static fn (UserHeader $header): array => [$header->key, $header->key_kind, $header->value, $header->value_kind],
            $headers,
        );
    }

    /** The headers in one order, because a message returns them in the order of its keys. */
    private static function sorted(array $contents): array
    {
        usort($contents, static fn (array $left, array $right): int => strcmp(serialize($left), serialize($right)));

        return $contents;
    }

    private static function nowMicros(): int
    {
        return (int) (new DateTimeImmutable())->format('Uu');
    }
}
