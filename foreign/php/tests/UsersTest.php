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
use Iggy\Exception\AuthenticationException;
use Iggy\Exception\IggyException;
use Iggy\Exception\NotFoundException;
use Iggy\IdentityInfo;
use Iggy\UserInfoDetails;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestDox;
use PHPUnit\Framework\TestCase;

final class UsersTest extends TestCase
{
    private const PASSWORD = 'users-secret';
    private const TOPIC = 'users-topic';
    private const ROOT_USER_ID = 0;
    private const ARGUMENT_ERROR_CODE = 0;
    private const INVALID_COMMAND = 3;
    private const UNAUTHENTICATED = 40;
    private const INVALID_USER_STATUS = 45;
    private const NOT_UTF8 = 'the permissions hold a key that is not UTF-8';
    private const GLOBAL_FLAGS = [
        'manage_servers',
        'read_servers',
        'manage_users',
        'read_users',
        'manage_streams',
        'read_streams',
        'manage_topics',
        'read_topics',
        'poll_messages',
        'send_messages',
    ];
    private const STREAM_FLAGS = ['manage_stream', 'read_stream', 'manage_topics', 'read_topics', 'poll_messages', 'send_messages'];
    private const TOPIC_FLAGS = ['manage_topic', 'read_topic', 'poll_messages', 'send_messages'];

    private array $createdUsers = [];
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

    /** Permissions that createUser() refuses, and what the error says about them. */
    public static function refusedPermissions(): array
    {
        return [
            'an unknown section' => [['topics' => []], "unknown permission 'topics'"],
            'a misspelled flag' => [['global' => ['read_stream' => true]], "unknown permission 'read_stream'"],
            'a flag of another level' => [['streams' => [1 => ['read_streams' => true]]], "unknown permission 'read_streams'"],
            'a flag that is not a bool' => [['global' => ['read_streams' => 1]], "the permission 'read_streams' must be a bool"],
            'global flags that are not an array' => [['global' => true], "'global' must be an array"],
            'streams that are not an array' => [['streams' => true], "'streams' must be an array"],
            'a stream that is not an array' => [['streams' => [1 => true]], "'streams' must hold an array for each id"],
            'a stream name' => [['streams' => ['orders' => []]], "'streams' must be keyed by id, and 'orders' is no id"],
            'a negative topic id' => [['streams' => [1 => ['topics' => [-1 => []]]]], "'topics' must be keyed by id, and '-1' is no id"],
            'a section name that is not UTF-8' => [["\xff" => []], self::NOT_UTF8],
            'a flag name that is not UTF-8' => [['global' => ["\xff" => true]], self::NOT_UTF8],
            'a stream key that is not UTF-8' => [['streams' => ["\xff" => []]], self::NOT_UTF8],
            'a stream flag name that is not UTF-8' => [['streams' => [1 => ["\xff" => true]]], self::NOT_UTF8],
        ];
    }

    protected function tearDown(): void
    {
        $client = new_client();
        foreach ($this->createdUsers as $user) {
            try {
                $client->deleteUser($user);
            } catch (NotFoundException) {
            }
        }
        foreach ($this->createdStreams as $stream) {
            cleanup_stream($client, $stream);
        }

        parent::tearDown();
    }

    #[DataProvider('transports')]
    #[TestDox('A user reads back with every permission flag, and its permissions create another user on $transport')]
    public function testGivenPermissionsWhenCreatingUserShouldReadThemBackWithEveryFlag(string $transport): void
    {
        $client = new_transport_client($transport);
        $stream = $client->createStream(unique_name('users-stream'));
        $this->createdStreams[] = $stream->id;
        $topic = $client->createTopic($stream->id, self::TOPIC, 1);
        $username = unique_name('users-granted');

        $created = $this->createUser($client, $username, permissions: [
            'global' => ['read_servers' => true, 'manage_users' => false],
            'streams' => [$stream->id => ['read_topics' => true, 'topics' => [$topic->id => ['send_messages' => true]]]],
        ]);

        $expected = [
            'global' => self::flags(self::GLOBAL_FLAGS, 'read_servers'),
            'streams' => [
                $stream->id => [
                    ...self::flags(self::STREAM_FLAGS, 'read_topics'),
                    'topics' => [$topic->id => self::flags(self::TOPIC_FLAGS, 'send_messages')],
                ],
            ],
        ];
        assert_same([$username, 'active', $expected], [$created->username, $created->status, $created->permissions]);
        self::assertGreaterThan(0, $created->created_at);
        assert_same([[], [], []], [$created->options, $created->derived_options, $created->option_kinds]);
        self::assertEquals($created, $client->getUser($created->id));
        self::assertEquals($created, $client->getUser($username));
        $copy = $this->createUser($client, unique_name('users-copy'), permissions: $created->permissions);
        assert_same($expected, $copy->permissions);
    }

    #[DataProvider('transports')]
    #[TestDox('A user without permissions reads back null, and one with empty permissions reads back false flags on $transport')]
    public function testGivenNoOrEmptyPermissionsWhenCreatingUserShouldTellThemApart(string $transport): void
    {
        $client = new_transport_client($transport);

        $without = $this->createUser($client, unique_name('users-without'));
        $empty = $this->createUser($client, unique_name('users-empty'), permissions: ['global' => [], 'streams' => []]);

        assert_null($without->permissions);
        assert_same(['global' => self::flags(self::GLOBAL_FLAGS), 'streams' => null], $empty->permissions);
    }

    #[DataProvider('transports')]
    #[TestDox('An inactive user cannot sign in until an update activates it on $transport')]
    public function testGivenUserWhenRenamingAndDeactivatingShouldRefuseItsLoginUntilActive(string $transport): void
    {
        $client = new_transport_client($transport);
        $user = $this->createUser($client, unique_name('users-before'), 'inactive');
        $renamed = unique_name('users-after');
        assert_same('inactive', $user->status);

        $client->updateUser($user->id, username: $renamed);

        $updated = $client->getUser($user->id);
        assert_same([$renamed, 'inactive'], [$updated?->username, $updated?->status]);
        $signIn = static fn (): IdentityInfo => new_transport_client($transport)->loginUser($renamed, self::PASSWORD);
        assert_instance_of(IggyException::class, assert_throws($signIn));
        $client->updateUser($renamed, status: 'active');
        assert_same('active', $client->getUser($user->id)?->status);
        assert_same($user->id, $signIn()->user_id);
    }

    #[DataProvider('transports')]
    #[TestDox('A deleted user reads back as null, and a second delete throws on $transport')]
    public function testGivenDeletedUserWhenReadingShouldReturnNull(string $transport): void
    {
        $client = new_transport_client($transport);
        $user = $this->createUser($client, unique_name('users-deleted'));

        $client->deleteUser($user->id);

        assert_null($client->getUser($user->id));
        assert_null($client->getUser($user->username));
        assert_instance_of(NotFoundException::class, assert_throws(static fn () => $client->deleteUser($user->username)));
    }

    #[DataProvider('transports')]
    #[TestDox('A client is unauthenticated between logoutUser() and the next loginUser() on $transport')]
    public function testGivenLogoutWhenCallingShouldThrowUntilTheNextLogin(string $transport): void
    {
        $client = new_transport_client($transport);

        $client->logoutUser();

        $error = assert_throws(static fn () => $client->getStreams());
        assert_instance_of(AuthenticationException::class, $error);
        assert_same(self::UNAUTHENTICATED, $error->getCode());
        $identity = $client->loginUser(
            env_or_default('IGGY_ROOT_USERNAME', 'iggy'),
            env_or_default('IGGY_ROOT_PASSWORD', 'iggy'),
        );
        assert_same(self::ROOT_USER_ID, $identity->user_id);
        self::assertIsArray($client->getStreams());
    }

    #[DataProvider('refusedPermissions')]
    #[TestDox('createUser() refuses $_dataName in the permissions before it sends anything')]
    public function testGivenInvalidPermissionsWhenCreatingUserShouldThrowBeforeSending(array $permissions, string $message): void
    {
        $neverConnected = new IggyClient(server_address());

        $error = assert_throws(static fn () => $neverConnected->createUser('never-sent', self::PASSWORD, permissions: $permissions));

        assert_instance_of(IggyException::class, $error);
        assert_same([$message, self::ARGUMENT_ERROR_CODE], [$error->getMessage(), $error->getCode()]);
    }

    #[TestDox('HTTP refuses a username of digits, which the server would read as the id of another user')]
    public function testGivenDigitNameWhenDeletingOverHttpShouldRefuseItAndKeepBothUsers(): void
    {
        $client = new_client();
        $first = $this->createUser($client, unique_name('users-first'));
        // The server reads "007" as the id 7, and a username needs three bytes.
        $digits = $this->createUser($client, str_pad((string) $first->id, 3, '0', STR_PAD_LEFT));

        $error = assert_throws(static fn () => new_transport_client('http')->deleteUser($digits->username), 'as an id');

        assert_same([IggyException::class, self::ARGUMENT_ERROR_CODE], [$error::class, $error->getCode()]);
        assert_same($first->username, $client->getUser($first->id)?->username);
        $client->deleteUser($digits->username);
        assert_null($client->getUser($digits->id));
        assert_same($first->username, $client->getUser($first->id)?->username);
    }

    #[TestDox('An unknown status, an update without a change and a reset name that comes twice are refused')]
    public function testGivenUnknownStatusOrEmptyUpdateWhenChangingUsersShouldThrow(): void
    {
        $client = new_client();
        $user = $this->createUser($client, unique_name('users-unchanged'));

        foreach ([
            [static fn () => $client->createUser(unique_name('users-never'), self::PASSWORD, 'sleeping'), self::INVALID_USER_STATUS],
            [static fn () => $client->updateUser($user->id, status: 'sleeping'), self::INVALID_USER_STATUS],
            [static fn () => $client->updateUser($user->id), self::INVALID_COMMAND],
            [static fn () => $client->updateUser($user->id, raw_reset: ['status', 'status']), self::INVALID_COMMAND],
        ] as $index => [$call, $code]) {
            $error = assert_throws($call);

            assert_instance_of(IggyException::class, $error);
            assert_same($code, $error->getCode(), "case {$index}");
        }
        self::assertEquals($user, $client->getUser($user->id));
    }

    private function createUser(
        IggyClient $client,
        string $username,
        ?string $status = null,
        ?array $permissions = null,
    ): UserInfoDetails {
        $user = $client->createUser($username, self::PASSWORD, $status, $permissions);
        $this->createdUsers[] = $user->id;

        return $user;
    }

    /** Every flag of a level as a user reads it back, false unless it is granted. */
    private static function flags(array $names, string ...$granted): array
    {
        return [...array_fill_keys($names, false), ...array_fill_keys($granted, true)];
    }
}
