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
use PHPUnit\Framework\TestCase;

// CI starts a node that cannot reach quorum and names it in IGGY_TCP_ADDRESS_NO_QUORUM.
final class NoQuorumTest extends TestCase
{
    private const TRANSIENT_NOT_ACCEPTED_CODE = 58;

    public function testSignInWithoutQuorumFailsAsTransientlyNotAccepted(): void
    {
        $address = getenv('IGGY_TCP_ADDRESS_NO_QUORUM');
        if ($address === false || $address === '') {
            $this->markTestSkipped('set IGGY_TCP_ADDRESS_NO_QUORUM to sign in without quorum');
        }

        $client = new IggyClient($address);
        $client->connect();

        $error = assert_throws(static fn () => $client->loginUser(
            env_or_default('IGGY_ROOT_USERNAME', 'iggy'),
            env_or_default('IGGY_ROOT_PASSWORD', 'iggy'),
        ));

        assert_instance_of(IggyException::class, $error);
        assert_same(self::TRANSIENT_NOT_ACCEPTED_CODE, $error->getCode());
        assert_true(str_contains($error->getMessage(), 'Request transiently not accepted'), $error->getMessage());
    }
}
