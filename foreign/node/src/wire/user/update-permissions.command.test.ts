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

import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { COMMAND_CODE } from '../command.code.js';
import { UPDATE_PERMISSIONS } from './update-permissions.command.js';
import type { UserPermissions } from './permissions.utils.js';

describe('UpdatePermissions', () => {

  const permissions = {
    global: {
      ManageServers: false,
      ReadServers: false,
      ManageUsers: false,
      ReadUsers: false,
      ManageStreams: false,
      ReadStreams: false,
      ManageTopics: false,
      ReadTopics: false,
      PollMessages: false,
      SendMessages: false
    },
    streams: []
  } satisfies UserPermissions;

  const scopedPermissions = {
    global: {
      ManageServers: true,
      ReadServers: false,
      ManageUsers: true,
      ReadUsers: false,
      ManageStreams: true,
      ReadStreams: false,
      ManageTopics: true,
      ReadTopics: false,
      PollMessages: true,
      SendMessages: false
    },
    streams: [{
      streamId: 0x12345678,
      permissions: {
        manageStream: true,
        readStream: false,
        manageTopics: true,
        readTopics: false,
        pollMessages: true,
        sendMessages: false
      },
      topics: []
    }]
  } satisfies UserPermissions;

  describe('serialize', () => {

    it('serializes a numeric user identifier and permissions', () => {
      const serialized = UPDATE_PERMISSIONS.serialize({ userId: 12345, permissions });
      const expected = Buffer.from([
        1, 4, 0x39, 0x30, 0, 0,
        1,
        11, 0, 0, 0,
        ...Buffer.alloc(11)
      ]);

      assert.deepEqual(serialized, expected);
    });

    it('serializes a string user identifier and permissions', () => {
      const serialized = UPDATE_PERMISSIONS.serialize({ userId: 'alice', permissions: scopedPermissions });
      const expected = Buffer.from([
        2, 5, 0x61, 0x6c, 0x69, 0x63, 0x65,
        1,
        23, 0, 0, 0,
        1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1,
        0x78, 0x56, 0x34, 0x12,
        1, 0, 1, 0, 1, 0,
        0, 0
      ]);

      assert.deepEqual(serialized, expected);
    });

    it('serializes an update without permissions as none, with no length', () => {
      const serialized = UPDATE_PERMISSIONS.serialize({ userId: 12345 });
      const expected = Buffer.from([1, 4, 0x39, 0x30, 0, 0, 0]);

      assert.deepEqual(serialized, expected);
    });

    it('refuses permissions that are not an object instead of removing them all', () => {
      for (const invalid of [false, 0, null, '']) {
        assert.throws(
          () => UPDATE_PERMISSIONS.serialize({
            userId: 12345,
            permissions: invalid as unknown as UserPermissions
          }),
          TypeError
        );
      }
    });

  });

  it('uses the update permissions command code', () => {
    assert.equal(UPDATE_PERMISSIONS.code, COMMAND_CODE.UpdatePermissions);
  });

});
