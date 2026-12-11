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

import assert from 'node:assert/strict';
import { When } from '@cucumber/cucumber';
import { StreamEncryptionKey } from '../wire/index.js';
import type { TestWorld } from './world.js';

const createStream = async (world: TestWorld, name: string, key?: Buffer) => {
  world.stream = await world.client.stream.create({
    name, encryptionKey: key === undefined ? undefined : StreamEncryptionKey.from(key)
  });
  world.streamKey = key;
};

When(
  'I create a stream named {string} with an encryption key of 32 bytes valued {int}',
  async function (this: TestWorld, name: string, byte: number) {
    await createStream(this, name, Buffer.alloc(32, byte));
  }
);

When(
  'I create a stream named {string} without an encryption key',
  async function (this: TestWorld, name: string) {
    await createStream(this, name);
  }
);

When(
  'I create a topic named {string} with {int} partition(s) in the stream',
  async function (this: TestWorld, name: string, partitionCount: number) {
    this.topic = await this.client.topic.create({
      streamId: this.stream.id, name, partitionCount
    });
  }
);

When('I rename the stream to {string}', async function (this: TestWorld, name: string) {
  assert.ok(await this.client.stream.update({ streamId: this.stream.id, name }));
});
