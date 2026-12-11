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

import type { CommandResponse } from '../../client/index.js';
import { wrapCommand } from '../command.utils.js';
import { COMMAND_CODE } from '../command.code.js';
import { deserializeIdentity, type ClusterIdentity } from './cluster.utils.js';


/**
 * Get cluster identity command definition.
 * Asks a node which cluster it belongs to. Each node answers from its own
 * state, so the request is empty and not replicated.
 */
export const GET_CLUSTER_IDENTITY = {
  code: COMMAND_CODE.GetClusterIdentity,

  serialize: () => {
    return Buffer.alloc(0);
  },

  deserialize: (r: CommandResponse): ClusterIdentity => deserializeIdentity(r.data)
};


/**
 * Executable get cluster identity command function.
 */
export const getClusterIdentity = wrapCommand<void, ClusterIdentity>(GET_CLUSTER_IDENTITY);
