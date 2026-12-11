# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

FROM node:26-slim

COPY ./foreign/node .
COPY ./bdd/scenarios/basic_messaging.feature ./bdd/
COPY ./bdd/scenarios/raw_command.feature ./bdd/
COPY ./bdd/scenarios/stream_options.feature ./bdd/
COPY ./bdd/scenarios/resource_options_patch.feature ./bdd/
COPY ./bdd/scenarios/session_contract.feature ./bdd/
COPY ./bdd/scenarios/metadata_changes.feature ./bdd/
COPY ./bdd/scenarios/deferred_polling.feature ./bdd/
COPY ./bdd/scenarios/cluster_scaling.feature ./bdd/

RUN npm ci

USER node

CMD ["npm", "run", "test"]
