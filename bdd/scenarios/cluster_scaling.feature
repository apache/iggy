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

@cluster-scaling
Feature: Cluster scaling
  Scenario: Inspect, replay and cancel maintenance on a voter
    Given I am authenticated on the cluster leader
    When I read cluster members one at a time
    Then I should see voters 0 and 1 in order with bound storage
    When I request maintenance for node 1 at the observed revision
    Then replaying the request should return the same operation
    And the active operation should show maintenance on node 1
    When I cancel the maintenance operation
    Then the operation should be cancelled
