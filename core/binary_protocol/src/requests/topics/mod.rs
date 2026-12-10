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

/// `CreateTopic`, code 302.
pub mod create_topic;
/// `CreateTopicWithAssignments`, operation 64: a `CreateTopic` request with the derived options
/// and the assignments that the metadata primary chose. No client sends it.
pub mod create_topic_with_assignments;
/// `DeleteTopic`, code 303.
pub mod delete_topic;
/// `GetTopic`, code 300.
pub mod get_topic;
/// `GetTopics`, code 301: one page of the topics of a stream.
pub mod get_topics;
/// `UpdateTopicResolved`, operation 73: an `UpdateResource` on a topic after prepare. No client
/// sends it.
pub mod update_topic_resolved;

pub use create_topic::CreateTopicRequest;
pub use create_topic_with_assignments::CreateTopicWithAssignmentsRequest;
pub use delete_topic::DeleteTopicRequest;
pub use get_topic::GetTopicRequest;
pub use get_topics::GetTopicsRequest;
pub use update_topic_resolved::UpdateTopicResolvedRequest;
