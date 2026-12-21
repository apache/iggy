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

/// `iggy consumer-offset get`.
pub mod get_consumer_offset;
/// `iggy consumer-offset set`.
pub mod set_consumer_offset;

use iggy_common::{Consumer, ConsumerKind};

pub(crate) fn consumer_info(consumer: &Consumer) -> String {
    match consumer.kind {
        ConsumerKind::Consumer => format!("consumer with ID: {}", consumer.id),
        ConsumerKind::ConsumerGroup => format!("consumer group with ID: {}", consumer.id),
        ConsumerKind::ExternalGroup => format!("external group with ID: {}", consumer.id),
    }
}
