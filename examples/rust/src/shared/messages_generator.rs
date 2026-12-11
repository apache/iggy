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

//! Random order messages for the producer examples.

use crate::shared::messages::{OrderConfirmed, OrderCreated, OrderRejected, SerializableMessage};
use iggy::prelude::IggyTimestamp;

const CURRENCY_PAIRS: &[&str] = &["EUR/USD", "EUR/GBP", "USD/GBP", "EUR/PLN", "USD/PLN"];

/// Generates random order messages. Each new order gets the next order ID,
/// and a confirmation or a rejection refers to the last order.
#[derive(Debug, Default)]
pub struct MessagesGenerator {
    order_id: u64,
}

impl MessagesGenerator {
    /// Returns a generator whose first order gets ID 1.
    #[must_use]
    pub const fn new() -> Self {
        Self { order_id: 0 }
    }

    /// Returns a new order, a confirmation or a rejection, each with the same
    /// chance.
    pub fn generate(&mut self) -> Box<dyn SerializableMessage> {
        match rand::random_range(0..=2) {
            0 => self.generate_order_created(),
            1 => self.generate_order_confirmed(),
            _ => self.generate_order_rejected(),
        }
    }

    fn generate_order_created(&mut self) -> Box<dyn SerializableMessage> {
        self.order_id += 1;
        Box::new(OrderCreated {
            order_id: self.order_id,
            timestamp: IggyTimestamp::now(),
            currency_pair: CURRENCY_PAIRS[rand::random_range(0..CURRENCY_PAIRS.len())].to_string(),
            price: rand::random_range(10.0..=1000.0),
            quantity: rand::random_range(0.1..=1.0),
            side: match rand::random_range(0..=1) {
                0 => "buy",
                _ => "sell",
            }
            .to_string(),
        })
    }

    fn generate_order_confirmed(&self) -> Box<dyn SerializableMessage> {
        Box::new(OrderConfirmed {
            order_id: self.order_id,
            timestamp: IggyTimestamp::now(),
            price: rand::random_range(10.0..=1000.0),
        })
    }

    fn generate_order_rejected(&self) -> Box<dyn SerializableMessage> {
        Box::new(OrderRejected {
            order_id: self.order_id,
            timestamp: IggyTimestamp::now(),
            reason: match rand::random_range(0..=1) {
                0 => "cancelled_by_user",
                _ => "other",
            }
            .to_string(),
        })
    }
}
