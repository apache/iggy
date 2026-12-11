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

//! Sample order messages, their type names and the envelope that carries
//! the type name next to the JSON payload.

use iggy::prelude::IggyTimestamp;
use serde::{Deserialize, Serialize};
use std::fmt::{self, Debug};

/// Message type name of [`OrderCreated`].
pub const ORDER_CREATED_TYPE: &str = "order_created";
/// Message type name of [`OrderConfirmed`].
pub const ORDER_CONFIRMED_TYPE: &str = "order_confirmed";
/// Message type name of [`OrderRejected`].
pub const ORDER_REJECTED_TYPE: &str = "order_rejected";

/// An order message that a producer can send as plain JSON or in an
/// [`Envelope`]. A consumer tells the types apart by the message type name.
pub trait SerializableMessage: Debug + Send {
    /// Returns the message type name, one of the `ORDER_*_TYPE` constants.
    fn get_message_type(&self) -> &str;

    /// Serializes the message to JSON.
    ///
    /// # Errors
    ///
    /// Returns an error when `serde_json` cannot serialize the message.
    fn to_json(&self) -> serde_json::Result<String>;

    /// Serializes the message to JSON and wraps it in an [`Envelope`], which
    /// is serialized to JSON too.
    ///
    /// # Errors
    ///
    /// Returns an error when `serde_json` cannot serialize the message.
    fn to_json_envelope(&self) -> serde_json::Result<String>;
}

/// The message envelope can be used to send the different types of messages to the same topic.
#[derive(Debug, Deserialize, Serialize)]
pub struct Envelope {
    /// Message type name, one of the `ORDER_*_TYPE` constants.
    pub message_type: String,
    /// The message as JSON.
    pub payload: String,
}

impl Envelope {
    fn new<T>(message_type: &str, payload: &T) -> serde_json::Result<Self>
    where
        T: Serialize,
    {
        Ok(Self {
            message_type: message_type.to_string(),
            payload: serde_json::to_string(payload)?,
        })
    }

    fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string(&self)
    }
}

/// A new order for a currency pair.
#[derive(Deserialize, Serialize)]
pub struct OrderCreated {
    pub(crate) order_id: u64,
    pub(crate) currency_pair: String,
    pub(crate) price: f64,
    pub(crate) quantity: f64,
    pub(crate) side: String,
    pub(crate) timestamp: IggyTimestamp,
}

impl Debug for OrderCreated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderCreated")
            .field("order_id", &self.order_id)
            .field("currency_pair", &self.currency_pair)
            .field("price", &format!("{:.2}", self.price))
            .field("quantity", &format!("{:.2}", self.quantity))
            .field("side", &self.side)
            .field("timestamp", &self.timestamp.as_micros())
            .finish()
    }
}

/// The confirmation of an order, with the price of the trade.
#[derive(Deserialize, Serialize)]
pub struct OrderConfirmed {
    pub(crate) order_id: u64,
    pub(crate) price: f64,
    pub(crate) timestamp: IggyTimestamp,
}

impl Debug for OrderConfirmed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderConfirmed")
            .field("order_id", &self.order_id)
            .field("price", &format!("{:.2}", self.price))
            .field("timestamp", &self.timestamp.as_micros())
            .finish()
    }
}

/// The rejection of an order, with the reason.
#[derive(Deserialize, Serialize)]
pub struct OrderRejected {
    pub(crate) order_id: u64,
    pub(crate) timestamp: IggyTimestamp,
    pub(crate) reason: String,
}

impl Debug for OrderRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderRejected")
            .field("order_id", &self.order_id)
            .field("timestamp", &self.timestamp.as_micros())
            .field("reason", &self.reason)
            .finish()
    }
}

impl SerializableMessage for OrderCreated {
    fn get_message_type(&self) -> &str {
        ORDER_CREATED_TYPE
    }

    fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string(&self)
    }

    fn to_json_envelope(&self) -> serde_json::Result<String> {
        Envelope::new(ORDER_CREATED_TYPE, self)?.to_json()
    }
}

impl SerializableMessage for OrderConfirmed {
    fn get_message_type(&self) -> &str {
        ORDER_CONFIRMED_TYPE
    }

    fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string(&self)
    }

    fn to_json_envelope(&self) -> serde_json::Result<String> {
        Envelope::new(ORDER_CONFIRMED_TYPE, self)?.to_json()
    }
}

impl SerializableMessage for OrderRejected {
    fn get_message_type(&self) -> &str {
        ORDER_REJECTED_TYPE
    }

    fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string(&self)
    }

    fn to_json_envelope(&self) -> serde_json::Result<String> {
        Envelope::new(ORDER_REJECTED_TYPE, self)?.to_json()
    }
}
