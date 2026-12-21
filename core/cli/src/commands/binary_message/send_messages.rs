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

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use iggy_common::Client;
use iggy_common::{
    HeaderKey, HeaderValue, Identifier, IggyMessage, Partitioning, SendMessagesResponse, Sizeable,
};
use std::collections::BTreeMap;
use std::io::{self, Read};
use tokio::io::AsyncReadExt;
use tracing::{Level, event};

/// Sends messages to a topic. The messages come from a binary file, from
/// the arguments, or from stdin with one message per line.
pub struct SendMessagesCmd {
    stream_id: Identifier,
    topic_id: Identifier,
    partition_id: Option<u32>,
    message_key: Option<String>,
    messages: Option<Vec<String>>,
    headers: Vec<(HeaderKey, HeaderValue)>,
    input_file: Option<String>,
}

impl SendMessagesCmd {
    /// Creates the command for topic `topic_id` of stream `stream_id`.
    ///
    /// The partition is `partition_id`, else the one that `message_key`
    /// picks, else the default partitioning. `input_file` is a binary file of
    /// messages; without it, `messages` are the payloads, and without those,
    /// stdin is read. `headers` are the user headers of each message built
    /// from text.
    #[must_use]
    pub const fn new(
        stream_id: Identifier,
        topic_id: Identifier,
        partition_id: Option<u32>,
        message_key: Option<String>,
        messages: Option<Vec<String>>,
        headers: Vec<(HeaderKey, HeaderValue)>,
        input_file: Option<String>,
    ) -> Self {
        Self {
            stream_id,
            topic_id,
            partition_id,
            message_key,
            messages,
            headers,
            input_file,
        }
    }

    fn read_message_from_stdin() -> Result<String, io::Error> {
        let mut buffer = String::new();

        let _: usize = io::stdin().read_to_string(&mut buffer)?;

        Ok(buffer)
    }

    fn get_headers(&self) -> Option<BTreeMap<HeaderKey, HeaderValue>> {
        match self.headers.len() {
            0 => None,
            _ => Some(self.headers.iter().cloned().collect()),
        }
    }
}

#[async_trait]
impl CliCommand for SendMessagesCmd {
    fn explain(&self) -> String {
        format!(
            "send messages to topic with ID: {} and stream with ID: {}",
            self.topic_id, self.stream_id
        )
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let partitioning = match (self.partition_id, self.message_key.as_deref()) {
            (Some(_), Some(_)) => unreachable!(),
            (Some(partition_id), None) => Partitioning::partition_id(partition_id),
            (None, Some(message_key)) => Partitioning::messages_key_str(message_key)?,
            (None, None) => Partitioning::default(),
        };
        let mut messages = if let Some(input_file) = &self.input_file {
            let mut file = tokio::fs::OpenOptions::new()
                .read(true)
                .open(input_file)
                .await
                .with_context(|| format!("Problem opening file for reading: {input_file}"))?;
            let mut buffer = Vec::new();
            let _: usize = file
                .read_to_end(&mut buffer)
                .await
                .with_context(|| format!("Problem reading file: {input_file}"))?;

            event!(target: PRINT_TARGET, Level::INFO,
                "Read {} bytes from {} file", buffer.len(), input_file,
            );

            let mut messages: Vec<IggyMessage> = Vec::new();
            let mut bytes_read = 0usize;
            let all_messages_bytes: Bytes = buffer.into();

            while bytes_read < all_messages_bytes.len() {
                let message_bytes = all_messages_bytes.slice(bytes_read..);
                let message = IggyMessage::from_bytes(message_bytes);
                match message {
                    Ok(message) => {
                        let message_size = message.get_size_bytes().as_bytes_usize();
                        messages.push(message);
                        bytes_read += message_size;
                    }
                    Err(e) => {
                        event!(target: PRINT_TARGET, Level::ERROR,
                            "Failed to parse message from bytes: {e} at offset {bytes_read}",
                        );
                        break;
                    }
                }
            }
            event!(target: PRINT_TARGET, Level::INFO,
                "Created {} messages using {bytes_read} bytes", messages.len(),
            );

            messages
        } else {
            let headers = self.get_headers();
            if let Some(messages) = &self.messages {
                messages
                    .iter()
                    .map(|s| {
                        IggyMessage::builder()
                            .payload(Bytes::from(s.clone()))
                            .user_headers(headers.clone().unwrap_or_default())
                            .build()
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .with_context(|| "Failed to create messages from provided strings")?
            } else {
                let input = Self::read_message_from_stdin()?;

                input
                    .lines()
                    .map(|m| {
                        IggyMessage::builder()
                            .payload(m.to_owned().into())
                            .user_headers(headers.clone().unwrap_or_default())
                            .build()
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .with_context(|| "Failed to create messages from stdin")?
            }
        };

        let _: SendMessagesResponse = client
            .send_messages(
                &self.stream_id,
                &self.topic_id,
                &partitioning,
                &mut messages,
            )
            .await
            .with_context(|| {
                format!(
                    "Problem sending messages to topic with ID: {} and stream with ID: {}",
                    self.topic_id, self.stream_id
                )
            })?;

        event!(target: PRINT_TARGET, Level::INFO,
            "Sent messages to topic with ID: {} and stream with ID: {}",
            self.topic_id,
            self.stream_id,
        );

        Ok(())
    }
}
