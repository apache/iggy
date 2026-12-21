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

use crate::args::common::{parse_micros, timestamp_from_micros};
use chrono::DateTime;
use clap::builder::NonEmptyStringValueParser;
use clap::{ArgGroup, Args, Subcommand};
use iggy::prelude::*;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

const MICROSECOND_FRACTION_DIGITS: usize = 6;
const NANOS_PER_MICROSECOND: u128 = 1_000;

#[derive(Debug, Clone, Subcommand)]
pub enum MessageAction {
    /// Send messages to given topic ID and given stream ID
    ///
    /// Stream ID can be specified as a stream name or ID
    /// Topic ID can be specified as a topic name or ID
    ///
    /// Examples
    ///  iggy message send 1 2 message
    ///  iggy message send stream 2 "long message"
    ///  iggy message send 1 topic message1 message2 message3
    ///  iggy message send stream topic "long message with spaces"
    #[clap(verbatim_doc_comment, visible_alias = "s")]
    Send(SendMessagesArgs),
    /// Poll messages from given topic ID and given stream ID
    ///
    /// Stream ID can be specified as a stream name or ID
    /// Topic ID can be specified as a topic name or ID
    ///
    /// Examples:
    ///  iggy message poll --offset 0 1 2 1
    ///  iggy message poll --offset 0 stream 2 1
    ///  iggy message poll --offset 0 1 topic 1
    ///  iggy message poll --offset 0 stream topic 1
    ///  iggy message poll --timestamp 2026-10-08T10:00:00Z stream topic 1
    ///  iggy message poll --timestamp 1791453600000000 stream topic 1
    ///  iggy message poll --since 15min stream topic 1
    ///  iggy message poll --first --follow stream topic 0
    ///  iggy message poll --consumer-group group --next stream topic
    ///  iggy message poll --consumer-group group --next --follow stream topic
    #[clap(verbatim_doc_comment, visible_alias = "p")]
    Poll(PollMessagesArgs),
}

#[derive(Debug, Clone, Args)]
pub struct SendMessagesArgs {
    /// ID of the stream to which the message will be sent
    ///
    /// Stream ID can be specified as a stream name or ID
    #[arg(value_parser = clap::value_parser!(Identifier))]
    pub(crate) stream_id: Identifier,
    /// ID of the topic to which the message will be sent
    ///
    /// Topic ID can be specified as a topic name or ID
    #[arg(value_parser = clap::value_parser!(Identifier))]
    pub(crate) topic_id: Identifier,
    /// ID of the partition to which the message will be sent
    #[clap(short, long, group = "partitioning")]
    pub(crate) partition_id: Option<u32>,
    /// Messages key which will be used to partition the messages
    ///
    /// The key must contain 1 to 255 bytes. Binary clients resolve the partition ID; HTTP resolves it on the server.
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, value_parser = parse_message_key, group = "partitioning")]
    pub(crate) message_key: Option<String>,
    /// Messages to be sent
    ///
    /// If no messages are provided, the command will read the messages from the
    /// standard input and each line will be sent as a separate message.
    /// If messages are provided, they will be sent as is. If message contains
    /// spaces, it should be enclosed in quotes. Limit of the messages and size
    /// of each message is defined by the used shell.
    /// An empty message ("" or an empty line) is sent with an empty payload.
    #[clap(verbatim_doc_comment)]
    #[clap(group = "input_messages")]
    pub(crate) messages: Option<Vec<String>>,
    /// Comma separated list of key:kind:value, sent as header with the message
    ///
    /// Headers are comma separated key-value pairs that can be sent with the message.
    /// Kind can be one of the following: raw, string, bool, int8, int16, int32, int64,
    /// int128, uint8, uint16, uint32, uint64, uint128, float32, float64
    #[clap(verbatim_doc_comment)]
    #[clap(short = 'H', long, value_parser = parse_key_val, value_delimiter = ',')]
    pub(crate) headers: Vec<(HeaderKey, HeaderValue)>,
    /// Input file with messages to be sent
    ///
    /// File should contain messages stored in binary format. If the file does
    /// not exist, the command will fail. If the file is not specified, the command
    /// will read the messages from the standard input and each line will
    /// be sent as a separate message. If the file is specified, the messages
    /// will be read from the file and sent as is. Option cannot be used
    /// with the messages option (messages given as command line arguments).
    #[clap(verbatim_doc_comment)]
    #[clap(long, value_parser = NonEmptyStringValueParser::new(), group = "input_messages")]
    pub(crate) input_file: Option<String>,
}

fn parse_message_key(value: &str) -> Result<String, IggyError> {
    Partitioning::messages_key_str(value).map(|_| value.to_owned())
}

/// Parse Header Key, Kind and Value from the string separated by a ':'
fn parse_key_val(s: &str) -> Result<(HeaderKey, HeaderValue), IggyError> {
    let parts = s.splitn(3, ':').collect::<Vec<_>>();

    if parts.len() != 3 {
        return Err(IggyError::InvalidFormat);
    }

    let key = HeaderKey::from_str(parts[0])?;
    let kind = HeaderKind::from_str(&parts[1].to_lowercase())?;
    let value_str = parts[2];

    let value = match kind {
        HeaderKind::Raw => HeaderValue::try_from(value_str.as_bytes())?,
        HeaderKind::String => HeaderValue::try_from(value_str)?,
        HeaderKind::Bool => value_str
            .parse::<bool>()
            .map_err(|_| IggyError::InvalidBooleanValue)?
            .into(),
        HeaderKind::Int8 => value_str
            .parse::<i8>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Int16 => value_str
            .parse::<i16>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Int32 => value_str
            .parse::<i32>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Int64 => value_str
            .parse::<i64>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Int128 => value_str
            .parse::<i128>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Uint8 => value_str
            .parse::<u8>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Uint16 => value_str
            .parse::<u16>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Uint32 => value_str
            .parse::<u32>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Uint64 => value_str
            .parse::<u64>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Uint128 => value_str
            .parse::<u128>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Float32 => value_str
            .parse::<f32>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
        HeaderKind::Float64 => value_str
            .parse::<f64>()
            .map_err(|_| IggyError::InvalidNumberValue)?
            .into(),
    };

    Ok((key, value))
}

#[derive(Debug, Clone, Args)]
#[command(group = ArgGroup::new("polling_strategy").required(true))]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is a separate flag of the poll command"
)]
#[expect(
    clippy::doc_markdown,
    reason = "clap prints these doc comments as help text, where backticks would show"
)]
pub struct PollMessagesArgs {
    /// ID of the stream from which message will be polled
    ///
    /// Stream ID can be specified as a stream name or ID
    #[arg(value_parser = clap::value_parser!(Identifier))]
    pub(crate) stream_id: Identifier,
    /// ID of the topic from which message will be polled
    ///
    /// Topic ID can be specified as a topic name or ID
    #[arg(value_parser = clap::value_parser!(Identifier))]
    pub(crate) topic_id: Identifier,
    /// Partition ID from which message will be polled
    ///
    /// Required unless a consumer group is set with --consumer-group,
    /// in which case the server assigns the partitions to the group member.
    #[clap(verbatim_doc_comment)]
    #[arg(value_parser = clap::value_parser!(u32).range(0..), required_unless_present = "consumer_group")]
    pub(crate) partition_id: Option<u32>,
    /// Number of messages to poll
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    pub(crate) message_count: u32,
    /// Auto commit offset
    ///
    /// Flag indicates whether to commit offset on the server automatically
    /// after polling the messages.
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = false)]
    pub(crate) auto_commit: bool,
    /// Polling strategy - offset to start polling messages from
    ///
    /// Offset must be specified as a number
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, group = "polling_strategy")]
    pub(crate) offset: Option<u64>,
    /// Polling strategy - start polling from the first message in the partition
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = false, group = "polling_strategy")]
    pub(crate) first: bool,
    /// Polling strategy - start polling from the last message in the partition
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = false, group = "polling_strategy")]
    pub(crate) last: bool,
    /// Polling strategy - start polling from the next message
    ///
    /// Start polling after the last polled message based
    /// on the stored consumer offset
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = false, group = "polling_strategy")]
    pub(crate) next: bool,
    /// Polling strategy - start at or after the given timestamp
    ///
    /// Use an RFC 3339 timestamp, Unix microseconds, or a positive duration such as 15min.
    /// Relative durations use the CLI host's clock.
    #[clap(verbatim_doc_comment, long, value_name = "TIME", group = "polling_strategy", value_parser = parse_poll_timestamp)]
    pub(crate) timestamp: Option<IggyTimestamp>,
    /// Polling strategy - look back from the CLI host's current time (e.g. 15min)
    #[clap(long, value_name = "DURATION", group = "polling_strategy", value_parser = parse_since)]
    pub(crate) since: Option<IggyTimestamp>,
    /// Regular consumer which will poll messages
    ///
    /// Consumer ID can be specified as a consumer name or ID
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = Identifier::default(), value_parser = clap::value_parser!(Identifier))]
    pub(crate) consumer: Identifier,
    /// Name of the consumer group which will poll messages
    ///
    /// The CLI joins the group, polls the partitions that the server assigns
    /// to it and leaves the group on exit, also after Ctrl-C or an error.
    /// The group must already exist. Cannot be combined with --consumer,
    /// --offset or PARTITION_ID. A number is also read as a name, so use
    /// the group name rather than its ID.
    ///
    /// With --auto-commit, the group offset moves past each message once it
    /// is printed. Requires --next.
    #[clap(verbatim_doc_comment)]
    #[clap(short = 'g', long, value_parser = NonEmptyStringValueParser::new(), conflicts_with_all = ["consumer", "offset", "partition_id"])]
    pub(crate) consumer_group: Option<String>,
    /// Keep polling until interrupted with Ctrl-C
    ///
    /// Follow one partition or a consumer group. Each message is printed as it arrives.
    /// A partition poll continues from the next offset after each batch.
    /// Only --auto-commit updates the stored offset.
    /// Cannot be combined with --message-count. With --consumer-group and
    /// without this flag, the command stops after --message-count messages
    /// or once no message arrives for five seconds.
    #[clap(verbatim_doc_comment)]
    #[clap(long, conflicts_with = "message_count")]
    pub(crate) follow: bool,
    /// Include the message headers in the output
    ///
    /// Flag indicates whether to include headers in the output
    /// after polling the messages.
    #[clap(verbatim_doc_comment)]
    #[clap(short, long, default_value_t = false)]
    pub(crate) show_headers: bool,
    /// Store polled message into file in binary format
    ///
    /// Polled messages will be stored in the file in binary format.
    /// File can be used to replay the messages later. If the file
    /// already exists, the messages will be appended to the file.
    /// If the file does not exist, it will be created.
    /// If the file is not specified, the messages will be printed
    /// to the standard output.
    #[clap(verbatim_doc_comment)]
    #[clap(long, value_parser = NonEmptyStringValueParser::new())]
    pub(crate) output_file: Option<String>,
}

impl PollMessagesArgs {
    pub(crate) fn polling_strategy(&self) -> PollingStrategy {
        match (self.timestamp.or(self.since), self.offset) {
            (Some(timestamp), _) => PollingStrategy::timestamp(timestamp),
            (None, Some(offset)) => PollingStrategy::offset(offset),
            (None, None) if self.first => PollingStrategy::first(),
            (None, None) if self.last => PollingStrategy::last(),
            (None, None) => PollingStrategy::next(),
        }
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        if self.auto_commit && self.consumer_group.is_some() && !self.next {
            anyhow::bail!("--auto-commit with --consumer-group requires --next");
        }
        Ok(())
    }
}

fn parse_poll_timestamp(raw: &str) -> Result<IggyTimestamp, String> {
    if raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return parse_micros(raw);
    }
    if let Ok(time) = DateTime::parse_from_rfc3339(raw) {
        let micros = u64::try_from(time.timestamp_micros())
            .map_err(|_| "timestamp is before the Unix epoch")?;
        // RFC 3339 permits more fractional digits than chrono retains.
        let round_up = raw.split_once('.').is_some_and(|(_, fraction)| {
            fraction
                .bytes()
                .take_while(u8::is_ascii_digit)
                .skip(MICROSECOND_FRACTION_DIGITS)
                .any(|digit| digit != b'0')
        });
        return timestamp_from_micros(micros + u64::from(round_up));
    }
    let duration = IggyDuration::from_str(raw).map_err(|_| {
        "expected an RFC 3339 timestamp such as 2026-10-08T10:00:00Z, Unix microseconds, or a duration such as 15min"
    })?;
    timestamp_since(duration)
}

fn parse_since(raw: &str) -> Result<IggyTimestamp, String> {
    let duration = IggyDuration::from_str(raw)
        .map_err(|_| "expected a positive duration with a unit, such as 15min")?;
    timestamp_since(duration)
}

fn timestamp_since(duration: IggyDuration) -> Result<IggyTimestamp, String> {
    if duration.is_zero() {
        return Err("expected a positive duration".into());
    }
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|now| now.checked_sub(duration.get_duration()))
        .ok_or("timestamp is before the Unix epoch")?;
    let micros = u64::try_from(since_epoch.as_nanos().div_ceil(NANOS_PER_MICROSECOND))
        .map_err(|_| "timestamp exceeds the Unix microsecond range")?;
    timestamp_from_micros(micros)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::{Command, IggyConsoleArgs};
    use clap::Parser;
    use std::str::FromStr;

    #[test]
    fn given_absolute_poll_timestamp_should_use_first_microsecond_at_or_after_it() {
        for (input, expected) in [
            ("0", 0),
            ("1123456", 1_123_456),
            ("1970-01-01T01:00:01.123456+01:00", 1_123_456),
            ("1970-01-01T00:00:01.1234567Z", 1_123_457),
            ("1970-01-01T00:00:01.1234560001Z", 1_123_457),
        ] {
            assert_eq!(
                parse_poll_timestamp(input).unwrap().as_micros(),
                expected,
                "{input}"
            );
        }
    }

    #[test]
    fn given_relative_poll_time_should_use_the_local_clock() {
        const FIFTEEN_MINUTES_IN_MICROS: u64 = 900_000_000;
        for option in ["--timestamp", "--since"] {
            let earliest = IggyTimestamp::now().as_micros();
            let parsed = IggyConsoleArgs::try_parse_from([
                "iggy", "message", "poll", option, "15min", "stream", "topic", "0",
            ])
            .unwrap();
            let Some(Command::Message(MessageAction::Poll(args))) = parsed.command else {
                panic!("Expected the message poll command");
            };
            let latest = IggyTimestamp::now().as_micros() + 1;
            let local_time = args.polling_strategy().value + FIFTEEN_MINUTES_IN_MICROS;
            assert!((earliest..=latest).contains(&local_time));
        }
    }

    #[test]
    fn given_invalid_poll_timestamp_should_return_a_parse_error() {
        for input in [
            "yesterday",
            "none",
            "1969-12-31T23:59:59Z",
            "18446744073710s",
        ] {
            assert!(parse_poll_timestamp(input).is_err(), "{input}");
        }
        #[cfg(windows)]
        assert!(parse_poll_timestamp("18446744073709551615").is_err());
    }

    #[test]
    fn given_timestamp_with_another_polling_strategy_should_conflict() {
        for other in [
            &["--first"][..],
            &["--last"],
            &["--next"],
            &["--offset", "0"],
            &["--since", "1h"],
        ] {
            let args = [
                "iggy",
                "message",
                "poll",
                "--timestamp",
                "0",
                "stream",
                "topic",
                "0",
            ];
            let error =
                IggyConsoleArgs::try_parse_from(args.into_iter().chain(other.iter().copied()))
                    .unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
        }
    }

    #[test]
    fn given_valid_message_key_when_sending_should_preserve_key_bytes() {
        let max_key_bytes = usize::from(u8::MAX);
        for key in [
            "x".to_owned(),
            "x".repeat(max_key_bytes),
            format!("{}x", "é".repeat(max_key_bytes / "é".len())),
        ] {
            let parsed = IggyConsoleArgs::try_parse_from([
                "iggy",
                "message",
                "send",
                "--message-key",
                &key,
                "stream",
                "topic",
                "payload",
            ])
            .unwrap();
            let Some(Command::Message(MessageAction::Send(args))) = parsed.command else {
                panic!("Expected the message send command");
            };
            assert_eq!(args.message_key.as_deref(), Some(key.as_str()));
        }
    }

    #[test]
    fn given_consumer_group_with_partition_when_polling_should_fail() {
        let error = IggyConsoleArgs::try_parse_from([
            "iggy",
            "message",
            "poll",
            "--consumer-group",
            "group",
            "--first",
            "stream",
            "topic",
            "0",
        ])
        .unwrap_err();

        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn given_follow_with_partition_when_validating_should_succeed() {
        let parsed = IggyConsoleArgs::try_parse_from([
            "iggy", "message", "poll", "--follow", "--first", "stream", "topic", "0",
        ])
        .unwrap();
        let Some(Command::Message(MessageAction::Poll(args))) = parsed.command else {
            panic!("Expected the message poll command");
        };
        args.validate().unwrap();
    }

    #[test]
    fn given_follow_without_partition_or_group_should_fail() {
        let error = IggyConsoleArgs::try_parse_from([
            "iggy", "message", "poll", "--follow", "--first", "stream", "topic",
        ])
        .unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );
    }

    #[test]
    fn given_follow_with_message_count_when_parsing_should_fail() {
        let error = IggyConsoleArgs::try_parse_from([
            "iggy",
            "message",
            "poll",
            "--consumer-group",
            "group",
            "--follow",
            "--message-count",
            "5",
            "--first",
            "stream",
            "topic",
        ])
        .unwrap_err();

        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn given_auto_commit_with_consumer_group_and_last_when_validating_should_fail() {
        let parsed = IggyConsoleArgs::try_parse_from([
            "iggy",
            "message",
            "poll",
            "--consumer-group",
            "group",
            "--auto-commit",
            "--last",
            "stream",
            "topic",
        ])
        .unwrap();
        let Some(Command::Message(MessageAction::Poll(args))) = parsed.command else {
            panic!("Expected the message poll command");
        };
        assert!(args.validate().is_err());
    }

    #[test]
    fn parse_key_val_should_parse_string() {
        let expected_value: &str = "value";
        let result = parse_key_val(&format!("key:String:{expected_value}"));
        assert!(result.is_ok());
        let (key, value) = result.unwrap();
        assert_eq!(key, HeaderKey::from_str("key").unwrap());
        assert_eq!(value.as_str().unwrap(), expected_value);
    }

    #[test]
    fn parse_key_val_should_parse_uint8() {
        let expected_value: u8 = 4;
        let result = parse_key_val(&format!("key:uint8:{expected_value}"));
        assert!(result.is_ok());
        let (key, value) = result.unwrap();
        assert_eq!(key, HeaderKey::from_str("key").unwrap());
        assert_eq!(value.as_uint8().unwrap(), expected_value);
    }

    #[test]
    fn parse_key_val_should_parse_float64() {
        let expected_value: f64 = 42.0;
        let result = parse_key_val(&format!("key:float64:{expected_value}"));
        assert!(result.is_ok());
        let (key, value) = result.unwrap();
        assert_eq!(key, HeaderKey::from_str("key").unwrap());
        assert_eq!(value.as_float64().unwrap(), expected_value);
    }

    #[test]
    fn parse_key_val_should_parse_bool() {
        let expected_value = true;
        let result = parse_key_val(&format!("key:bool:{expected_value}"));
        assert!(result.is_ok());
        let (key, value) = result.unwrap();
        assert_eq!(key, HeaderKey::from_str("key").unwrap());
        assert_eq!(value.as_bool().unwrap(), expected_value);
    }

    #[test]
    fn parse_key_val_to_less_params_should_return_err() {
        let result = parse_key_val("key:string");
        assert!(result.is_err());
    }

    #[test]
    fn parse_key_val_wrong_kind_should_return_err() {
        let result = parse_key_val("key:strin:value");
        assert!(result.is_err());
    }

    #[test]
    fn parse_key_val_no_matching_value_should_return_err() {
        let result = parse_key_val("key:uint8:69.42");
        assert!(result.is_err());
    }

    #[test]
    fn parse_key_val_should_preserve_value_case() {
        let expected_value = "HelloWorld";
        let result = parse_key_val(&format!("key:string:{expected_value}"));
        assert!(result.is_ok());
        let (_, value) = result.unwrap();
        assert_eq!(value.as_str().unwrap(), expected_value);
    }

    #[test]
    fn parse_key_val_should_preserve_colons_in_value() {
        let expected_value = "http://example.com:8080";
        let result = parse_key_val(&format!("url:string:{expected_value}"));
        assert!(result.is_ok());
        let (key, value) = result.unwrap();
        assert_eq!(key, HeaderKey::from_str("url").unwrap());
        assert_eq!(value.as_str().unwrap(), expected_value);
    }
}
