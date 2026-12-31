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

use crate::args::{
    common::IggyBenchArgs, defaults::DEFAULT_NUMBER_OF_CONSUMERS, props::BenchmarkKindProps,
    transport::BenchmarkTransportCommand,
};
use bench_report::options::BenchmarkOffsets;
use clap::{CommandFactory, Parser, ValueEnum, error::ErrorKind};
use iggy::prelude::IggyByteSize;
use std::num::NonZeroU32;

#[derive(Parser, Debug, Clone)]
pub struct PinnedConsumerArgs {
    #[command(subcommand)]
    pub transport: BenchmarkTransportCommand,

    /// Number of streams
    /// If not provided then number of streams will be equal to number of consumers.
    #[arg(long, short = 's')]
    pub streams: Option<NonZeroU32>,

    /// Number of consumers
    #[arg(long, short = 'c', default_value_t = DEFAULT_NUMBER_OF_CONSUMERS)]
    pub consumers: NonZeroU32,

    /// First offset, or the inclusive lower bound for random polls. Defaults to zero.
    #[arg(long)]
    start_offset: Option<u64>,

    /// How to read preloaded data with the low-level API. Defaults to sequential.
    #[arg(long, value_enum)]
    offset_pattern: Option<OffsetPattern>,

    /// Random offset seed of the first consumer. Defaults to zero.
    #[arg(long)]
    seed: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum OffsetPattern {
    Sequential,
    Random,
}

impl PinnedConsumerArgs {
    pub fn offsets(&self) -> Option<BenchmarkOffsets> {
        let start_offset = self.start_offset.unwrap_or_default();
        match self.offset_pattern {
            Some(OffsetPattern::Random) => Some(BenchmarkOffsets::Random {
                start_offset,
                seed: self.seed.unwrap_or_default(),
            }),
            None if self.start_offset.is_none() => None,
            Some(OffsetPattern::Sequential) | None => {
                Some(BenchmarkOffsets::Sequential { start_offset })
            }
        }
    }

    pub fn validate_offsets(&self, high_level_api: bool) -> Result<(), &'static str> {
        if self.seed.is_some() && self.offset_pattern != Some(OffsetPattern::Random) {
            return Err("--seed requires --offset-pattern random");
        }
        if high_level_api && self.offsets().is_some() {
            return Err(
                "--start-offset and --offset-pattern require the low-level API. Remove --high-level-api",
            );
        }
        Ok(())
    }
}

impl BenchmarkKindProps for PinnedConsumerArgs {
    fn streams(&self) -> u32 {
        self.streams.unwrap_or(self.consumers).get()
    }

    fn partitions(&self) -> u32 {
        0
    }

    fn consumers(&self) -> u32 {
        self.consumers.get()
    }

    fn producers(&self) -> u32 {
        0
    }

    fn transport_command(&self) -> &BenchmarkTransportCommand {
        &self.transport
    }

    fn number_of_consumer_groups(&self) -> u32 {
        0
    }

    fn max_topic_size(&self) -> Option<IggyByteSize> {
        None
    }

    fn validate(&self) {
        let mut cmd = IggyBenchArgs::command();
        let streams = self.streams();
        let consumers = self.consumers();
        if streams > consumers {
            cmd.error(
                ErrorKind::ArgumentConflict,
                format!("For pinned consumer, number of streams ({streams}) must be less than or equal to the number of consumers ({consumers}).",
            ))
            .exit();
        }
    }
}
