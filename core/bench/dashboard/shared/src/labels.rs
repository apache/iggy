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

//! The texts of an iggy-bench run that more than one page shows.
//!
//! They are the parts of a conditions line, the machine name, the version tag, and the number
//! texts. The pages and the head tags that the server writes take them from here, so a run reads
//! the same everywhere.

use crate::delta::Metric;
use crate::format::{format_bytes, format_count, format_ms, format_throughput_mb_s, group_digits};
use crate::identity::{DataVolumeKey, KindFamily};
use crate::metrics::{BYTES_PER_MEGABYTE, rate_limit_bytes};
use crate::summary::BenchmarkSummary;
use bench_report::hardware::BenchmarkHardware;
use bench_report::numeric_parameter::BenchmarkNumericParameter;
use bench_report::options::BenchmarkDurability;
use bench_report::params::BenchmarkDataVolume;
use std::fmt;
use uuid::Uuid;

/// Joins the parts of a one-line text, such as a conditions line or a run name.
pub const CONDITION_SEPARATOR: &str = " · ";
/// Marks a release build next to its version, where a build at a commit names the commit.
pub const RELEASE_LABEL: &str = "release";
/// For example `Nov 4, 2026`.
pub const DAY_FORMAT: &str = "%b %-d, %Y";
/// The first group of a uuid, which names a run in a breadcrumb, a legend or a column.
const SHORT_ID_LENGTH: usize = 8;
/// On EC2, the bench labels a machine `aws_<family>_<size>`, the instance type with `_` instead of
/// the dot.
const EC2_LABEL_PREFIX: &str = "aws_";
const EC2_LABEL_SEPARATOR: char = '_';
const EC2_NAME_PREFIX: &str = "AWS";
const EC2_TYPE_SEPARATOR: char = '.';
/// The bench writes this CPU name when it can't read the CPU.
const UNKNOWN_CPU: &str = "unknown";
/// A brand string ends with the base clock, for example `@ 2.90GHz`.
const CPU_CLOCK_MARK: char = '@';
const CPU_TRADEMARKS: [&str; 3] = ["(R)", "(TM)", "(tm)"];
const CPU_FILLER_WORDS: [&str; 2] = ["CPU", "Processor"];
/// AMD names the core count, for example `16-Core`, which the logical CPUs already tell.
const CPU_CORE_COUNT_SUFFIX: &str = "-Core";
/// The report counts memory in MiB, despite the `_mb` in its field name.
const MEBIBYTES_PER_GIBIBYTE: f64 = 1024.0;

/// The run's conditions in one line: message size, batch size, data volume, rate limit, transport,
/// durability, machine and topology.
#[must_use]
pub fn conditions(summary: &BenchmarkSummary) -> String {
    let key = &summary.workload_key;
    let mut parts = vec![
        message_size_text(key.message_size),
        batch_size_text(key.messages_per_batch),
        data_volume_text(key.data_volume),
        rate_limit_text(key.rate_limit.as_deref()),
        key.transport.to_string(),
    ];
    parts
        .extend(topic_durability(summary).map(|durability| durability_text(durability).to_owned()));
    parts.extend([
        MachineName(&summary.machine).to_string(),
        nodes_text(summary.nodes),
    ]);
    parts.join(CONDITION_SEPARATOR)
}

/// Topic options only take effect in a run that creates the topics, so a run with `reuse_streams`,
/// or a consumer-only run, has no topic durability.
#[must_use]
pub fn topic_durability(summary: &BenchmarkSummary) -> Option<BenchmarkDurability> {
    let key = &summary.workload_key;
    (summary.kind_family != KindFamily::Consumer && !key.client.reuse_streams)
        .then_some(key.topic.durability)
}

/// The message size in bytes, for example `1,000 B messages` or `100 to 1,000 B messages`.
#[must_use]
pub fn message_size_text(size: BenchmarkNumericParameter) -> String {
    format!("{} B messages", numeric_text(size))
}

/// The messages in each batch, for example `250 per batch`.
#[must_use]
pub fn batch_size_text(messages_per_batch: BenchmarkNumericParameter) -> String {
    format!("{} per batch", numeric_text(messages_per_batch))
}

/// For example `rate limit 800 MB/s`. `None` reads `no rate limit`.
#[must_use]
pub fn rate_limit_text(rate_limit: Option<&str>) -> String {
    rate_limit.map_or_else(
        || "no rate limit".to_owned(),
        |rate_limit| format!("rate limit {}", rate_text(rate_limit)),
    )
}

/// A rate limit in throughput units, for example `800 MB/s`.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    reason = "a bench rate limit in bytes is far below 2^53, so `f64` holds it exactly"
)]
pub fn rate_text(rate_limit: &str) -> String {
    rate_limit_bytes(rate_limit).map_or_else(
        || rate_limit.to_owned(),
        |bytes| format_throughput_mb_s(bytes as f64 / BYTES_PER_MEGABYTE),
    )
}

/// The data that a run moves, for example `1,000 batches per actor` or `1.00 GB in total`.
///
/// A report without a configured volume names the batches that its actors completed, for example
/// `248,000 batches in total`.
#[must_use]
pub fn data_volume_text(volume: DataVolumeKey) -> String {
    match volume {
        DataVolumeKey::Configured(BenchmarkDataVolume::MessageBatchesPerActor(batches)) => {
            format!("{} per actor", batches_text(batches.into()))
        }
        DataVolumeKey::Configured(BenchmarkDataVolume::TotalDataBytes(bytes)) => {
            format!("{} in total", format_bytes(bytes))
        }
        DataVolumeKey::CompletedBatches(batches) => format!("{} in total", batches_text(batches)),
    }
}

/// The topic durability in one lowercase word: `replicated` or `persisted`.
#[must_use]
pub const fn durability_text(durability: BenchmarkDurability) -> &'static str {
    match durability {
        BenchmarkDurability::Replicated => "replicated",
        BenchmarkDurability::Persisted => "persisted",
    }
}

/// A bench parameter with grouped digits, for example `40,000`, or a range such as `100 to 1,000`.
#[must_use]
pub fn numeric_text(value: BenchmarkNumericParameter) -> String {
    match value {
        BenchmarkNumericParameter::Value(value) => group_digits(value.into()),
        BenchmarkNumericParameter::Range { min, max } => format!(
            "{} to {}",
            group_digits(min.into()),
            group_digits(max.into())
        ),
    }
}

/// A machine label as a reader sees it: `aws_i4i_4xlarge` reads `AWS i4i.4xlarge`.
///
/// Only a label with exactly one `_` after `aws_` converts, so the name maps back to one label.
/// Every other label, host names included, shows as it is. Filters, URLs and history lines keep
/// the label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MachineName<'a>(pub &'a str);

impl fmt::Display for MachineName<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let instance_type = self
            .0
            .strip_prefix(EC2_LABEL_PREFIX)
            .and_then(|instance_type| instance_type.split_once(EC2_LABEL_SEPARATOR))
            .filter(|(family, size)| {
                !family.is_empty() && !size.is_empty() && !size.contains(EC2_LABEL_SEPARATOR)
            });
        match instance_type {
            Some((family, size)) => {
                write!(
                    formatter,
                    "{EC2_NAME_PREFIX} {family}{EC2_TYPE_SEPARATOR}{size}"
                )
            }
            None => formatter.write_str(self.0),
        }
    }
}

/// The CPU of the machine that ran the bench, without trademark marks, filler words, the core
/// count and the base clock.
///
/// `Intel(R) Xeon(R) Platinum 8375C CPU @ 2.90GHz` reads `Intel Xeon Platinum 8375C`. Search and
/// tooltips keep the brand string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuName<'a>(&'a str);

impl<'a> CpuName<'a> {
    /// `None` when the bench couldn't read the CPU, or the report has no CPU name.
    #[must_use]
    pub fn of(hardware: &'a BenchmarkHardware) -> Option<Self> {
        let brand = hardware.cpu_name.trim();
        (!brand.is_empty() && brand != UNKNOWN_CPU).then_some(Self(brand))
    }

    /// The brand string as the report writes it, without surrounding spaces.
    #[must_use]
    pub const fn brand(self) -> &'a str {
        self.0
    }
}

impl fmt::Display for CpuName<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let words: Vec<_> = self
            .0
            .split_whitespace()
            .take_while(|word| !word.starts_with(CPU_CLOCK_MARK))
            .map(|word| {
                CPU_TRADEMARKS
                    .iter()
                    .fold(word.to_owned(), |word, mark| word.replace(mark, ""))
            })
            .filter(|word| {
                !word.is_empty()
                    && !CPU_FILLER_WORDS.contains(&word.as_str())
                    && !word.ends_with(CPU_CORE_COUNT_SUFFIX)
            })
            .collect();
        formatter.write_str(&words.join(" "))
    }
}

/// For example `12 logical CPUs`. `None` when an older report leaves the count at 0.
#[must_use]
pub fn logical_cpus_text(count: usize) -> Option<String> {
    match count {
        0 => None,
        1 => Some("1 logical CPU".to_owned()),
        _ => Some(format!("{count} logical CPUs")),
    }
}

/// For example `62.7 GiB`. `None` when an older report leaves the memory at 0.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    reason = "the memory of a machine in MiB is far below 2^53, so `f64` holds it exactly"
)]
pub fn memory_text(total_memory_mb: u64) -> Option<String> {
    (total_memory_mb > 0)
        .then(|| format!("{:.1} GiB", total_memory_mb as f64 / MEBIBYTES_PER_GIBIBYTE))
}

/// For example `1 producer` or `4,000 producers`.
#[must_use]
pub fn count_text(count: u64, one: &str, many: &str) -> String {
    match count {
        1 => format!("1 {one}"),
        _ => format!("{} {many}", group_digits(count)),
    }
}

/// The server nodes of a run, for example `1 node` or `3 nodes`.
#[must_use]
pub fn nodes_text(nodes: usize) -> String {
    match nodes {
        1 => "1 node".to_owned(),
        _ => format!("{nodes} nodes"),
    }
}

/// A latency in milliseconds with its unit, for example `1.27 ms`. A negative or non-finite value
/// reads `- ms`.
#[must_use]
pub fn milliseconds(value: f64) -> String {
    format!("{} ms", format_ms(value))
}

/// A message rate with an SI suffix, for example `150.2k msg/s`.
#[must_use]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the text shows whole messages, and `as` saturates, so a negative or NaN rate shows 0"
)]
pub fn messages_text(per_second: f64) -> String {
    format!("{} msg/s", format_count(per_second as u64))
}

/// The short name of `metric`, `Throughput` or a percentile such as `P99.9`.
#[must_use]
pub const fn metric_name(metric: Metric) -> &'static str {
    match metric {
        Metric::Throughput => "Throughput",
        Metric::P50 => "P50",
        Metric::P90 => "P90",
        Metric::P95 => "P95",
        Metric::P99 => "P99",
        Metric::P999 => "P99.9",
    }
}

/// A value of `metric` in its unit, for example `2.07 GB/s` or `1.28 ms`.
#[must_use]
pub fn metric_value_text(metric: Metric, value: f64) -> String {
    match metric {
        Metric::Throughput => format_throughput_mb_s(value),
        Metric::P50 | Metric::P90 | Metric::P95 | Metric::P99 | Metric::P999 => milliseconds(value),
    }
}

/// For example `3f2a9c1b`.
#[must_use]
pub fn short_id(uuid: &Uuid) -> String {
    uuid.to_string().chars().take(SHORT_ID_LENGTH).collect()
}

/// A run among other runs: its short id and version, for example `3f2a9c1b · 0.9.0`.
#[must_use]
pub fn run_name(summary: &BenchmarkSummary) -> String {
    format!(
        "{}{CONDITION_SEPARATOR}{}",
        short_id(&summary.uuid),
        version_tag(summary)
    )
}

/// A build's display text names its commit, which the pages show separately from the version.
#[must_use]
pub fn version_tag(summary: &BenchmarkSummary) -> String {
    match (&summary.commit, &summary.version_order.version) {
        (Some(_), Some(version)) => version.to_string(),
        _ => summary.version.clone(),
    }
}

/// What a run page's head shows next to the version tag: the commit of a build at a commit, for
/// example `commit 91e020636`, or [`RELEASE_LABEL`] for a release. `None` for another build.
#[must_use]
pub fn version_detail(commit: Option<&str>, release: bool) -> Option<String> {
    match (commit, release) {
        (Some(commit), _) => Some(format!("commit {commit}")),
        (None, true) => Some(RELEASE_LABEL.to_owned()),
        (None, false) => None,
    }
}

fn batches_text(batches: u64) -> String {
    match batches {
        1 => "1 batch".to_owned(),
        _ => format!("{} batches", group_digits(batches)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_builds_when_detailed_should_name_commit_else_release() {
        assert_eq!(
            version_detail(Some("91e020636"), false).as_deref(),
            Some("commit 91e020636")
        );
        assert_eq!(
            version_detail(Some("91e020636"), true).as_deref(),
            Some("commit 91e020636")
        );
        assert_eq!(version_detail(None, true).as_deref(), Some(RELEASE_LABEL));
        assert_eq!(version_detail(None, false), None);
    }

    #[test]
    fn given_ec2_label_when_shown_should_name_instance_type() {
        assert_eq!(
            MachineName("aws_i4i_4xlarge").to_string(),
            "AWS i4i.4xlarge"
        );
        assert_eq!(
            MachineName("aws_c7i-flex_large").to_string(),
            "AWS c7i-flex.large"
        );
    }

    #[test]
    fn given_ec2_label_with_dash_in_size_when_shown_should_keep_dash() {
        assert_eq!(
            MachineName("aws_m7i_metal-24xl").to_string(),
            "AWS m7i.metal-24xl"
        );
    }

    #[test]
    fn given_label_not_of_ec2_form_when_shown_should_stay_raw() {
        for label in [
            "atlas",
            "ip-10-0-0-5",
            "aws_i4i",
            "aws_i4i_4x_large",
            "aws__4xlarge",
            "aws_i4i_",
            "AWS_i4i_4xlarge",
            "lab_aws_i4i_4xlarge",
        ] {
            assert_eq!(MachineName(label).to_string(), label);
        }
    }

    fn cpu(brand: &str) -> BenchmarkHardware {
        BenchmarkHardware {
            cpu_name: brand.to_owned(),
            ..BenchmarkHardware::default()
        }
    }

    #[test]
    fn given_cpu_brand_strings_when_shown_should_drop_marks_filler_core_count_and_clock() {
        for (brand, name) in [
            (
                "Intel(R) Xeon(R) Platinum 8375C CPU @ 2.90GHz",
                "Intel Xeon Platinum 8375C",
            ),
            (
                "11th Gen Intel(R) Core(TM) i5-1145G7 @ 2.60GHz",
                "11th Gen Intel Core i5-1145G7",
            ),
            ("AMD Ryzen 5 3600 6-Core Processor", "AMD Ryzen 5 3600"),
            (
                "AMD Ryzen 9 9950X3D 16-Core Processor",
                "AMD Ryzen 9 9950X3D",
            ),
            ("AMD EPYC 7R13 Processor", "AMD EPYC 7R13"),
            ("Apple M4 Max", "Apple M4 Max"),
            ("  Intel(R)  Xeon(R) CPU @2.50GHz ", "Intel Xeon"),
        ] {
            let hardware = cpu(brand);
            let shown = CpuName::of(&hardware).map(|cpu_name| cpu_name.to_string());
            assert_eq!(shown.as_deref(), Some(name), "{brand}");
        }
    }

    #[test]
    fn given_unknown_or_missing_cpu_when_read_should_have_no_name() {
        for brand in ["", "   ", UNKNOWN_CPU] {
            assert_eq!(CpuName::of(&cpu(brand)), None, "{brand:?}");
        }
    }

    #[test]
    fn given_host_counts_when_shown_should_write_logical_cpus_and_gibibytes() {
        assert_eq!(logical_cpus_text(0), None);
        assert_eq!(logical_cpus_text(1).as_deref(), Some("1 logical CPU"));
        assert_eq!(logical_cpus_text(12).as_deref(), Some("12 logical CPUs"));
        assert_eq!(memory_text(0), None);
        assert_eq!(memory_text(64218).as_deref(), Some("62.7 GiB"));
        assert_eq!(memory_text(1024).as_deref(), Some("1.0 GiB"));
    }
}
