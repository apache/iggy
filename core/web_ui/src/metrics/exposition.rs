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

//! Reads the `OpenMetrics` text that the server's scrape routes answer.

use std::collections::BTreeMap;
use std::fmt;

use crate::charts::Unit;

const END_MARKER: &str = "# EOF";
const COUNTER_SUFFIX: &str = "_total";
const BUCKET_SUFFIX: &str = "_bucket";
const COUNT_SUFFIX: &str = "_count";
const BUCKET_LABEL: &str = "le";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Counter,
    Gauge,
    Histogram,
    /// A type this page has no chart for, shown and drawn as it reads.
    Other,
}

impl Kind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Family {
    pub kind: Kind,
    pub help: String,
}

/// One series: its family name, without a counter's `_total`, and its labels
/// in name order, without a histogram's `le`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeriesKey {
    pub name: String,
    pub labels: Vec<(String, String)>,
}

impl SeriesKey {
    /// The unit that the name ends in, by the naming rule of Prometheus.
    pub fn unit(&self) -> Unit {
        if self.name.ends_with("_seconds") {
            Unit::Seconds
        } else if self.name.ends_with("_bytes") {
            Unit::Bytes
        } else {
            Unit::Plain
        }
    }

    /// Whether each of `words`, in lower case, is in the name or in a label,
    /// written as `name=value` or as the exposition does, with quotes. A
    /// counter also goes by its full name, which Prometheus and the docs use.
    pub fn matches(&self, words: &[String], kind: Kind) -> bool {
        // Every render searches every series, mostly for nothing in particular.
        if words.is_empty() {
            return true;
        }
        let mut text = self.to_string();
        if kind == Kind::Counter {
            text.push(' ');
            text.push_str(&self.name);
            text.push_str(COUNTER_SUFFIX);
        }
        for (name, value) in &self.labels {
            text.extend([" ", name, "=", value]);
        }
        let text = text.to_lowercase();
        words.iter().all(|word| text.contains(word))
    }
}

impl fmt::Display for SeriesKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.name)?;
        for (index, (name, value)) in self.labels.iter().enumerate() {
            let open = if index == 0 { "{" } else { ", " };
            write!(formatter, "{open}{name}=\"{value}\"")?;
        }
        if self.labels.is_empty() {
            return Ok(());
        }
        formatter.write_str("}")
    }
}

/// The cumulative buckets of one histogram, bounds ascending.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Buckets {
    pub upper_bounds: Vec<f64>,
    pub cumulative: Vec<f64>,
    pub count: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Reading {
    Number(f64),
    Buckets(Buckets),
}

/// Every series of one node at one moment.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Exposition {
    pub families: BTreeMap<String, Family>,
    pub series: BTreeMap<SeriesKey, Reading>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExpositionError {
    /// Without the end marker, series that are missing look like series the
    /// server does not have.
    #[error("the metrics stopped before their end marker")]
    Truncated,
    #[error("line {line} of the metrics is not valid")]
    Line { line: usize },
}

impl Exposition {
    pub fn parse(text: &str) -> Result<Self, ExpositionError> {
        let mut exposition = Self::default();
        let mut family = String::new();
        for (index, line) in text.lines().enumerate() {
            if line == END_MARKER {
                return Ok(exposition);
            }
            let invalid = || ExpositionError::Line { line: index + 1 };
            if let Some(comment) = line.strip_prefix('#') {
                exposition.read_comment(comment.trim_start(), &mut family);
            } else if !line.trim().is_empty() {
                exposition.read_sample(line, &family).ok_or_else(invalid)?;
            }
        }
        Err(ExpositionError::Truncated)
    }

    /// HELP comes before TYPE, and each shard repeats both for its families.
    fn read_comment(&mut self, comment: &str, current: &mut String) {
        let mut words = comment.splitn(3, ' ');
        let (Some(keyword), Some(name)) = (words.next(), words.next()) else {
            return;
        };
        let rest = words.next().unwrap_or_default();
        if !matches!(keyword, "HELP" | "TYPE") {
            return;
        }
        name.clone_into(current);
        let family = self
            .families
            .entry(name.to_owned())
            .or_insert_with(|| Family {
                kind: Kind::Other,
                help: String::new(),
            });
        if keyword == "HELP" {
            // The client library ends every help text with a full stop.
            family.help = unescape(rest.trim_end_matches('.'));
        } else {
            family.kind = match rest {
                "counter" => Kind::Counter,
                "gauge" => Kind::Gauge,
                "histogram" => Kind::Histogram,
                _ => Kind::Other,
            };
        }
    }

    fn read_sample(&mut self, line: &str, family: &str) -> Option<()> {
        let name_end = line.find(['{', ' '])?;
        let (sample, rest) = line.split_at(name_end);
        let (mut labels, rest) = match rest.strip_prefix('{') {
            Some(rest) => read_labels(rest)?,
            None => (Vec::new(), rest),
        };
        // A timestamp or an exemplar can follow the value.
        let value = read_number(rest.split_whitespace().next()?)?;
        let suffix = sample.strip_prefix(family).filter(|_| !family.is_empty());
        let kind = self
            .families
            .get(family)
            .map_or(Kind::Other, |family| family.kind);
        let (Some(suffix), Kind::Histogram) = (suffix, kind) else {
            let name = match (suffix, kind) {
                (Some(COUNTER_SUFFIX), Kind::Counter) | (Some(""), _) => family,
                // The creation time of a counter is not a series of its own.
                (Some("_created"), Kind::Counter) => return Some(()),
                _ => sample,
            };
            labels.sort();
            let key = SeriesKey {
                name: name.to_owned(),
                labels,
            };
            let _: Option<Reading> = self.series.insert(key, Reading::Number(value));
            return Some(());
        };
        let bound = labels
            .iter()
            .position(|(name, _)| name == BUCKET_LABEL)
            .map(|position| labels.remove(position).1);
        labels.sort();
        let key = SeriesKey {
            name: family.to_owned(),
            labels,
        };
        let reading = self
            .series
            .entry(key)
            .or_insert_with(|| Reading::Buckets(Buckets::default()));
        let Reading::Buckets(buckets) = reading else {
            return None;
        };
        match suffix {
            BUCKET_SUFFIX => {
                let bound = read_number(&bound?)?;
                let ascending = buckets.upper_bounds.last().is_none_or(|last| *last < bound);
                if !ascending {
                    return None;
                }
                buckets.upper_bounds.push(bound);
                buckets.cumulative.push(value);
            }
            COUNT_SUFFIX => buckets.count = value,
            _ => {}
        }
        Some(())
    }
}

/// Reads `name="value",…}` and returns the text after the brace.
fn read_labels(mut text: &str) -> Option<(Vec<(String, String)>, &str)> {
    let mut labels = Vec::new();
    loop {
        if let Some(rest) = text.strip_prefix('}') {
            return Some((labels, rest));
        }
        let (name, rest) = text.split_once("=\"")?;
        let end = closing_quote(rest)?;
        labels.push((name.to_owned(), unescape(&rest[..end])));
        text = &rest[end + 1..];
        text = text.strip_prefix(',').unwrap_or(text);
    }
}

fn closing_quote(text: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, byte) in text.bytes().enumerate() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b'"' => return Some(index),
            _ => {}
        }
    }
    None
}

fn unescape(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            plain.push(character);
            continue;
        }
        match characters.next() {
            Some('n') => plain.push('\n'),
            Some(escaped) => plain.push(escaped),
            None => plain.push('\\'),
        }
    }
    plain
}

/// Rust reads `+Inf`, `-Inf` and `NaN` in any case.
fn read_number(text: &str) -> Option<f64> {
    text.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"# HELP http_requests total count of requests.
# TYPE http_requests counter
http_requests_total 12
# HELP streams total count of streams.
# TYPE streams gauge
streams 3
# HELP pump_tick_lateness_seconds how late.
# TYPE pump_tick_lateness_seconds histogram
pump_tick_lateness_seconds_sum{shard="0"} 0.5
pump_tick_lateness_seconds_count{shard="0"} 7
pump_tick_lateness_seconds_bucket{le="0.001",shard="0"} 2
pump_tick_lateness_seconds_bucket{le="0.002",shard="0"} 5
pump_tick_lateness_seconds_bucket{le="+Inf",shard="0"} 7
# HELP frame_drops frames shed.
# TYPE frame_drops counter
frame_drops_total{shard="1",variant="a",reason="full"} 4
# EOF
"#;

    fn key(name: &str, labels: &[(&str, &str)]) -> SeriesKey {
        SeriesKey {
            name: name.to_owned(),
            labels: labels
                .iter()
                .map(|(label, value)| ((*label).to_owned(), (*value).to_owned()))
                .collect(),
        }
    }

    #[test]
    fn given_every_kind_when_parsing_should_name_series_by_family() {
        let exposition = Exposition::parse(SAMPLE).unwrap();
        assert_eq!(exposition.series.len(), 4);
        assert_eq!(
            exposition.series[&key("http_requests", &[])],
            Reading::Number(12.0)
        );
        assert_eq!(exposition.families["http_requests"].kind, Kind::Counter);
        assert_eq!(
            exposition.families["streams"].help,
            "total count of streams"
        );
        let labels = [("reason", "full"), ("shard", "1"), ("variant", "a")];
        assert_eq!(
            exposition.series[&key("frame_drops", &labels)],
            Reading::Number(4.0)
        );
    }

    #[test]
    fn given_histogram_when_parsing_should_gather_its_buckets_in_one_series() {
        let exposition = Exposition::parse(SAMPLE).unwrap();
        let lateness = key("pump_tick_lateness_seconds", &[("shard", "0")]);
        assert_eq!(
            exposition.series[&lateness],
            Reading::Buckets(Buckets {
                upper_bounds: vec![0.001, 0.002, f64::INFINITY],
                cumulative: vec![2.0, 5.0, 7.0],
                count: 7.0,
            })
        );
    }

    #[test]
    fn given_no_end_marker_when_parsing_should_report_truncation() {
        let cut = SAMPLE.trim_end().trim_end_matches(END_MARKER);
        assert_eq!(Exposition::parse(cut), Err(ExpositionError::Truncated));
    }

    #[test]
    fn given_escaped_label_when_parsing_should_restore_it() {
        let text = "# TYPE topic_messages gauge\n\
                    topic_messages{topic=\"a\\\"b\\\\c, }d\\n\"} 1\n# EOF\n";
        let exposition = Exposition::parse(text).unwrap();
        let topic = key("topic_messages", &[("topic", "a\"b\\c, }d\n")]);
        assert!(exposition.series.contains_key(&topic));
    }

    #[test]
    fn given_malformed_sample_when_parsing_should_name_its_line() {
        for sample in ["streams three", "streams{a=\"b} 1", "streams"] {
            let text = format!("# TYPE streams gauge\n{sample}\n# EOF\n");
            assert_eq!(
                Exposition::parse(&text),
                Err(ExpositionError::Line { line: 2 }),
                "{sample}"
            );
        }
    }

    #[test]
    fn given_families_whose_names_overlap_when_parsing_should_keep_them_apart() {
        let text = "# TYPE polls counter\npolls_total 1\n\
                    # TYPE polls_below_window counter\npolls_below_window_total 2\n# EOF\n";
        let exposition = Exposition::parse(text).unwrap();
        assert_eq!(exposition.series[&key("polls", &[])], Reading::Number(1.0));
        assert_eq!(
            exposition.series[&key("polls_below_window", &[])],
            Reading::Number(2.0)
        );
    }

    #[test]
    fn given_series_name_when_reading_its_unit_should_follow_the_suffix() {
        assert_eq!(key("pump_tick_lateness_seconds", &[]).unit(), Unit::Seconds);
        assert_eq!(key("data_disk_free_bytes", &[]).unit(), Unit::Bytes);
        assert_eq!(key("streams", &[]).unit(), Unit::Plain);
    }

    fn matches(series: &SeriesKey, query: &str, kind: Kind) -> bool {
        let words: Vec<_> = query.split(' ').map(str::to_owned).collect();
        series.matches(&words, kind)
    }

    #[test]
    fn given_words_when_searching_should_match_names_and_labels() {
        let series = key("Frame_drops", &[("reason", "full"), ("shard", "1")]);
        for query in ["frame", "drops shard=1", "shard=\"1\" full", "reason"] {
            assert!(matches(&series, query, Kind::Counter), "{query}");
        }
        for query in ["shard=2", "drops empty"] {
            assert!(!matches(&series, query, Kind::Counter), "{query}");
        }
        assert!(series.matches(&[], Kind::Counter));
    }

    #[test]
    fn given_documented_counter_name_when_searching_should_find_it() {
        let series = key("http_requests", &[("shard", "0")]);
        assert!(matches(
            &series,
            "http_requests_total shard=0",
            Kind::Counter
        ));
        assert!(!matches(&series, "http_requests_total", Kind::Gauge));
    }
}
