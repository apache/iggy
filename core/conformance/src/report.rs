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

//! `JUnit` XML for CI, and the matrix of test, SDK and outcome.
//!
//! A failure or a skip that the skip list names counts apart from a new one,
//! with the issue of its entry, so a report tells a known gap from a
//! regression.

use crate::runner::{Listed, RunReport, TestReport, Verdict};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

/// Counts of one run. `failed` counts the failures that no divergence names,
/// and `known` the failures that one names.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Totals {
    /// Tests that passed.
    pub passed: usize,
    /// Failures that no entry of the skip list names. Each one fails the run.
    pub failed: usize,
    /// Failures that a divergence of the skip list names.
    pub known: usize,
    /// Tests that skipped, listed or not.
    pub skipped: usize,
    /// Tests that could not run: an agent failure, or a mistake in the file.
    pub errored: usize,
}

impl Totals {
    /// Counts the verdicts of `tests`.
    #[must_use]
    pub fn of<'a>(tests: impl IntoIterator<Item = &'a TestReport>) -> Self {
        let mut totals = Self::default();
        for test in tests {
            match (&test.verdict, &test.listed) {
                (Verdict::Passed, _) => totals.passed += 1,
                (Verdict::Failed(_), None) => totals.failed += 1,
                (Verdict::Failed(_), Some(_)) => totals.known += 1,
                (Verdict::Skipped(_), _) => totals.skipped += 1,
                (Verdict::Errored(_), _) => totals.errored += 1,
            }
        }
        totals
    }
}

/// Why a finished run fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RunFailure {
    /// Tests failed outside the skip list, or errored.
    #[error("{failed} tests failed outside the skip list, and {errored} errored")]
    Tests {
        /// Failures that no entry of the skip list names.
        failed: usize,
        /// Tests that could not run.
        errored: usize,
    },
    /// This many rules of the skip list do not hold for the run.
    #[error("{0} rules of the skip list do not hold")]
    SkipList(usize),
    /// No test passed or failed.
    #[error("no test passed or failed, so the run checked nothing")]
    NothingRan,
}

impl Totals {
    /// The run fails on a failure that no divergence names, on an error, on
    /// a broken rule of the skip list, and when no test passed or failed: an
    /// empty corpus, a filter that matches nothing, or a run whose tests all
    /// skipped, such as one without the deployments that they need.
    ///
    /// # Errors
    ///
    /// Returns the first of these reasons.
    pub const fn verdict(&self, violations: usize) -> Result<(), RunFailure> {
        if self.failed + self.errored > 0 {
            return Err(RunFailure::Tests {
                failed: self.failed,
                errored: self.errored,
            });
        }
        if violations > 0 {
            return Err(RunFailure::SkipList(violations));
        }
        if self.passed + self.failed + self.known == 0 {
            return Err(RunFailure::NothingRan);
        }
        Ok(())
    }
}

/// One `testsuite` per test file. A known divergence is a skip that names its
/// issue, since it does not fail the run.
#[must_use]
#[expect(
    clippy::let_underscore_must_use,
    reason = "formatting into a String cannot fail"
)]
pub fn junit_xml(report: &RunReport) -> String {
    let mut files: BTreeMap<&str, Vec<&TestReport>> = BTreeMap::new();
    for test in &report.tests {
        files.entry(test.file.as_str()).or_default().push(test);
    }
    let totals = Totals::of(&report.tests);
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    let _ = writeln!(
        xml,
        "<testsuites name=\"iggy-conformance {}\" tests=\"{}\" failures=\"{}\" errors=\"{}\" skipped=\"{}\">",
        escape(&report.sdk),
        report.tests.len(),
        totals.failed,
        totals.errored,
        totals.skipped + totals.known
    );
    for (file, tests) in files {
        let file_totals = Totals::of(tests.iter().copied());
        let _ = writeln!(
            xml,
            "  <testsuite name=\"{}/{}\" tests=\"{}\" failures=\"{}\" errors=\"{}\" skipped=\"{}\">",
            escape(&report.sdk),
            escape(file),
            tests.len(),
            file_totals.failed,
            file_totals.errored,
            file_totals.skipped + file_totals.known
        );
        let class = class_name(&report.sdk, file);
        for test in tests {
            #[expect(
                clippy::cast_precision_loss,
                reason = "a test lasts far less than 2^53 ms, so the f64 holds the exact count"
            )]
            let seconds = test.duration_ms as f64 / 1000.0;
            let _ = write!(
                xml,
                "    <testcase classname=\"{}\" name=\"{}\" time=\"{seconds:.3}\"",
                escape(&class),
                escape(&test.description)
            );
            let (element, message) = match (&test.verdict, &test.listed) {
                (Verdict::Passed, _) => {
                    xml.push_str("/>\n");
                    continue;
                }
                (Verdict::Failed(reason), Some(listed)) => (
                    "skipped",
                    format!(
                        "known divergence, {}: {} ({reason})",
                        listed.issue, listed.reason
                    ),
                ),
                (Verdict::Failed(reason), None) => ("failure", reason.clone()),
                (Verdict::Skipped(reason), Some(listed)) => (
                    "skipped",
                    format!("{reason} ({}: {})", listed.issue, listed.reason),
                ),
                (Verdict::Skipped(reason), None) => ("skipped", reason.clone()),
                (Verdict::Errored(reason), _) => ("error", reason.clone()),
            };
            let _ = writeln!(
                xml,
                ">\n      <{element} message=\"{}\"/>\n    </testcase>",
                escape(&message)
            );
        }
        xml.push_str("  </testsuite>\n");
    }
    xml.push_str("</testsuites>\n");
    xml
}

/// `rust.faults.lost_send_reply` for `faults/lost_send_reply.yaml`, so that a
/// report groups the tests by SDK, area and file.
fn class_name(sdk: &str, file: &str) -> String {
    let stem = file
        .strip_suffix(".yaml")
        .or_else(|| file.strip_suffix(".yml"))
        .unwrap_or(file);
    format!("{sdk}.{}", stem.replace(['/', '.'], "."))
}

/// A Markdown table of every test against every SDK, then the reason of each
/// outcome that is not a pass. `known` marks a failure that a divergence of
/// the skip list names, and its note links the issue.
#[must_use]
#[expect(
    clippy::let_underscore_must_use,
    reason = "formatting into a String cannot fail"
)]
pub fn matrix_markdown(reports: &[RunReport]) -> String {
    let columns: Vec<String> = reports
        .iter()
        .map(|report| format!("{} ({:?})", report.sdk, report.transport).to_lowercase())
        .collect();
    let ids: BTreeSet<&str> = reports
        .iter()
        .flat_map(|report| report.tests.iter().map(|test| test.id.as_str()))
        .collect();
    let mut markdown = String::from("| Test |");
    for column in &columns {
        let _ = write!(markdown, " {column} |");
    }
    markdown.push_str("\n| --- |");
    for _ in &columns {
        markdown.push_str(" --- |");
    }
    markdown.push('\n');
    for id in &ids {
        let _ = write!(markdown, "| {} |", id.replace('|', "\\|"));
        for report in reports {
            let cell = report
                .tests
                .iter()
                .find(|test| test.id == *id)
                .map_or("not run", outcome_word);
            let _ = write!(markdown, " {cell} |");
        }
        markdown.push('\n');
    }
    let mut notes = String::new();
    for (column, report) in columns.iter().zip(reports) {
        for test in &report.tests {
            let reason = match &test.verdict {
                Verdict::Passed => continue,
                Verdict::Failed(reason) | Verdict::Skipped(reason) | Verdict::Errored(reason) => {
                    reason
                }
            };
            let _ = write!(notes, "- {column}, {}: {}", test.id, outcome_word(test));
            if let Some(Listed {
                issue,
                reason: listed_reason,
            }) = &test.listed
            {
                let _ = write!(
                    notes,
                    ", [{}]({issue}): {listed_reason}",
                    issue_label(issue)
                );
            }
            let _ = writeln!(notes, " ({reason})");
        }
    }
    if !notes.is_empty() {
        markdown.push('\n');
        markdown.push_str(&notes);
    }
    markdown
}

const fn outcome_word(test: &TestReport) -> &'static str {
    match (&test.verdict, &test.listed) {
        (Verdict::Passed, _) => "pass",
        (Verdict::Failed(_), None) => "FAIL",
        (Verdict::Failed(_), Some(_)) => "known",
        (Verdict::Skipped(_), _) => "skip",
        (Verdict::Errored(_), _) => "ERROR",
    }
}

/// `#1234` for a link to issue 1234.
fn issue_label(issue: &str) -> String {
    issue
        .rsplit_once('/')
        .map_or_else(|| issue.to_owned(), |(_, number)| format!("#{number}"))
}

fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            '\n' => escaped.push_str("&#10;"),
            character if character.is_control() => {}
            character => escaped.push(character),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::Transport;

    fn report(sdk: &str, verdict: Verdict, listed: Option<Listed>) -> RunReport {
        RunReport {
            sdk: sdk.to_owned(),
            sdk_version: "1".to_owned(),
            transport: Transport::Tcp,
            tests: vec![TestReport {
                id: "faults/a.yaml#t".to_owned(),
                file: "faults/a.yaml".to_owned(),
                description: "t".to_owned(),
                verdict,
                operation: None,
                answer: None,
                cause: None,
                listed,
                leftovers: Vec::new(),
                duration_ms: 1500,
            }],
        }
    }

    fn known() -> Listed {
        Listed {
            issue: "https://github.com/apache/iggy/issues/12".to_owned(),
            reason: "returns 1009".to_owned(),
        }
    }

    #[test]
    fn given_totals_when_judging_the_run_should_fail_on_new_failures_errors_and_empty_runs() {
        let totals = |passed, failed, known, skipped, errored| Totals {
            passed,
            failed,
            known,
            skipped,
            errored,
        };
        assert_eq!(totals(3, 0, 1, 2, 0).verdict(0), Ok(()));
        assert_eq!(totals(0, 0, 1, 0, 0).verdict(0), Ok(()));
        assert_eq!(
            totals(3, 1, 0, 0, 0).verdict(0),
            Err(RunFailure::Tests {
                failed: 1,
                errored: 0
            })
        );
        assert_eq!(
            totals(3, 0, 0, 0, 1).verdict(0),
            Err(RunFailure::Tests {
                failed: 0,
                errored: 1
            })
        );
        assert_eq!(
            totals(3, 0, 0, 0, 0).verdict(2),
            Err(RunFailure::SkipList(2))
        );
        assert_eq!(
            totals(0, 0, 0, 7, 0).verdict(0),
            Err(RunFailure::NothingRan)
        );
        assert_eq!(Totals::default().verdict(0), Err(RunFailure::NothingRan));
    }

    #[test]
    fn given_a_failure_when_writing_junit_should_escape_its_reason() {
        let xml = junit_xml(&report(
            "go",
            Verdict::Failed("a <b> & \"c\"".to_owned()),
            None,
        ));
        assert!(xml.contains("failures=\"1\""), "{xml}");
        assert!(
            xml.contains("<failure message=\"a &lt;b&gt; &amp; &quot;c&quot;\""),
            "{xml}"
        );
        assert!(xml.contains("time=\"1.500\""), "{xml}");
        assert!(xml.contains("classname=\"go.faults.a\""), "{xml}");
    }

    #[test]
    fn given_a_known_divergence_when_writing_junit_should_skip_it_with_its_issue() {
        let xml = junit_xml(&report(
            "go",
            Verdict::Failed("x".to_owned()),
            Some(known()),
        ));
        assert!(xml.contains("failures=\"0\""), "{xml}");
        assert!(
            xml.contains("<skipped message=\"known divergence, https://github.com/apache/iggy/issues/12: returns 1009 (x)\""),
            "{xml}"
        );
    }

    #[test]
    fn given_two_sdks_when_writing_the_matrix_should_add_a_column_each() {
        let markdown = matrix_markdown(&[
            report("rust", Verdict::Passed, None),
            report("go", Verdict::Skipped("no reader".to_owned()), None),
        ]);
        assert!(
            markdown.contains("| faults/a.yaml#t | pass | skip |"),
            "{markdown}"
        );
        assert!(
            markdown.contains("go (tcp), faults/a.yaml#t: skip (no reader)"),
            "{markdown}"
        );
    }

    #[test]
    fn given_a_known_and_a_new_failure_when_writing_the_matrix_should_tell_them_apart() {
        let markdown = matrix_markdown(&[
            report("go", Verdict::Failed("x".to_owned()), Some(known())),
            report("php", Verdict::Failed("y".to_owned()), None),
        ]);
        assert!(
            markdown.contains("| faults/a.yaml#t | known | FAIL |"),
            "{markdown}"
        );
        assert!(
            markdown.contains(
                "go (tcp), faults/a.yaml#t: known, [#12](https://github.com/apache/iggy/issues/12): returns 1009 (x)"
            ),
            "{markdown}"
        );
    }
}
