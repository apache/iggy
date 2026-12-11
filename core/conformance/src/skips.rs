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

//! The allowed skips and the known divergences of each SDK, each with a
//! tracking issue and a reason.
//!
//! A divergence names the stage where its test fails and the answer of the
//! SDK there, so a new failure in another place still fails the run. A skip
//! names its cause: the capability that the hello leaves out, or the stage
//! that answered `unsupported`. A skip for a missing topology or transport is
//! a fact of the run and needs no entry. An entry whose test passes fails the
//! run, so the list can only shrink.

use crate::matcher::{self, Captures, ExpectationError};
use crate::runner::{Listed, Phase, RunReport, SkipCause, Stage, TestReport, Verdict};
use serde::Deserialize;
use serde_json::Value;
use std::path::{Path, PathBuf};

/// The tracker that every entry links to.
const ISSUES: &str = "https://github.com/apache/iggy/issues/";

/// The keys of an answer at an operation or in the outcome.
const ANSWER_KEYS: [&str; 3] = ["result", "error", "timeout"];

/// The keys of an answer of `expect_frames`.
const FRAME_ANSWER_KEYS: [&str; 3] = ["client", "index", "frame"];

/// The entries of a skip list, such as `conformance/skips.toml`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkipList {
    #[serde(default)]
    pub(crate) skip: Vec<AllowedSkip>,
    #[serde(default)]
    pub(crate) divergence: Vec<Divergence>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Divergence {
    pub sdk: String,
    /// The test id, `<file>#<description>`.
    pub test: String,
    /// Where the test fails: an operation, counted from 0, or `expect_frames`
    /// or `outcome`.
    pub operation: Stage,
    /// The answer of the SDK there, matched as an expectation.
    pub answer: Value,
    pub issue: String,
    /// How the SDK differs from the contract.
    pub reason: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AllowedSkip {
    pub sdk: String,
    /// The test id, `<file>#<description>`.
    pub test: String,
    /// The capability that the hello leaves out.
    pub capability: Option<String>,
    /// The stage that answered `unsupported`: an operation, counted from 0,
    /// or `create_entities`.
    pub operation: Option<Stage>,
    pub issue: String,
    /// What the SDK lacks.
    pub reason: String,
}

/// A skip list that cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum SkipListError {
    /// The file cannot be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The path of the skip list.
        path: PathBuf,
        /// The read error.
        source: std::io::Error,
    },
    /// The file is not TOML of the skip list form.
    #[error("{path}: {source}")]
    Parse {
        /// The path of the skip list.
        path: PathBuf,
        /// The decode error.
        source: toml::de::Error,
    },
    /// An entry breaks a rule of the list.
    #[error("{path}: the {kind} of {test} for {sdk}: {error}")]
    Entry {
        /// The path of the skip list.
        path: PathBuf,
        /// `skip` or `divergence`.
        kind: &'static str,
        /// The test id of the entry.
        test: String,
        /// The SDK of the entry.
        sdk: String,
        /// The rule that the entry breaks.
        error: Box<EntryError>,
    },
}

/// An entry that does not name one cause or one failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EntryError {
    /// A skip names both or neither of `capability` and `operation`.
    #[error("a skip needs exactly one of capability and operation")]
    SkipCause,
    /// A skip names a stage where no `unsupported` answer can come.
    #[error("an unsupported answer comes at an operation or at create_entities, not at {0}")]
    SkipStage(Stage),
    /// A divergence names a stage where no test fails with an answer.
    #[error("a test fails at an operation, at expect_frames or at outcome, not at {0}")]
    DivergenceStage(Stage),
    /// The answer of a divergence is not an object with the keys of its
    /// stage.
    #[error("the answer at {stage} is an object with {keys}")]
    AnswerShape {
        /// The stage of the divergence.
        stage: Stage,
        /// The keys that an answer at that stage can have.
        keys: &'static str,
    },
    /// The answer of a divergence is too loose to name one failure, such as
    /// an error without a code or an empty result. Holds the answer as compact
    /// JSON.
    #[error("the answer {0} matches more answers than the failure that the entry names")]
    VagueAnswer(String),
    /// The answer of a divergence uses `$$capture` or `$$ref`.
    #[error("an answer has no captures, so it takes neither $$capture nor $$ref")]
    AnswerName,
    /// The answer of a divergence is not a valid expectation.
    #[error(transparent)]
    Expectation(#[from] ExpectationError),
    /// The issue is not a link to an issue of apache/iggy.
    #[error("{0:?} is not a link to an issue of {ISSUES}")]
    Issue(String),
    /// The reason is empty.
    #[error("the entry needs a reason")]
    Reason,
}

impl SkipList {
    /// Reads the skip list at `path` and checks every entry.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read or parsed, or when an entry does
    /// not name one cause or one failure.
    pub fn load(path: &Path) -> Result<Self, SkipListError> {
        let text = std::fs::read_to_string(path).map_err(|source| SkipListError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let list: Self = toml::from_str(&text).map_err(|source| SkipListError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
        list.validate(path)?;
        Ok(list)
    }

    fn validate(&self, path: &Path) -> Result<(), SkipListError> {
        let entry = |kind, test: &str, sdk: &str, error| SkipListError::Entry {
            path: path.to_path_buf(),
            kind,
            test: test.to_owned(),
            sdk: sdk.to_owned(),
            error: Box::new(error),
        };
        for skip in &self.skip {
            skip.validate()
                .map_err(|error| entry("skip", &skip.test, &skip.sdk, error))?;
        }
        for divergence in &self.divergence {
            divergence
                .validate()
                .map_err(|error| entry("divergence", &divergence.test, &divergence.sdk, error))?;
        }
        Ok(())
    }

    /// The failed tests of `report` that a divergence names, with the place
    /// and the answer of the failure.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn known_failures(&self, report: &RunReport) -> Vec<&Divergence> {
        report
            .tests
            .iter()
            .filter(|test| matches!(test.verdict, Verdict::Failed(_)))
            .filter_map(|test| self.divergence_of(&report.sdk, test))
            .collect()
    }

    /// The entry that names the failure or the skip of `test` for `sdk`, for
    /// the reports.
    #[must_use]
    pub(crate) fn listing(&self, sdk: &str, test: &TestReport) -> Option<Listed> {
        match test.verdict {
            Verdict::Failed(_) => self.divergence_of(sdk, test).map(|divergence| Listed {
                issue: divergence.issue.clone(),
                reason: divergence.reason.clone(),
            }),
            Verdict::Skipped(_) => self
                .skip
                .iter()
                .find(|skip| skip.sdk == sdk && skip.names(test))
                .map(|skip| Listed {
                    issue: skip.issue.clone(),
                    reason: skip.reason.clone(),
                }),
            Verdict::Passed | Verdict::Errored(_) => None,
        }
    }

    fn divergence_of(&self, sdk: &str, test: &TestReport) -> Option<&Divergence> {
        self.divergence
            .iter()
            .find(|divergence| divergence.sdk == sdk && divergence.names(test))
    }

    /// Every way in which `report` breaks the list. A run with a test filter
    /// does not check for listed tests that it did not run.
    #[must_use]
    pub fn violations(&self, report: &RunReport, filtered: bool) -> Vec<String> {
        let sdk = report.sdk.as_str();
        let skips: Vec<&AllowedSkip> = self.skip.iter().filter(|skip| skip.sdk == sdk).collect();
        let divergences: Vec<&Divergence> = self
            .divergence
            .iter()
            .filter(|divergence| divergence.sdk == sdk)
            .collect();
        let mut violations = Vec::new();
        for test in &report.tests {
            let listed_skips: Vec<&&AllowedSkip> =
                skips.iter().filter(|skip| skip.test == test.id).collect();
            let listed_divergences: Vec<&&Divergence> = divergences
                .iter()
                .filter(|divergence| divergence.test == test.id)
                .collect();
            match &test.verdict {
                Verdict::Passed if !listed_skips.is_empty() || !listed_divergences.is_empty() => {
                    violations.push(format!(
                        "{sdk} passes {}; remove its entry from conformance/skips.toml",
                        test.id
                    ));
                }
                Verdict::Failed(_)
                    if !listed_divergences.is_empty()
                        && !listed_divergences
                            .iter()
                            .any(|divergence| divergence.names(test)) =>
                {
                    violations.push(format!(
                        "{sdk} fails {} at {} with the answer {}, which no divergence names",
                        test.id,
                        describe_stage(test.operation),
                        test.answer
                            .as_ref()
                            .map_or_else(|| "none".to_owned(), matcher::compact)
                    ));
                }
                Verdict::Skipped(reason) => match &test.cause {
                    Some(SkipCause::Topology | SkipCause::Transport) => {
                        if !listed_skips.is_empty() {
                            violations.push(format!(
                                "{sdk} skips {} for a missing topology or transport, which \
                                 needs no entry in conformance/skips.toml",
                                test.id
                            ));
                        }
                    }
                    cause => {
                        if !listed_skips.iter().any(|skip| skip.names(test)) {
                            violations.push(format!(
                                "{sdk} skips {} at {} ({}), which conformance/skips.toml does \
                                 not allow: {reason}",
                                test.id,
                                describe_stage(test.operation),
                                describe_cause(cause.as_ref())
                            ));
                        }
                    }
                },
                Verdict::Failed(_) | Verdict::Errored(_) if !listed_skips.is_empty() => {
                    violations.push(format!(
                        "conformance/skips.toml lists a skip of {} for {sdk}, but the test no \
                         longer skips",
                        test.id
                    ));
                }
                Verdict::Passed | Verdict::Failed(_) | Verdict::Errored(_) => {}
            }
        }
        if !filtered {
            let named = skips.iter().map(|skip| skip.test.as_str()).chain(
                divergences
                    .iter()
                    .map(|divergence| divergence.test.as_str()),
            );
            for test_id in named {
                if !report.tests.iter().any(|test| test.id == test_id) {
                    violations.push(format!(
                        "conformance/skips.toml lists {test_id} for {sdk}, which no test has"
                    ));
                }
            }
        }
        violations
    }
}

impl Divergence {
    fn validate(&self) -> Result<(), EntryError> {
        validate_issue(&self.issue, &self.reason)?;
        let keys: &[&str] = match self.operation {
            Stage::Operation(_) | Stage::Phase(Phase::Outcome) => &ANSWER_KEYS,
            Stage::Phase(Phase::ExpectFrames) => &FRAME_ANSWER_KEYS,
            Stage::Phase(_) => return Err(EntryError::DivergenceStage(self.operation)),
        };
        validate_answer(self.operation, &self.answer, keys)
    }

    /// Whether this divergence names the failure of `test`: the same stage
    /// and an answer that matches.
    fn names(&self, test: &TestReport) -> bool {
        self.test == test.id
            && test.operation == Some(self.operation)
            && test.answer.as_ref().is_some_and(|answer| {
                matcher::matches(&self.answer, answer, &mut Captures::default()).is_ok()
            })
    }
}

impl AllowedSkip {
    fn validate(&self) -> Result<(), EntryError> {
        validate_issue(&self.issue, &self.reason)?;
        match (&self.capability, self.operation) {
            (Some(_), None)
            | (None, Some(Stage::Operation(_) | Stage::Phase(Phase::CreateEntities))) => Ok(()),
            (None, Some(stage)) => Err(EntryError::SkipStage(stage)),
            _ => Err(EntryError::SkipCause),
        }
    }

    /// Whether this entry names the cause of the skip of `test`.
    fn names(&self, test: &TestReport) -> bool {
        if self.test != test.id {
            return false;
        }
        match (&test.cause, &self.capability, self.operation) {
            (Some(SkipCause::Capability(missing)), Some(capability), None) => {
                missing.contains(capability)
            }
            (Some(SkipCause::Unsupported), None, Some(stage)) => test.operation == Some(stage),
            _ => false,
        }
    }
}

fn validate_issue(issue: &str, reason: &str) -> Result<(), EntryError> {
    let number = issue.strip_prefix(ISSUES).unwrap_or_default();
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(EntryError::Issue(issue.to_owned()));
    }
    if reason.trim().is_empty() {
        return Err(EntryError::Reason);
    }
    Ok(())
}

/// An answer names one answer field, with a pattern that is not empty, and
/// an error names its code. Anything less matches failures that the entry
/// does not mean.
fn validate_answer(stage: Stage, answer: &Value, keys: &[&str]) -> Result<(), EntryError> {
    matcher::validate_expectation(answer)?;
    if !matcher::name_uses(answer).is_empty() {
        return Err(EntryError::AnswerName);
    }
    let shape = EntryError::AnswerShape {
        stage,
        keys: if keys == FRAME_ANSWER_KEYS {
            "frame, and optionally client and index"
        } else {
            "exactly one of result, error and timeout"
        },
    };
    let Value::Object(fields) = answer else {
        return Err(shape);
    };
    if fields.keys().any(|key| !keys.contains(&key.as_str())) {
        return Err(shape);
    }
    let vague = || EntryError::VagueAnswer(matcher::compact(answer));
    if keys == FRAME_ANSWER_KEYS {
        return match fields.get("frame") {
            None => Err(shape),
            Some(Value::Object(frame)) if frame.is_empty() => Err(vague()),
            Some(_) => Ok(()),
        };
    }
    let mut entries = fields.iter();
    let (Some((key, pattern)), None) = (entries.next(), entries.next()) else {
        return Err(shape);
    };
    match (key.as_str(), pattern) {
        ("error", Value::Object(error)) if error.contains_key("code") => Ok(()),
        ("error", _) => Err(vague()),
        ("result", Value::Object(result)) if result.is_empty() => Err(vague()),
        _ => Ok(()),
    }
}

fn describe_stage(stage: Option<Stage>) -> String {
    stage.map_or_else(|| "an unknown stage".to_owned(), |stage| stage.to_string())
}

fn describe_cause(cause: Option<&SkipCause>) -> String {
    match cause {
        Some(SkipCause::Capability(missing)) => format!("the agent lacks {}", missing.join(", ")),
        Some(SkipCause::Unsupported) => "an unsupported answer".to_owned(),
        Some(SkipCause::Topology) => "a missing topology".to_owned(),
        Some(SkipCause::Transport) => "a missing transport".to_owned(),
        None => "no cause".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::Transport;
    use serde_json::json;

    fn test_report(
        verdict: Verdict,
        operation: Option<Stage>,
        answer: Option<Value>,
        cause: Option<SkipCause>,
    ) -> RunReport {
        RunReport {
            sdk: "swift".to_owned(),
            sdk_version: "1".to_owned(),
            transport: Transport::Tcp,
            tests: vec![TestReport {
                id: "f.yaml#t".to_owned(),
                file: "f.yaml".to_owned(),
                description: "t".to_owned(),
                verdict,
                operation,
                answer,
                cause,
                listed: None,
                leftovers: Vec::new(),
                duration_ms: 0,
            }],
        }
    }

    fn failed_at(stage: Stage, answer: Value) -> RunReport {
        test_report(
            Verdict::Failed("x".to_owned()),
            Some(stage),
            Some(answer),
            None,
        )
    }

    fn skipped(operation: Stage, cause: SkipCause) -> RunReport {
        test_report(
            Verdict::Skipped("x".to_owned()),
            Some(operation),
            None,
            Some(cause),
        )
    }

    fn parse(text: &str) -> Result<SkipList, SkipListError> {
        let list: SkipList = toml::from_str(text).unwrap();
        list.validate(Path::new("skips.toml"))?;
        Ok(list)
    }

    fn list(text: &str) -> SkipList {
        parse(text).unwrap()
    }

    fn entry_error(text: &str) -> EntryError {
        match parse(text).unwrap_err() {
            SkipListError::Entry { error, .. } => *error,
            other @ (SkipListError::Read { .. } | SkipListError::Parse { .. }) => panic!("{other}"),
        }
    }

    const ISSUE: &str = "issue = \"https://github.com/apache/iggy/issues/1\"\nreason = \"r\"\n";

    fn divergence(stage: &str, answer: &str) -> String {
        format!(
            "[[divergence]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\noperation = {stage}\nanswer = {answer}\n{ISSUE}"
        )
    }

    fn skip(cause: &str) -> String {
        format!("[[skip]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\n{cause}\n{ISSUE}")
    }

    #[test]
    fn given_a_divergence_when_the_test_fails_at_its_operation_with_its_answer_should_be_known() {
        let list = list(&divergence("2", "{error = {code = 57}}"));
        let failed = failed_at(
            Stage::Operation(2),
            json!({"error": {"code": 57, "operation_id": 9}}),
        );
        assert_eq!(list.known_failures(&failed).len(), 1);
        assert_eq!(list.violations(&failed, false), Vec::<String>::new());
        let listed = list.listing("swift", &failed.tests[0]).unwrap();
        assert_eq!(listed.issue, "https://github.com/apache/iggy/issues/1");
    }

    #[test]
    fn given_a_divergence_when_the_test_fails_elsewhere_should_report_it() {
        let list = list(&divergence("2", "{error = {code = 57}}"));
        for failed in [
            failed_at(Stage::Operation(1), json!({"error": {"code": 57}})),
            failed_at(Stage::Operation(2), json!({"error": {"code": 14006}})),
            failed_at(Stage::Operation(2), json!({"result": null})),
        ] {
            assert!(list.known_failures(&failed).is_empty());
            assert_eq!(list.violations(&failed, false).len(), 1);
            assert!(list.listing("swift", &failed.tests[0]).is_none());
        }
    }

    #[test]
    fn given_a_divergence_when_its_test_passes_should_ask_to_remove_it() {
        let violations = list(&divergence("2", "{error = {code = 57}}"))
            .violations(&test_report(Verdict::Passed, None, None, None), false);
        assert!(violations[0].contains("remove"), "{violations:?}");
    }

    #[test]
    fn given_a_divergence_of_the_frames_when_a_frame_fails_should_match_the_frame() {
        let list = list(&divergence(
            "\"expect_frames\"",
            "{frame = {direction = \"request\", outcome = \"forwarded\"}}",
        ));
        let replayed = failed_at(
            Stage::Phase(Phase::ExpectFrames),
            json!({"client": "client0", "index": 2, "frame": {"direction": "request", "outcome": "forwarded", "request": 9}}),
        );
        assert_eq!(list.known_failures(&replayed).len(), 1);
        let short = failed_at(
            Stage::Phase(Phase::ExpectFrames),
            json!({"client": "client0", "index": 2, "frame": null}),
        );
        assert!(list.known_failures(&short).is_empty());
    }

    #[test]
    fn given_a_divergence_of_one_frame_when_another_frame_fails_should_report_it() {
        let list = list(&divergence(
            "\"expect_frames\"",
            "{index = 0, frame = {connection = 2, outcome = \"closed_after\"}}",
        ));
        let frame = |index: usize, outcome: &str| {
            failed_at(
                Stage::Phase(Phase::ExpectFrames),
                json!({"client": "client0", "index": index, "frame": {"connection": 2, "outcome": outcome}}),
            )
        };
        assert_eq!(list.known_failures(&frame(0, "closed_after")).len(), 1);
        for other in [frame(2, "closed_after"), frame(0, "forwarded")] {
            assert!(list.known_failures(&other).is_empty());
            assert_eq!(list.violations(&other, false).len(), 1);
        }
    }

    #[test]
    fn given_entries_that_name_no_specific_failure_when_loading_should_fail() {
        for (stage, answer) in [
            ("\"requirements\"", "{error = {code = 57}}"),
            ("\"initial_data\"", "{error = {code = 57}}"),
            ("\"create_entities\"", "{error = {code = 57}}"),
        ] {
            assert!(matches!(
                entry_error(&divergence(stage, answer)),
                EntryError::DivergenceStage(_)
            ));
        }
        for answer in ["{}", "{error = {}}", "{result = {}}"] {
            assert!(
                matches!(
                    entry_error(&divergence("2", answer)),
                    EntryError::AnswerShape { .. } | EntryError::VagueAnswer(_)
                ),
                "{answer}"
            );
        }
        assert!(matches!(
            entry_error(&divergence("\"expect_frames\"", "{client = \"client0\"}")),
            EntryError::AnswerShape { .. }
        ));
        assert_eq!(
            entry_error(&divergence(
                "2",
                "{result = {id = {\"$$capture\" = \"x\"}}}"
            )),
            EntryError::AnswerName
        );
        let without_answer = "[[divergence]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\noperation = \"outcome\"\nissue = \"https://github.com/apache/iggy/issues/1\"\nreason = \"r\"\n";
        assert!(toml::from_str::<SkipList>(without_answer).is_err());
    }

    #[test]
    fn given_an_entry_without_an_issue_link_or_a_reason_when_loading_should_fail() {
        let free_text = "[[skip]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\ncapability = \"reader\"\nissue = \"NNNN\"\nreason = \"r\"\n";
        assert!(matches!(entry_error(free_text), EntryError::Issue(_)));
        let no_reason = "[[skip]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\ncapability = \"reader\"\nissue = \"https://github.com/apache/iggy/issues/1\"\nreason = \" \"\n";
        assert_eq!(entry_error(no_reason), EntryError::Reason);
    }

    #[test]
    fn given_a_skip_when_its_cause_matches_should_pass_and_otherwise_fail() {
        let capability = list(&skip("capability = \"reader\""));
        let lacks_reader = skipped(
            Stage::Phase(Phase::Requirements),
            SkipCause::Capability(vec!["reader".to_owned()]),
        );
        assert_eq!(
            capability.violations(&lacks_reader, false),
            Vec::<String>::new()
        );
        let unsupported = skipped(Stage::Operation(1), SkipCause::Unsupported);
        assert_eq!(capability.violations(&unsupported, false).len(), 1);

        let operation = list(&skip("operation = 3"));
        assert_eq!(operation.violations(&unsupported, false).len(), 1);
        let at_three = skipped(Stage::Operation(3), SkipCause::Unsupported);
        assert_eq!(operation.violations(&at_three, false), Vec::<String>::new());
    }

    #[test]
    fn given_an_unsupported_client_when_a_skip_names_create_entities_should_allow_it() {
        let list = list(&skip("operation = \"create_entities\""));
        let at_create = skipped(Stage::Phase(Phase::CreateEntities), SkipCause::Unsupported);
        assert_eq!(list.violations(&at_create, false), Vec::<String>::new());
        assert!(list.listing("swift", &at_create.tests[0]).is_some());
        assert!(matches!(
            entry_error(&skip("operation = \"outcome\"")),
            EntryError::SkipStage(_)
        ));
    }

    #[test]
    fn given_a_skip_for_a_missing_topology_when_checking_should_need_no_entry() {
        let topology = skipped(Stage::Phase(Phase::Requirements), SkipCause::Topology);
        assert_eq!(
            SkipList::default().violations(&topology, false),
            Vec::<String>::new()
        );
        let unlisted = skipped(Stage::Operation(0), SkipCause::Unsupported);
        assert_eq!(SkipList::default().violations(&unlisted, false).len(), 1);
    }

    #[test]
    fn given_a_skip_without_a_cause_when_loading_should_fail() {
        assert_eq!(entry_error(&skip("")), EntryError::SkipCause);
    }
}
