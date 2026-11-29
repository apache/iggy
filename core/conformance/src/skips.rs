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
//! tracking issue.
//!
//! A divergence names the operation where its test fails and the answer of
//! the SDK there, so a new failure in another place still fails the run. A
//! skip names its cause: the capability that the hello leaves out, or the
//! operation that answered `unsupported`. A skip for a missing topology or
//! transport is a fact of the run and needs no entry. An entry whose test
//! passes fails the run, so the list can only shrink.

use crate::matcher::{self, Captures};
use crate::runner::{RunReport, SkipCause, Stage, TestReport, Verdict};
use serde::Deserialize;
use serde_json::Value;
use std::path::Path;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkipList {
    #[serde(default)]
    pub skip: Vec<AllowedSkip>,
    #[serde(default)]
    pub divergence: Vec<Divergence>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Divergence {
    pub sdk: String,
    /// The test id, `<file>#<description>`.
    pub test: String,
    /// Where the test fails: an operation, counted from 0, or `expect_frames`
    /// or `outcome`.
    pub operation: Stage,
    /// The answer of the SDK there, matched as an expectation. An operation
    /// needs one.
    pub answer: Option<Value>,
    pub issue: String,
    /// How the SDK differs from the contract.
    pub reason: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowedSkip {
    pub sdk: String,
    /// The test id, `<file>#<description>`.
    pub test: String,
    /// The capability that the hello leaves out.
    pub capability: Option<String>,
    /// The operation that answered `unsupported`, counted from 0.
    pub operation: Option<usize>,
    pub issue: String,
}

impl SkipList {
    /// # Errors
    ///
    /// Fails when the file cannot be read or parsed, or when an entry does
    /// not name its cause.
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
        let list: Self =
            toml::from_str(&text).map_err(|error| format!("{}: {error}", path.display()))?;
        list.validate()
            .map_err(|error| format!("{}: {error}", path.display()))?;
        Ok(list)
    }

    fn validate(&self) -> Result<(), String> {
        for skip in &self.skip {
            if skip.capability.is_some() == skip.operation.is_some() {
                return Err(format!(
                    "the skip of {} for {} needs exactly one of capability and operation",
                    skip.test, skip.sdk
                ));
            }
        }
        for divergence in &self.divergence {
            match (&divergence.operation, &divergence.answer) {
                (Stage::Operation(_), None) => {
                    return Err(format!(
                        "the divergence of {} for {} names an operation and needs its answer",
                        divergence.test, divergence.sdk
                    ));
                }
                (_, Some(answer)) => matcher::validate_expectation(answer).map_err(|error| {
                    format!(
                        "the answer of the divergence of {} for {}: {error}",
                        divergence.test, divergence.sdk
                    )
                })?,
                (_, None) => {}
            }
        }
        Ok(())
    }

    /// The failed tests of `report` that a divergence names, with the place
    /// and the answer of the failure.
    #[must_use]
    pub fn known_failures(&self, report: &RunReport) -> Vec<&Divergence> {
        report
            .tests
            .iter()
            .filter(|test| matches!(test.verdict, Verdict::Failed(_)))
            .filter_map(|test| {
                self.divergence
                    .iter()
                    .find(|divergence| divergence.sdk == report.sdk && divergence.names(test))
            })
            .collect()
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
                _ => {}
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
    /// Whether this divergence names the failure of `test`: the same stage
    /// and an answer that matches.
    fn names(&self, test: &TestReport) -> bool {
        if self.test != test.id || test.operation != Some(self.operation) {
            return false;
        }
        match (&self.answer, &test.answer) {
            (None, None) => true,
            (Some(expected), Some(actual)) => {
                matcher::matches(expected, actual, &mut Captures::default()).is_ok()
            }
            _ => false,
        }
    }
}

impl AllowedSkip {
    /// Whether this entry names the cause of the skip of `test`.
    fn names(&self, test: &TestReport) -> bool {
        if self.test != test.id {
            return false;
        }
        match (&test.cause, &self.capability, self.operation) {
            (Some(SkipCause::Capability(missing)), Some(capability), None) => {
                missing.contains(capability)
            }
            (Some(SkipCause::Unsupported), None, Some(operation)) => {
                test.operation == Some(Stage::Operation(operation))
            }
            _ => false,
        }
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
    use crate::runner::Phase;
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
                leftovers: Vec::new(),
                duration_ms: 0,
            }],
        }
    }

    fn failed_at(operation: usize, answer: Value) -> RunReport {
        test_report(
            Verdict::Failed("x".to_owned()),
            Some(Stage::Operation(operation)),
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

    fn list(text: &str) -> SkipList {
        let list: SkipList = toml::from_str(text).unwrap();
        list.validate().unwrap();
        list
    }

    const DIVERGENCE: &str = "[[divergence]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\noperation = 2\nanswer = {error = {code = 57}}\nissue = \"#1\"\nreason = \"r\"\n";

    #[test]
    fn given_a_divergence_when_the_test_fails_at_its_operation_with_its_answer_should_be_known() {
        let list = list(DIVERGENCE);
        let failed = failed_at(2, json!({"error": {"code": 57, "operation_id": 9}}));
        assert_eq!(list.known_failures(&failed).len(), 1);
        assert!(list.violations(&failed, false).is_empty());
    }

    #[test]
    fn given_a_divergence_when_the_test_fails_elsewhere_should_report_it() {
        let list = list(DIVERGENCE);
        for failed in [
            failed_at(1, json!({"error": {"code": 57}})),
            failed_at(2, json!({"error": {"code": 14006}})),
            failed_at(2, json!({"result": null})),
        ] {
            assert!(list.known_failures(&failed).is_empty());
            assert_eq!(list.violations(&failed, false).len(), 1);
        }
    }

    #[test]
    fn given_a_divergence_when_its_test_passes_should_ask_to_remove_it() {
        let violations =
            list(DIVERGENCE).violations(&test_report(Verdict::Passed, None, None, None), false);
        assert!(violations[0].contains("remove"), "{violations:?}");
    }

    #[test]
    fn given_a_divergence_of_an_operation_without_an_answer_when_loading_should_fail() {
        let list: SkipList = toml::from_str(
            "[[divergence]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\noperation = 2\nissue = \"#1\"\nreason = \"r\"\n",
        )
        .unwrap();
        assert!(list.validate().is_err());
    }

    #[test]
    fn given_a_divergence_of_the_frames_when_the_frames_fail_should_be_known() {
        let list = list(
            "[[divergence]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\noperation = \"expect_frames\"\nissue = \"#1\"\nreason = \"r\"\n",
        );
        let failed = test_report(
            Verdict::Failed("x".to_owned()),
            Some(Stage::Phase(Phase::ExpectFrames)),
            None,
            None,
        );
        assert_eq!(list.known_failures(&failed).len(), 1);
    }

    #[test]
    fn given_a_skip_when_its_cause_matches_should_pass_and_otherwise_fail() {
        let capability = list(
            "[[skip]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\ncapability = \"reader\"\nissue = \"#1\"\n",
        );
        let lacks_reader = skipped(
            Stage::Phase(Phase::Requirements),
            SkipCause::Capability(vec!["reader".to_owned()]),
        );
        assert!(capability.violations(&lacks_reader, false).is_empty());
        let unsupported = skipped(Stage::Operation(1), SkipCause::Unsupported);
        assert_eq!(capability.violations(&unsupported, false).len(), 1);

        let operation =
            list("[[skip]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\noperation = 3\nissue = \"#1\"\n");
        assert_eq!(operation.violations(&unsupported, false).len(), 1);
        let at_three = skipped(Stage::Operation(3), SkipCause::Unsupported);
        assert!(operation.violations(&at_three, false).is_empty());
    }

    #[test]
    fn given_a_skip_for_a_missing_topology_when_checking_should_need_no_entry() {
        let topology = skipped(Stage::Phase(Phase::Requirements), SkipCause::Topology);
        assert!(SkipList::default().violations(&topology, false).is_empty());
        let unlisted = skipped(Stage::Operation(0), SkipCause::Unsupported);
        assert_eq!(SkipList::default().violations(&unlisted, false).len(), 1);
    }

    #[test]
    fn given_a_skip_without_a_cause_when_loading_should_fail() {
        let list: SkipList =
            toml::from_str("[[skip]]\nsdk = \"swift\"\ntest = \"f.yaml#t\"\nissue = \"#1\"\n")
                .unwrap();
        assert!(list.validate().is_err());
    }
}
