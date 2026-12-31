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

//! The v1 test file format.
//!
//! The types reject unknown keys, so they are the schema of a test file: a
//! misspelled key fails the load instead of silently weakening a test.

use crate::api::Method;
use crate::iggy_errors;
use crate::matcher::{self, NameUse, RUN_CAPTURES};
use crate::protocol::EntityKind;
use crate::proxy::{ClientArgs, FailFramesArgs, RefuseConnectionsArgs};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;
use walkdir::WalkDir;

/// The format version that this runner reads.
pub(crate) const FORMAT_VERSION: FormatVersion = FormatVersion { major: 1, minor: 0 };

/// Objects that are not entities.
pub(crate) const ORCHESTRATOR: &str = "orchestrator";
pub(crate) const PROXY: &str = "proxy";
/// The orchestrator's own client, for a setup step in the middle of a test.
pub(crate) const ADMIN: &str = "admin";

/// The proxy listeners of the cluster nodes, which a test names in place of a
/// client.
pub(crate) const NODE_LISTENERS: [&str; 2] = ["@leader", "@follower"];

/// The most `$$ref` arguments of one call that the load decodes. Each one
/// doubles the attempts, since a reference can hold a number or a text.
const MAX_CHECKED_REFS: u32 = 8;

/// One YAML file of the corpus.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestFile {
    #[expect(
        dead_code,
        reason = "the key must be present, and the loader reads it in a first pass"
    )]
    pub(crate) schema_version: String,
    #[expect(
        dead_code,
        reason = "the key must be present, and only readers of the file use it"
    )]
    pub(crate) description: String,
    #[serde(default)]
    pub(crate) run_on: Vec<Requirements>,
    #[serde(default)]
    pub(crate) initial_data: Vec<AdminCall>,
    /// The tests of the file, in the order in which they run.
    pub tests: Vec<TestCase>,
}

/// A set of conditions that a run must meet. A list of sets passes when one
/// set passes, and an empty list always passes.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Requirements {
    pub topology: Option<Topology>,
    #[serde(default)]
    pub transports: Vec<Transport>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// A server that belongs to the run, for a test that counts what the whole
    /// server holds.
    #[serde(default)]
    pub disposable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Topology {
    Single,
    Cluster,
    NoQuorum,
}

/// The transport between an SDK client and the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    /// The binary protocol over TCP.
    Tcp,
    /// The REST API.
    Http,
    /// The binary protocol over QUIC.
    Quic,
    /// The binary protocol over WebSocket.
    Websocket,
}

impl Transport {
    /// The name that a client info of the server gives the transport.
    #[must_use]
    pub const fn server_name(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Http => "HTTP",
            Self::Quic => "QUIC",
            Self::Websocket => "WebSocket",
        }
    }
}

/// One test of a file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestCase {
    pub(crate) description: String,
    #[serde(default)]
    pub(crate) run_on: Vec<Requirements>,
    #[serde(default)]
    pub(crate) create_entities: Vec<EntitySpec>,
    #[serde(default)]
    pub(crate) operations: Vec<Operation>,
    #[serde(default)]
    pub(crate) expect_frames: Vec<FrameExpectation>,
    #[serde(default)]
    pub(crate) outcome: Vec<AdminCall>,
}

/// One entity to create. YAML has no single-key enum form, so each kind is
/// a field, and a client is the only kind that a test creates directly.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EntitySpec {
    pub client: ClientSpec,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClientSpec {
    pub id: String,
    #[serde(default)]
    pub login: Login,
    #[serde(default)]
    pub node: Node,
    /// Routes the client through a fault proxy listener of its own.
    #[serde(default)]
    pub through_proxy: bool,
    /// The rack of the client, for a rack-aware reader or balanced send.
    /// Needs the `client_rack` capability.
    #[serde(default)]
    pub rack: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(crate) enum Login {
    Keyword(LoginKeyword),
    Credentials(Credentials),
}

impl Default for Login {
    fn default() -> Self {
        Self::Keyword(LoginKeyword::Root)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LoginKeyword {
    Root,
    None,
}

/// A user name and its password, for a login.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    /// The user name.
    pub username: String,
    /// The password, in plain text.
    pub password: String,
}

/// The server node that a client dials.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Node {
    #[default]
    Default,
    NoQuorum,
    Leader,
    Follower,
}

impl Node {
    #[must_use]
    pub const fn topology(self) -> Topology {
        match self {
            Self::Default => Topology::Single,
            Self::NoQuorum => Topology::NoQuorum,
            Self::Leader | Self::Follower => Topology::Cluster,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    pub object: String,
    pub name: String,
    #[serde(default)]
    pub arguments: Map<String, Value>,
    #[serde(default, deserialize_with = "present")]
    pub expect_result: Option<Value>,
    pub expect_error: Option<ErrorExpectation>,
    pub save_result_as: Option<String>,
    /// Starts the call as a task with this name. `await` collects its answer.
    pub background: Option<String>,
    #[serde(default, deserialize_with = "duration")]
    pub within: Option<Duration>,
    #[serde(default, deserialize_with = "duration")]
    pub not_before: Option<Duration>,
    /// Repeats a read until its answer matches or this time passes, for state
    /// that the server publishes after the call that changed it returned.
    #[serde(default, deserialize_with = "duration")]
    pub eventually: Option<Duration>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ErrorExpectation {
    pub name: Option<String>,
    pub code: Option<u32>,
    #[serde(default, deserialize_with = "present")]
    pub operation_id: Option<Value>,
    /// The partition of `partition_lane_blocked`.
    #[serde(default, deserialize_with = "present")]
    pub partition_id: Option<Value>,
}

impl ErrorExpectation {
    /// The code that the error must have.
    #[must_use]
    pub fn code(&self) -> Option<u32> {
        self.code
            .or_else(|| self.name.as_deref().and_then(iggy_errors::code_of))
    }
}

impl fmt::Display for ErrorExpectation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.name, self.code) {
            (Some(name), _) => match iggy_errors::code_of(name) {
                Some(code) => write!(formatter, "{code} ({name})"),
                None => write!(formatter, "? ({name})"),
            },
            (None, Some(code)) => write!(
                formatter,
                "{code} ({})",
                iggy_errors::name_of(code).unwrap_or("unknown")
            ),
            (None, None) => formatter.write_str("of any code"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Direction {
    Request,
    Reply,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FrameExpectation {
    /// A client, or several listeners whose frames match as one list in the
    /// order in which the proxy read them, such as both nodes of a cluster.
    pub client: Listeners,
    /// Protocol command names, such as `consumer_group.join`. Empty keeps all.
    #[serde(default)]
    pub commands: Vec<String>,
    pub direction: Option<Direction>,
    #[serde(default)]
    pub include_pings: bool,
    /// The recorded frames as a list, so a failure can name the first frame
    /// that does not match, or an operator on the list, such as `$$contains`
    /// for frames whose count depends on timing.
    pub frames: Value,
}

/// The proxy listeners that an expectation reads.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(crate) enum Listeners {
    One(String),
    Many(Vec<String>),
}

impl Listeners {
    #[must_use]
    pub fn names(&self) -> &[String] {
        match self {
            Self::One(name) => std::slice::from_ref(name),
            Self::Many(names) => names,
        }
    }
}

impl fmt::Display for Listeners {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.names().join(" and "))
    }
}

/// A call that the orchestrator makes with its own client, which connects to
/// the server directly.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdminCall {
    pub name: String,
    #[serde(default)]
    pub arguments: Map<String, Value>,
    #[serde(default, deserialize_with = "present")]
    pub expect_result: Option<Value>,
}

/// A loaded file with the path that names its tests.
#[derive(Debug)]
pub struct LoadedFile {
    /// The path below the corpus root, with `/` separators.
    pub(crate) name: String,
    /// The decoded content of the file.
    pub file: TestFile,
}

impl LoadedFile {
    /// The stable id of a test: `<file>#<description>`.
    #[must_use]
    pub fn test_id(&self, test: &TestCase) -> String {
        format!("{}#{}", self.name, test.description)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct FormatVersion {
    pub major: u32,
    pub minor: u32,
}

impl FromStr for FormatVersion {
    type Err = LoadError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = || LoadError::Version(text.to_owned());
        let (major, minor) = text.split_once('.').ok_or_else(invalid)?;
        Ok(Self {
            major: major.parse().map_err(|_| invalid())?,
            minor: minor.parse().map_err(|_| invalid())?,
        })
    }
}

impl fmt::Display for FormatVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.major, self.minor)
    }
}

/// Why the corpus cannot be loaded.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// A file cannot be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The path of the file.
        path: PathBuf,
        /// The read error.
        source: std::io::Error,
    },
    /// A file is not YAML of the test file form.
    #[error("{path}: {source}")]
    Parse {
        /// The path of the file.
        path: PathBuf,
        /// The decode error.
        source: serde_yaml_ng::Error,
    },
    /// The `schema_version` of a file is not `MAJOR.MINOR`.
    #[error("schema_version {0:?} is not MAJOR.MINOR")]
    Version(String),
    /// A file has another format version, or breaks a rule of the format.
    #[error("{path}: {message}")]
    Invalid {
        /// The path of the file.
        path: PathBuf,
        /// What is wrong.
        message: String,
    },
    /// The corpus directory cannot be walked.
    #[error("cannot walk {path}: {source}")]
    Walk {
        /// The corpus root.
        path: PathBuf,
        /// The walk error.
        source: walkdir::Error,
    },
}

/// Every `*.yaml` file below `root`, in path order. The corpus and the
/// orchestrator come from one commit, so a file of another format version is
/// an error.
///
/// # Errors
///
/// Returns the first file that cannot be read, parsed or validated.
pub fn load_corpus(root: &Path) -> Result<Vec<LoadedFile>, LoadError> {
    let mut paths = Vec::new();
    for entry in WalkDir::new(root).sort_by_file_name() {
        let entry = entry.map_err(|source| LoadError::Walk {
            path: root.to_path_buf(),
            source,
        })?;
        let is_yaml = entry
            .path()
            .extension()
            .is_some_and(|extension| extension == "yaml" || extension == "yml");
        if entry.file_type().is_file() && is_yaml {
            paths.push(entry.into_path());
        }
    }
    let base = if root.is_file() {
        root.parent().unwrap_or(root)
    } else {
        root
    };
    let mut loaded = Vec::new();
    for path in paths {
        let name = path
            .strip_prefix(base)
            .unwrap_or(&path)
            .components()
            .map(|component| component.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        let file = load_file(&path)?;
        loaded.push(LoadedFile { name, file });
    }
    Ok(loaded)
}

fn load_file(path: &Path) -> Result<TestFile, LoadError> {
    let text = fs::read_to_string(path).map_err(|source| LoadError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let header: VersionHeader =
        serde_yaml_ng::from_str(&text).map_err(|source| LoadError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
    let version: FormatVersion = header.schema_version.parse()?;
    if version != FORMAT_VERSION {
        return Err(LoadError::Invalid {
            path: path.to_path_buf(),
            message: format!("format {version} is not the format of this runner, {FORMAT_VERSION}"),
        });
    }
    let file: TestFile = serde_yaml_ng::from_str(&text).map_err(|source| LoadError::Parse {
        path: path.to_path_buf(),
        source,
    })?;
    validate(&file).map_err(|message| LoadError::Invalid {
        path: path.to_path_buf(),
        message,
    })?;
    Ok(file)
}

/// Only the version, so that a file of another version fails on its version
/// before its unknown keys fail the strict parse.
#[derive(Deserialize)]
struct VersionHeader {
    schema_version: String,
}

/// Checks what the types cannot: names, combinations, arguments and
/// expectations, so that a mistake in a file never reaches an agent.
fn validate(file: &TestFile) -> Result<(), String> {
    let mut captures: Vec<&str> = RUN_CAPTURES.to_vec();
    for call in &file.initial_data {
        validate_admin_call(call, &mut captures)
            .map_err(|message| format!("initial_data {}: {message}", call.name))?;
    }
    for test in &file.tests {
        validate_test(file, test, captures.clone())
            .map_err(|message| format!("test {:?}: {message}", test.description))?;
    }
    let mut descriptions: Vec<&str> = file
        .tests
        .iter()
        .map(|test| test.description.as_str())
        .collect();
    descriptions.sort_unstable();
    if let Some([description, _]) = descriptions.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(format!("two tests share the description {description:?}"));
    }
    Ok(())
}

/// The names that a test has made so far, in the order of its run.
struct Scope<'a> {
    entities: Vec<(&'a str, EntityKind)>,
    proxied: Vec<&'a str>,
    tasks: Vec<&'a str>,
    captures: Vec<&'a str>,
}

impl<'a> Scope<'a> {
    const fn new(captures: Vec<&'a str>) -> Self {
        Self {
            entities: Vec::new(),
            proxied: Vec::new(),
            tasks: Vec::new(),
            captures,
        }
    }

    /// Checks that every `$$ref` of `value` names an earlier capture, and
    /// adds the captures of `value`.
    fn names(&mut self, value: &'a Value) -> Result<(), String> {
        for name_use in matcher::name_uses(value) {
            match name_use {
                NameUse::Capture(name) => self.captures.push(name),
                NameUse::Ref(name) if self.captures.contains(&name) => {}
                NameUse::Ref(name) => {
                    return Err(format!("$$ref {name:?} names no earlier capture"));
                }
            }
        }
        Ok(())
    }

    fn arguments(&mut self, arguments: &'a Map<String, Value>) -> Result<(), String> {
        for value in arguments.values() {
            matcher::validate_arguments(value).map_err(|error| error.to_string())?;
            self.names(value)?;
        }
        Ok(())
    }

    fn entity(&self, id: &str) -> Option<EntityKind> {
        self.entities
            .iter()
            .find(|(entity, _)| *entity == id)
            .map(|(_, kind)| *kind)
    }

    /// A listener of the proxy: a client that goes through the proxy, or a
    /// cluster node.
    fn listener(&self, name: &str) -> Result<(), String> {
        if NODE_LISTENERS.contains(&name) || self.proxied.contains(&name) {
            Ok(())
        } else {
            Err(format!("{name:?} does not go through the proxy"))
        }
    }
}

fn validate_test<'a>(
    file: &TestFile,
    test: &'a TestCase,
    captures: Vec<&'a str>,
) -> Result<(), String> {
    let mut scope = Scope::new(captures);
    for EntitySpec { client } in &test.create_entities {
        if [ORCHESTRATOR, PROXY, ADMIN].contains(&client.id.as_str()) {
            return Err(format!("{:?} is a reserved object name", client.id));
        }
        if scope.entity(&client.id).is_some() {
            return Err(format!("entity {:?} is created twice", client.id));
        }
        scope.entities.push((&client.id, EntityKind::Client));
        if client.through_proxy {
            if client.node != Node::Default {
                return Err(format!(
                    "{:?} goes through the proxy, which needs node default: a client of a \
                     cluster moves to the addresses that the nodes advertise",
                    client.id
                ));
            }
            scope.proxied.push(&client.id);
        }
    }
    for (index, operation) in test.operations.iter().enumerate() {
        validate_operation(operation, &mut scope)
            .map_err(|message| format!("operation {index} ({}): {message}", operation.name))?;
    }
    for expectation in &test.expect_frames {
        for name in expectation.client.names() {
            scope
                .listener(name)
                .map_err(|message| format!("expect_frames: {message}"))?;
        }
        if !expectation.frames.is_array() && matcher::operator(&expectation.frames).is_none() {
            return Err("expect_frames: frames is neither a list nor an operator".to_owned());
        }
        matcher::validate_expectation(&expectation.frames)
            .map_err(|error| format!("expect_frames: {error}"))?;
        scope
            .names(&expectation.frames)
            .map_err(|message| format!("expect_frames: {message}"))?;
    }
    for call in &test.outcome {
        check_admin_call(call, &mut scope)
            .map_err(|message| format!("outcome {}: {message}", call.name))?;
        if call.expect_result.is_none() {
            return Err(format!("outcome call {} has no expect_result", call.name));
        }
    }
    if uses_proxy(test)
        && !requires_everywhere(file, test, |set| set.transports == [Transport::Tcp])
    {
        return Err(
            "a test that uses the proxy runs on tcp only, so each requirement set of the test \
             or of its file needs transports: [tcp]"
                .to_owned(),
        );
    }
    if uses_node_listeners(test)
        && !requires_everywhere(file, test, |set| set.topology == Some(Topology::Cluster))
    {
        return Err(
            "a test that names @leader or @follower needs topology: cluster in each \
             requirement set of the test or of its file"
                .to_owned(),
        );
    }
    Ok(())
}

/// Whether a test routes a client through the proxy, calls the proxy or
/// reads its frames.
#[must_use]
pub(crate) fn uses_proxy(test: &TestCase) -> bool {
    test.create_entities
        .iter()
        .any(|entity| entity.client.through_proxy)
        || test
            .operations
            .iter()
            .any(|operation| operation.object == PROXY)
        || !test.expect_frames.is_empty()
}

/// Whether a test names a listener of a cluster node.
#[must_use]
pub(crate) fn uses_node_listeners(test: &TestCase) -> bool {
    let named = |name: &str| NODE_LISTENERS.contains(&name);
    test.expect_frames
        .iter()
        .any(|expectation| expectation.client.names().iter().any(|name| named(name)))
        || test.operations.iter().any(|operation| {
            operation.object == PROXY
                && operation
                    .arguments
                    .get("client")
                    .and_then(Value::as_str)
                    .is_some_and(named)
        })
}

/// Whether every requirement set of the test, or every set of its file,
/// holds `condition`. A level without sets runs everywhere.
fn requires_everywhere(
    file: &TestFile,
    test: &TestCase,
    condition: impl Fn(&Requirements) -> bool,
) -> bool {
    let holds = |sets: &[Requirements]| !sets.is_empty() && sets.iter().all(&condition);
    holds(&file.run_on) || holds(&test.run_on)
}

fn validate_operation<'a>(operation: &'a Operation, scope: &mut Scope<'a>) -> Result<(), String> {
    if operation.expect_result.is_some() && operation.expect_error.is_some() {
        return Err("expect_result and expect_error exclude each other".to_owned());
    }
    if operation.background.is_some()
        && (operation.expect_result.is_some()
            || operation.expect_error.is_some()
            || operation.within.is_some()
            || operation.not_before.is_some()
            || operation.save_result_as.is_some()
            || operation.eventually.is_some())
    {
        return Err("a background call has no expectation; await its task instead".to_owned());
    }
    if operation.eventually.is_some()
        && (operation.save_result_as.is_some()
            || operation.within.is_some()
            || operation.not_before.is_some()
            || (operation.expect_result.is_none() && operation.expect_error.is_none()))
    {
        return Err(
            "eventually repeats a read with an expectation, without time bounds or a saved entity"
                .to_owned(),
        );
    }
    if operation.eventually.is_some() {
        repeatable(operation)?;
    }
    scope.arguments(&operation.arguments)?;
    match operation.object.as_str() {
        ORCHESTRATOR => validate_orchestrator_call(operation, scope)?,
        PROXY => validate_proxy_call(operation, scope)?,
        ADMIN => {
            if operation.background.is_some() || operation.save_result_as.is_some() {
                return Err("an admin call runs in the foreground and creates no entity".to_owned());
            }
            check_call_args(method_of(&operation.name)?, &operation.arguments)?;
        }
        entity => validate_entity_call(entity, operation, scope)?,
    }
    if let Some(expected) = &operation.expect_result {
        matcher::validate_expectation(expected).map_err(|error| error.to_string())?;
        scope.names(expected)?;
    }
    if let Some(expected) = &operation.expect_error {
        validate_error_expectation(expected)?;
        for value in [&expected.operation_id, &expected.partition_id]
            .into_iter()
            .flatten()
        {
            scope.names(value)?;
        }
    }
    Ok(())
}

fn validate_error_expectation(expected: &ErrorExpectation) -> Result<(), String> {
    match (&expected.name, expected.code) {
        (Some(_), Some(_)) | (None, None) => {
            return Err("expect_error needs exactly one of name and code".to_owned());
        }
        (Some(name), None) if iggy_errors::code_of(name).is_none() => {
            return Err(format!("unknown error name {name:?}"));
        }
        (None, Some(code)) if iggy_errors::name_of(code).is_none() => {
            return Err(format!("no IggyError has the code {code}"));
        }
        _ => {}
    }
    for value in [&expected.operation_id, &expected.partition_id]
        .into_iter()
        .flatten()
    {
        matcher::validate_expectation(value).map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn validate_entity_call<'a>(
    entity: &'a str,
    operation: &'a Operation,
    scope: &mut Scope<'a>,
) -> Result<(), String> {
    let kind = scope
        .entity(entity)
        .ok_or_else(|| format!("no entity {entity:?} at this point of the test"))?;
    let method = method_of(&operation.name)?;
    if !method.targets().contains(&kind) {
        return Err(format!(
            "{} is a method of {:?}, and {entity} is a {kind:?}",
            operation.name,
            method.targets()
        ));
    }
    check_call_args(method, &operation.arguments)?;
    match (method.creates(), &operation.save_result_as) {
        (Some(created), Some(id)) => {
            if scope.entity(id).is_some() || [ORCHESTRATOR, PROXY, ADMIN].contains(&id.as_str()) {
                return Err(format!(
                    "{id:?} names an entity that exists or a reserved object"
                ));
            }
            // A call that the test expects to fail creates nothing.
            if operation.expect_error.is_none() {
                scope.entities.push((id, created));
            }
        }
        (Some(_), None) => {
            return Err(format!(
                "{} creates an entity and needs save_result_as",
                operation.name
            ));
        }
        (None, Some(_)) => {
            return Err(format!("{} creates no entity to save", operation.name));
        }
        (None, None) => {}
    }
    if let Some(task) = &operation.background {
        if scope.tasks.contains(&task.as_str()) {
            return Err(format!("the task {task:?} is already running"));
        }
        scope.tasks.push(task);
    }
    Ok(())
}

fn validate_orchestrator_call(operation: &Operation, scope: &mut Scope<'_>) -> Result<(), String> {
    let arguments = Value::Object(operation.arguments.clone());
    match OrchestratorCall::from_str(&operation.name)? {
        OrchestratorCall::Wait => decode_args::<WaitArgs>(arguments).map(drop),
        OrchestratorCall::Await | OrchestratorCall::Cancel => {
            let TaskArgs { task } = decode_args(arguments)?;
            let running = scope
                .tasks
                .iter()
                .position(|started| *started == task)
                .ok_or_else(|| format!("no task {task:?} runs at this point of the test"))?;
            let _removed = scope.tasks.remove(running);
            Ok(())
        }
        OrchestratorCall::Close => {
            let EntityArgs { entity } = decode_args(arguments)?;
            let open = scope
                .entities
                .iter()
                .position(|(id, _)| *id == entity)
                .ok_or_else(|| format!("no entity {entity:?} at this point of the test"))?;
            let _removed = scope.entities.remove(open);
            Ok(())
        }
    }
}

fn validate_proxy_call(operation: &Operation, scope: &Scope<'_>) -> Result<(), String> {
    let arguments = Value::Object(operation.arguments.clone());
    let client = match ProxyCall::from_str(&operation.name)? {
        ProxyCall::FailFrames => {
            let args: FailFramesArgs = decode_args(arguments)?;
            args.validate().map_err(|error| error.to_string())?;
            args.client
        }
        ProxyCall::RefuseConnections => decode_args::<RefuseConnectionsArgs>(arguments)?.client,
        ProxyCall::ClearRules => decode_args::<ClientArgs>(arguments)?.client,
    };
    scope.listener(&client)
}

fn method_of(name: &str) -> Result<Method, String> {
    Method::from_str(name).map_err(|_| format!("unknown method {name:?}"))
}

fn decode_args<T: DeserializeOwned>(arguments: Value) -> Result<T, String> {
    serde_json::from_value(arguments).map_err(|error| format!("arguments: {error}"))
}

/// Decodes call arguments as the runner will. A `$$ref` holds a value known
/// only at run time, so each one becomes a number or a text, whichever lets
/// the arguments decode.
fn check_call_args(method: Method, arguments: &Map<String, Value>) -> Result<(), String> {
    let arguments = Value::Object(arguments.clone());
    let refs = u32::try_from(
        matcher::name_uses(&arguments)
            .iter()
            .filter(|name_use| matches!(name_use, NameUse::Ref(_)))
            .count(),
    )
    .unwrap_or(u32::MAX);
    if refs > MAX_CHECKED_REFS {
        return Ok(());
    }
    let mut first_error = None;
    for placeholders in 0..(1u32 << refs) {
        let mut next = 0;
        let candidate = with_placeholders(&arguments, placeholders, &mut next);
        match method.check_args(&candidate) {
            Ok(()) => return Ok(()),
            Err(error) => {
                let _first = first_error.get_or_insert(error);
            }
        }
    }
    Err(first_error.map_or_else(String::new, |error| format!("arguments: {error}")))
}

/// `arguments` with its `$$ref` number `n`, in the order of a walk, replaced
/// by `0` when bit `n` of `placeholders` is clear and by `"0"` when it is set.
fn with_placeholders(arguments: &Value, placeholders: u32, next: &mut u32) -> Value {
    match arguments {
        Value::Object(fields) if fields.len() == 1 && fields.contains_key("$$ref") => {
            let text = placeholders >> *next & 1 == 1;
            *next += 1;
            if text {
                Value::from("0")
            } else {
                Value::from(0)
            }
        }
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, value)| (key.clone(), with_placeholders(value, placeholders, next)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| with_placeholders(item, placeholders, next))
                .collect(),
        ),
        other @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)) => {
            other.clone()
        }
    }
}

/// `eventually` repeats only a call that changes nothing in the server or the
/// SDK, so a repeat cannot hide the answer that the test expects.
fn repeatable(operation: &Operation) -> Result<(), String> {
    if [ORCHESTRATOR, PROXY].contains(&operation.object.as_str()) {
        return Err("eventually repeats only an SDK call".to_owned());
    }
    let method = method_of(&operation.name)?;
    if method == Method::Next {
        return Err(
            "eventually cannot repeat next: each next takes a batch, also without a stored offset"
                .to_owned(),
        );
    }
    if !method.is_read() {
        return Err(format!(
            "eventually cannot repeat {}, which is a write",
            method.name()
        ));
    }
    let stores_offset = operation
        .arguments
        .get("commit")
        .is_some_and(|commit| commit.as_str() != Some("manual"));
    if method == Method::PollMessages && stores_offset {
        return Err("eventually cannot repeat a poll that stores an offset".to_owned());
    }
    Ok(())
}

/// Checks a call of `initial_data`, and adds its captures to `captures`.
fn validate_admin_call<'a>(call: &'a AdminCall, captures: &mut Vec<&'a str>) -> Result<(), String> {
    let mut scope = Scope::new(std::mem::take(captures));
    let checked = check_admin_call(call, &mut scope);
    *captures = scope.captures;
    checked
}

fn check_admin_call<'a>(call: &'a AdminCall, scope: &mut Scope<'a>) -> Result<(), String> {
    scope.arguments(&call.arguments)?;
    check_call_args(method_of(&call.name)?, &call.arguments)?;
    if let Some(expected) = &call.expect_result {
        matcher::validate_expectation(expected).map_err(|error| error.to_string())?;
        scope.names(expected)?;
    }
    Ok(())
}

/// The arguments of `wait`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WaitArgs {
    pub duration_ms: u64,
}

/// The arguments of `await` and `cancel`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaskArgs {
    pub task: String,
}

/// The arguments of `close`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EntityArgs {
    pub entity: String,
}

/// Calls on the `orchestrator` object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrchestratorCall {
    /// Sleeps for `duration_ms`.
    Wait,
    /// Collects the answer of the background task `task`.
    Await,
    /// Cancels the background task `task`.
    Cancel,
    /// Closes the entity `entity` in the agent.
    Close,
}

impl FromStr for OrchestratorCall {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "wait" => Ok(Self::Wait),
            "await" => Ok(Self::Await),
            "cancel" => Ok(Self::Cancel),
            "close" => Ok(Self::Close),
            _ => Err(format!("unknown orchestrator call {name:?}")),
        }
    }
}

/// Calls on the `proxy` object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProxyCall {
    FailFrames,
    RefuseConnections,
    ClearRules,
}

impl FromStr for ProxyCall {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "fail_frames" => Ok(Self::FailFrames),
            "refuse_connections" => Ok(Self::RefuseConnections),
            "clear_rules" => Ok(Self::ClearRules),
            _ => Err(format!("unknown proxy call {name:?}")),
        }
    }
}

/// Keeps an explicit `null`, which serde would otherwise read as absent.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
    let text = String::deserialize(deserializer)?;
    humantime::parse_duration(&text)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "tests check side effects and validation errors"
)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<TestFile, String> {
        let file: TestFile = serde_yaml_ng::from_str(text).map_err(|error| error.to_string())?;
        validate(&file)?;
        Ok(file)
    }

    #[test]
    fn given_an_unknown_key_when_loading_should_fail() {
        let error = parse(
            "schema_version: '1.0'\ndescription: d\ntests:\n  - description: t\n    operations: []\n    expect_results: 1\n",
        )
        .unwrap_err();
        assert!(error.contains("expect_results"), "{error}");
    }

    #[test]
    fn given_an_explicit_null_result_when_loading_should_keep_it() {
        let file = parse(
            "schema_version: '1.0'\ndescription: d\ntests:\n  - description: t\n    create_entities:\n      - client: {id: client0}\n    operations:\n      - {object: client0, name: get_stream, arguments: {stream_id: 1}, expect_result: null}\n",
        )
        .unwrap();
        assert_eq!(file.tests[0].operations[0].expect_result, Some(Value::Null));
    }

    /// A file with one test that creates `client0` and runs `operations`.
    fn one_test(operations: &str) -> Result<TestFile, String> {
        parse(&format!(
            "schema_version: '1.0'\ndescription: d\ntests:\n  - description: t\n    create_entities:\n      - client: {{id: client0}}\n    operations:\n{operations}"
        ))
    }

    #[test]
    fn given_both_result_and_error_when_loading_should_fail() {
        let error = one_test(
            "      - {object: client0, name: ping, expect_result: null, expect_error: {code: 40}}\n",
        )
        .unwrap_err();
        assert!(error.contains("exclude each other"), "{error}");
    }

    #[test]
    fn given_an_unknown_method_when_loading_should_fail() {
        let error = one_test("      - {object: client0, name: fetch_stream}\n").unwrap_err();
        assert!(error.contains("unknown method \"fetch_stream\""), "{error}");
    }

    #[test]
    fn given_an_unknown_error_code_when_loading_should_fail() {
        for code in [0, 65_000] {
            let error = one_test(&format!(
                "      - {{object: client0, name: ping, expect_error: {{code: {code}}}}}\n"
            ))
            .unwrap_err();
            assert!(error.contains("no IggyError has the code"), "{error}");
        }
        one_test("      - {object: client0, name: ping, expect_error: {code: 40}}\n").unwrap();
    }

    #[test]
    fn given_arguments_that_do_not_decode_when_loading_should_fail() {
        for operation in [
            "{object: client0, name: get_stream, arguments: {stream: 1}}",
            "{object: client0, name: send_messages, arguments: {stream_id: 1, topic_id: 1, partitioning: balanced, messages: [{id: \"x\", payload: a}]}}",
            "{object: admin, name: delete_user, arguments: {}}",
            "{object: client0, name: get_stream, arguments: {stream_id: {$$capture: x}}}",
        ] {
            assert!(
                one_test(&format!("      - {operation}\n")).is_err(),
                "{operation}"
            );
        }
        one_test(
            "      - {object: client0, name: create_stream, arguments: {name: s}, expect_result: {id: {$$capture: id}}}\n      - {object: client0, name: get_stream, arguments: {stream_id: {$$ref: id}}}\n      - {object: client0, name: login_user, arguments: {username: {$$ref: root_username}, password: {$$ref: root_password}}}\n",
        )
        .unwrap();
    }

    #[test]
    fn given_a_ref_before_its_capture_or_a_typo_when_loading_should_fail() {
        for operations in [
            "      - {object: client0, name: get_stream, arguments: {stream_id: {$$ref: id}}}\n",
            "      - {object: client0, name: create_stream, arguments: {name: s}, expect_result: {id: {$$not: {$$ref: idd}}}}\n",
            "      - {object: client0, name: create_stream, arguments: {name: s}, expect_result: {id: {$$not: {$$capture: id}}}}\n      - {object: client0, name: get_stream, arguments: {stream_id: {$$ref: id}}}\n",
        ] {
            let error = one_test(operations).unwrap_err();
            assert!(error.contains("names no earlier capture"), "{error}");
        }
    }

    #[test]
    fn given_an_await_of_no_task_or_a_close_of_no_entity_when_loading_should_fail() {
        for operation in [
            "{object: orchestrator, name: await, arguments: {task: poll0}}",
            "{object: orchestrator, name: close, arguments: {entity: reader0}}",
            "{object: orchestrator, name: wait, arguments: {duration: 1}}",
            "{object: reader0, name: next}",
        ] {
            assert!(
                one_test(&format!("      - {operation}\n")).is_err(),
                "{operation}"
            );
        }
        one_test(
            "      - {object: client0, name: ping, background: ping0}\n      - {object: orchestrator, name: await, arguments: {task: ping0}}\n      - {object: orchestrator, name: close, arguments: {entity: client0}}\n",
        )
        .unwrap();
    }

    #[test]
    fn given_a_proxy_test_without_tcp_or_a_contradiction_when_loading_should_fail() {
        let proxied = |run_on: &str, action: &str| {
            parse(&format!(
                "schema_version: '1.0'\ndescription: d\n{run_on}tests:\n  - description: t\n    create_entities:\n      - client: {{id: client0, through_proxy: true}}\n    operations:\n      - {{object: proxy, name: fail_frames, arguments: {{client: client0, {action}}}}}\n"
            ))
        };
        let tcp = "run_on:\n  - transports: [tcp]\n";
        proxied(tcp, "action: drop_reply").unwrap();
        let error = proxied("", "action: drop_reply").unwrap_err();
        assert!(error.contains("transports: [tcp]"), "{error}");
        for action in [
            "action: drop_reply, match: {direction: request}",
            "action: delay",
            "action: drop_reply, client2: x",
        ] {
            assert!(proxied(tcp, action).is_err(), "{action}");
        }
        let error = parse(
            "schema_version: '1.0'\ndescription: d\nrun_on:\n  - transports: [tcp]\ntests:\n  - description: t\n    operations:\n      - {object: proxy, name: fail_frames, arguments: {client: \"@leader\", action: drop_reply}}\n",
        )
        .unwrap_err();
        assert!(error.contains("topology: cluster"), "{error}");
    }

    #[test]
    fn given_another_version_when_parsing_should_differ_from_the_runner() {
        let newer: FormatVersion = "1.7".parse().unwrap();
        assert_ne!(newer, FORMAT_VERSION);
        assert!("x".parse::<FormatVersion>().is_err());
    }

    #[test]
    fn given_eventually_on_a_write_or_a_next_when_loading_should_fail() {
        for operation in [
            "{object: client0, name: create_stream, arguments: {name: s}, eventually: 2s, expect_result: {name: s}}",
            "{object: reader0, name: next, eventually: 2s, expect_result: {count: 1}}",
            "{object: client0, name: poll_messages, arguments: {stream_id: 1, topic_id: 1, partition_id: 0, strategy: next, count: 1, commit: on_read}, eventually: 2s, expect_result: {count: 1}}",
        ] {
            let error = one_test(&format!("      - {operation}\n")).unwrap_err();
            assert!(error.contains("eventually"), "{error}");
        }
        one_test(
            "      - {object: client0, name: poll_messages, arguments: {stream_id: 1, topic_id: 1, partition_id: 0, strategy: first, count: 1}, eventually: 2s, expect_result: {count: 1}}\n",
        )
        .unwrap();
    }

    #[test]
    fn given_a_cluster_client_through_the_proxy_when_loading_should_fail() {
        let error = parse(
            "schema_version: '1.0'\ndescription: d\ntests:\n  - description: t\n    create_entities:\n      - client: {id: client0, node: leader, through_proxy: true}\n",
        )
        .unwrap_err();
        assert!(error.contains("node default"), "{error}");
    }
}
