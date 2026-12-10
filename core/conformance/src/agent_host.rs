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

//! Starts an SDK agent as a child process and exchanges JSON lines with it.

use crate::protocol::{
    Answer, Hello, HelloLine, PROTOCOL_VERSION, Request, RequestLine, ResponseLine,
};
use crate::sync::Unpoisoned;
#[cfg(unix)]
use nix::sys::signal::{Signal, killpg};
#[cfg(unix)]
use nix::unistd::Pid;
use serde_json::Value;
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// The agent program: `rust` for the built-in Rust agent, or a shell command.
#[derive(Debug, Clone)]
pub enum AgentCommand {
    /// This binary, started again with the `agent` subcommand.
    BuiltIn,
    /// A command line that `sh -c` runs, such as `go run .`.
    Shell(String),
}

/// Why the runner cannot start an agent, or gets no valid answer from it.
#[derive(Debug, thiserror::Error)]
pub enum HostError {
    /// The agent program cannot be found or started, or has no piped stdio.
    #[error("cannot start the agent: {0}")]
    Spawn(std::io::Error),
    /// No hello line came within the hello timeout of the run.
    #[error("the agent sent no hello within {0:?}")]
    HelloTimeout(Duration),
    /// The agent closed its stdout, or its stdout failed, before a hello.
    #[error("the agent closed its stdout before its hello")]
    NoHello,
    /// The first line is not a hello, with the decode error and the line.
    #[error("the agent's hello is invalid: {0}")]
    BadHello(String),
    /// The hello names this protocol version, not the one of the runner.
    #[error("the agent speaks protocol {0}, this runner speaks {PROTOCOL_VERSION}")]
    Protocol(u32),
    /// The write of a request and its answer took longer than this limit.
    #[error("the agent did not answer within {0:?}")]
    Timeout(Duration),
    /// The agent closed its stdout, so no answer comes.
    #[error("the agent exited")]
    Exited,
    /// The request cannot be encoded as JSON.
    #[error("cannot encode a request: {0}")]
    Encode(serde_json::Error),
    /// The request cannot be written to the stdin of the agent.
    #[error("cannot write to the agent: {0}")]
    Write(std::io::Error),
    /// The answer line breaks the protocol, with the reason.
    #[error("the agent's answer is invalid: {0}")]
    BadAnswer(String),
}

/// The requests that wait for an answer.
#[derive(Default)]
struct Pending {
    waiters: HashMap<u64, oneshot::Sender<Result<ResponseLine, String>>>,
    /// The agent closed its stdout, so no answer comes any more.
    closed: bool,
}

/// A running agent process and the requests that wait for its answers.
pub(crate) struct AgentHost {
    child: Child,
    /// The process group of the agent, which a stop kills, so that a program
    /// that the agent command starts, such as the binary of `go run`, ends
    /// with it.
    #[cfg(unix)]
    group: Option<i32>,
    stdin: AsyncMutex<ChildStdin>,
    pending: Arc<Mutex<Pending>>,
    next_id: AtomicU64,
    hello: Hello,
    reader: JoinHandle<()>,
}

impl AgentHost {
    /// Starts the agent and waits for its hello.
    ///
    /// # Errors
    ///
    /// Fails when the agent does not start, or sends no valid hello in time.
    pub async fn spawn(command: &AgentCommand, hello_timeout: Duration) -> Result<Self, HostError> {
        let mut process = match command {
            AgentCommand::BuiltIn => {
                let program = std::env::current_exe().map_err(HostError::Spawn)?;
                let mut process = Command::new(program);
                let _: &mut Command = process.arg("agent");
                process
            }
            AgentCommand::Shell(line) => {
                let mut process = Command::new("sh");
                let _: &mut Command = process.arg("-c").arg(format!("exec {line}"));
                process
            }
        };
        #[cfg(unix)]
        let process = process.process_group(0);
        let mut child = process
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(HostError::Spawn)?;
        #[cfg(unix)]
        let group = child.id().and_then(|id| i32::try_from(id).ok());
        let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            return Err(HostError::Spawn(std::io::Error::other(
                "the agent has no piped stdio",
            )));
        };
        let mut lines = BufReader::new(stdout).lines();
        let hello_line = match timeout(hello_timeout, lines.next_line()).await {
            Err(_) => return Err(HostError::HelloTimeout(hello_timeout)),
            Ok(Err(_) | Ok(None)) => return Err(HostError::NoHello),
            Ok(Ok(Some(line))) => line,
        };
        let hello = serde_json::from_str::<HelloLine>(&hello_line)
            .map_err(|error| HostError::BadHello(format!("{error}: {hello_line}")))?
            .hello;
        if hello.protocol != PROTOCOL_VERSION {
            return Err(HostError::Protocol(hello.protocol));
        }
        let pending: Arc<Mutex<Pending>> = Arc::default();
        let reader = tokio::spawn(read_answers(lines, Arc::clone(&pending)));
        Ok(Self {
            child,
            #[cfg(unix)]
            group,
            stdin: AsyncMutex::new(stdin),
            pending,
            next_id: AtomicU64::new(1),
            hello,
            reader,
        })
    }

    #[must_use]
    pub const fn hello(&self) -> &Hello {
        &self.hello
    }

    /// Sends a request and waits for its answer, the write included, at most
    /// `limit`.
    ///
    /// # Errors
    ///
    /// Fails when the agent does not answer in time, exits, or answers with an
    /// invalid line.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the stdin guard drops at the end of its block, right after the flush"
    )]
    pub async fn request(&self, request: Request, limit: Duration) -> Result<Answer, HostError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (answer, answered) = oneshot::channel();
        {
            let mut pending = self.pending.locked();
            if pending.closed {
                return Err(HostError::Exited);
            }
            let _previous = pending.waiters.insert(id, answer);
        }
        let mut line =
            serde_json::to_string(&RequestLine { id, request }).map_err(HostError::Encode)?;
        line.push('\n');
        // An agent that stops reading fills the pipe, so the write counts
        // toward the limit too.
        let exchange = async {
            {
                let mut stdin = self.stdin.lock().await;
                stdin
                    .write_all(line.as_bytes())
                    .await
                    .map_err(HostError::Write)?;
                stdin.flush().await.map_err(HostError::Write)?;
            }
            answered.await.map_err(|_| HostError::Exited)
        };
        let outcome = timeout(limit, exchange).await;
        if !matches!(outcome, Ok(Ok(_))) {
            let _removed = self.pending.locked().waiters.remove(&id);
        }
        match outcome {
            Err(_) => Err(HostError::Timeout(limit)),
            Ok(Err(error)) => Err(error),
            Ok(Ok(Err(reason))) => Err(HostError::BadAnswer(reason)),
            Ok(Ok(Ok(response))) => {
                Answer::try_from(response).map_err(|error| HostError::BadAnswer(error.to_string()))
            }
        }
    }

    /// Stops the agent and every process of its group.
    pub async fn stop(mut self) {
        self.reader.abort();
        self.kill_group();
        if let Err(error) = self.child.kill().await {
            tracing::warn!("Cannot stop the agent: {error}");
        }
    }

    fn kill_group(&mut self) {
        #[cfg(unix)]
        if let Some(group) = self.group.take()
            && let Err(error) = killpg(Pid::from_raw(group), Signal::SIGKILL)
        {
            tracing::debug!("Cannot stop the process group of the agent: {error}");
        }
    }
}

impl Drop for AgentHost {
    fn drop(&mut self) {
        self.kill_group();
    }
}

async fn read_answers(
    mut lines: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    pending: Arc<Mutex<Pending>>,
) {
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(error) => {
                tracing::error!("Cannot read the agent's stdout: {error}");
                break;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let (id, answer) = match serde_json::from_str::<ResponseLine>(&line) {
            Ok(answer) => (Some(answer.id), Ok(answer)),
            // A line that breaks the protocol fails its request at once, if
            // it names one, instead of leaving it to its time limit.
            Err(error) => (
                serde_json::from_str::<Value>(&line)
                    .ok()
                    .and_then(|value| value.get("id").and_then(Value::as_u64)),
                Err(format!("{error}: {line}")),
            ),
        };
        let waiter = id.and_then(|id| pending.locked().waiters.remove(&id));
        match (waiter, answer) {
            // The waiter can have timed out already.
            (Some(waiter), answer) => {
                drop(waiter.send(answer));
            }
            (None, Ok(_)) => tracing::warn!("An answer for no request: {line}"),
            (None, Err(error)) => tracing::error!("An invalid answer line: {error}"),
        }
    }
    // Dropping the waiters tells each pending request that the agent exited,
    // and `closed` tells each later one.
    let mut pending = pending.locked();
    pending.closed = true;
    pending.waiters.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const HELLO: &str = r#"{"hello":{"sdk":"sh","sdk_version":"1","protocol":1,"transports":["tcp"],"capabilities":[]}}"#;

    /// An agent that runs `script`, written to a file so that its quotes stay.
    async fn agent(name: &str, script: &str) -> AgentHost {
        let path =
            std::env::temp_dir().join(format!("iggy-conformance-{name}-{}.sh", std::process::id()));
        std::fs::write(&path, script).unwrap();
        let command = AgentCommand::Shell(format!("sh {}", path.display()));
        let host = AgentHost::spawn(&command, Duration::from_secs(10))
            .await
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        host
    }

    #[tokio::test]
    async fn given_an_answer_that_breaks_the_protocol_when_requesting_should_fail_at_once() {
        let host = agent(
            "bad-answer",
            &format!(
                r#"echo '{HELLO}'; read line; echo '{{"id":1,"result":null,"extra":1}}'; sleep 30"#
            ),
        )
        .await;
        let started = Instant::now();
        let error = host
            .request(Request::Reset, Duration::from_secs(20))
            .await
            .unwrap_err();
        assert!(matches!(error, HostError::BadAnswer(_)), "{error}");
        assert!(started.elapsed() < Duration::from_secs(5));
        host.stop().await;
    }

    #[tokio::test]
    async fn given_an_agent_that_closed_its_stdout_when_requesting_should_fail_at_once() {
        let host = agent("closed", &format!("echo '{HELLO}'; exec 1>&-; sleep 30")).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let started = Instant::now();
        for _ in 0..2 {
            let error = host
                .request(Request::Reset, Duration::from_secs(20))
                .await
                .unwrap_err();
            assert!(matches!(error, HostError::Exited), "{error}");
        }
        assert!(started.elapsed() < Duration::from_secs(5));
        host.stop().await;
    }
}
