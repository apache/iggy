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

use super::{
    CONFIG_PATH_VARIABLE, launch_config, resolve_launch_files, run_preflight, unavailable,
};
use crate::ids::Digest;
use crate::supervisor::{
    ExecutableIdentity, ExecutorError, ServiceCredentials, SlotLaunch, Supervisor,
};
use std::io::{Seek, Write};
use std::os::unix::fs::fchown;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

const POOL_ENV: &str = "IGGY_MEMORY_POOL";
const POOL_KEY: &str = "memory_pool";
const STDIN_PATH: &str = "/proc/self/fd/0";

pub(super) fn historical_auditor() -> Result<ExecutableIdentity, ExecutorError> {
    let path = std::env::var_os("CARGO_BIN_EXE_iggy-server").map_or_else(
        || {
            std::env::current_exe()
                .map(|binary| binary.with_file_name("iggy-server"))
                .map_err(|error| unavailable(error.to_string()))
        },
        |path| Ok(PathBuf::from(path)),
    )?;
    let auditor = Supervisor::executable_identity(&path)?;
    if auditor.release
        != crate::catalog::candidate_identity().map_err(|error| unavailable(error.to_string()))?
    {
        return Err(unavailable(
            "the current server must verify historical preflight reports".to_owned(),
        ));
    }
    Ok(auditor)
}

/// Only the current auditor needs the old pool settings removed. The historical
/// executable must still see the exact configuration pinned by the plan.
pub(super) async fn run(
    mut launch: SlotLaunch,
    (executable, digest): (PathBuf, Digest),
    budget: Duration,
    planned_copies: usize,
) -> Result<String, ExecutorError> {
    launch.executable = executable;
    resolve_launch_files(&mut launch)?;
    launch.environment.retain(|name, _| {
        !name
            .strip_prefix(POOL_ENV)
            .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('_'))
    });
    let stdin = audit_config(&mut launch)?;
    run_preflight(&launch, budget, digest, planned_copies, stdin).await
}

fn audit_config(launch: &mut SlotLaunch) -> Result<Stdio, ExecutorError> {
    let mut config = launch_config(launch)?;
    if config.remove(POOL_KEY).is_none() {
        return Ok(Stdio::null());
    }
    // The provider reopens the file for validation. Pass an anonymous file the
    // service user can reopen without leaving a copy of the credentials behind.
    let failed = |error| {
        unavailable(format!(
            "cannot prepare audit config for {}: {error}",
            launch.slot
        ))
    };
    let contents = toml::to_string(&config)
        .map_err(|_| unavailable(format!("cannot encode audit config for {}", launch.slot)))?;
    let mut file = tempfile::tempfile().map_err(failed)?;
    file.write_all(contents.as_bytes()).map_err(failed)?;
    file.rewind().map_err(failed)?;
    let owner = ServiceCredentials::planned(launch)?.uid;
    if owner != rustix::process::geteuid().as_raw() {
        fchown(&file, Some(owner), None).map_err(failed)?;
    }
    let _original = launch
        .environment
        .insert(CONFIG_PATH_VARIABLE.into(), STDIN_PATH.into());
    Ok(file.into())
}
