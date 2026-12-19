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

//! The `iggy-server` binary: parses the arguments, runs boot on a temporary
//! runtime, starts the shard threads and waits for them to stop.

mod args;
mod banner;

use args::Args;
use clap::Parser;
use configs::{ConfigEnvMappings, print_env_var_names, server::ServerConfig};
use server::boot::{
    apply_default_root_credentials, bootstrap, load_boot_config, prepare_runtime_dirs,
    raise_open_file_limit, storage_preflight,
};
use server::build_identity::BuildIdentity;
use server::init_attestation_key;
use server::join::{JoinRecord, join_cluster};
use server::server_error::ServerError;
use server_common::fatal::{FatalReason, descriptors_exhausted, fatal_with_log_flush};
use server_common::log::Logging;
use std::error::Error;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use system_stats::capture_allowed_cpus;
use tracing::{error, info, warn};

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let mut stderr = io::stderr().lock();
            // A failed write to stderr has nowhere else to go, and the exit
            // code still reports the failure.
            let _: Option<()> = writeln!(stderr, "Error: {error}").ok();
            let mut source = error.source();
            while let Some(cause) = source {
                let _: Option<()> = writeln!(stderr, "  Caused by: {cause}").ok();
                source = cause.source();
            }
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<ServerError>> {
    // This prelude must stay ahead of the first thread the process ever
    // spawns: `--with-default-root-credentials` writes to the environment,
    // and `set_var` is only sound while single-threaded. `early_init` just
    // installs the tracing registry (buffered until `late_init`) and starts
    // no worker of its own, so it can run here and make the warnings below
    // visible. `create_shard_executor` also reads its capacity knob from the
    // environment, which is why the `.env` load has to precede it.
    let args = Args::parse();
    if run_report(&args)? {
        return Ok(());
    }
    banner::print(server::VERSION);
    // `logging` owns the tracing appender worker guards; it must outlive the
    // shard threads or every log line after bootstrap is silently dropped.
    let mut logging = Logging::new(server::VERSION);
    logging.early_init();
    server_common::print_build_info!(server::VERSION);
    #[cfg(all(feature = "mimalloc", not(feature = "disable-mimalloc")))]
    info!("Using mimalloc allocator");
    #[cfg(not(all(feature = "mimalloc", not(feature = "disable-mimalloc"))))]
    warn!("Using the default system allocator");
    load_environment();
    #[expect(
        unsafe_code,
        reason = "`apply_default_root_credentials` writes the environment, which is sound only \
                  while the process is single-threaded, and no thread has been spawned yet"
    )]
    // SAFETY: no thread has been spawned yet, see the comment above.
    unsafe {
        apply_default_root_credentials(args.with_default_root_credentials);
    }

    // Before shard threads pin themselves: a pinned capture sees one core.
    capture_allowed_cpus();

    // Before bootstrap: partition persistence sizes its offset-file budget
    // from the soft limit it reads first, and nothing else raises it.
    match raise_open_file_limit() {
        Ok(limit) => info!(
            soft_before = limit.soft_before,
            soft = limit.soft,
            hard = limit.hard,
            "open-file limit (RLIMIT_NOFILE) set"
        ),
        Err(error) => warn!(error = %error, "open-file limit (RLIMIT_NOFILE) left unchanged"),
    }

    let bootstrap_runtime = server_common::create_shard_executor().map_err(|source| {
        ServerError::BootstrapRuntimeCreateFailed {
            source: server_common::diagnostics::enrich_runtime_create_error(source),
        }
    })?;

    // Bootstrap on a temporary runtime: load config, prepare the data
    // directory, init the memory pool. Then drop the runtime and spawn the
    // per-shard runtimes - each shard thread builds its OWN
    // `compio::runtime::Runtime` via `create_shard_executor`, pinned to
    // its CPU.
    let mut resolver = None;
    let bootstrap_result: Result<(ServerConfig, Option<JoinRecord>), ServerError> =
        bootstrap_runtime.block_on(async {
            let mut config = load_boot_config(args.replica_id, args.fresh).await?;
            prepare_runtime_dirs(&config, &mut logging, args.fresh).await?;
            if config.cluster.enabled {
                resolver =
                    Some(message_bus::resolver::start().map_err(ServerError::ReplicaResolver)?);
            }
            let admission = join_cluster(&config, args.replica_id).await?;
            if let Some(record) = &admission {
                record.restore_formation(&mut config)?;
            }
            let memory_pool_settings = server_common::MemoryPoolSettings::from(&config.memory_pool);
            server_common::MemoryPool::init_pool(&memory_pool_settings);

            Ok((config, admission))
        });
    let (config, admission) = bootstrap_result?;
    drop(bootstrap_runtime);
    init_attestation_key(&config.cluster.migration).map_err(ServerError::from)?;

    let shards = bootstrap(
        config,
        args.replica_id,
        admission.as_ref(),
        &args.lost_voters,
    )?;
    if let Err(error) = shards.install_ctrlc_handler() {
        // Without a working SIGINT handler the server has no way to
        // observe an operator Ctrl-C and the shutdown flag would never
        // flip, leaving shard threads parked indefinitely. Fail fast
        // rather than boot into an un-killable state.
        error!(error = %error, "failed to install Ctrl-C handler; aborting boot");
        std::process::exit(1);
    }

    info!("server running; waiting on shard threads");
    let joined = shards.join_all();
    drop(resolver);
    #[cfg(feature = "systemd")]
    if let Err(error) = &joined {
        server::boot::systemd::notify_shutdown_failure(error);
    }
    if let Err(error) = &joined
        && descriptors_exhausted()
    {
        // `fatal` skips destructors, and the log appenders flush on drop.
        fatal_with_log_flush(
            FatalReason::DescriptorsExhausted,
            &error.to_string(),
            || {
                drop(logging);
            },
        );
    }
    joined?;
    info!("server shutdown complete");
    Ok(())
}

/// Prints what a reporting flag asks for and returns whether the process should exit.
fn run_report(args: &Args) -> Result<bool, Box<ServerError>> {
    if args.list_config_env_vars {
        print_config_env_vars().map_err(ServerError::ListConfigEnvVars)?;
        return Ok(true);
    }
    if args.build_identity {
        println!("{}", BuildIdentity::current());
        return Ok(true);
    }
    if args.storage_preflight {
        run_preflight(args.replica_id)?;
        return Ok(true);
    }
    Ok(false)
}

fn load_environment() {
    // The .env file is optional.
    if let Ok(env_path) = std::env::var("IGGY_ENV_PATH") {
        let _: Option<()> = dotenvy::from_path(env_path).ok();
    } else {
        let _: Option<PathBuf> = dotenvy::dotenv().ok();
    }
}

fn print_config_env_vars() -> std::io::Result<()> {
    let mut stdout = std::io::stdout();
    print_env_var_names(
        ServerConfig::env_templates()
            .iter()
            .map(|t| t.env_name)
            .chain(configs::server::server_runtime_env_vars()),
        &mut stdout,
    )
}

fn run_preflight(replica_id: Option<u8>) -> Result<(), Box<ServerError>> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(io::stderr)
        .with_ansi(false)
        .init();
    load_environment();
    let runtime = server_common::create_shard_executor().map_err(|error| {
        ServerError::ShardRuntimeCreateFailed {
            shard_id: 0,
            source: server_common::diagnostics::enrich_runtime_create_error(error),
        }
    })?;
    eprintln!(
        "Storage preflight is read-only. Recovery messages describe what boot would do to these files."
    );
    let result = runtime.block_on(storage_preflight(replica_id))?;
    println!("{result}");
    Ok(())
}
