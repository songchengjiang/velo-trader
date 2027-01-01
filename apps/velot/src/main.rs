// SPDX-License-Identifier: LGPL-3.0-or-later
mod headless;
mod service;
mod testing;

use clap::{CommandFactory, Parser, Subcommand};
use std::{io, num::NonZeroUsize, process::ExitCode};
use velo_command::{
    jobs::{CAPABILITY, CAPABILITY_V2},
    protocol::{DaemonKind, ENGINE_PARITY_VERSION, IPC_SCHEMA_VERSION},
    sdk_assets::{SDK_SHA256, SDK_VERSION},
};

#[derive(Parser)]
#[command(version, about = "Run local historical simulations and strategy tests")]
struct Args {
    /// Print build and engine parity metadata as JSON and exit.
    #[arg(long, exclusive = true)]
    build_info: bool,
    /// Stop the service after this many idle seconds (0 disables).
    #[arg(long, global = true, default_value_t = 300)]
    idle_timeout_secs: u64,
    /// Maximum concurrent historical job slots.
    #[arg(long, global = true, default_value = "2")]
    max_jobs: NonZeroUsize,
    /// Override the host memory reservation pool limit in MiB.
    #[arg(long, global = true)]
    memory_limit_mib: Option<NonZeroUsize>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Start the local velot-v1 historical IPC service (default).
    Serve,
    /// Run a stateless headless backtest.
    #[command(disable_help_flag = true, disable_version_flag = true)]
    Run {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Run a shared-memory parallel parameter optimization.
    #[command(disable_help_flag = true, disable_version_flag = true)]
    Opt {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Run strategy tests in isolated V8 workers over stdin/stdout.
    Test {
        /// Read and reply to one request per line until EOF.
        #[arg(long)]
        jsonl: bool,
    },
}

fn run(args: Args) -> io::Result<u8> {
    if args.build_info {
        if args.command.is_some() {
            Args::command()
                .error(
                    clap::error::ErrorKind::ArgumentConflict,
                    "--build-info cannot be combined with a command",
                )
                .exit();
        }
        println!(
            "{}",
            serde_json::json!({
                "daemon_kind": DaemonKind::Velot,
                "version": env!("CARGO_PKG_VERSION"),
                "ipc_schema_version": IPC_SCHEMA_VERSION,
                "engine_parity_version": ENGINE_PARITY_VERSION,
                "sdk_version": SDK_VERSION,
                "sdk_sha256": *SDK_SHA256,
                "capabilities": [CAPABILITY, CAPABILITY_V2],
            })
        );
        return Ok(0);
    }
    let memory = args.memory_limit_mib.map(NonZeroUsize::get);
    match args.command.unwrap_or(Command::Serve) {
        Command::Serve => service::run(args.idle_timeout_secs, args.max_jobs.get(), memory)?,
        Command::Test { jsonl } => testing::run(jsonl)?,
        Command::Run { args } => return headless::run("run", args, memory),
        Command::Opt { args } => return headless::run("opt", args, memory),
    }
    Ok(0)
}

fn main() -> ExitCode {
    match run(Args::parse()) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("velot: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_two_slots_and_five_idle_minutes() {
        for argv in [vec!["velot"], vec!["velot", "serve"]] {
            let args = Args::try_parse_from(argv).unwrap();
            assert_eq!(args.max_jobs.get(), 2);
            assert_eq!(args.idle_timeout_secs, 300);
            assert!(args.memory_limit_mib.is_none());
        }
    }
}
