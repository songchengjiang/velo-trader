mod strategy_host;

use std::process::ExitCode;

use velo_command::strategy_wire::{RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST};

fn main() -> ExitCode {
    if std::env::var(RUNNER_MODE_ENV).as_deref() == Ok(RUNNER_MODE_STRATEGY_HOST) {
        return strategy_host::run_strategy_host();
    }
    eprintln!(
        "velo-runner: unsupported invocation (expected {RUNNER_MODE_ENV}={RUNNER_MODE_STRATEGY_HOST})"
    );
    ExitCode::FAILURE
}
