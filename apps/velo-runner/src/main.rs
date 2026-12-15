mod backtest_cli;
mod opt;
mod strategy_host;

use std::process::ExitCode;

use velo_command::strategy_wire::{RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST};
pub(crate) use velo_runner::in_process_ts;

fn main() -> ExitCode {
    if std::env::var(RUNNER_MODE_ENV).as_deref() == Ok(RUNNER_MODE_STRATEGY_HOST) {
        return strategy_host::run_strategy_host();
    }
    backtest_cli::run_cli()
}
