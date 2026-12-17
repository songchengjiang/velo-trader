mod strategy_host;

use std::process::ExitCode;

use velo_command::strategy_wire::{RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST};

fn main() -> ExitCode {
    if std::env::var(RUNNER_MODE_ENV).as_deref() == Ok(RUNNER_MODE_STRATEGY_HOST) {
        return strategy_host::run_strategy_host();
    }
    let args: Vec<_> = std::env::args().skip(1).collect();
    let export = args
        .windows(2)
        .find(|p| p[0] == "--export-trades")
        .map(|p| p[1].clone());
    let mut trades = Vec::new();
    let mut out = std::io::stdout();
    match velo_runner::execute(
        args,
        &std::env::current_dir().unwrap(),
        Default::default(),
        &mut out,
        &mut trades,
        usize::MAX,
    ) {
        Ok(code) => {
            if let Some(path) = export
                && !trades.is_empty()
                && std::fs::write(path, trades).is_err()
            {
                return ExitCode::FAILURE;
            }
            ExitCode::from(code)
        }
        Err(e) => {
            eprintln!("velo-runner: {e}");
            ExitCode::FAILURE
        }
    }
}
