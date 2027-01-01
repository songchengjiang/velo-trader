// SPDX-License-Identifier: LGPL-3.0-or-later
//! Emit one test request for the stdin interface of the standalone engine.
use serde_json::json;
use std::path::Path;
use velo_command::strategy_project::ProjectContext;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/strategies/observe-btc");
    let project = ProjectContext::resolve(&root, Some(&root))?;
    let bundle = velo_strategy_bundler::build(&velo_strategy_bundler::Project {
        entry: "tests/strategy.test.ts",
        test_mode: true,
        ..project.compiler()
    })?;
    let request = json!({
        "code": bundle.code,
        "sha256": bundle.meta["bundle_sha256"],
        "map": bundle.map,
        "timeout_ms": 1000,
        "filter": "",
        "bail": false,
    });
    println!("{request}");
    Ok(())
}
