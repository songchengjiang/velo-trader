// SPDX-License-Identifier: MIT OR Apache-2.0
use std::{
    env, fs,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use velo_command::{strategy_bundle::BundleRef, strategy_project::ProjectContext};
use velo_strategy_bundler::sha256;

#[test]
fn parallel_cold_cache() {
    const WORKERS: usize = 4;
    const SLOT: &str = "VELO_TEST_CACHE_WORKER";
    if let Ok(slot) = env::var(SLOT) {
        let root = env::current_dir().unwrap();
        let project = ProjectContext::resolve(&root, None).unwrap();
        fs::write(format!("ready-{slot}"), []).unwrap();
        let start = Instant::now();
        while !(0..WORKERS).all(|i| root.join(format!("ready-{i}")).exists()) {
            assert!(start.elapsed() < Duration::from_secs(30));
            thread::sleep(Duration::from_millis(1));
        }
        let bundle = project.prepare(false).unwrap();
        fs::write(
            format!("result-{slot}"),
            serde_json::to_vec(&bundle).unwrap(),
        )
        .unwrap();
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(
        root.join("velo.strategy.json"),
        r#"{"schema_version":1,"name":"cold","version":"1","entry":"src/index.ts"}"#,
    )
    .unwrap();
    fs::create_dir(root.join("src")).unwrap();
    fs::write(
        root.join("src/index.ts"),
        "export default {on_start(ctx){ctx.log('ok')}}",
    )
    .unwrap();
    let workers: Vec<_> = (0..WORKERS)
        .map(|i| {
            Command::new(env::current_exe().unwrap())
                .current_dir(root)
                .env(SLOT, i.to_string())
                .stdout(Stdio::null())
                .args(["--exact", "parallel_cold_cache"])
                .spawn()
                .unwrap()
        })
        .collect();
    for mut child in workers {
        assert!(child.wait().unwrap().success());
    }
    let read = |i: usize| -> BundleRef {
        serde_json::from_slice(&fs::read(root.join(format!("result-{i}"))).unwrap()).unwrap()
    };
    let bundle = read(0);
    for i in 1..WORKERS {
        assert_eq!(bundle, read(i));
    }
    let index: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join(".velo/cache/inputs.json")).unwrap()).unwrap();
    assert_eq!(index[1]["bundle_sha256"], bundle.expected_sha256);
    assert_eq!(
        index[1]["sourcemap_sha256"],
        bundle.map_sha256.as_ref().unwrap().as_str()
    );
    let map = bundle.sourcemap.as_ref().unwrap();
    let project = ProjectContext::resolve(root, None).unwrap();
    for path in [&bundle.path, map] {
        fs::write(path, "tampered").unwrap();
        assert_eq!(bundle, project.prepare(false).unwrap());
        assert_eq!(
            sha256(&fs::read(&bundle.path).unwrap()),
            bundle.expected_sha256
        );
        assert_eq!(Some(sha256(&fs::read(map).unwrap())), bundle.map_sha256);
    }
}
