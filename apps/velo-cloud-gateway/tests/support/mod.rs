// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use super::{GatewayConfig, GatewayServer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    process::Command,
    time::{sleep, timeout},
};
use velo_command::{data_dir::ensure_private_dir, test_project::write_test_strategy_project};

fn binary(name: &str) -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    // Cargo can place test executables in deps or build/<package>/<hash>/out.
    let profile = exe
        .ancestors()
        .find(|dir| dir.ends_with("build") || dir.ends_with("deps"))
        .and_then(Path::parent)
        .expect("Cargo profile directory");
    let path = profile.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    assert!(
        path.is_file(),
        "build sibling velo, velot, velod binaries first"
    );
    path
}
pub fn digest(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}
pub fn random() -> String {
    let mut bytes = [0u8; 32];
    rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut bytes)
        .unwrap();
    format!("{:x}", Sha256::digest(bytes))
}
pub fn config(root: &Path, token: &str, id: &str, idle_ms: u64) -> GatewayConfig {
    let cfg:GatewayConfig=serde_json::from_value(json!({
        "schema_version":1,"listen_addr":"127.0.0.1:0","metrics_addr":"127.0.0.1:0",
        "tls":{"kind":"loopback_self_signed"},
        "runtime":{"kind":"local_process","velod_bin":binary("velod"),"sandbox_root":root.join("server"),
        "offline":true,"extra_env":{"VELO_PAPER_SIM":"1"}},
        "idle_policy":{"reaper_interval_ms":50,"paper_or_readonly_idle_ms":idle_ms},
        "tenants":[{"tenant_id":id,"allowed_environments":["paper","testnet"],"token_sha256":digest(token)}]
    })).unwrap();
    let debug = format!("{cfg:?}");
    assert!(!debug.contains(token) && !debug.contains(&digest(token)));
    cfg
}

pub struct Client {
    dir: PathBuf,
    pub environment: &'static str,
    ns: String,
    token: String,
}
impl Client {
    pub fn new(root: &Path, server: &GatewayServer, token: &str) -> Self {
        let ns = format!("client-{}", &random()[..12]);
        let dir = root.join(&ns);
        let config = dir.join("data/config");
        ensure_private_dir(&config).unwrap();
        let ca = dir.join("ca.pem");
        fs::write(&ca, server.loopback_ca.as_ref().unwrap()).unwrap();
        let profile = json!({"schema_version":1,"active_profile":"cloud-default","profiles":{
            "cloud-default":{"mode":"remote","endpoint":format!("tls://{}",server.local_addr().unwrap()),"ca_cert_path":ca}
        }});
        let path = config.join("profiles.json");
        fs::write(&path, profile.to_string()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        Self {
            dir,
            environment: "paper",
            ns,
            token: token.into(),
        }
    }
    pub async fn raw(&self, args: &[&str], input: &str) -> Value {
        let mut cmd = Command::new(binary("velo"));
        cmd.current_dir(&self.dir)
            .env_clear()
            .kill_on_drop(true)
            .env("VELO_DATA_DIR", self.dir.join("data"))
            .env("VELO_IPC_NAMESPACE", &self.ns)
            .env("VELO_CLOUD_TOKEN", &self.token)
            .env("VELO_CI_LOOPBACK_ONLY", "1")
            .env("VELO_ALIASES_FILE", self.dir.join("aliases.json"))
            .env("VELO_DAEMON_BIN", self.dir.join("no-local-daemon"))
            .env("VELO_VELOT_BIN", binary("velot"))
            .args([
                "--target",
                "cloud",
                "--environment",
                self.environment,
                "--json",
            ])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for k in [
            "WINDIR",
            "SystemRoot",
            "TEMP",
            "TMP",
            "TMPDIR",
            "XDG_RUNTIME_DIR",
            "HOME",
            "USERPROFILE",
            "LOCALAPPDATA",
        ] {
            if let Some(v) = std::env::var_os(k) {
                cmd.env(k, v);
            }
        }
        let mut child = cmd.spawn().unwrap();
        if !input.is_empty() {
            child
                .stdin
                .take()
                .unwrap()
                .write_all(format!("{input}\n").as_bytes())
                .await
                .unwrap();
        }
        let result = timeout(Duration::from_secs(30), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let out = String::from_utf8(result.stdout).unwrap();
        let err = String::from_utf8_lossy(&result.stderr);
        assert!(!out.contains(&self.token) && !err.contains(&self.token));
        let row: Value = serde_json::from_str(&out).unwrap_or_else(|_| panic!("{out} {err}"));
        row
    }
    async fn run(&self, args: &[&str], input: &str) -> Value {
        let row = self.raw(args, input).await;
        if row["command"] != "status" {
            assert_eq!(row["ok"], true, "{row}");
        }
        row.pointer("/data/exchange/data")
            .unwrap_or(&row["data"])
            .clone()
    }
    pub async fn top(&self, args: &[&str]) -> Value {
        self.run(args, "").await
    }
    pub async fn session(&self, line: &str) -> Value {
        self.run(&["--stdin"], line).await
    }
    pub async fn deploy(&self, name: &str) -> String {
        let source = r#"export default {
            roles:[{name:"signal",permission:"observe",inputs:["quote"]},
                   {name:"exec",permission:"trade",inputs:["quote"]}],
            on_start(ctx){ctx.log("gateway-ready");}, on_quote(ctx,q){}
        };"#;
        write_test_strategy_project(self.dir.join(name), source).unwrap();
        let row = self.top(&["strat", "deploy", &format!("./{name}")]).await;
        assert_eq!(row["verified"], true);
        assert!(!self.dir.join("data/artifacts").exists());
        row["artifact_id"].as_str().unwrap().into()
    }
    pub async fn start(&self, artifact: &str) -> String {
        let row = self
            .session(&format!(
                "strat start --artifact {artifact} --bind signal=ETH,exec=BTC"
            ))
            .await;
        let id = row[0]["run_id"].as_str().unwrap().to_owned();
        timeout(Duration::from_secs(10), async {
            loop {
                let status = self.session(&format!("strat status {id}")).await;
                if status[0]["state"] == "running" {
                    break;
                }
                assert_eq!(status[0]["state"], "starting", "{status}");
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        id
    }
}
