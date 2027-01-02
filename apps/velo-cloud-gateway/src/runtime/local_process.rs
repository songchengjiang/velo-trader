// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use super::{BackendEndpoint, RunningSandbox, SandboxLaunchSpec, SandboxRuntime};
use crate::config::{invalid, loopback_only, valid_tenant_id};
use std::{io, process::Stdio};
use tokio::process::Command;
use velo_command::{
    data_dir::ensure_private_dir,
    ipc::{self, Endpoint, namespace_hash},
    protocol::Environment,
};

pub use crate::config::LocalConfig as LocalProcessSandboxRuntime;

impl LocalProcessSandboxRuntime {
    pub(crate) fn validate(&self) -> io::Result<()> {
        if !self.velod_bin.is_absolute() || !self.sandbox_root.is_absolute() {
            return Err(invalid("expected absolute sandbox and binary paths"));
        }
        for (key, value) in &self.extra_env {
            let allowed = match key.as_str() {
                "VELO_PAPER_SIM" => value == "1",
                "VELO_PAPER_SIM_FEED" => self.offline && std::path::Path::new(value).is_absolute(),
                "VELO_TESTNET_HTTP_URL" | "VELO_TESTNET_WS_URL" => {
                    let prefix = if key == "VELO_TESTNET_HTTP_URL" {
                        "http://"
                    } else {
                        "ws://"
                    };
                    value
                        .strip_prefix(prefix)
                        .and_then(|s| s.trim_end_matches('/').parse::<std::net::SocketAddr>().ok())
                        .is_some_and(|a| a.ip().is_loopback())
                }
                _ => false,
            };
            if !allowed {
                return Err(invalid("invalid test environment override"));
            }
        }
        Ok(())
    }
}

impl SandboxRuntime for LocalProcessSandboxRuntime {
    async fn start_sandbox(&self, spec: SandboxLaunchSpec<'_>) -> io::Result<RunningSandbox> {
        self.validate()?;
        let env = spec.environment;
        let offline = self.offline
            || (env == Environment::Paper && self.extra_env.contains_key("VELO_PAPER_SIM"));
        if !valid_tenant_id(spec.tenant_id)
            || env == Environment::Backtest
            || (loopback_only()
                && !offline
                && (env != Environment::Testnet
                    || !["VELO_TESTNET_HTTP_URL", "VELO_TESTNET_WS_URL"]
                        .iter()
                        .all(|k| self.extra_env.contains_key(*k))))
        {
            return Err(invalid("invalid local sandbox target"));
        }
        let ns = format!("gw-{}-{env}", namespace_hash(spec.tenant_id)?);
        let endpoint = Endpoint::with_namespace(env, &ns)?;
        if ipc::endpoint_in_use(&endpoint).await? {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let tenants = self.sandbox_root.join("tenants");
        let tenant = tenants.join(spec.tenant_id);
        let data = tenant.join("data");
        for dir in [&self.sandbox_root, &tenants, &tenant, &data] {
            ensure_private_dir(dir)?;
        }
        let mut cmd = Command::new(&self.velod_bin);
        cmd.env_clear()
            .current_dir(&data)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .args(["--environment", env.as_str()]);
        if !spec.live || cfg!(unix) {
            cmd.arg("--shutdown-on-stdin-eof");
        }
        if spec.live {
            #[cfg(unix)]
            cmd.args(["--credentials-fd", "3"]);
            #[cfg(windows)]
            cmd.arg("--credentials-stdin");
        }
        for name in [
            "SystemRoot",
            "WINDIR",
            "TEMP",
            "TMP",
            "XDG_RUNTIME_DIR",
            "VELO_CI_LOOPBACK_ONLY",
        ] {
            if let Some(value) = std::env::var_os(name) {
                cmd.env(name, value);
            }
        }
        // Local overrides are strictly loopback origins. The exchange adapters
        // expect full endpoint URLs and derive /exchange from /info.
        for (name, value) in &self.extra_env {
            let path = match name.as_str() {
                "VELO_TESTNET_HTTP_URL" => "/info",
                "VELO_TESTNET_WS_URL" => "/ws",
                _ => {
                    cmd.env(name, value);
                    continue;
                }
            };
            cmd.env(name, format!("{}{path}", value.trim_end_matches('/')));
        }
        cmd.env("VELO_DATA_DIR", &data)
            .env("VELO_IPC_NAMESPACE", ns);
        if offline {
            cmd.arg("--offline");
        }
        if spec.live {
            cmd.arg("--live");
        }
        Ok(RunningSandbox {
            endpoint: BackendEndpoint::Local(endpoint),
            child: spec.injection.spawn(cmd, spec.live)?,
            container: None,
        })
    }
}
