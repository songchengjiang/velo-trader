// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use super::{RunningSandbox, SandboxLaunchSpec, SandboxRuntime};
pub use crate::config::RootlessConfig as RootlessContainerRuntime;
use crate::config::{invalid, valid_tenant_id};
use std::{io, path::PathBuf, process::Stdio, time::Duration};
use tokio::{process::Command, time::timeout};
use velo_command::protocol::Environment;

pub(super) struct Container {
    engine: PathBuf,
    // Only ever remove a container identified by our own private cidfile.
    id_dir: tempfile::TempDir,
}
fn engine_command(engine: &std::path::Path) -> Command {
    let mut cmd = Command::new(engine);
    cmd.env_clear();
    for name in [
        "PATH",
        "HOME",
        "USER",
        "XDG_RUNTIME_DIR",
        "DBUS_SESSION_BUS_ADDRESS",
    ] {
        if let Some(value) = std::env::var_os(name) {
            cmd.env(name, value);
        }
    }
    cmd
}
impl Container {
    pub(super) async fn remove(&self) -> io::Result<()> {
        let file = self.id_dir.path().join("cid");
        if !file.try_exists()? {
            return Ok(());
        }
        let status = timeout(
            Duration::from_secs(3),
            engine_command(&self.engine)
                .args(["rm", "--force", "--ignore", "--cidfile"])
                .arg(file)
                .kill_on_drop(true)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status(),
        )
        .await??;
        if status.success() {
            Ok(())
        } else {
            Err(io::Error::other("container cleanup failed"))
        }
    }
}

#[cfg(unix)]
pub(super) fn check_dir(path: &std::path::Path) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let meta = path.symlink_metadata()?;
    // SAFETY: geteuid only returns the calling process's identity.
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o777 != 0o700 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

impl RootlessContainerRuntime {
    pub(crate) fn validate(&self) -> io::Result<()> {
        if self.container_uid == 0
            || self.container_gid == 0
            || !(1..=384).contains(&self.memory_max_mib)
            || !(1..=100).contains(&self.cpu_quota_pct)
            || !(1..=64).contains(&self.pids_max)
            || self.engine_bin.as_os_str().is_empty()
            || self.image.is_empty()
            || self.image.starts_with('-')
            || self.image.contains(char::is_whitespace)
            || !matches!(
                self.network_mode.as_str(),
                "none" | "ns:/run/netns/velo-{tenant_id}-{env}"
            )
            || self.runtime_dir == self.data_dir
            || [&self.runtime_dir, &self.data_dir].iter().any(|p| {
                !p.to_string_lossy().starts_with('/')
                    || p.to_string_lossy().contains([':', ',', '\n'])
            })
            || self.extra_velod_args.iter().any(|a| {
                a != "--mainnet-data"
                    && !a
                        .strip_prefix("--dms-timeout-secs=")
                        .is_some_and(|v| v.parse::<u64>().is_ok())
            })
        {
            return Err(invalid(
                "invalid rootless identity, mount, resource limit, network or daemon options",
            ));
        }
        Ok(())
    }
    pub fn arguments(&self, spec: &SandboxLaunchSpec<'_>) -> io::Result<Vec<String>> {
        self.validate()?;
        let (t, env, uid, gid) = (
            spec.tenant_id,
            spec.environment,
            self.container_uid,
            self.container_gid,
        );
        if !valid_tenant_id(t)
            || env == Environment::Backtest
            || (spec.live && env == Environment::Paper)
        {
            return Err(invalid("invalid container target"));
        }
        let net = self
            .network_mode
            .replace("{tenant_id}", t)
            .replace("{env}", env.as_str());
        let mut args = vec![
            "run".into(),
            "--rm".into(),
            "--pull=never".into(),
            "--interactive".into(),
            format!("--name=velo-{t}-{env}"),
            "--userns=keep-id".into(),
            "--user".into(),
            format!("{uid}:{gid}"),
            "--read-only".into(),
            "--cap-drop=ALL".into(),
            "--security-opt=no-new-privileges".into(),
            "--tmpfs".into(),
            "/tmp:rw,noexec,nosuid,nodev,size=64m".into(),
            format!("--memory={}m", self.memory_max_mib),
            format!("--memory-swap={}m", self.memory_max_mib),
            format!("--cpus={:?}", f64::from(self.cpu_quota_pct) / 100.0),
            format!("--pids-limit={}", self.pids_max),
            format!("--network={net}"),
            "-e".into(),
            "XDG_RUNTIME_DIR=/run/velo-runtime".into(),
            "-e".into(),
            "VELO_DATA_DIR=/var/lib/velo".into(),
            "-v".into(),
            format!(
                "{}/{t}:/run/velo-runtime/velo-ipc-{uid}:rw,nosuid,nodev,noexec",
                self.runtime_dir.display()
            ),
            "-v".into(),
            format!(
                "{}/{t}:/var/lib/velo:rw,nosuid,nodev,noexec",
                self.data_dir.display()
            ),
            self.image.clone(),
            "--environment".into(),
            env.to_string(),
            "--shutdown-on-stdin-eof".into(),
        ];
        if spec.live {
            args.insert(1, "--preserve-fds=1".into());
            args.extend(["--live".into(), "--credentials-fd=3".into()]);
        }
        args.extend(self.extra_velod_args.iter().cloned());
        Ok(args)
    }
}
impl SandboxRuntime for RootlessContainerRuntime {
    #[cfg(target_os = "linux")]
    async fn start_sandbox(&self, spec: SandboxLaunchSpec<'_>) -> io::Result<RunningSandbox> {
        use super::BackendEndpoint;
        let mut args = self.arguments(&spec)?;
        // SAFETY: these calls only read the gateway's effective user and group.
        let ids = unsafe { (libc::geteuid(), libc::getegid()) };
        if ids != (self.container_uid, self.container_gid) || crate::config::loopback_only() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let dir = self.runtime_dir.join(spec.tenant_id);
        check_dir(&dir)?;
        check_dir(&self.data_dir.join(spec.tenant_id))?;
        let socket = dir.join(format!("{}.sock", spec.environment));
        if tokio::net::UnixStream::connect(&socket).await.is_ok() {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let container = Container {
            engine: self.engine_bin.clone(),
            id_dir: tempfile::tempdir()?,
        };
        args.insert(
            1,
            format!(
                "--cidfile={}",
                container.id_dir.path().join("cid").display()
            ),
        );
        let mut cmd = engine_command(&self.engine_bin);
        cmd.args(args)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let child = spec.injection.spawn(cmd, spec.live)?;
        Ok(RunningSandbox {
            endpoint: BackendEndpoint::DirectUnix(socket),
            child,
            container: Some(container),
        })
    }
    #[cfg(not(target_os = "linux"))]
    async fn start_sandbox(&self, _: SandboxLaunchSpec<'_>) -> io::Result<RunningSandbox> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "rootless containers require Linux",
        ))
    }
}
