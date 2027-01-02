// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
pub mod local_process;
pub mod rootless;

use crate::{config::SandboxRuntimeConfig, secrets::PreparedSecretInjection};
use std::{io, process::ExitStatus};
use tokio::{
    process::Child,
    time::{Duration, timeout},
};
use velo_command::{
    ipc::{self, Endpoint, LocalClient},
    protocol::Environment,
};

pub struct SandboxLaunchSpec<'a> {
    pub tenant_id: &'a str,
    pub environment: Environment,
    pub live: bool,
    pub injection: PreparedSecretInjection,
}

pub enum BackendEndpoint {
    Local(Endpoint),
    #[cfg(unix)]
    DirectUnix(std::path::PathBuf),
}

pub type BackendStream = LocalClient;
pub type SandboxExitStatus = ExitStatus;

impl BackendEndpoint {
    pub async fn connect(&self) -> io::Result<BackendStream> {
        match self {
            Self::Local(endpoint) => ipc::connect(endpoint).await,
            #[cfg(unix)]
            Self::DirectUnix(path) => {
                rootless::check_dir(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
                let conn = tokio::net::UnixStream::connect(path).await?;
                // SAFETY: geteuid only returns the calling process's identity.
                if conn.peer_cred()?.uid() != unsafe { libc::geteuid() } {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                Ok(conn)
            }
        }
    }
}

pub struct RunningSandbox {
    pub endpoint: BackendEndpoint,
    pub(crate) child: Child,
    container: Option<rootless::Container>,
}

impl RunningSandbox {
    pub(crate) fn matches_pid(&self, pid: u32) -> bool {
        // Podman and the container process have separate PID namespaces.
        self.container.is_some() || self.child.id() == Some(pid)
    }
    pub fn poll_exit(&mut self) -> io::Result<Option<SandboxExitStatus>> {
        self.child.try_wait()
    }
    pub async fn kill_sandbox(&mut self) -> io::Result<()> {
        if let Some(container) = &self.container {
            container.remove().await?;
        }
        timeout(Duration::from_secs(3), self.child.kill()).await?
    }
}

pub trait SandboxRuntime: Send + Sync {
    fn start_sandbox(
        &self,
        spec: &SandboxLaunchSpec<'_>,
    ) -> impl Future<Output = io::Result<RunningSandbox>> + Send;
}

impl SandboxRuntime for SandboxRuntimeConfig {
    async fn start_sandbox(&self, spec: &SandboxLaunchSpec<'_>) -> io::Result<RunningSandbox> {
        match self {
            Self::RootlessContainer(config) => config.start_sandbox(spec).await,
            Self::LocalProcess(config) => config.start_sandbox(spec).await,
        }
    }
}
