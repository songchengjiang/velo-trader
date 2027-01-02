// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use velo_command::protocol::{CommandError, Environment};
use velo_remote::profile::{ResolvedRoute, Target, resolve_route};

#[derive(Clone, Copy, Debug, clap::ValueEnum, Eq, PartialEq)]
pub enum TargetArg {
    Local,
    Cloud,
}

#[derive(Clone, Debug, Default, clap::Args, Eq, PartialEq)]
pub struct Routing {
    /// Override the active profile's destination for real-time commands.
    #[arg(long, value_enum)]
    pub target: Option<TargetArg>,
    /// Use a named routing profile.
    #[arg(long, value_name = "NAME")]
    pub profile: Option<String>,
}
impl Routing {
    pub fn inherit(&mut self, top: Self) {
        self.target = self.target.or(top.target);
        self.profile = self.profile.take().or(top.profile);
    }
    /// Decide whether local file reads are meaningful without loading any credentials.
    pub fn offline_is_remote(&self, env: Environment) -> Result<bool, CommandError> {
        use velo_remote::profile::{ProfileDefinition, ProfileStore};
        if env == Environment::Backtest || self.target == Some(TargetArg::Local) {
            return Ok(false);
        }
        if self.target == Some(TargetArg::Cloud) {
            return Ok(true);
        }
        let store = ProfileStore::open(false)?;
        let name = self
            .profile
            .as_deref()
            .unwrap_or(&store.config.active_profile);
        Ok(matches!(store.get(name)?, ProfileDefinition::Remote { .. }))
    }
    pub fn resolve(&self, env: Environment) -> Result<ResolvedRoute, CommandError> {
        let target = self.target.map(|t| match t {
            TargetArg::Cloud => Target::Cloud,
            TargetArg::Local => Target::Local,
        });
        resolve_route(env, target, self.profile.as_deref())
    }
}

pub enum FrameTransport {
    Local(velo_command::ipc::LocalClient),
    Remote(Box<velo_remote::RemoteStream>),
}
impl AsyncRead for FrameTransport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Local(s) => Pin::new(s).poll_read(cx, buf),
            Self::Remote(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}
impl AsyncWrite for FrameTransport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Local(s) => Pin::new(s).poll_write(cx, buf),
            Self::Remote(s) => Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Local(s) => Pin::new(s).poll_flush(cx),
            Self::Remote(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Local(s) => Pin::new(s).poll_shutdown(cx),
            Self::Remote(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}
