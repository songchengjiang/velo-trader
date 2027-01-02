// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Authenticated remote transport for the Velo client and gateway.
pub mod agent_wallet;
mod client;
pub mod device_auth;
mod endpoint;
pub mod gateway_stub;
pub mod loopback_cert;
pub mod profile;
mod protocol;
#[cfg(test)]
mod tests;
#[cfg(windows)]
mod windows;

pub use client::{RemoteClientConfig, RemoteStream};
pub use endpoint::RemoteEndpoint;
pub use protocol::*;

use velo_command::protocol::CommandError;
fn invalid(message: &str) -> CommandError {
    CommandError::new("invalid_input", message)
}
