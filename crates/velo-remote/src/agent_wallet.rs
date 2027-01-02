// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
#[path = "../../agent_wallet.rs"]
mod policy;
use AgentWalletError::Unavailable;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::Request;
pub use policy::*;
use std::time::Duration;
use velo_command::protocol::{CommandError, Environment};

impl From<AgentWalletError> for CommandError {
    fn from(err: AgentWalletError) -> Self {
        CommandError::new(err.code(), err.to_string())
    }
}

pub struct HyperliquidInfoExtraAgentsVerifier<'a> {
    pub environment: Environment,
    pub info_url: Option<&'a str>,
}
impl ExtraAgentsVerifier for HyperliquidInfoExtraAgentsVerifier<'_> {
    async fn extra_agents(
        &self,
        account: EvmAddress,
    ) -> Result<Vec<ExtraAgentRecord>, AgentWalletError> {
        let default = match self.environment {
            Environment::Testnet => "https://api.hyperliquid-testnet.xyz/info",
            Environment::Mainnet => "https://api.hyperliquid.xyz/info",
            _ => return Err(Unavailable),
        };
        let (http, url) = crate::device_auth::http_endpoint(self.info_url.unwrap_or(default), None)
            .map_err(|_| Unavailable)?;
        let data = serde_json::json!({"type":"extraAgents","user":account.to_string()});
        let req = Request::post(url.as_str())
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(data.to_string())))
            .map_err(|_| Unavailable)?;
        tokio::time::timeout(Duration::from_secs(3), async {
            let response = http.request(req).await.map_err(|_| Unavailable)?;
            if response.status() != 200 {
                return Err(Unavailable);
            }
            let body = Limited::new(response.into_body(), 64 * 1024)
                .collect()
                .await
                .map_err(|_| Unavailable)?
                .to_bytes();
            serde_json::from_slice(&body).map_err(|_| Unavailable)
        })
        .await
        .map_err(|_| Unavailable)?
    }
}
