// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use super::gateway::{
    config::{GatewaySecretsConfig, SandboxRuntimeConfig},
    kms::{CredentialSecretPayload, LocalKekProvider, seal_credential_envelope},
    secrets::KmsEnvelopeSecretInjector,
};
use super::{
    GatewayConfig, GatewayServer,
    support::{Client, config, random},
};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::protocol::Environment::Testnet;
use velo_remote::agent_wallet::derive_evm_signer_address;
use zeroize::Zeroizing;

#[derive(Default)]
pub struct Mock {
    pub calls: AtomicUsize,
    pub state: AtomicUsize,
    pub account: String,
    pub signer: String,
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn top() -> Value {
    json!([{"px":"49999","sz":"2","n":1},{"px":"50000","sz":"2","n":1}])
}
impl Mock {
    async fn respond(&self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
        let path = req.uri().path().to_string();
        let body = req.into_body().collect().await.unwrap().to_bytes();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let result = if path == "/exchange" {
            json!({"status":"ok","response":{"type":"default"}})
        } else {
            assert_eq!(path, "/info");
            match request["type"].as_str().unwrap_or_default() {
                "l2Book" => {
                    let levels = top();
                    json!({"coin":request["coin"],"time":now_ms(),"levels":[[levels[0]],[levels[1]]]})
                }
                "extraAgents" => {
                    assert_eq!(request, json!({"type":"extraAgents","user":self.account}));
                    self.calls.fetch_add(1, SeqCst);
                    match self.state.load(SeqCst) {
                        1 => json!([{"address":self.signer,"validUntil":0}]),
                        2 => json!([]),
                        3 => json!({}),
                        _ => json!([{"address":self.signer}]),
                    }
                }
                "allPerpMetas" => json!([{
                    "universe": [
                        { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                        { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                    ]
                }]),
                "meta" => json!({
                    "universe": [
                        { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                        { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                    ]
                }),
                "spotMeta" => json!({
                    "tokens": [{ "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }],
                    "universe": []
                }),
                "perpDexs" => json!([null]),
                "clearinghouseState" => json!({
                    "assetPositions": [],
                    "crossMaintenanceMarginUsed": "0.0",
                    "crossMarginSummary": { "accountValue": "100000.0", "totalMarginUsed": "0.0", "totalNtlPos": "0.0", "totalRawUsd": "100000.0" },
                    "marginSummary": { "accountValue": "100000.0", "totalMarginUsed": "0.0", "totalNtlPos": "0.0", "totalRawUsd": "100000.0" },
                    "time": 1_700_000_000_000u64,
                    "withdrawable": "100000.0"
                }),
                "spotClearinghouseState" => json!({ "balances": [] }),
                "userAbstraction" => json!("disabled"),
                "frontendOpenOrders" | "openOrders" | "userFills" | "userFillsByTime"
                | "historicalOrders" | "twapHistory" => json!([]),
                _ => json!({}),
            }
        };
        Ok(Response::builder()
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(result.to_string())))
            .unwrap())
    }
    async fn serve(self: Arc<Self>) -> (String, String) {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let urls = (
            format!("http://{}", http.local_addr().unwrap()),
            format!("ws://{}", ws.local_addr().unwrap()),
        );
        tokio::spawn(async move {
            while let Ok((stream, _)) = http.accept().await {
                let state = self.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service_fn(|r| state.respond(r)))
                        .await;
                });
            }
        });
        tokio::spawn(async move {
            while let Ok((stream, _)) = ws.accept().await {
                tokio::spawn(async move {
                    let Ok(mut socket) = accept_async(stream).await else {
                        return;
                    };
                    while let Some(Ok(message)) = socket.next().await {
                        let Message::Text(text) = message else {
                            continue;
                        };
                        let msg: Value = serde_json::from_str(&text).unwrap();
                        let reply = match msg["method"].as_str() {
                            Some("subscribe" | "unsubscribe") => {
                                json!({"channel":"subscriptionResponse","data":msg})
                            }
                            Some("ping") => json!({"channel":"pong"}),
                            Some("post") => {
                                json!({"channel":"post","data":{"id":msg["id"],"response":{"type":"action","payload":{"status":"ok","response":{"type":"default"}}}}})
                            }
                            _ => continue,
                        };
                        if socket.send(Message::text(reply.to_string())).await.is_err() {
                            break;
                        }
                        if msg["method"] == "subscribe" && msg["subscription"]["type"] == "bbo" {
                            let quote = json!({"channel":"bbo","data":{"coin":msg["subscription"]["coin"],"time":now_ms(),"bbo":top()}});
                            let _ = socket.send(Message::text(quote.to_string())).await;
                        }
                        if msg["subscription"]["type"] == "allDexsClearinghouseState" {
                            let frame = json!({"channel":"allDexsClearinghouseState","data":{"user":msg["subscription"]["user"],"clearinghouseStates":[["",{"assetPositions":[]}]]}});
                            let _ = socket.send(Message::text(frame.to_string())).await;
                        }
                    }
                });
            }
        });
        urls
    }
}

pub struct Fixture {
    pub token: String,
    pub id: String,
    pub mock: Arc<Mock>,
    pub key: Zeroizing<String>,
    pub kek: Zeroizing<[u8; 32]>,
    pub cfg: GatewayConfig,
    pub secrets: GatewaySecretsConfig,
}
impl Fixture {
    pub async fn new(root: &Path) -> Self {
        let key = Zeroizing::new(random());
        let account = derive_evm_signer_address(&random()).unwrap().to_string();
        let signer = derive_evm_signer_address(&key).unwrap().to_string();
        let mock = Arc::new(Mock {
            account: account.clone(),
            signer,
            ..Default::default()
        });
        let (http, ws) = mock.clone().serve().await;
        let token = random();
        let id = format!("alpha-{}", &random()[..10]);
        let mut cfg = config(root, &token, &id, 60000);
        let SandboxRuntimeConfig::LocalProcess(local) = &mut cfg.runtime else {
            unreachable!()
        };
        local.offline = false;
        local.extra_env.insert("VELO_TESTNET_HTTP_URL".into(), http);
        local.extra_env.insert("VELO_TESTNET_WS_URL".into(), ws);
        cfg.tenants[0].live_environments = vec![Testnet];
        cfg.tenants[0].credential_envelope_ref = Some("wallet".into());
        cfg.limits.wake_timeout_ms = 9000;
        let mut kek = Zeroizing::new([0; 32]);
        aws_lc_rs::rand::fill(&mut *kek).unwrap();
        let provider = LocalKekProvider::new("local".into(), kek.clone());
        let payload = CredentialSecretPayload {
            agent_secret: key.to_string(),
            account_address: account,
            vault_address: None,
        };
        let envelope = seal_credential_envelope(&provider, "local", &id, Testnet, payload).unwrap();
        let secrets = GatewaySecretsConfig {
            kek_id: "local".into(),
            envelopes: [("wallet".into(), [("testnet".into(), envelope)].into())].into(),
        };
        Self {
            token,
            id,
            mock,
            key,
            kek,
            cfg,
            secrets,
        }
    }
    pub async fn server(&self, root: &Path) -> (GatewayServer, Client) {
        let mut cfg = self.cfg.clone();
        cfg.secrets = Some(self.secrets.clone());
        std::fs::write(root.join("gateway.json"), serde_json::to_vec(&cfg).unwrap()).unwrap();
        let provider = LocalKekProvider::new("local".into(), self.kek.clone());
        assert!(!format!("{provider:?}{cfg:?}").contains(&self.key[..]));
        let injector =
            KmsEnvelopeSecretInjector::new(Arc::new(provider), self.secrets.clone(), &cfg.runtime);
        let server = GatewayServer::with_injector(cfg, Arc::new(injector))
            .await
            .unwrap();
        let mut cli = Client::new(root, &server, &self.token);
        cli.environment = "testnet";
        (server, cli)
    }
}
