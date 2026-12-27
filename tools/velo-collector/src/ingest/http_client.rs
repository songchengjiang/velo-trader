//! Lightweight HTTP/HTTPS client using hyper + hyper-rustls (aws-lc-rs + webpki-roots).

use std::{sync::Once, time::Duration};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, StatusCode, header};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};

const MAX_INFO_BODY_BYTES: usize = 16 * 1024 * 1024;
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

static CRYPTO_INIT: Once = Once::new();

pub fn ensure_rustls_provider() {
    CRYPTO_INIT.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

#[derive(Clone)]
pub struct InfoHttpClient {
    client: Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>,
}

impl InfoHttpClient {
    pub fn new() -> Result<Self> {
        ensure_rustls_provider();
        let https = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .context("failed to initialize rustls webpki roots")?
            .https_or_http()
            .enable_http1()
            .build();
        let client = Client::builder(TokioExecutor::new()).build(https);
        Ok(Self { client })
    }

    /// Sends a JSON `POST` request and returns the raw response bytes along with HTTP status.
    pub async fn post_json(&self, url: &str, body: &[u8]) -> Result<(StatusCode, Vec<u8>)> {
        let req = Request::builder()
            .method(Method::POST)
            .uri(url)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::USER_AGENT, "velo-collector/0.1")
            .body(Full::new(Bytes::copy_from_slice(body)))
            .context("failed to build HTTP POST request")?;

        let resp = tokio::time::timeout(HTTP_TIMEOUT, self.client.request(req))
            .await
            .context("HTTP request timed out")?
            .with_context(|| format!("HTTP POST to {url} failed"))?;

        let status = resp.status();
        let collected = tokio::time::timeout(
            HTTP_TIMEOUT,
            Limited::new(resp.into_body(), MAX_INFO_BODY_BYTES).collect(),
        )
        .await
        .context("HTTP body read timed out")?
        .map_err(|e| anyhow::anyhow!("failed to read HTTP body: {e}"))?;

        Ok((status, collected.to_bytes().to_vec()))
    }

    pub async fn post_json_ok(&self, url: &str, body: &[u8]) -> Result<Vec<u8>> {
        let (status, bytes) = self.post_json(url, body).await?;
        ensure!(
            status.is_success(),
            "HTTP {status} from {url}: {}",
            String::from_utf8_lossy(&bytes[..bytes.len().min(256)])
        );
        Ok(bytes)
    }
}
