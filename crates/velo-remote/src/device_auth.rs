// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! OAuth 2.0 Device Authorization Grant. No redirects, unbounded bodies or raw peer errors.
use crate::{
    SecretToken,
    client::tls_config,
    endpoint::{guard, is_loopback},
    invalid,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::Request;
use hyper_rustls::{FixedServerNameResolver, HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use serde::{Deserialize, de::DeserializeOwned};
use std::{path::Path, time::Duration};
use tokio::time::{sleep, timeout};
use url::Url;
use velo_command::protocol::CommandError;

type Http = Client<HttpsConnector<HttpConnector>, Full<Bytes>>;

#[derive(Deserialize)]
struct Device {
    device_code: SecretToken,
    user_code: String,
    verification_uri: String,
    expires_in: u64,
    interval: Option<u64>,
}
#[derive(Deserialize)]
pub struct Grant {
    pub access_token: SecretToken,
    pub expires_in: Option<u64>,
    pub tenant_id: Option<String>,
    pub rpc_endpoint: Option<String>,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum Poll {
    Error { error: String },
    Granted(Grant),
}

fn failed() -> CommandError {
    CommandError::new("remote_auth_failed", "Device authorization failed")
}
fn expired() -> CommandError {
    CommandError::new("remote_auth_expired", "Device authorization expired")
}
pub fn validate_endpoint(raw: &str) -> Result<Url, CommandError> {
    let bad = || {
        invalid("Expected an HTTPS authorization endpoint without credentials, query or fragment")
    };
    let url = Url::parse(raw).map_err(|_| bad())?;
    let host = url.host_str().ok_or_else(bad)?.trim_matches(['[', ']']);
    if !(url.scheme() == "https" || (url.scheme() == "http" && is_loopback(host)))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(bad());
    }
    Ok(url)
}
async fn post<T: DeserializeOwned>(
    http: &Http,
    endpoint: &Url,
    path: &str,
    body: String,
) -> Result<(bool, T), CommandError> {
    let uri = format!("{}/oauth/{path}", endpoint.as_str().trim_end_matches('/'));
    let request = Request::post(uri)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Full::new(Bytes::from(body)))
        .map_err(|_| failed())?;
    timeout(Duration::from_secs(15), async {
        let response = http.request(request).await.map_err(|_| failed())?;
        let ok = response.status().is_success();
        let bytes = Limited::new(response.into_body(), 64 * 1024)
            .collect()
            .await
            .map_err(|_| failed())?
            .to_bytes();
        Ok((ok, serde_json::from_slice(&bytes).map_err(|_| failed())?))
    })
    .await
    .map_err(|_| failed())?
}

pub async fn authorize(
    endpoint: &str,
    ca: Option<&Path>,
    prompt: impl FnOnce(&str, &str),
) -> Result<Grant, CommandError> {
    let (http, url) = http_endpoint(endpoint, ca)?;
    let (ok, device): (_, Device) = post(
        &http,
        &url,
        "device/code",
        "client_id=velo-cli&scope=velod%3Arpc".into(),
    )
    .await?;
    if !ok
        || device.user_code.is_empty()
        || device.user_code.chars().any(char::is_control)
        || device.verification_uri.chars().any(char::is_control)
        || device.device_code.0.is_empty()
    {
        return Err(failed());
    }
    validate_endpoint(&device.verification_uri)?;
    prompt(&device.verification_uri, &device.user_code);
    let mut interval = match device.interval.unwrap_or(5) {
        0 => Duration::from_millis(50),
        secs => Duration::from_secs(secs),
    };
    timeout(Duration::from_secs(device.expires_in), async {
        loop {
            sleep(interval).await;
            let form = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("grant_type", "urn:ietf:params:oauth:grant-type:device_code")
                .append_pair("device_code", &device.device_code.0)
                .append_pair("client_id", "velo-cli")
                .finish();
            let (ok, poll) = post(&http, &url, "token", form).await?;
            match poll {
                Poll::Granted(grant) if ok => {
                    grant.access_token.validate()?;
                    if grant.expires_in == Some(0) {
                        return Err(expired());
                    }
                    return Ok(grant);
                }
                Poll::Granted(_) => return Err(failed()),
                Poll::Error { error } => match error.as_str() {
                    "authorization_pending" => {}
                    "slow_down" => interval = interval.saturating_add(Duration::from_secs(5)),
                    "access_denied" => {
                        return Err(CommandError::new(
                            "remote_auth_denied",
                            "Device authorization denied",
                        ));
                    }
                    "expired_token" => return Err(expired()),
                    _ => return Err(failed()),
                },
            }
        }
    })
    .await
    .map_err(|_| expired())?
}

pub(crate) fn http_endpoint(
    endpoint: &str,
    ca: Option<&Path>,
) -> Result<(Http, Url), CommandError> {
    let mut url = validate_endpoint(endpoint)?;
    let host = url
        .host_str()
        .ok_or_else(failed)?
        .trim_matches(['[', ']'])
        .to_owned();
    guard(&host)?;
    // Pin localhost before Hyper resolves it, retaining the original TLS identity.
    let connector = HttpsConnectorBuilder::new()
        .with_tls_config(tls_config(ca)?)
        .https_or_http();
    let connector = if host == "localhost" {
        url.set_host(Some("127.0.0.1")).map_err(|_| failed())?;
        connector.with_server_name_resolver(FixedServerNameResolver::new(
            "localhost".try_into().map_err(|_| failed())?,
        ))
    } else {
        connector
    };
    let http = Client::builder(TokioExecutor::new()).build(connector.enable_http1().build());
    Ok((http, url))
}
