// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use crate::invalid;
use rustls_pki_types::ServerName;
use std::{net::IpAddr, str::FromStr};
use velo_command::protocol::CommandError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteEndpoint {
    pub(crate) host: String,
    pub(crate) port: u16,
}
pub(crate) fn loopback_only() -> bool {
    std::env::var("VELO_CI_LOOPBACK_ONLY").is_ok_and(|s| s == "1" || s.eq_ignore_ascii_case("true"))
}
pub(crate) fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}
pub(crate) fn guard(host: &str) -> Result<(), CommandError> {
    if loopback_only() && !is_loopback(host) {
        return Err(invalid(
            "Only loopback endpoints are allowed in offline mode",
        ));
    }
    Ok(())
}
impl FromStr for RemoteEndpoint {
    type Err = CommandError;
    fn from_str(raw: &str) -> Result<Self, CommandError> {
        let bad = || invalid("Expected tls://host[:port] without credentials, path or query");
        let authority = raw.strip_prefix("tls://").ok_or_else(bad)?;
        if authority.contains(['@', '/', '?', '#', '\\']) || authority.ends_with(':') {
            return Err(bad());
        }
        let authority = authority
            .parse::<hyper::http::uri::Authority>()
            .map_err(|_| bad())?;
        let host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase();
        ServerName::try_from(host.as_str()).map_err(|_| bad())?;
        let port = match authority.port_u16() {
            Some(0) => return Err(bad()),
            Some(port) => port,
            None if authority.as_str().len() != authority.host().len() => return Err(bad()),
            None => 443,
        };
        Ok(Self { host, port })
    }
}
