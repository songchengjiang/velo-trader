use std::net::SocketAddr;

// Compile the restriction into CI test binaries and their subprocesses, including
// strategy hosts that start with a cleared environment.
pub(crate) const LOOPBACK_ONLY: bool = option_env!("VELO_CI_LOOPBACK_ONLY").is_some();

pub(crate) fn require_loopback(endpoint: &str) -> Result<(), &'static str> {
    if !LOOPBACK_ONLY {
        return Ok(());
    }
    // Require the actual authority to be a socket address so transport and URL
    // parsing cannot turn host aliases or userinfo into a DNS lookup.
    let is_loopback = endpoint.split_once("://").is_some_and(|(scheme, rest)| {
        matches!(scheme, "http" | "https" | "ws" | "wss")
            && rest
                .split(['/', '?', '#'])
                .next()
                .and_then(|authority| authority.parse::<SocketAddr>().ok())
                .is_some_and(|address| address.ip().is_loopback())
    });
    if is_loopback {
        Ok(())
    } else {
        Err("CI exchange transport requires a loopback IP endpoint")
    }
}

#[cfg(test)]
mod tests {
    use super::{LOOPBACK_ONLY, require_loopback};

    #[test]
    fn ci_rejects_exchange_defaults_ip_aliases_and_non_loopback_addresses() {
        if !LOOPBACK_ONLY {
            return;
        }
        for endpoint in ["http://127.0.0.1:1/info", "ws://[::1]:8080/ws"] {
            assert!(require_loopback(endpoint).is_ok(), "{endpoint}");
        }
        for endpoint in [
            "https://api.hyperliquid.xyz/info",
            "https://api.hyperliquid.xyz/exchange",
            "wss://api.hyperliquid.xyz/ws",
            "https://api.hyperliquid-testnet.xyz/info",
            "https://api.hyperliquid-testnet.xyz/exchange",
            "wss://api.hyperliquid-testnet.xyz/ws",
            "http://192.0.2.1:80/info",
            "ws://[2001:db8::1]:80/ws",
            "https://0x7f000001:443/info",
            "http://127.0.0.1:80@192.0.2.1/info",
        ] {
            assert!(require_loopback(endpoint).is_err(), "{endpoint}");
        }
    }
}
