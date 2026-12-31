//! Configuration types, TOML loading, and strict startup validation.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

pub const DEFAULT_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
pub const DEFAULT_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
pub const DEFAULT_ROTATE_SECS: u64 = 3600;
pub const DEFAULT_ROLLOVER_GRACE_MS: u64 = 2000;
pub const DEFAULT_MIN_FREE_DISK_MB: u64 = 2048;
pub const DEFAULT_STATUS_INTERVAL_SECS: u64 = 30;

pub const DEFAULT_WS_MAX_CONNECTIONS: usize = 2;
pub const HARD_WS_MAX_CONNECTIONS: usize = 6;
pub const DEFAULT_WS_MAX_SUBS_PER_CONN: usize = 150;
pub const HARD_WS_MAX_TOTAL_SUBS: usize = 750;
pub const DEFAULT_WS_CHANNEL_CAPACITY: usize = 4096;
pub const DEFAULT_WS_CONN_PER_MIN: u32 = 10;
pub const DEFAULT_WS_MSG_PER_MIN: u32 = 600;
pub const DEFAULT_REST_WEIGHT_PER_MIN: u32 = 400;

pub const DEFAULT_HTTP_MAX_CONNECTIONS: usize = 256;
pub const DEFAULT_HTTP_MAX_DOWNLOADS: usize = 64;
pub const DEFAULT_HTTP_PER_IP_MAX_CONNS: usize = 8;
pub const DEFAULT_HTTP_PER_IP_RPS: u32 = 30;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    pub out: Option<PathBuf>,
    pub coins: Option<Vec<String>>,
    pub rotate_secs: u64,
    pub funding_history: bool,
    pub funding_audit_max_lookback_hours: u64,
    pub retention_days: Option<u64>,
    pub min_free_disk_mb: u64,
    pub status_interval_secs: u64,
    pub ws_url: String,
    pub info_url: String,
    pub token_env: Option<String>,
    pub ws: WsConfig,
    pub http: HttpConfig,
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            out: None,
            coins: None,
            rotate_secs: DEFAULT_ROTATE_SECS,
            funding_history: true,
            funding_audit_max_lookback_hours: 720,
            retention_days: None,
            min_free_disk_mb: DEFAULT_MIN_FREE_DISK_MB,
            status_interval_secs: DEFAULT_STATUS_INTERVAL_SECS,
            ws_url: DEFAULT_WS_URL.to_owned(),
            info_url: DEFAULT_INFO_URL.to_owned(),
            token_env: None,
            ws: WsConfig::default(),
            http: HttpConfig::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize, clap::ValueEnum)]
pub enum BookFeed {
    /// Hyperliquid compact `l2` feed (~2 Hz / 500 ms updates, default; matches `velod --book-feed l2`).
    #[default]
    #[value(name = "l2")]
    #[serde(rename = "l2")]
    Compact,
    /// Hyperliquid legacy full-snapshot `l2Book` feed (~0.05-0.11 Hz throttled on mainnet).
    #[value(name = "l2Book")]
    #[serde(rename = "l2Book")]
    Snapshot,
}

impl BookFeed {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "l2",
            Self::Snapshot => "l2Book",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WsConfig {
    pub redundancy: WsRedundancy,
    pub stall_failover_ms: u64,
    pub standby_buffer_ms: u64,
    pub standby_stagger_ms: u64,
    pub failover_cooldown_ms: u64,
    pub book_feed: BookFeed,
    pub max_connections: usize,
    pub max_subs_per_conn: usize,
    pub max_total_subs: usize,
    pub channel_capacity: usize,
    pub conn_per_min: u32,
    pub msg_per_min: u32,
    pub rest_weight_per_min: u32,
    pub ping_interval_secs: u64,
    pub pong_timeout_secs: u64,
    pub subscribe_ack_timeout_secs: u64,
    pub rollover_grace_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum WsRedundancy {
    Single,
    #[default]
    Dual,
}
impl WsRedundancy {
    pub fn legs(self) -> usize {
        match self {
            Self::Single => 1,
            Self::Dual => 2,
        }
    }
}

impl Default for WsConfig {
    fn default() -> Self {
        Self {
            book_feed: BookFeed::Compact,
            redundancy: WsRedundancy::Dual,
            stall_failover_ms: 3000,
            standby_buffer_ms: 15000,
            standby_stagger_ms: 500,
            failover_cooldown_ms: 5000,
            max_connections: DEFAULT_WS_MAX_CONNECTIONS,
            max_subs_per_conn: DEFAULT_WS_MAX_SUBS_PER_CONN,
            max_total_subs: 600,
            channel_capacity: DEFAULT_WS_CHANNEL_CAPACITY,
            conn_per_min: DEFAULT_WS_CONN_PER_MIN,
            msg_per_min: DEFAULT_WS_MSG_PER_MIN,
            rest_weight_per_min: DEFAULT_REST_WEIGHT_PER_MIN,
            ping_interval_secs: 20,
            pong_timeout_secs: 10,
            subscribe_ack_timeout_secs: 15,
            rollover_grace_ms: DEFAULT_ROLLOVER_GRACE_MS,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpConfig {
    pub listen: Option<SocketAddr>,
    pub max_connections: usize,
    pub max_concurrent_downloads: usize,
    pub per_ip_max_conns: usize,
    pub per_ip_rps: u32,
    /// Accept client IP headers only from a reverse proxy on loopback.
    pub trust_loopback_forwarded_ip: bool,
    pub expose_metrics: bool,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            listen: None,
            max_connections: DEFAULT_HTTP_MAX_CONNECTIONS,
            max_concurrent_downloads: DEFAULT_HTTP_MAX_DOWNLOADS,
            per_ip_max_conns: DEFAULT_HTTP_PER_IP_MAX_CONNS,
            per_ip_rps: DEFAULT_HTTP_PER_IP_RPS,
            trust_loopback_forwarded_ip: true,
            expose_metrics: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoinSelection {
    AllActive,
    Explicit(Vec<String>),
}

#[derive(Clone, Debug)]
pub struct CollectorConfig {
    pub out: PathBuf,
    pub coins: CoinSelection,
    pub rotate_secs: u64,
    pub funding_history: bool,
    pub funding_audit_max_lookback_hours: u64,
    pub retention_days: Option<u64>,
    pub min_free_disk_mb: u64,
    pub status_interval_secs: u64,
    pub ws_url: String,
    pub info_url: String,
    pub bearer_token: Option<String>,
    pub ws: WsConfig,
    pub http: HttpConfig,
}

impl FileConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        toml::from_str(&raw).with_context(|| format!("failed to parse TOML {}", path.display()))
    }
}

#[derive(Clone, Debug, Default)]
pub struct CliOverrides {
    pub ws_redundancy: Option<WsRedundancy>,
    pub out: Option<PathBuf>,
    pub coins: Option<String>,
    pub book_feed: Option<BookFeed>,
    pub listen: Option<SocketAddr>,
    pub rotate_secs: Option<u64>,
    pub no_funding: bool,
    pub token_env: Option<String>,
    pub retention_days: Option<u64>,
    pub min_free_disk_mb: Option<u64>,
    pub ws_url: Option<String>,
    pub info_url: Option<String>,
    pub expose_metrics: bool,
}

impl CollectorConfig {
    pub fn from_file_and_overrides(file: FileConfig, cli: CliOverrides) -> Result<Self> {
        let out = cli
            .out
            .or(file.out)
            .context("output directory is required (--out or config `out`)")?;
        let coins = match cli.coins {
            Some(raw) => parse_coins_arg(&raw)?,
            None => match file.coins {
                Some(list) if list.len() == 1 && list[0].eq_ignore_ascii_case("all") => {
                    CoinSelection::AllActive
                }
                Some(list) if !list.is_empty() => {
                    let mut cleaned = Vec::with_capacity(list.len());
                    for c in list {
                        let trimmed = c.trim();
                        ensure!(!trimmed.is_empty(), "empty coin entry in config");
                        cleaned.push(trimmed.to_owned());
                    }
                    CoinSelection::Explicit(cleaned)
                }
                _ => bail!("target coins are required (--coins BTC,ETH or --coins all)"),
            },
        };
        let rotate_secs = cli.rotate_secs.unwrap_or(file.rotate_secs);
        let funding_history = if cli.no_funding {
            false
        } else {
            file.funding_history
        };
        let token_env = cli.token_env.or(file.token_env);
        let bearer_token = match token_env {
            Some(var) => {
                ensure!(!var.trim().is_empty(), "--token-env must not be empty");
                let val = std::env::var(&var).with_context(|| {
                    format!("bearer token env var `{var}` is not set or not valid UTF-8")
                })?;
                ensure!(!val.is_empty(), "bearer token env var `{var}` is empty");
                Some(val)
            }
            None => None,
        };
        let mut http = file.http;
        if let Some(addr) = cli.listen {
            http.listen = Some(addr);
        }
        if cli.expose_metrics {
            http.expose_metrics = true;
        }
        let mut ws = file.ws;
        if let Some(mode) = cli.ws_redundancy {
            ws.redundancy = mode;
        }
        if let Some(feed) = cli.book_feed {
            ws.book_feed = feed;
        }
        let cfg = Self {
            out,
            coins,
            rotate_secs,
            funding_history,
            funding_audit_max_lookback_hours: file.funding_audit_max_lookback_hours,
            retention_days: cli.retention_days.or(file.retention_days),
            min_free_disk_mb: cli.min_free_disk_mb.unwrap_or(file.min_free_disk_mb),
            status_interval_secs: file.status_interval_secs,
            ws_url: cli.ws_url.unwrap_or(file.ws_url),
            info_url: cli.info_url.unwrap_or(file.info_url),
            bearer_token,
            ws,
            http,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.ws.max_connections >= self.ws.redundancy.legs(),
            "dual requires max_connections >= 2 or --ws-redundancy single"
        );
        ensure!(
            self.ws.stall_failover_ms > 0 && self.ws.standby_buffer_ms > 0,
            "stall and buffer durations must be positive"
        );
        ensure!(
            self.rotate_secs > 0 && 3600 % self.rotate_secs == 0,
            "rotate_secs ({}) must be a positive divisor of 3600 (e.g. 60, 300, 900, 1800, 3600)",
            self.rotate_secs
        );
        ensure!(
            (1..=HARD_WS_MAX_CONNECTIONS).contains(&self.ws.max_connections),
            "ws.max_connections must be within 1..={HARD_WS_MAX_CONNECTIONS}"
        );
        ensure!(
            (2..=1000).contains(&self.ws.max_subs_per_conn),
            "ws.max_subs_per_conn must be within 2..=1000"
        );
        ensure!(
            (2..=HARD_WS_MAX_TOTAL_SUBS).contains(&self.ws.max_total_subs),
            "ws.max_total_subs must be within 2..={HARD_WS_MAX_TOTAL_SUBS}"
        );
        ensure!(
            self.ws.channel_capacity >= 16,
            "ws.channel_capacity must be >= 16"
        );
        ensure!(
            self.ws.conn_per_min > 0 && self.ws.conn_per_min <= 15,
            "ws.conn_per_min must be within 1..=15"
        );
        ensure!(
            self.ws.msg_per_min > 0 && self.ws.msg_per_min <= 1000,
            "ws.msg_per_min must be within 1..=1000"
        );
        ensure!(
            self.ws.rest_weight_per_min > 0 && self.ws.rest_weight_per_min <= 600,
            "ws.rest_weight_per_min must be within 1..=600"
        );
        ensure!(
            self.ws.ping_interval_secs > 0 && self.ws.pong_timeout_secs > 0,
            "ws ping/pong intervals must be positive"
        );
        ensure!(
            self.http.max_connections > 0 && self.http.max_concurrent_downloads > 0,
            "http concurrency limits must be positive"
        );
        ensure!(
            self.http.per_ip_max_conns > 0 && self.http.per_ip_rps > 0,
            "http per-IP limits must be positive"
        );
        if let Some(days) = self.retention_days {
            ensure!(days >= 1, "retention_days must be >= 1 when set");
        }
        if let CoinSelection::Explicit(coins) = &self.coins {
            ensure!(!coins.is_empty(), "coins must not be empty");
            for coin in coins {
                ensure!(
                    crate::validate::is_valid_mainnet_perp_coin(coin),
                    "invalid mainnet perpetual coin `{coin}`"
                );
            }
        }
        Ok(())
    }

    pub const fn rotate_ms(&self) -> u64 {
        self.rotate_secs * 1000
    }
}

pub fn parse_coins_arg(raw: &str) -> Result<CoinSelection> {
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "--coins must not be empty");
    if trimmed.eq_ignore_ascii_case("all") {
        return Ok(CoinSelection::AllActive);
    }
    let mut coins = Vec::new();
    for part in trimmed.split(',') {
        let coin = part.trim();
        ensure!(!coin.is_empty(), "empty coin in --coins `{raw}`");
        ensure!(
            crate::validate::is_valid_mainnet_perp_coin(coin),
            "invalid mainnet perpetual coin `{coin}`"
        );
        if !coins.iter().any(|existing| existing == coin) {
            coins.push(coin.to_owned());
        }
    }
    Ok(CoinSelection::Explicit(coins))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_http_configs_trust_loopback_unless_disabled() {
        let old: FileConfig = toml::from_str("[http]\nper_ip_rps = 2").unwrap();
        assert!(old.http.trust_loopback_forwarded_ip);
        let direct: FileConfig =
            toml::from_str("[http]\ntrust_loopback_forwarded_ip = false").unwrap();
        assert!(!direct.http.trust_loopback_forwarded_ip);
    }

    #[test]
    fn rotate_secs_must_divide_hour() {
        let file = FileConfig {
            out: Some(PathBuf::from("out")),
            coins: Some(vec!["BTC".into()]),
            rotate_secs: 700,
            ..Default::default()
        };
        assert!(CollectorConfig::from_file_and_overrides(file, CliOverrides::default()).is_err());

        for valid in [60, 300, 900, 1800, 3600] {
            let f = FileConfig {
                out: Some(PathBuf::from("out")),
                coins: Some(vec!["BTC".into(), "ETH".into()]),
                rotate_secs: valid,
                ..Default::default()
            };
            assert!(CollectorConfig::from_file_and_overrides(f, CliOverrides::default()).is_ok());
        }
    }
}
