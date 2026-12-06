use std::net::SocketAddr;

use nautilus_core::params::Params;
use nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY;
use nautilus_model::{
    identifiers::InstrumentId, identifiers::Symbol, instruments::CryptoPerpetual,
};

use super::*;

impl TestnetExecution {
    /// Connects a recovery test child to its loopback venue using a fixed fixture signer.
    #[doc(hidden)]
    pub async fn connect_recovery_fixture(
        websocket: SocketAddr,
        http: SocketAddr,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        if !websocket.ip().is_loopback() || !http.ip().is_loopback() {
            return Err(io::Error::other("Recovery fixture endpoints must use loopback").into());
        }
        let environment = HyperliquidEnvironment::Testnet;
        let secrets = Secrets::from_private_key(
            "0x0000000000000000000000000000000000000000000000000000000000000001",
            None,
            environment,
        )?;
        let mut signer = HyperliquidHttpClient::with_secrets(&secrets, HTTP_TIMEOUT_SECS, None)?;
        let mut raw = HyperliquidRawHttpClient::new(environment, HTTP_TIMEOUT_SECS, None)?;
        let url = format!("http://{http}/info");
        signer.set_base_info_url(url.clone());
        raw.set_base_info_url(url);
        let account_id = AccountId::new_checked("HYPERLIQUID-001")?;
        signer.set_account_id(account_id);
        signer.set_include_builder_attribution(false);
        signer.set_normalize_prices(false);
        let account_address = signer.get_account_address()?;
        let instrument = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(1)
                .size_precision(3)
                .price_increment(Price::from("0.1"))
                .size_increment(Quantity::from("0.001"))
                .maybe_info(Some(Params::new(
                    [(ASSET_INDEX_INFO_KEY.to_string(), 0.into())].into(),
                )))
                .ts_event(0.into())
                .ts_init(0.into())
                .build()?,
        );
        signer.cache_instrument(&instrument);
        let mut socket = HyperliquidWebSocketClient::new(
            Some(format!("ws://{websocket}")),
            environment,
            None,
            Default::default(),
            None,
        );
        socket.set_post_timeout(Duration::from_secs(1));
        connect_execution_socket(&mut socket).await?;
        let markets = TestnetMarketCatalog::recovery_fixture(instrument.clone());
        Ok((
            Self {
                signer,
                account_address,
                account_id,
                instrument,
                socket: socket.clone(),
                recovery_fixture_info: Some(raw),
            },
            TestnetExecutionEvents { socket },
            markets,
        ))
    }
}
