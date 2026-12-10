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
        Self::connect_recovery_fixture_for(HyperliquidEnvironment::Testnet, websocket, http).await
    }

    #[doc(hidden)]
    pub async fn connect_recovery_fixture_for(
        network: HyperliquidEnvironment,
        websocket: SocketAddr,
        http: SocketAddr,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        Self::connect_recovery_fixture_with_action_limit(
            network,
            websocket,
            http,
            DEFAULT_WS_ACTION_LIMIT,
            Duration::from_secs(1),
        )
        .await
    }

    #[doc(hidden)]
    pub async fn connect_recovery_fixture_with_action_limit(
        network: HyperliquidEnvironment,
        websocket: SocketAddr,
        http: SocketAddr,
        action_limit: u16,
        post_timeout: Duration,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        if !websocket.ip().is_loopback() || !http.ip().is_loopback() {
            return Err(io::Error::other("Recovery fixture endpoints must use loopback").into());
        }
        let mut signer = execution_signer(
            network,
            "0x0000000000000000000000000000000000000000000000000000000000000001",
            None,
        )?;
        let mut raw = HyperliquidRawHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
        let url = format!("http://{http}/info");
        signer.set_base_info_url(url.clone());
        raw.set_base_info_url(url);
        let account_id = AccountId::new_checked("HYPERLIQUID-001")?;
        let account_address = signer.get_account_address()?;
        let instrument = fixture_perpetual(Currency::BTC(), 0)?;
        let eth = fixture_perpetual(Currency::ETH(), 1)?;
        signer.cache_instrument(&instrument);
        signer.cache_instrument(&eth);
        let (mut socket, connection_gate) =
            watch_execution_socket(HyperliquidWebSocketClient::new(
                Some(format!("ws://{websocket}")),
                network,
                Some(account_id),
                Default::default(),
                None,
            ));
        socket = socket.with_action_limit(action_limit.into(), connection_gate.clone())?;
        socket.cache_instruments(vec![instrument.clone(), eth.clone()]);
        socket.set_post_timeout(post_timeout);
        connect_execution_socket(&mut socket, network).await?;
        socket.subscribe_all_user_channels(&account_address).await?;
        let markets =
            TestnetMarketCatalog::recovery_fixture(network, vec![instrument.clone(), eth]);
        Ok((
            Self {
                network,
                signer,
                account_address,
                account_id,
                instrument,
                socket: socket.clone(),
                connection_gate,
                order_guard: None,
                recovery_fixture_info: Some(raw),
            },
            TestnetExecutionEvents { socket },
            markets,
        ))
    }
}

fn fixture_perpetual(
    base: Currency,
    asset_index: u32,
) -> Result<InstrumentAny, Box<dyn Error + Send + Sync>> {
    let coin = base.code.as_str();
    let instrument_id = InstrumentId::from(format!("{coin}-USD-PERP.HYPERLIQUID").as_str());
    Ok(InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(instrument_id)
            .raw_symbol(Symbol::from(coin))
            .base_currency(base)
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(1)
            .size_precision(3)
            .price_increment(Price::from("0.1"))
            .size_increment(Quantity::from("0.001"))
            .maybe_info(Some(Params::new(
                [(ASSET_INDEX_INFO_KEY.to_string(), asset_index.into())].into(),
            )))
            .ts_event(0.into())
            .ts_init(0.into())
            .build()?,
    ))
}
