// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared deterministic instrument fixture for engine and simulator tests.
use nautilus_model::{identifiers::InstrumentId, instruments::InstrumentAny, types::Currency};

pub fn test_perp_instrument(instrument_id: &str, settlement_currency: Currency) -> InstrumentAny {
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        identifiers::Symbol,
        instruments::CryptoPerpetual,
        types::{Price, Quantity},
    };

    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from(instrument_id))
            .raw_symbol(Symbol::from("BTC"))
            .base_currency(Currency::BTC())
            .quote_currency(settlement_currency)
            .settlement_currency(settlement_currency)
            .is_inverse(false)
            .price_precision(2)
            .size_precision(4)
            .price_increment(Price::from("0.10"))
            .size_increment(Quantity::from("0.0001"))
            .ts_event(UnixNanos::from(1u64))
            .ts_init(UnixNanos::from(1u64))
            .build()
            .unwrap(),
    )
}
