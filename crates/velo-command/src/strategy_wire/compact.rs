//! Fixed field order for execution events and strategy queries. All scalar widths are little-endian.
use super::{
    BinReader, StrategyStepError, put_price, put_qty, put_u16, put_u32, put_u64, write_str, write_u16_len,
};
use crate::protocol::CommandError;
use crate::strategy::{
    StrategyExecutionEvent as Event, StrategyQuery as Query, StrategyQueryResult as Reply,
};
use indexmap::IndexMap;
use nautilus_core::{UUID4, UnixNanos, nanos::DurationNanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderType, PositionSide},
    events::*,
    identifiers::*,
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::Value;
use ustr::Ustr;

type Result<T> = std::result::Result<T, StrategyStepError>;
fn invalid() -> StrategyStepError {
    StrategyStepError::InvalidPayload("invalid compact field".into())
}

trait Field: Sized {
    fn encode(&self, b: &mut Vec<u8>) -> Result<()>;
    fn decode(r: &mut BinReader<'_>) -> Result<Self>;
}

macro_rules! field {
    ($ty:ty, |$v:ident,$b:ident| $enc:expr, |$r:ident| $dec:expr) => {
        impl Field for $ty {
            fn encode(&self, $b: &mut Vec<u8>) -> Result<()> {
                let $v = self;
                $enc;
                Ok(())
            }
            fn decode($r: &mut BinReader<'_>) -> Result<Self> {
                $dec
            }
        }
    };
}
field!(bool, |v, b| b.push(*v as u8), |r| match r.read_u8()? {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(invalid()),
});
field!(u16, |v, b| put_u16(b, *v), |r| r.read_u16());
field!(u32, |v, b| put_u32(b, *v), |r| r.read_u32());
field!(u64, |v, b| put_u64(b, *v), |r| r.read_u64());
field!(f64, |v, b| put_u64(b, v.to_bits()), |r| Ok(f64::from_bits(
    r.read_u64()?
)));
field!(Price, |v, b| put_price(b, *v), |r| r.read_price());
field!(Quantity, |v, b| put_qty(b, *v), |r| r.read_qty());
field!(UnixNanos, |v, b| put_u64(b, v.as_u64()), |r| Ok(
    UnixNanos::new(r.read_u64()?)
));
field!(DurationNanos, |v, b| put_u64(b, v.as_u64()), |r| Ok(
    DurationNanos::new(r.read_u64()?)
));
field!(Decimal, |v, b| b.extend_from_slice(&v.serialize()), |r| Ok(
    Decimal::deserialize(r.read_bytes(16)?.try_into().map_err(|_| invalid())?)
));
field!(UUID4, |v, b| b.extend_from_slice(&v.as_bytes()), |r| Ok(
    UUID4::from_bytes(r.read_bytes(16)?.try_into().map_err(|_| invalid())?)
));
field!(Ustr, |v, b| write_str(b, v.as_str())?, |r| Ok(Ustr::from(
    r.read_text()?
)));
field!(String, |v, b| write_str(b, v)?, |r| r.read_str());
field!(Currency, |v, b| v.code.encode(b)?, |r| {
    Currency::try_from_str(r.read_text()?).ok_or_else(invalid)
});
field!(
    Money,
    |v, b| {
        b.extend_from_slice(&v.raw().to_le_bytes());
        v.currency.encode(b)?
    },
    |r| Money::from_raw_checked(r.read_i128()?, Currency::decode(r)?).map_err(|_| invalid())
);
field!(
    InstrumentId,
    |v, b| {
        write_str(b, v.symbol.as_str())?;
        write_str(b, v.venue.as_str())?
    },
    |r| {
        let symbol = Symbol::new_checked(r.read_text()?).map_err(|_| invalid())?;
        let venue = Venue::new_checked(r.read_text()?).map_err(|_| invalid())?;
        Ok(InstrumentId::new(symbol, venue))
    }
);
macro_rules! identifiers {
    ($($ty:ident),+) => {$(field!($ty, |v,b|write_str(b,v.as_str())?,|r| $ty::new_checked(r.read_text()?).map_err(|_|invalid()));)+}
}
identifiers!(
    TraderId,
    StrategyId,
    ClientOrderId,
    VenueOrderId,
    AccountId,
    PositionId,
    TradeId
);
macro_rules! discriminant {
    ($ty:ident,$($v:ident),+) => {
        field!($ty, |value,b| b.push(*value as u8),|r| match r.read_u8()? {
            $(n if n == $ty::$v as u8 => Ok($ty::$v),)+ _=>Err(invalid())
        });
    }
}
discriminant!(OrderSide, Buy, Sell);
discriminant!(
    OrderType,
    Market,
    Limit,
    StopMarket,
    StopLimit,
    MarketToLimit,
    MarketIfTouched,
    LimitIfTouched,
    TrailingStopMarket,
    TrailingStopLimit
);
discriminant!(LiquiditySide, NoLiquiditySide, Maker, Taker);
discriminant!(PositionSide, Flat, Long, Short);
impl<T: Field> Field for Option<T> {
    fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        self.is_some().encode(b)?;
        if let Some(v) = self {
            v.encode(b)?;
        }
        Ok(())
    }
    fn decode(r: &mut BinReader<'_>) -> Result<Self> {
        bool::decode(r)?.then(|| T::decode(r)).transpose()
    }
}
field!(IndexMap<Ustr,Ustr>, |v,b| {
    write_u16_len(b,v.len())?;
    for (key,value) in v {key.encode(b)?;value.encode(b)?;}
},|r| {
    let mut result=IndexMap::new();
    for _ in 0..r.read_u16()? {result.insert(Ustr::decode(r)?,Ustr::decode(r)?);}
    Ok(result)
});

macro_rules! events {
    ($($tag:literal => $name:ident { $($key:ident),+ }),+ $(,)?) => {
        pub(super) fn enc_exec(b:&mut Vec<u8>, ev:&Event) -> Result<()> {
            match ev {
                $(Event::$name(e) => {b.push($tag); $(e.$key.encode(b)?;)+}),+
            }
            Ok(())
        }
        pub(super) fn dec_exec(r:&mut BinReader<'_>) -> Result<Event> {
            match r.read_u8()? {
                $($tag => Ok(Event::$name($name { $($key: Field::decode(r)?),+ })),)+
                _ => Err(invalid())
            }
        }
        #[cfg(test)]
        #[test]
        fn every_execution_event_roundtrips_and_rejects_truncation() {
            use tests::Sample;
            $({
                let event=Event::$name($name{$($key:Sample::sample()),+});
                let mut bytes = Vec::new();
                enc_exec(&mut bytes,&event).unwrap();
                assert_eq!(bytes[0],$tag);
                let mut reader = BinReader::new(&bytes);
                let decoded=dec_exec(&mut reader).unwrap();
                reader.ensure_eof().unwrap();
                assert_eq!(serde_json::to_value(&decoded).unwrap(),serde_json::to_value(&event).unwrap());
                bytes.pop();
                assert!(dec_exec(&mut BinReader::new(&bytes)).is_err());
            })+
        }
    }
}

events! {
    1 => OrderAccepted { trader_id, strategy_id, instrument_id, client_order_id, venue_order_id, account_id, event_id, ts_event, ts_init, reconciliation, causation_id },
    2 => OrderCanceled { trader_id, strategy_id, instrument_id, client_order_id, event_id, ts_event, ts_init, reconciliation, venue_order_id, account_id, reason, causation_id },
    3 => OrderCancelDenied { trader_id, strategy_id, instrument_id, client_order_id, reason, event_id, ts_event, ts_init, venue_order_id, account_id, causation_id },
    4 => OrderCancelRejected { trader_id, strategy_id, instrument_id, client_order_id, reason, event_id, ts_event, ts_init, reconciliation, venue_order_id, account_id, causation_id },
    5 => OrderDenied { trader_id, strategy_id, instrument_id, client_order_id, reason, event_id, ts_event, ts_init, causation_id },
    6 => OrderExpired { trader_id, strategy_id, instrument_id, client_order_id, event_id, ts_event, ts_init, reconciliation, venue_order_id, account_id, causation_id },
    7 => OrderFilled { trader_id, strategy_id, instrument_id, client_order_id, venue_order_id, account_id, trade_id, order_side, order_type, last_qty, last_px, currency, liquidity_side, event_id, ts_event, ts_init, reconciliation, position_id, commission, info, causation_id },
    8 => OrderModifyDenied { trader_id, strategy_id, instrument_id, client_order_id, reason, event_id, ts_event, ts_init, venue_order_id, account_id, causation_id },
    9 => OrderModifyRejected { trader_id, strategy_id, instrument_id, client_order_id, reason, event_id, ts_event, ts_init, reconciliation, venue_order_id, account_id, causation_id },
    10 => OrderRejected { trader_id, strategy_id, instrument_id, client_order_id, account_id, reason, event_id, ts_event, ts_init, reconciliation, due_post_only, causation_id },
    11 => OrderTriggered { trader_id, strategy_id, instrument_id, client_order_id, event_id, ts_event, ts_init, reconciliation, venue_order_id, account_id, causation_id },
    12 => OrderUpdated { trader_id, strategy_id, instrument_id, client_order_id, venue_order_id, account_id, quantity, price, trigger_price, protection_price, is_quote_quantity, event_id, ts_event, ts_init, reconciliation, causation_id },
    13 => PositionOpened { trader_id, strategy_id, instrument_id, position_id, account_id, opening_order_id, entry, side, signed_qty, quantity, last_qty, last_px, currency, avg_px_open, realized_pnl, event_id, ts_event, ts_init },
    14 => PositionChanged { trader_id, strategy_id, instrument_id, position_id, account_id, opening_order_id, entry, side, signed_qty, quantity, peak_quantity, last_qty, last_px, currency, avg_px_open, avg_px_close, realized_return, realized_pnl, unrealized_pnl, event_id, ts_opened, ts_event, ts_init },
    15 => PositionClosed { trader_id, strategy_id, instrument_id, position_id, account_id, opening_order_id, closing_order_id, entry, side, signed_qty, quantity, peak_quantity, last_qty, last_px, currency, avg_px_open, avg_px_close, realized_return, realized_pnl, unrealized_pnl, duration, event_id, ts_opened, ts_closed, ts_event, ts_init },
}

macro_rules! queries {
    ($($tag:literal => $name:ident { $($key:ident),+ }),+ $(,)?) => {
        pub(super) fn enc_query(b:&mut Vec<u8>,query:&Query)->Result<()> {
            match query {
                $(Query::$name { $($key),+ } => { b.push($tag); $($key.encode(b)?;)+ },)+
                Query::Status => b.push(12),
                Query::Risk => b.push(13),
            }
            Ok(())
        }
        pub(super) fn dec_query(r:&mut BinReader<'_>)->Result<Query> {
            match r.read_u8()? {
                $($tag => Ok(Query::$name { $($key:Field::decode(r)?),+ }),)+
                12=>Ok(Query::Status),13=>Ok(Query::Risk),_=>Err(invalid())
            }
        }
    }
}
queries! {
    1=>ResolveMarket{instrument}, 2=>Quote{instrument_id}, 3=>Book{instrument_id,depth},
    4=>Instrument{instrument_id}, 5=>Instruments{page}, 6=>Balance{instrument}, 7=>Positions{instrument},
    8=>Orders{instrument},9=>Order{id,instrument},10=>Fills{instrument,from_ms,to_ms},11=>Funding{instrument_id,from_ms,to_ms},
    14=>Leverage{instrument_id}
}

// The TS query API permits heterogeneous values. Encode the existing borrowed tree directly.
fn put_value(b: &mut Vec<u8>, value: &Value, depth: u8) -> Result<()> {
    if depth == 0 {
        return Err(invalid());
    }
    match value {
        Value::Null => b.push(0),
        Value::Bool(v) => {
            b.push(1);
            v.encode(b)?;
        }
        Value::Number(v) => {
            if let Some(n) = v.as_u64() {
                b.push(2);
                put_u64(b, n);
            } else if let Some(n) = v.as_i64() {
                b.push(3);
                put_u64(b, n as u64);
            } else {
                b.push(4);
                v.as_f64().ok_or_else(invalid)?.encode(b)?;
            }
        }
        Value::String(v) => {
            b.push(5);
            put_u32(b, u32::try_from(v.len()).map_err(|_| invalid())?);
            b.extend_from_slice(v.as_bytes());
        }
        Value::Array(items) => {
            b.push(6);
            put_u32(b, u32::try_from(items.len()).map_err(|_| invalid())?);
            for v in items {
                put_value(b, v, depth - 1)?;
            }
        }
        Value::Object(items) => {
            b.push(7);
            put_u32(b, u32::try_from(items.len()).map_err(|_| invalid())?);
            for (k, v) in items {
                write_str(b, k)?;
                put_value(b, v, depth - 1)?;
            }
        }
    }
    Ok(())
}
fn get_value(r: &mut BinReader<'_>, depth: u8) -> Result<Value> {
    if depth == 0 {
        return Err(invalid());
    }
    Ok(match r.read_u8()? {
        0 => Value::Null,
        1 => bool::decode(r)?.into(),
        2 => r.read_u64()?.into(),
        3 => (r.read_u64()? as i64).into(),
        4 => Value::Number(serde_json::Number::from_f64(f64::decode(r)?).ok_or_else(invalid)?),
        5 => std::str::from_utf8(r.read_u32_bytes()?)
            .map_err(|_| invalid())?
            .into(),
        6 => {
            let mut items = Vec::new();
            for _ in 0..r.read_u32()? {
                items.push(get_value(r, depth - 1)?);
            }
            Value::Array(items)
        }
        7 => {
            let mut items = serde_json::Map::new();
            for _ in 0..r.read_u32()? {
                items.insert(r.read_str()?, get_value(r, depth - 1)?);
            }
            Value::Object(items)
        }
        _ => return Err(invalid()),
    })
}
pub(super) fn enc_result(b: &mut Vec<u8>, result: &Reply) -> Result<()> {
    match result {
        Reply::Ok { data } => {
            b.push(0);
            put_value(b, data, 64)?;
        }
        Reply::Error { error: e } => {
            b.push(1);
            write_str(b, &e.code)?;
            write_str(b, &e.message)?;
            e.offset.map(|v| v as u64).encode(b)?;
        }
    }
    Ok(())
}
pub(super) fn dec_result(r: &mut BinReader<'_>) -> Result<Reply> {
    match r.read_u8()? {
        0 => Ok(Reply::Ok {
            data: get_value(r, 64)?,
        }),
        1 => Ok(Reply::Error {
            error: CommandError {
                code: r.read_str()?,
                message: r.read_str()?,
                offset: Option::<u64>::decode(r)?.map(|v| v as usize),
            },
        }),
        _ => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) trait Sample {
        fn sample() -> Self;
    }
    impl<T: Sample> Sample for Option<T> {
        fn sample() -> Self {
            Some(T::sample())
        }
    }
    macro_rules! samples {
        ($($ty:ty => $value:expr),+ $(,)?) => {$(impl Sample for $ty {fn sample()->Self{$value}})+}
    }
    samples! {
        TraderId=>TraderId::from("TRADER-001"), StrategyId=>StrategyId::from("S-001"),
        InstrumentId=>InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),ClientOrderId=>ClientOrderId::from("CID"),
        VenueOrderId=>VenueOrderId::from("101"),AccountId=>AccountId::from("SIM-001"),
        PositionId=>PositionId::from("P-123"),TradeId=>TradeId::from("T-123"),
        Price=>Price::from("45100.05"), Quantity=>Quantity::from("0.120"),
        Money=>Money::from("-1.25 USDC"), Currency=>Currency::USDC(), Decimal=>Decimal::new(1234,3),
        UUID4=>UUID4::new(), UnixNanos=>UnixNanos::new(999), DurationNanos=>DurationNanos::new(120),
        OrderSide=>OrderSide::Buy, OrderType=>OrderType::StopLimit, LiquiditySide=>LiquiditySide::Maker,
        PositionSide=>PositionSide::Long, Ustr=>Ustr::from("拒绝"), bool=>true, f64=>0.031,
        IndexMap<Ustr,Ustr> =>IndexMap::from([(Ustr::from("key"),Ustr::from("value"))]),
    }
    #[test]
    fn query_and_reply_keep_precision_and_errors() {
        let mut bytes = Vec::new();
        let query = Query::Fills {
            instrument: Some("BTC".into()),
            from_ms: Some(100),
            to_ms: None,
        };
        enc_query(&mut bytes, &query).unwrap();
        assert_eq!(dec_query(&mut BinReader::new(&bytes)).unwrap(), query);
        for reply in [
            Reply::Error {
                error: CommandError::new("test", "拒绝"),
            },
            Reply::Ok {
                data: serde_json::json!({"v":[u64::MAX,-12,0.23,"BTC",null,false]}),
            },
        ] {
            bytes.clear();
            enc_result(&mut bytes, &reply).unwrap();
            let mut reader = BinReader::new(&bytes);
            assert_eq!(dec_result(&mut reader).unwrap(), reply);
            reader.ensure_eof().unwrap();
        }
    }
}
