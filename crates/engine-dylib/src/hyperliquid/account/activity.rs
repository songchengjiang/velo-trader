use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    io,
};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::{consts::info_url, enums::HyperliquidInfoRequestType},
    http::models::HyperliquidFills,
};
use nautilus_model::{
    enums::OrderStatus,
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport},
};
use serde_json::json;

use super::{
    HTTP_TIMEOUT_SECS, QueryError, RECENT_FILL_LIMIT, RECENT_ORDER_LIMIT, TestnetExecution,
    details::{in_time_range, post_info_at, time_range_request},
    historical_report, parse_checked_fill,
};

impl TestnetExecution {
    /// Returns up to 50 distinct historical orders in known markets, newest update first.
    pub async fn account_order_history(
        &self,
        catalog: &[InstrumentAny],
    ) -> Result<Vec<OrderStatusReport>, QueryError> {
        let markets = instruments_by_coin(catalog)?;
        if markets.is_empty() {
            return Ok(Vec::new());
        }
        let mut entries = self
            .signer
            .info_historical_orders(self.account_address())
            .await?;
        entries.sort_by_key(|entry| {
            Reverse((
                entry.status_timestamp,
                OrderStatus::from(entry.status).is_closed(),
            ))
        });
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut seen = HashSet::new();
        entries
            .into_iter()
            .filter_map(|entry| {
                let instrument = *markets.get(entry.order.coin.as_str())?;
                seen.insert((instrument.id(), entry.order.oid))
                    .then_some((entry, instrument))
            })
            .take(RECENT_ORDER_LIMIT)
            .map(|(entry, instrument)| {
                historical_report(entry, instrument, self.account_id, ts_init)
            })
            .collect()
    }

    /// Returns up to 50 recent account fills in known markets, newest first.
    pub async fn account_fills(
        &self,
        catalog: &[InstrumentAny],
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Result<Vec<FillReport>, QueryError> {
        self.account_fills_at(catalog, start_ms, end_ms, info_url(self.network()))
            .await
    }

    async fn account_fills_at(
        &self,
        catalog: &[InstrumentAny],
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        url: &str,
    ) -> Result<Vec<FillReport>, QueryError> {
        if start_ms.is_none() && end_ms.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "A fill end time requires a start time",
            )
            .into());
        }
        let request = start_ms
            .map(|start_ms| {
                let mut request = time_range_request(
                    HyperliquidInfoRequestType::UserFillsByTime,
                    self.account_address(),
                    start_ms,
                    end_ms,
                )?;
                request["aggregateByTime"] = json!(false);
                Ok::<_, QueryError>(request)
            })
            .transpose()?;
        let markets = instruments_by_coin(catalog)?;
        if markets.is_empty() {
            return Ok(Vec::new());
        }
        let mut fills: HyperliquidFills = match request {
            Some(request) => {
                serde_json::from_value(post_info_at(url, request, HTTP_TIMEOUT_SECS).await?)?
            }
            None => self.signer.info_user_fills(self.account_address()).await?,
        };
        if let Some(start_ms) = start_ms {
            fills.retain(|fill| in_time_range(fill.time, start_ms, end_ms));
        }
        fills.sort_by_key(|fill| Reverse(fill.time));
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        fills
            .iter()
            .filter_map(|fill| {
                markets
                    .get(fill.coin.as_str())
                    .map(|&instrument| (fill, instrument))
            })
            .take(RECENT_FILL_LIMIT)
            .map(|(fill, instrument)| {
                parse_checked_fill(fill, instrument, self.account_id, ts_init)
            })
            .collect()
    }
}

fn instruments_by_coin(
    catalog: &[InstrumentAny],
) -> Result<HashMap<String, &InstrumentAny>, QueryError> {
    let mut markets = HashMap::with_capacity(catalog.len());
    for instrument in catalog {
        let coin = instrument.raw_symbol().to_string();
        if let Some(previous) = markets.insert(coin, instrument)
            && previous.id() != instrument.id()
        {
            return Err(
                io::Error::other("Multiple Hyperliquid instruments share a venue coin").into(),
            );
        }
    }
    Ok(markets)
}

#[cfg(test)]
mod tests;
