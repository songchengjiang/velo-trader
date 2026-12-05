use std::{
    fmt::Display,
    io::{self, Write},
};

use nautilus_model::{events::AccountState, reports::OrderStatusReport, types::Money};
use serde_json::Value;
use velo_command::{
    dsl::Action,
    protocol::{CommandResult, ExchangeResult},
};

pub fn write_result(output: &mut impl Write, result: &CommandResult) -> io::Result<()> {
    if (result.market_estimate.is_some()
        || matches!(&result.command.action, Action::Query { target, .. } if target == "quote"))
        && let Some(quote) = result.quote
    {
        table(
            output,
            "Quote",
            [
                "Instrument",
                "Bid",
                "Bid Size",
                "Ask",
                "Ask Size",
                "Time (ns)",
            ],
            [[
                quote.instrument_id.to_string(),
                quote.bid_price.to_string(),
                quote.bid_size.to_string(),
                quote.ask_price.to_string(),
                quote.ask_size.to_string(),
                quote.ts_event.to_string(),
            ]],
            "",
        )?;
    }
    if let Some(limit) = &result.limit {
        table(
            output,
            "Limit Order Estimate",
            ["Instrument", "Limit Price", "Quantity", "Notional"],
            [[
                limit.instrument.to_string(),
                limit.limit_price.to_string(),
                limit.quantity.to_string(),
                limit.notional.to_string(),
            ]],
            "",
        )?;
    }
    if let Some(market) = &result.market_estimate {
        table(
            output,
            "Market Order Estimate",
            ["Reference Price", "Quantity", "Notional"],
            [[
                market.reference_price.to_string(),
                market.quantity.to_string(),
                market.notional.to_string(),
            ]],
            "",
        )?;
    }
    if let Some(exchange) = &result.exchange {
        write_exchange(output, exchange)?;
    }
    Ok(())
}

fn write_exchange(output: &mut impl Write, exchange: &ExchangeResult) -> io::Result<()> {
    match exchange {
        ExchangeResult::Order(report) => write_order(output, report),
        ExchangeResult::Cancel(cancel) => table(
            output,
            "Cancel Receipt",
            ["Order ID", "Status"],
            [[cancel.order_id.clone(), "CANCELED".into()]],
            "",
        ),
        ExchangeResult::Orders(orders) => table(
            output,
            "Open Orders",
            [
                "Instrument",
                "Order ID",
                "Side",
                "Type",
                "Status",
                "Qty",
                "Filled",
                "Limit",
                "Trigger",
                "Reduce",
            ],
            orders.iter().map(|order| {
                [
                    order.instrument_id.to_string(),
                    order.venue_order_id.to_string(),
                    optional(order.order_side),
                    order.order_type.to_string(),
                    order.order_status.to_string(),
                    order.quantity.to_string(),
                    order.filled_qty.to_string(),
                    optional(order.price),
                    optional(order.trigger_price),
                    order.reduce_only.to_string(),
                ]
            }),
            "No open orders",
        ),
        ExchangeResult::Fills(fills) => table(
            output,
            "Recent Fills",
            [
                "Instrument",
                "Order ID",
                "Trade ID",
                "Side",
                "Quantity",
                "Price",
                "Fee",
                "Time (ns)",
            ],
            fills.iter().map(|fill| {
                [
                    fill.instrument_id.to_string(),
                    fill.venue_order_id.to_string(),
                    fill.trade_id.to_string(),
                    fill.order_side.to_string(),
                    fill.last_qty.to_string(),
                    fill.last_px.to_string(),
                    fill.commission.to_string(),
                    fill.ts_event.to_string(),
                ]
            }),
            "No fills",
        ),
        ExchangeResult::Positions(positions) => table(
            output,
            "Positions",
            ["Instrument", "Side", "Quantity", "Avg Open", "Liquidation"],
            positions.iter().map(|position| {
                [
                    position.instrument_id.to_string(),
                    position.position_side.to_string(),
                    position.quantity.to_string(),
                    optional(position.avg_px_open),
                    optional(position.liquidation_price),
                ]
            }),
            "No open positions",
        ),
        ExchangeResult::Account(account) => write_account(output, account),
        ExchangeResult::OrderStatus(Some(status)) => write_order_status(output, status),
        ExchangeResult::OrderStatus(None) => writeln!(output, "  Order Status\n  Order not found"),
    }
}

fn write_order(output: &mut impl Write, order: &OrderStatusReport) -> io::Result<()> {
    table(
        output,
        "Order Receipt",
        ["Field", "Value"],
        [
            field("Order ID", order.venue_order_id),
            field("Client Order ID", optional(order.client_order_id)),
            field("Instrument", order.instrument_id),
            field("Side", optional(order.order_side)),
            field("Type", order.order_type),
            field("Status", order.order_status),
            field("Quantity", order.quantity),
            field("Filled Quantity", order.filled_qty),
            field("Average Fill Price", optional(order.avg_px)),
            field("Limit Price", optional(order.price)),
            field("Trigger Price", optional(order.trigger_price)),
            field("Time in Force", order.time_in_force),
            field("Reduce Only", order.reduce_only),
            field("Updated (ns)", order.ts_last),
        ],
        "",
    )
}

fn write_account(output: &mut impl Write, account: &AccountState) -> io::Result<()> {
    table(
        output,
        "Balances",
        ["Currency", "Total", "Free", "Locked"],
        account.balances.iter().map(|balance| {
            [
                balance.currency.to_string(),
                amount(balance.total),
                amount(balance.free),
                amount(balance.locked),
            ]
        }),
        "No balances",
    )?;
    table(
        output,
        "Margins",
        ["Instrument", "Currency", "Initial", "Maintenance"],
        account.margins.iter().map(|margin| {
            [
                margin
                    .instrument_id
                    .map_or_else(|| "Account".into(), |id| id.to_string()),
                margin.currency.to_string(),
                amount(margin.initial),
                amount(margin.maintenance),
            ]
        }),
        "No margins",
    )
}

fn write_order_status(output: &mut impl Write, status: &Value) -> io::Result<()> {
    let order = &status["order"];
    let side = match order["side"].as_str() {
        Some("B") => "BUY".into(),
        Some("A") => "SELL".into(),
        _ => scalar(&order["side"]),
    };
    table(
        output,
        "Order Status",
        ["Field", "Value"],
        [
            field("Order ID", scalar(&order["oid"])),
            field("CLOID", scalar(&order["cloid"])),
            field("Coin", scalar(&order["coin"])),
            field("Side", side),
            field("Type", scalar(&order["orderType"])),
            field("Status", scalar(&status["status"])),
            field("Original Quantity", scalar(&order["origSz"])),
            field("Remaining Quantity", scalar(&order["sz"])),
            field("Limit Price", scalar(&order["limitPx"])),
            field("Trigger Price", scalar(&order["triggerPx"])),
            field("Time in Force", scalar(&order["tif"])),
            field("Reduce Only", scalar(&order["reduceOnly"])),
            field("Updated (ms)", scalar(&status["statusTimestamp"])),
        ],
        "",
    )
}

fn field(name: &str, value: impl Display) -> [String; 2] {
    [name.into(), value.to_string()]
}

fn optional(value: Option<impl Display>) -> String {
    value.map_or_else(|| "-".into(), |value| value.to_string())
}

fn amount(value: Money) -> String {
    let displayed = value.to_string();
    displayed
        .split_once(' ')
        .map_or(displayed.as_str(), |(amount, _)| amount)
        .into()
}

fn scalar(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Number(_) | Value::Bool(_) => value.to_string(),
        _ => "-".into(),
    }
}

fn table<const N: usize>(
    output: &mut impl Write,
    title: &str,
    headers: [&str; N],
    rows: impl IntoIterator<Item = [String; N]>,
    empty_message: &str,
) -> io::Result<()> {
    writeln!(output, "  {title}")?;
    let rows: Vec<_> = rows
        .into_iter()
        .map(|row| row.map(|cell| cell.replace(char::is_control, " ")))
        .collect();
    if rows.is_empty() {
        return writeln!(output, "  {empty_message}");
    }
    let widths = std::array::from_fn(|column| {
        rows.iter().fold(headers[column].len(), |width, row| {
            width.max(row[column].chars().count())
        })
    });
    line(output, headers, widths, " | ")?;
    let separator = widths.map(|width| "-".repeat(width));
    line(
        output,
        separator.each_ref().map(String::as_str),
        widths,
        "-+-",
    )?;
    for row in &rows {
        line(output, row.each_ref().map(String::as_str), widths, " | ")?;
    }
    Ok(())
}

fn line<const N: usize>(
    output: &mut impl Write,
    cells: [&str; N],
    widths: [usize; N],
    separator: &str,
) -> io::Result<()> {
    write!(output, "  ")?;
    for (index, (cell, width)) in cells.into_iter().zip(widths).enumerate() {
        if index > 0 {
            write!(output, "{separator}")?;
        }
        let width = if index + 1 < N { width } else { 0 };
        write!(output, "{cell:<width$}")?;
    }
    writeln!(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        enums::{AccountType, LiquiditySide, OrderSide},
        identifiers::{AccountId, InstrumentId, TradeId, VenueOrderId},
        reports::FillReport,
        types::{AccountBalance, MarginBalance, Price, Quantity},
    };
    use serde_json::json;
    use velo_command::protocol::CancelResult;

    #[test]
    fn cancellation_receipt_lists_the_confirmed_order() {
        let mut output = Vec::new();
        write_exchange(
            &mut output,
            &ExchangeResult::Cancel(CancelResult {
                order_id: "0x00112233445566778899aabbccddeeff".into(),
            }),
        )
        .unwrap();
        assert!(has_row(
            &String::from_utf8(output).unwrap(),
            &["0x00112233445566778899aabbccddeeff", "CANCELED"],
        ));
    }

    #[test]
    fn fills_list_preserves_trade_ids_quantity_and_signed_fees() {
        let fill = FillReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            VenueOrderId::new("9007199254740993"),
            TradeId::new("9007199254740994"),
            OrderSide::Buy,
            Quantity::from("0.01000"),
            Price::from("50000.0"),
            "-0.00010000 USDC".parse().unwrap(),
            LiquiditySide::Maker,
            None,
            None,
            123.into(),
            456.into(),
            None,
        );
        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::Fills(vec![fill])).unwrap();
        assert!(has_row(
            &String::from_utf8(output).unwrap(),
            &[
                "BTC-USD-PERP.HYPERLIQUID",
                "9007199254740993",
                "9007199254740994",
                "BUY",
                "0.01000",
                "50000.0",
                "-0.00010000 USDC",
                "123",
            ],
        ));

        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::Fills(vec![])).unwrap();
        assert!(String::from_utf8(output).unwrap().contains("No fills"));
    }

    #[test]
    fn account_table_distinguishes_free_and_locked_from_margin() {
        let balances = vec![AccountBalance::new(
            "1000 USDC".parse().unwrap(),
            "230 USDC".parse().unwrap(),
            "770 USDC".parse().unwrap(),
        )];
        let margins = vec![MarginBalance::new(
            "42 USDC".parse().unwrap(),
            "12 USDC".parse().unwrap(),
            None,
        )];
        let account = AccountState::new(
            AccountId::new("HYPERLIQUID-001"),
            AccountType::Margin,
            balances,
            margins,
            true,
            "12345678-9abc-42ef-8012-abcdef012345".parse().unwrap(),
            0.into(),
            0.into(),
            None,
        );
        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::Account(account)).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(
            &rendered,
            &["USDC", "1000.00000000", "770.00000000", "230.00000000"]
        ));
        assert!(has_row(
            &rendered,
            &["Account", "USDC", "42.00000000", "12.00000000"]
        ));
    }

    #[test]
    fn order_lookup_keeps_venue_status_and_remaining_quantity() {
        let status = json!({
            "status": "canceled",
            "statusTimestamp": 123,
            "order": { "coin": "BTC", "side": "A", "oid": 9007199254740993_u64,
                        "origSz": "0.01000", "sz": "0.00600", "reduceOnly": true }
        });
        let mut output = Vec::new();
        write_exchange(&mut output, &ExchangeResult::OrderStatus(Some(status))).unwrap();
        let rendered = String::from_utf8(output).unwrap();
        assert!(has_row(&rendered, &["Order ID", "9007199254740993"]));
        assert!(has_row(&rendered, &["Side", "SELL"]));
        assert!(has_row(&rendered, &["Status", "canceled"]));
        assert!(has_row(&rendered, &["Original Quantity", "0.01000"]));
        assert!(has_row(&rendered, &["Remaining Quantity", "0.00600"]));
    }

    fn has_row(output: &str, cells: &[&str]) -> bool {
        output
            .lines()
            .any(|line| line.split('|').map(str::trim).eq(cells.iter().copied()))
    }
}
