use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Write,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, watch},
    task::{JoinHandle, JoinSet},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::process::until;

#[path = "dex_round.rs"]
pub mod dex_round;

pub const ACCOUNT: &str = "0x0000000000000000000000000000000000000001";
pub const POSITION_SNAPSHOT_FAULT: &str = "fixture position snapshot unavailable";

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn decimal(value: &Value) -> Decimal {
    Decimal::from_str_exact(value.as_str().expect("wire decimal")).unwrap()
}

#[derive(Clone, Debug)]
pub struct Order {
    pub oid: u64,
    pub cloid: String,
    pub quantity: Decimal,
    pub remaining: Decimal,
    pub price: Decimal,
    pub side: &'static str,
    pub reduce_only: bool,
    pub tif: String,
    pub status: &'static str,
    time: u64,
}

impl Order {
    pub fn clipped_ioc(&self) -> Self {
        let mut snapshot = self.clone();
        snapshot.quantity -= self.remaining;
        snapshot.remaining = Decimal::ZERO;
        snapshot.status = "filled";
        snapshot
    }

    fn wire(&self) -> Value {
        json!({
            "coin": "BTC", "side": self.side, "limitPx": self.price.to_string(),
            "sz": self.remaining.to_string(), "oid": self.oid, "timestamp": self.time,
            "origSz": self.quantity.to_string(), "cloid": self.cloid, "orderType": "Limit",
            "tif": self.tif, "isTrigger": false, "isPositionTpsl": false,
            "reduceOnly": self.reduce_only, "triggerPx": "0.0", "triggerCondition": "N/A",
            "children": []
        })
    }

    fn update(&self) -> Value {
        json!({"order": self.wire(), "status": self.status, "statusTimestamp": now_ms()})
    }
}

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct Counts {
    pub order_attempts: usize,
    pub accepted_cloids: usize,
    pub cancel_attempts: usize,
    pub twap_attempts: usize,
    pub twap_cancels: usize,
    pub snapshot_reads: usize,
    pub recovery_position_holds: usize,
    pub fill_subscriptions: usize,
    pub candle_subscriptions: usize,
    pub ioc_snapshot_holds: usize,
}

struct Ledger {
    dex_refresh: Option<Arc<dex_round::Round>>,
    journal: File,
    rate_limited_markets: Vec<String>,
    counts: Counts,
    orders: BTreeMap<u64, Order>,
    order_status_override: Option<Order>,
    historical_sample: Vec<Value>,
    external_ioc: Option<(Value, Vec<Value>)>,
    ioc_status: Option<Value>,
    overlap_conflict: Option<bool>,
    fills: BTreeMap<u64, Value>,
    fill_fee: &'static str,
    twaps: Vec<Value>,
    signed_qty: Decimal,
    avg_entry_px: Decimal,
    lose_order_replies: usize,
    hold_cancels: bool,
    twap_history_seen: bool,
    block_position_details: bool,
    next_ioc_fill: Option<Decimal>,
    split_ioc: bool,
    hide_fills: bool,
}

impl Ledger {
    fn record(&mut self, row: Value) {
        serde_json::to_writer(&mut self.journal, &row).expect("write venue ledger");
        self.journal.write_all(b"\n").unwrap();
        self.journal.sync_data().unwrap();
    }

    fn fill(&mut self, oid: u64, tid: u64, quantity: Decimal) -> Value {
        self.fill_with_identity(oid, tid, quantity, None)
    }

    fn fill_with_identity(
        &mut self,
        oid: u64,
        tid: u64,
        quantity: Decimal,
        same_transaction_as: Option<u64>,
    ) -> Value {
        if let Some(fill) = self.fills.get(&tid) {
            assert_eq!(fill["oid"], oid);
            assert_eq!(decimal(&fill["sz"]), quantity);
            return fill.clone();
        }
        let order = self.orders.get_mut(&oid).expect("venue fill order");
        assert!(quantity > Decimal::ZERO && quantity <= order.remaining);
        order.remaining -= quantity;
        let start = self.signed_qty;
        if order.side == "B" {
            self.signed_qty += quantity;
        } else {
            self.signed_qty -= quantity;
        }
        if self.signed_qty.is_zero() {
            self.avg_entry_px = Decimal::ZERO;
        } else if start.is_zero() || start.is_sign_negative() != self.signed_qty.is_sign_negative()
        {
            self.avg_entry_px = order.price;
        } else if self.signed_qty.abs() > start.abs() {
            self.avg_entry_px =
                (start.abs() * self.avg_entry_px + quantity * order.price) / self.signed_qty.abs();
        }
        let dir = match (order.side, start.is_sign_negative(), start.is_zero()) {
            ("B", true, false) => "Close Short",
            ("A", false, false) => "Close Long",
            ("B", _, _) => "Open Long",
            _ => "Open Short",
        };
        let time = self
            .fills
            .values()
            .filter_map(|fill| fill["time"].as_u64())
            .max()
            .map_or_else(now_ms, |previous| now_ms().max(previous + 1));
        let (time, hash, wire_tid) = same_transaction_as.map_or_else(
            || (json!(time), json!(format!("0x{tid:064x}")), json!(tid)),
            |id| {
                (
                    self.fills[&id]["time"].clone(),
                    self.fills[&id]["hash"].clone(),
                    self.fills[&id]["tid"].clone(),
                )
            },
        );
        let fill = json!({
            "coin": "BTC", "px": order.price.to_string(), "sz": quantity.to_string(),
            "side": order.side, "time": time, "startPosition": start.to_string(),
            "dir": dir, "closedPnl": "0.0", "hash": hash,
            "oid": oid, "crossed": true, "fee": self.fill_fee, "tid": wire_tid,
            "feeToken": "USDC", "cloid": order.cloid
        });
        self.fills.insert(tid, fill.clone());
        self.record(json!({"event": "fill", "fixture_fill_id": tid, "data": fill}));
        fill
    }

    fn terminal(&mut self, oid: u64, status: &'static str) -> Value {
        let order = self.orders.get_mut(&oid).expect("terminal order");
        order.status = status;
        let update = order.update();
        self.record(json!({"event": "terminal", "data": update}));
        update
    }

    fn partial_ioc_ack(&self, frame: &Value) -> Option<Value> {
        let filled = frame.pointer("/data/response/payload/response/data/statuses/0/filled")?;
        let order = self.orders.get(&filled["oid"].as_u64()?)?;
        (order.tif == "Ioc" && !order.remaining.is_zero()).then(|| filled.clone())
    }

    fn record_ioc_snapshot(&mut self, feed: &str, rows: &[Value]) {
        let keys: Vec<_> = rows.iter().filter(|row| row["order"]["tif"] == "Ioc").map(|row| {
            json!({"oid": row["order"]["oid"], "cloid": row["order"]["cloid"], "status": row["status"], "remaining": row["order"]["sz"], "origSz": row["order"]["origSz"]})
        }).collect();
        if !keys.is_empty() {
            self.record(json!({"event": "ioc_snapshot", "feed": feed, "orders": keys}));
        }
    }

    fn action(&mut self, action: &Value) -> Option<Value> {
        let kind = action["type"].as_str().expect("wire action type");
        let mut statuses = Vec::new();
        let response_type = match kind {
            "order" => {
                for leg in action["orders"].as_array().unwrap() {
                    self.counts.order_attempts += 1;
                    let cloid = leg["c"].as_str().expect("daemon order has cloid");
                    self.record(json!({"event": "order_attempt", "cloid": cloid}));
                    if let Some(order) = self.orders.values().find(|o| o.cloid == cloid) {
                        statuses.push(json!({"resting": {"oid": order.oid, "cloid": cloid}}));
                        continue;
                    }
                    assert_eq!(leg["a"], 0, "only BTC may reach the venue");
                    let oid = 10_000 + self.orders.len() as u64;
                    let quantity = decimal(&leg["s"]);
                    let order = Order {
                        oid,
                        cloid: cloid.to_owned(),
                        quantity,
                        remaining: quantity,
                        price: decimal(&leg["p"]),
                        side: if leg["b"] == true { "B" } else { "A" },
                        reduce_only: leg["r"] == true,
                        tif: leg
                            .pointer("/t/limit/tif")
                            .and_then(Value::as_str)
                            .unwrap_or("Gtc")
                            .to_owned(),
                        status: "open",
                        time: now_ms(),
                    };
                    let is_ioc = order.tif == "Ioc";
                    self.record(json!({"event": "accepted", "order": order.wire()}));
                    self.counts.accepted_cloids += 1;
                    self.orders.insert(oid, order);
                    if is_ioc {
                        let filled = self.next_ioc_fill.take().unwrap_or(quantity);
                        let fill = if self.split_ioc {
                            let half = filled / Decimal::TWO;
                            self.fill(oid, oid + 100_000, half);
                            self.fill(oid, oid + 100_001, half)
                        } else {
                            self.fill(oid, oid + 100_000, filled)
                        };
                        self.terminal(
                            oid,
                            if filled == quantity {
                                "filled"
                            } else {
                                "canceled"
                            },
                        );
                        statuses.push(json!({"filled": {"oid": oid, "cloid": cloid, "totalSz": filled.to_string(), "avgPx": fill["px"]}}));
                    } else {
                        statuses.push(json!({"resting": {"oid": oid, "cloid": cloid}}));
                    }
                }
                if self.lose_order_replies > 0 {
                    self.lose_order_replies -= 1;
                    return None;
                }
                "order"
            }
            "cancel" | "cancelByCloid" => {
                for cancel in action["cancels"].as_array().unwrap() {
                    self.counts.cancel_attempts += 1;
                    self.record(json!({"event": "cancel_attempt", "oid": cancel["o"], "cloid": cancel["cloid"]}));
                    if self.hold_cancels {
                        continue;
                    }
                    let order = self
                        .orders
                        .values()
                        .find(|o| cancel["o"] == o.oid || cancel["cloid"] == o.cloid);
                    if let Some(oid) = order.map(|o| o.oid) {
                        self.terminal(oid, "canceled");
                        statuses.push(json!("success"));
                    } else {
                        statuses.push(json!({"error": "order not found"}));
                    }
                }
                if self.hold_cancels {
                    return None;
                }
                "cancel"
            }
            "twapOrder" | "twapPlace" => {
                self.counts.twap_attempts += 1;
                self.record(json!({"event": "twap_attempt"}));
                return None;
            }
            "twapCancel" => {
                self.counts.twap_cancels += 1;
                self.record(json!({"event": "twap_cancel_attempt"}));
                return Some(json!({"status": "err", "response": "ambiguous fixture TWAP"}));
            }
            "updateLeverage" => "default",
            _ => return Some(json!({"status": "err", "response": "unsupported fixture action"})),
        };
        Some(
            json!({"status": "ok", "response": {"type": response_type, "data": {"statuses": statuses}}}),
        )
    }

    fn info(&mut self, request: &Value) -> Value {
        if let Some(round) = &self.dex_refresh
            && let Some(response) = round.info(request)
        {
            return response;
        }
        if let Some(status) = &self.ioc_status
            && request["type"] == "orderStatus"
            && request["oid"] == status["order"]["oid"]
        {
            return json!({"status":"order","order":status});
        }
        if let Some((order, fills)) = &self.external_ioc {
            match request["type"].as_str() {
                Some("orderStatus") if request["oid"] == order["order"]["oid"] => {
                    return json!({"status":"order","order":order});
                }
                Some("historicalOrders") if order.is_array() => return order.clone(),
                Some("historicalOrders") => return json!([order]),
                Some("userFills") => {
                    let mut recent = fills[fills.len().saturating_sub(2000)..].to_vec();
                    if self.overlap_conflict == Some(false) {
                        recent.last_mut().unwrap()["cloid"] = json!("other");
                    }
                    return Value::Array(recent);
                }
                Some("userFillsByTime") => {
                    let start = request["startTime"].as_u64().unwrap();
                    let end = request["endTime"].as_u64().unwrap();
                    let mut page: Vec<_> = fills
                        .iter()
                        .filter(|f| (start..=end).contains(&f["time"].as_u64().unwrap()))
                        .take(2000)
                        .cloned()
                        .collect();
                    if self.overlap_conflict == Some(true) && page.len() == 2000 {
                        page.last_mut().unwrap()["cloid"] = json!("other");
                    }
                    self.record(json!({"event":"ioc_range","start":start,"end":end}));
                    return Value::Array(page);
                }
                _ => {}
            }
        }
        let mut meta = json!({
            "universe": [{"name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false}],
            "marginTables": [], "collateralToken": 0
        });
        for market in &self.rate_limited_markets {
            let mut entry = meta["universe"][0].clone();
            entry["name"] = json!(market);
            meta["universe"].as_array_mut().unwrap().push(entry);
        }
        let spot = json!({
            "tokens": [{"name": "USDC", "index": 0, "szDecimals": 8, "weiDecimals": 8,
                "tokenId": "0x00000000000000000000000000000000", "isCanonical": true}],
            "universe": []
        });
        match request["type"].as_str().unwrap_or_default() {
            "allPerpMetas" => json!([meta]),
            "perpDexs" => json!([null]),
            "meta" => meta,
            "spotMeta" => spot,
            "outcomeMeta" => json!({"outcomes": [], "questions": []}),
            "metaAndAssetCtxs" => json!([
                meta,
                vec![
                    json!({
                        "funding": "0", "openInterest": "1", "prevDayPx": "50000.0", "dayNtlVlm": "100",
                        "premium": "0", "oraclePx": "50000.0", "markPx": "50000.0", "midPx": "50000.0",
                        "impactPxs": ["49999.0", "50001.0"]
                    });
                    1 + self.rate_limited_markets.len()
                ]
            ]),
            "spotMetaAndAssetCtxs" => json!([spot, []]),
            "allMids" => {
                let mut mids = json!({"BTC": "50000.0"});
                for market in &self.rate_limited_markets {
                    mids[market] = json!("50000.0");
                }
                mids
            }
            "l2Book" => {
                let mut snapshot = book(now_ms());
                snapshot["coin"] = request["coin"].clone();
                if snapshot["coin"] == "BTC" {
                    self.record(json!({
                        "event": "btc_quote", "time": snapshot["time"],
                        "bid": snapshot["levels"][0][0]["px"], "ask": snapshot["levels"][1][0]["px"]
                    }));
                }
                snapshot
            }
            "clearinghouseState" => {
                if !request["user"]
                    .as_str()
                    .is_some_and(|user| user.eq_ignore_ascii_case(ACCOUNT))
                    || request["dex"].as_str().is_some_and(|dex| !dex.is_empty())
                {
                    return json!({"error": "unknown fixture clearinghouse or account"});
                }
                if self.block_position_details {
                    self.record(json!({"event": "position_snapshot_fault"}));
                    return json!({"error": POSITION_SNAPSHOT_FAULT});
                }
                self.record(json!({"event": "position_snapshot", "market": "BTC",
                    "quantity": self.signed_qty.to_string()}));
                let mut snapshot = account(self.signed_qty, self.avg_entry_px);
                if !self.signed_qty.is_zero() && !self.rate_limited_markets.is_empty() {
                    let short = account(Decimal::new(-12, 3), Decimal::from(50_000));
                    let positions = snapshot["assetPositions"].as_array_mut().unwrap();
                    for market in &self.rate_limited_markets {
                        let mut row = short["assetPositions"][0].clone();
                        row["position"]["coin"] = json!(market);
                        positions.push(row);
                    }
                }
                snapshot
            }
            "spotClearinghouseState" => json!({"balances": []}),
            "userAbstraction" => json!("disabled"),
            "openOrders" | "frontendOpenOrders" => json!(
                self.orders
                    .values()
                    .filter(|order| order.status == "open")
                    .map(Order::wire)
                    .collect::<Vec<_>>()
            ),
            "orderStatus" => {
                let target = &request["oid"];
                match self
                    .order_status_override
                    .iter()
                    .chain(self.orders.values())
                    .find(|o| *target == o.oid || *target == o.cloid)
                {
                    Some(order) => {
                        let update = order.update();
                        self.record_ioc_snapshot("orderStatus", std::slice::from_ref(&update));
                        json!({"status": "order", "order": update})
                    }
                    None => json!({"status": "unknownOid"}),
                }
            }
            "historicalOrders" => {
                let history: Vec<_> = self
                    .orders
                    .values()
                    .map(Order::update)
                    .chain(self.historical_sample.iter().cloned())
                    .collect();
                self.record_ioc_snapshot("historicalOrders", &history);
                json!(history)
            }
            "userFills" | "userFillsByTime" if self.hide_fills => {
                self.record(json!({"event":"fills_unavailable"}));
                json!([])
            }
            "userFills" | "userFillsByTime" => {
                if !self.fills.is_empty() {
                    self.record(json!({"event": "fill_snapshot", "feed": request["type"], "fill_ids": self.fills.keys().collect::<Vec<_>>()}));
                }
                json!(self.fills.values().collect::<Vec<_>>())
            }
            "userFunding" => json!([]),
            "twapHistory" => {
                self.twap_history_seen = true;
                json!(self.twaps)
            }
            "activeAssetData" => json!({
                "user": ACCOUNT, "coin": "BTC", "leverage": {"type": "cross", "value": 5},
                "maxTradeSzs": ["10.0", "10.0"], "availableToTrade": ["100000.0", "100000.0"], "markPx": "50000.0"
            }),
            _ => json!({}),
        }
    }
}

fn book(time: u64) -> Value {
    json!({"coin": "BTC", "time": time, "levels": [
        [{"px": "49999.0", "sz": "2.0", "n": 1}],
        [{"px": "50001.0", "sz": "2.0", "n": 1}]
    ]})
}

fn account(quantity: Decimal, avg_entry_px: Decimal) -> Value {
    let positions = if quantity.is_zero() {
        vec![]
    } else {
        vec![json!({
            "type": "oneWay", "position": {
                "coin": "BTC", "cumFunding": {"allTime": "0", "sinceChange": "0", "sinceOpen": "0"},
                "entryPx": avg_entry_px.round_dp(5).to_string(), "leverage": {"type": "cross", "value": 5},
                "liquidationPx": "25000.0", "marginUsed": "500.0", "maxLeverage": 50,
                "positionValue": (quantity.abs() * Decimal::from(50_000)).to_string(),
                "returnOnEquity": "0", "szi": quantity.to_string(), "unrealizedPnl": "0"
            }
        })]
    };
    let margin = json!({"accountValue": "100000.0", "totalMarginUsed": "0", "totalNtlPos": "0", "totalRawUsd": "100000.0"});
    json!({"assetPositions": positions, "crossMaintenanceMarginUsed": "0", "crossMarginSummary": margin,
        "marginSummary": margin, "time": now_ms(), "withdrawable": "100000.0"})
}

#[derive(Clone)]
enum Push {
    Feed(&'static str, Vec<Value>),
    Disconnect,
}

pub struct Venue {
    http: SocketAddr,
    ws: SocketAddr,
    ledger: Arc<Mutex<Ledger>>,
    snapshot_hold: watch::Sender<bool>,
    position_hold: watch::Sender<bool>,
    ioc_ack_hold: watch::Sender<bool>,
    ioc_snapshot_hold: watch::Sender<bool>,
    journal_path: PathBuf,
    push: broadcast::Sender<Push>,
    tasks: [JoinHandle<()>; 2],
}

impl Venue {
    pub async fn new(root: &Path) -> Self {
        let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let ws = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let http_addr = http.local_addr().unwrap();
        let ws_addr = ws.local_addr().unwrap();
        let journal_path = root.join("venue-ledger.jsonl");
        let journal = File::create_new(&journal_path).unwrap();
        let ledger = Arc::new(Mutex::new(Ledger {
            dex_refresh: None,
            journal,
            rate_limited_markets: Vec::new(),
            counts: Counts::default(),
            orders: BTreeMap::new(),
            order_status_override: None,
            historical_sample: vec![],
            external_ioc: None,
            ioc_status: None,
            overlap_conflict: None,
            fills: BTreeMap::new(),
            fill_fee: "0.0",
            twaps: vec![],
            signed_qty: Decimal::ZERO,
            avg_entry_px: Decimal::ZERO,
            lose_order_replies: 0,
            hold_cancels: false,
            twap_history_seen: false,
            block_position_details: false,
            next_ioc_fill: None,
            split_ioc: false,
            hide_fills: false,
        }));
        let (snapshot_hold, snapshots) = watch::channel(false);
        let (position_hold, positions) = watch::channel(false);
        let (ioc_ack_hold, ioc_acks) = watch::channel(false);
        let (ioc_snapshot_hold, ioc_snapshots) = watch::channel(false);
        let (push, _) = broadcast::channel(32);
        let tasks = [
            tokio::spawn(http_server(
                http,
                Arc::clone(&ledger),
                snapshots,
                positions,
                ioc_snapshots,
            )),
            tokio::spawn(ws_server(ws, Arc::clone(&ledger), push.clone(), ioc_acks)),
        ];
        Self {
            http: http_addr,
            ws: ws_addr,
            ledger,
            snapshot_hold,
            position_hold,
            ioc_ack_hold,
            ioc_snapshot_hold,
            journal_path,
            push,
            tasks,
        }
    }

    pub fn http_url(&self) -> String {
        format!("http://{}/info", self.http)
    }

    pub fn ws_url(&self) -> String {
        format!("ws://{}/ws", self.ws)
    }

    pub fn counts(&self) -> Counts {
        self.ledger.lock().unwrap().counts.clone()
    }

    pub async fn wait_count(
        &self,
        description: &str,
        predicate: impl Fn(&Counts) -> bool,
    ) -> Counts {
        until(description, || async {
            let counts = self.counts();
            predicate(&counts).then_some(counts)
        })
        .await
    }

    pub fn orders(&self) -> Vec<Order> {
        self.ledger
            .lock()
            .unwrap()
            .orders
            .values()
            .cloned()
            .collect()
    }

    pub fn lose_next_order_reply(&self) {
        self.ledger.lock().unwrap().lose_order_replies += 1;
    }

    // Override only the single-order lookup, keeping the submitted terms,
    // trade ledger and account-wide history intact.
    pub fn override_order_status(&self, snapshot: Order) {
        self.ledger.lock().unwrap().order_status_override = Some(snapshot);
    }

    pub fn conflict_on_overlap(&self, clipped_page: bool) {
        self.ledger.lock().unwrap().overlap_conflict = Some(clipped_page);
    }

    pub fn external_ioc(&self, order: Value, fills: Vec<Value>) {
        let mut ledger = self.ledger.lock().unwrap();
        ledger.ioc_status = None;
        ledger.external_ioc = Some((order, fills));
    }

    pub fn ioc_observations(&self, status: Value, history: Vec<Value>, fills: Vec<Value>) {
        let mut ledger = self.ledger.lock().unwrap();
        ledger.ioc_status = Some(status);
        ledger.external_ioc = Some((Value::Array(history), fills));
    }

    pub fn clip_ioc_history(&self, oid: u64, rows: usize, omit_order: bool) {
        let mut ledger = self.ledger.lock().unwrap();
        let order = ledger.orders.get_mut(&oid).unwrap();
        *order = order.clipped_ioc();
        let mut prior = order.clone();
        if omit_order {
            ledger.orders.remove(&oid);
        }
        // Only older, unfilled GTC cancellations pad the history window.
        // Keep padding outside the reconnect margin. Replaying 1,998
        // unrelated cancellations would exceed the history IPC response cap.
        if ledger.orders.len() > 1 {
            prior.time -= 120_000;
        }
        prior.tif = "Gtc".into();
        prior.reduce_only = false;
        prior.status = "canceled";
        prior.remaining = prior.quantity;
        for id in 1..=(rows - ledger.orders.len()) as u64 {
            assert_ne!(id, oid);
            prior.oid = id;
            prior.cloid = format!("0x{id:032x}");
            prior.time -= 2;
            let mut row = prior.update();
            row["statusTimestamp"] = json!(prior.time + 1);
            ledger.historical_sample.push(row);
        }
        assert_eq!(ledger.orders.len() + ledger.historical_sample.len(), rows);
    }

    // Change only what the historical endpoints return, never book another
    // execution or mutate clearinghouse balances for a duplicate.
    pub fn replace_fill_row(&self, tid: u64, row: Value) -> Value {
        self.ledger.lock().unwrap().fills.insert(tid, row).unwrap()
    }

    pub fn seed_opening_fill(&self, cloid: &str, tid: u64) -> u64 {
        self.seed_external_order(cloid);
        let mut ledger = self.ledger.lock().unwrap();
        let (&oid, order) = ledger.orders.first_key_value().unwrap();
        let size = order.quantity;
        let order = ledger.orders.get_mut(&oid).unwrap();
        order.quantity += size;
        order.remaining += size;
        ledger.fill(oid, tid, size);
        ledger.terminal(oid, "canceled");
        oid
    }

    pub fn toggle_fill(&self, row: &Value, visible: bool) {
        let mut ledger = self.ledger.lock().unwrap();
        let tid = row["tid"].as_u64().unwrap();
        if visible {
            assert!(ledger.fills.insert(tid, row.clone()).is_none());
        } else {
            assert_eq!(ledger.fills.remove(&tid).as_ref(), Some(row));
        }
    }

    // A contradictory historical IOC whose subsequent stream traffic must
    // churn the parser FIFO without affecting either real order.
    pub fn rejected_stream(&self, mut order: Order, mut row: Value) -> Value {
        let mut ledger = self.ledger.lock().unwrap();
        order.oid += 1_000;
        order.cloid = format!("0x{:032x}", order.oid);
        ledger.historical_sample.push(order.clipped_ioc().update());
        row["oid"] = json!(order.oid);
        row["cloid"] = json!(order.cloid);
        row["startPosition"] = json!("0.005001");
        ledger.fills.insert(9_000_000, row.clone());
        row["startPosition"] = json!("0.00500");
        row["sz"] = json!("0.00001");
        row
    }

    pub fn set_ioc_attributes(&self, oid: u64, reduce_only: bool, tif: &str) {
        let mut ledger = self.ledger.lock().unwrap();
        let order = ledger.orders.get_mut(&oid).unwrap();
        order.reduce_only = reduce_only;
        order.tif = tif.into();
    }

    pub fn truncate_oldest_fill(&self) {
        let mut ledger = self.ledger.lock().unwrap();
        assert_eq!(ledger.fills.len(), 2);
        ledger.fills.pop_first();
        ledger.hide_fills = false;
    }

    pub fn set_fill_fee(&self, fee: &'static str) {
        self.ledger.lock().unwrap().fill_fee = fee;
    }

    pub fn hold_cancels(&self, hold: bool) {
        self.ledger.lock().unwrap().hold_cancels = hold;
    }

    pub fn hold_snapshot(&self, hold: bool) {
        self.snapshot_hold.send_replace(hold);
    }

    pub fn hold_position_snapshot(&self, hold: bool) {
        if hold {
            self.ledger.lock().unwrap().twap_history_seen = false;
        }
        self.position_hold.send_replace(hold);
    }

    pub fn block_position_details(&self, block: bool) {
        self.ledger.lock().unwrap().block_position_details = block;
    }

    pub fn seed_external_order(&self, cloid: &str) {
        let mut ledger = self.ledger.lock().unwrap();
        let quantity = Decimal::new(1, 2);
        let order = Order {
            oid: 9000,
            cloid: cloid.to_owned(),
            quantity,
            remaining: quantity,
            price: Decimal::from(49_000),
            side: "B",
            reduce_only: false,
            tif: "Gtc".to_owned(),
            status: "open",
            time: now_ms(),
        };
        ledger.record(json!({"event": "external_order", "data": order.wire()}));
        assert!(ledger.orders.insert(order.oid, order).is_none());
    }

    // List before startup, then expose these additional positions only once BTC is seeded.
    // The one-leg quota must prevent any order for them from reaching the fixture.
    pub fn list_rate_limited_markets(&self, count: usize) {
        self.ledger.lock().unwrap().rate_limited_markets =
            (1..=count).map(|i| format!("Q{i:03}")).collect();
    }

    pub fn seed_position(&self, quantity: Decimal) {
        let mut ledger = self.ledger.lock().unwrap();
        ledger.signed_qty = quantity;
        ledger.avg_entry_px = Decimal::from(50_000);
        ledger.record(json!({"event": "external_position", "quantity": quantity.to_string()}));
    }

    pub fn partial_next_ioc(&self, quantity: Decimal) {
        self.ledger.lock().unwrap().next_ioc_fill = Some(quantity);
    }

    pub fn split_ioc_without_fill_history(&self) {
        let mut ledger = self.ledger.lock().unwrap();
        ledger.fill_fee = "0.00123";
        ledger.split_ioc = true;
        ledger.hide_fills = true;
    }

    pub fn restore_fill_history(&self) {
        self.ledger.lock().unwrap().hide_fills = false;
    }

    pub fn add_unlisted_fill(&self, oid: u64) {
        let tid = oid + 200_000;
        let fill = json!({
            "coin": "retired:OLD", "px": "5.0", "sz": "1.0", "side": "B",
            "time": now_ms(), "startPosition": "0", "dir": "Open Long",
            "closedPnl": "0.0", "hash": format!("0x{tid:064x}"), "oid": oid,
            "crossed": true, "fee": "0.00123", "tid": tid, "feeToken": "USDC"
        });
        assert!(
            self.ledger
                .lock()
                .unwrap()
                .fills
                .insert(tid, fill)
                .is_none()
        );
    }

    pub fn hold_ioc_ack(&self, hold: bool) {
        self.ioc_ack_hold.send_replace(hold);
    }

    pub fn hold_ioc_snapshots(&self, hold: bool) {
        self.ioc_snapshot_hold.send_replace(hold);
    }

    pub fn trace(&self) -> Vec<Value> {
        let _ledger = self.ledger.lock().unwrap();
        fs::read_to_string(&self.journal_path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    pub fn quote(&self, bid: &str, ask: &str) {
        self.push(
            "bbo",
            vec![json!({"coin": "BTC", "time": now_ms(), "bbo": [
                {"px": bid, "sz": "2.0", "n": 1}, {"px": ask, "sz": "2.0", "n": 1}
            ]})],
        );
    }

    pub fn book_fill(&self, oid: u64, tid: u64, quantity: Decimal) -> Value {
        self.ledger.lock().unwrap().fill(oid, tid, quantity)
    }

    pub fn book_same_transaction_fill(
        &self,
        oid: u64,
        tid: u64,
        quantity: Decimal,
        first_tid: u64,
    ) -> Value {
        self.ledger
            .lock()
            .unwrap()
            .fill_with_identity(oid, tid, quantity, Some(first_tid))
    }

    pub fn fill_ids(&self) -> BTreeSet<u64> {
        self.ledger.lock().unwrap().fills.keys().copied().collect()
    }

    pub fn fill_key(&self, id: u64) -> (u64, Decimal, u64) {
        let ledger = self.ledger.lock().unwrap();
        let fill = &ledger.fills[&id];
        (
            fill["oid"].as_u64().unwrap(),
            decimal(&fill["sz"]),
            fill["time"].as_u64().unwrap(),
        )
    }

    pub fn fills(&self, fills: Vec<Value>) {
        self.push("userEvents", vec![json!({"fills": fills})]);
    }

    pub fn terminal(&self, oid: u64) {
        let update = self.ledger.lock().unwrap().terminal(oid, "canceled");
        self.push("orderUpdates", vec![json!([update])]);
    }

    pub fn order_update(&self, oid: u64) {
        let row = {
            let mut ledger = self.ledger.lock().unwrap();
            let row = ledger.orders[&oid].update();
            ledger.record(json!({"event": "order_update_enqueued", "data": row}));
            row
        };
        self.push("orderUpdates", vec![json!([row])]);
    }

    pub fn replay_acceptance(&self, oid: u64) {
        let accepted = self
            .trace()
            .into_iter()
            .find(|row| row["event"] == "accepted" && row["order"]["oid"] == oid)
            .expect("durable original venue acceptance");
        self.push("orderUpdates", vec![json!([{"order": accepted["order"], "status": "open", "statusTimestamp": accepted["order"]["timestamp"]}])]);
    }

    pub fn seed_pr27_ioc_sample(&self) -> Vec<(u64, Decimal)> {
        // The sanitized #27 order sizes and 36 independent fills. Rebase the timestamps so
        // future test runs still include the rows in the reconciliation window.
        let cases = [
            ("0.02939", 743, 11, "Limit"),
            ("0.01023", 5_471, 11, "Limit"),
            ("0.06494", 7_413, 13, "Limit"),
            ("0.05000", 1_234, 1, "Stop Market"),
        ];
        let mut ledger = self.ledger.lock().unwrap();
        let base = now_ms() - 1_000;
        let mut expected = Vec::new();
        for (index, (leaves, units, chunks, kind)) in cases.into_iter().enumerate() {
            let index = index as u64;
            let oid = 665_690_001 + index;
            let timestamp = base + index * 100;
            let mut order = json!({
                "coin": "BTC", "side": "A", "limitPx": "41625.0", "sz": "1.0", "oid": oid,
                "timestamp": timestamp, "triggerCondition": "N/A", "isTrigger": false,
                "triggerPx": "0.0", "children": [], "isPositionTpsl": kind == "Stop Market",
                "reduceOnly": true, "orderType": kind, "origSz": "1.0", "tif": "Ioc",
                "cloid": format!("0x{oid:032x}")
            });
            if kind == "Limit" {
                ledger
                    .historical_sample
                    .push(json!({"order": order, "status": "open", "statusTimestamp": timestamp}));
            }
            order["sz"] = json!(leaves);
            let history =
                json!({"order": order, "status": "filled", "statusTimestamp": timestamp + 50});
            ledger.record(json!({"event": "ioc_history", "data": history}));
            ledger.historical_sample.push(history);
            for chunk in 0..chunks {
                let tid = 10_001 + index * 100 + chunk;
                let size = Decimal::new(
                    (units / chunks + u64::from(chunk < units % chunks)) as i64,
                    5,
                );
                let row = json!({
                    "coin": "BTC", "px": "48460.0", "sz": size.to_string(), "side": "A",
                    "time": timestamp + chunk + 1, "startPosition": "0.2", "dir": "Close Long",
                    "closedPnl": "0.0", "hash": format!("0x{tid:064x}"), "oid": oid,
                    "crossed": true, "fee": "0.001", "tid": tid, "feeToken": "USDC"
                });
                ledger.record(json!({"event": "ioc_fill", "data": row}));
                ledger.fills.insert(tid, row);
            }
            expected.push((oid, Decimal::new(units as i64, 5)));
        }
        expected
    }

    pub fn add_ambiguous_twaps(&self) {
        let mut ledger = self.ledger.lock().unwrap();
        for id in [31001, 31002] {
            let row = json!({"twapId": id, "time": now_ms(), "status": {"status": "activated"},
                "state": {"coin": "BTC", "user": ACCOUNT, "side": "B", "sz": "0.01000", "executedSz": "0",
                    "executedNtl": "0", "minutes": 15, "reduceOnly": false, "randomize": false, "timestamp": now_ms()}});
            ledger.record(json!({"event": "external_twap", "data": row}));
            ledger.twaps.push(row);
        }
    }

    pub fn push(&self, feed: &'static str, payloads: Vec<Value>) {
        assert!(
            self.push.send(Push::Feed(feed, payloads)).is_ok(),
            "no websocket clients for {feed}"
        );
    }

    pub fn disconnect_execution(&self) {
        assert!(self.push.send(Push::Disconnect).is_ok());
    }
}

impl Drop for Venue {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Ok(ledger) = self.ledger.lock() {
            eprintln!("final simulated venue counts: {:?}", ledger.counts);
        }
    }
}

async fn request(stream: &mut TcpStream) -> Option<(String, Value)> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 2048];
    let end = loop {
        let count = stream.read(&mut buffer).await.ok()?;
        if count == 0 || bytes.len() > 64 * 1024 {
            return None;
        }
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(index) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let mut headers = std::str::from_utf8(&bytes[..end]).ok()?.lines();
    let path = headers.next()?.split_ascii_whitespace().nth(1)?.to_owned();
    let size: usize = headers
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then_some(value.trim())
        })?
        .parse()
        .ok()?;
    if size > 64 * 1024 {
        return None;
    }
    let present = bytes.len() - end;
    if present < size {
        bytes.resize(end + size, 0);
        stream.read_exact(&mut bytes[end + present..]).await.ok()?;
    }
    let body = serde_json::from_slice(&bytes[end..end + size]).ok()?;
    Some((path, body))
}

async fn http_server(
    listener: TcpListener,
    ledger: Arc<Mutex<Ledger>>,
    snapshots: watch::Receiver<bool>,
    positions: watch::Receiver<bool>,
    ioc_snapshots: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            accept = listener.accept() => {
                let Ok((mut stream, peer)) = accept else { break };
                assert!(peer.ip().is_loopback());
                let ledger = Arc::clone(&ledger);
                let mut gate = snapshots.clone();
                let mut position_gate = positions.clone();
                let mut ioc_gate = ioc_snapshots.clone();
                tasks.spawn(async move {
                    let Some((path, body)) = request(&mut stream).await else { return };
                    let response = match path.as_str() {
                        "/info" => {
                            if matches!(body["type"].as_str(), Some("orderStatus" | "historicalOrders" | "openOrders" | "frontendOpenOrders"))
                                && *ioc_gate.borrow() {
                                {
                                    let mut ledger = ledger.lock().unwrap();
                                    ledger.counts.ioc_snapshot_holds += 1;
                                    ledger.record(json!({"event": "ioc_snapshot_held", "feed": body["type"], "oid_or_cloid": body["oid"]}));
                                }
                                let mut eof = [0; 1];
                                tokio::select! {
                                    biased;
                                    _ = stream.read(&mut eof) => return,
                                    released = ioc_gate.wait_for(|hold| !hold) => if released.is_err() { return },
                                }
                            }
                            if matches!(body["type"].as_str(), Some("openOrders" | "frontendOpenOrders")) {
                                ledger.lock().unwrap().counts.snapshot_reads += 1;
                                if gate.wait_for(|hold| !hold).await.is_err() { return }
                            }
                            if body["type"] == "clearinghouseState" && *position_gate.borrow() {
                                let after_twap_history = {
                                    let mut ledger = ledger.lock().unwrap();
                                    if ledger.twap_history_seen { ledger.counts.recovery_position_holds += 1; }
                                    ledger.twap_history_seen
                                };
                                if after_twap_history && position_gate.wait_for(|hold| !hold).await.is_err() { return }
                            }
                            let round = ledger.lock().unwrap().dex_refresh.clone();
                            if let Some(round) = round {
                                round.before(&body).await;
                            }
                            Some(ledger.lock().unwrap().info(&body))
                        }
                        "/exchange" => ledger.lock().unwrap().action(&body["action"]),
                        _ => Some(json!({"error": "unsupported fixture endpoint"})),
                    };
                    let Some(response) = response else { return };
                    let body = serde_json::to_vec(&response).unwrap();
                    let header = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                    if stream.write_all(header.as_bytes()).await.is_ok() {
                        let _ = stream.write_all(&body).await;
                    }
                });
            }
            task = tasks.join_next(), if !tasks.is_empty() => task.unwrap().unwrap(),
        }
    }
}

async fn ws_server(
    listener: TcpListener,
    ledger: Arc<Mutex<Ledger>>,
    push: broadcast::Sender<Push>,
    ioc_acks: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            accept = listener.accept() => {
                let Ok((stream, peer)) = accept else { break };
                assert!(peer.ip().is_loopback());
                tasks.spawn(ws_client(stream, Arc::clone(&ledger), push.subscribe(), ioc_acks.clone()));
            }
            task = tasks.join_next(), if !tasks.is_empty() => task.unwrap().unwrap(),
        }
    }
}

async fn ws_client(
    stream: TcpStream,
    ledger: Arc<Mutex<Ledger>>,
    mut push: broadcast::Receiver<Push>,
    mut ioc_acks: watch::Receiver<bool>,
) {
    let Ok(mut ws) = accept_async(stream).await else {
        return;
    };
    let mut subscriptions = BTreeSet::new();
    loop {
        let frames = tokio::select! {
            message = ws.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    let Ok(body) = serde_json::from_str::<Value>(&text) else { continue };
                    match body["method"].as_str() {
                        Some("ping") => vec![json!({"channel": "pong"})],
                        Some("subscribe" | "unsubscribe") => {
                            let sub = &body["subscription"];
                            let feed = sub["type"].as_str().unwrap_or_default();
                            let subscribe = body["method"] == "subscribe";
                            if subscribe { subscriptions.insert(feed.to_owned()); } else { subscriptions.remove(feed); }
                            let mut frames = vec![json!({"channel": "subscriptionResponse", "data": {"method": body["method"], "subscription": sub}})];
                            if subscribe {
                                match feed {
                                    "bbo" => frames.push(json!({"channel": "bbo", "data": {"coin": "BTC", "time": now_ms(), "bbo": [
                                        {"px": "49999.0", "sz": "2.0", "n": 1}, {"px": "50001.0", "sz": "2.0", "n": 1}
                                    ]}})),
                                    "l2Book" => frames.push(json!({"channel": "l2Book", "data": book(now_ms())})),
                                    "userEvents" => ledger.lock().unwrap().counts.fill_subscriptions += 1,
                                    "candle" => ledger.lock().unwrap().counts.candle_subscriptions += 1,
                                    _ => {}
                                }
                            }
                            frames
                        }
                        Some("post") => {
                            let response = if body["request"]["type"] == "info" {
                                let payload = ledger.lock().unwrap().info(&body["request"]["payload"]);
                                Some(json!({"type": "info", "payload": payload}))
                            } else {
                                let action = &body["request"]["payload"]["action"];
                                let mut ledger = ledger.lock().unwrap();
                                if let Some(round) = &ledger.dex_refresh {
                                    round.record_ws(action);
                                }
                                ledger.action(action)
                                    .map(|payload| json!({"type": "action", "payload": payload}))
                            };
                            response.into_iter().map(|response| json!({"channel": "post", "data": {"id": body["id"], "response": response}})).collect()
                        }
                        _ => vec![],
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    if ws.send(Message::Pong(payload)).await.is_err() { break }
                    continue;
                }
                Some(Ok(Message::Pong(_))) => continue,
                _ => break,
            },
            message = push.recv() => match message {
                Ok(Push::Feed(feed, payloads)) if subscriptions.contains(feed) =>
                    payloads.into_iter().map(|data| json!({"channel": feed, "data": data})).collect(),
                Ok(Push::Disconnect) if subscriptions.contains("userEvents") => break,
                Ok(_) => continue,
                Err(_) => break,
            }
        };
        for frame in frames {
            let terminal = (frame["channel"] == "orderUpdates")
                .then(|| frame.pointer("/data/0"))
                .flatten()
                .filter(|row| row["status"] == "canceled" && row["order"]["tif"] == "Ioc");
            let ack = ledger.lock().unwrap().partial_ioc_ack(&frame);
            if let Some(ack) = &ack {
                ledger
                    .lock()
                    .unwrap()
                    .record(json!({"event": "ioc_ack_waiting", "ack": ack}));
                if ioc_acks.wait_for(|hold| !hold).await.is_err() {
                    return;
                }
            }
            if ws
                .send(Message::Text(frame.to_string().into()))
                .await
                .is_err()
            {
                return;
            }
            if let Some(ack) = ack {
                ledger
                    .lock()
                    .unwrap()
                    .record(json!({"event": "ioc_ack_sent", "ack": ack}));
            }
            if let Some(terminal) = terminal {
                ledger
                    .lock()
                    .unwrap()
                    .record(json!({"event": "ioc_terminal_ws_sent", "order": terminal["order"]}));
            }
        }
    }
}
