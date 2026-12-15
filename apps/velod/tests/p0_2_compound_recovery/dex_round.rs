//! Control individual DEX replies from the loopback HTTP server.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    Unknown,
    Malformed,
    Conflict,
    Drift,
    Healthy,
}

pub struct Round {
    fault: Fault,
    spot: Notify,
    slow: Notify,
    held: Notify,
    release: Notify,
    active: AtomicBool,
    waiting: AtomicBool,
    reads: AtomicUsize,
    xyz_reads: AtomicUsize,
    ws_openings: AtomicUsize,
}

impl Round {
    pub(super) fn record_ws(&self, action: &Value) {
        if action["type"] == "order" {
            for leg in action["orders"].as_array().unwrap() {
                if leg["r"] != true {
                    assert_eq!(decimal(&leg["p"]) * decimal(&leg["s"]), Decimal::from(490));
                    self.ws_openings.fetch_add(1, SeqCst);
                }
            }
        }
    }

    pub fn ws_openings(&self) -> usize {
        self.ws_openings.load(SeqCst)
    }

    pub(super) async fn before(&self, body: &Value) {
        let feed = body["type"].as_str().unwrap_or_default();
        let xyz = body["dex"] == "xyz";
        if !self.active.load(SeqCst) {
            return;
        }
        if self.fault != Fault::Conflict {
            // The balance branch uses the same default clearinghouse URL.
            // Let that request finish before admitting the position sweep.
            if feed == "spotClearinghouseState" {
                self.spot.notify_one();
            }
            if feed == "twapHistory" {
                self.spot.notified().await;
                return;
            }
            if feed != "clearinghouseState" {
                return;
            }
            if !xyz && self.reads.fetch_add(1, SeqCst) == 0 {
                return;
            }
        } else if feed != "frontendOpenOrders" {
            return;
        }
        let slow = if self.fault == Fault::Conflict {
            xyz
        } else {
            !xyz
        };
        if slow {
            self.waiting.store(true, SeqCst);
            self.slow.notify_one();
            self.held.notify_one();
            self.release.notified().await;
            self.waiting.store(false, SeqCst);
        } else {
            self.slow.notified().await;
        }
    }

    pub(super) fn info(&self, body: &Value) -> Option<Value> {
        let active = self.active.load(SeqCst);
        let xyz = body["dex"] == "xyz";
        match body["type"].as_str()? {
            "perpDexs" => Some(json!([null,{"name":"xyz"}])),
            "allPerpMetas" => Some(json!([
                {"universe":[{"name":"BTC","szDecimals":5,"maxLeverage":50,"onlyIsolated":false}],"marginTables":[],"collateralToken":0},
                {"universe":[{"name":"xyz:TSLA","szDecimals":2,"maxLeverage":10,"onlyIsolated":false}],"collateralToken":0}
            ])),
            "clearinghouseState" if xyz => {
                self.xyz_reads.fetch_add(1, SeqCst);
                if !active || matches!(self.fault, Fault::Healthy | Fault::Conflict) {
                    return Some(account(Decimal::ZERO, Decimal::ZERO));
                }
                if self.fault == Fault::Malformed {
                    return Some(json!({"assetPositions":"broken"}));
                }
                let mut response = account(Decimal::from(5), Decimal::from(200));
                response["assetPositions"][0]["position"]["coin"] = json!("xyz:TSLA");
                response["assetPositions"][0]["position"]["positionValue"] = json!("1000");
                Some(response)
            }
            "frontendOpenOrders" if xyz => Some(json!([])),
            "frontendOpenOrders" if active && self.fault == Fault::Conflict => {
                let row = json!({"coin":"BTC","oid":70001,"side":"B","sz":"0.0100","origSz":"0.0100","limitPx":"48000","reduceOnly":true,"orderType":"Limit","tif":"Gtc","timestamp":1700000000000u64,"isTrigger":false,"isPositionTpsl":false,"triggerPx":"0","children":[]});
                let mut other = row.clone();
                other["reduceOnly"] = json!(false);
                Some(json!([row, other]))
            }
            _ => None,
        }
    }
}

impl Venue {
    pub fn arm_dex_refresh(&self, fault: Fault) -> Arc<Round> {
        let round = Arc::new(Round {
            fault,
            spot: Notify::new(),
            slow: Notify::new(),
            held: Notify::new(),
            release: Notify::new(),
            active: AtomicBool::new(true),
            waiting: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            xyz_reads: AtomicUsize::new(0),
            ws_openings: AtomicUsize::new(0),
        });
        self.ledger.lock().unwrap().dex_refresh = Some(round.clone());

        round
    }

    pub fn complete_fill(&self, oid: u64) {
        self.ledger.lock().unwrap().terminal(oid, "filled");
        self.order_update(oid);
    }
}

impl Round {
    pub async fn wait_for_slow_request(&self) {
        self.held.notified().await;
    }

    pub fn allow_new_queries(&self) {
        self.active.store(false, SeqCst);
    }

    pub fn release(&self) {
        assert!(self.waiting.load(SeqCst));
        self.release.notify_one();
    }

    pub fn xyz_reads(&self) -> usize {
        self.xyz_reads.load(SeqCst)
    }
}
