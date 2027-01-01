//! Real historical and offline Paper processes, identical input and strategy.
#[path = "support/cli_session.rs"]
mod cli_session;
#[path = "support/l2.rs"]
mod l2;

use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};
use velo_command::{
    protocol::{AccountSummary, FillRecord},
    test_project::{bt_report, write_test_strategy_project},
};
use velo_strategy_step::StepDecisionRecord;

const H: i64 = 1_704_085_200_000;
const PREVIOUS: i64 = H - 3_600_000;
const FROM: i64 = H - 1500;
const TO: i64 = H + 900;
const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";
const WAIT: Duration = Duration::from_secs(25);

const STRATEGY: &str = r#"
import { Indicators } from "@velo/strategy-sdk";
let i=0, resting, updated=false, canceled=false;
export default {
    roles:[
        {name:"signal", permission:"observe", inputs:["quote"]},
        {name:"exec", permission:"trade", inputs:["quote"], depends_on:["indicator:signalAvg"]}
    ],
    indicators:{
        signalAvg: Indicators.ema({instrument:"signal",period:3,input:"quote"}),
        execAvg: Indicators.ema({instrument:"exec",period:3,input:"quote"})
    },
    on_quote(ctx,q) {
        if (q.instrument_id !== ctx.roles.exec) return;
        const a=ctx.indicators.signalAvg.read(), b=ctx.indicators.execAvg.read();
        const buy=(price,amount="0.01000",tif="gtc")=>ctx.trade.limit({instrument:"exec",side:"BUY",price,amount,tif});
        switch(++i) {
            case 1:
                if(a || b) throw Error("premature indicator");
                buy("49500.0"); break;
            case 3:
                ctx.log("ema:"+a.value+":"+b.value);
                resting=buy("49500.0"); break;
            case 4: ctx.trade.amend({instrument:"exec",order_id:resting,price:"49600.0"}); break;
            case 5:
                if(!updated) throw Error("missing update");
                ctx.trade.cancel({instrument:"exec",order_id:resting}); break;
            case 6:
                if(!canceled) throw Error("missing cancellation");
                buy("49900.0","0.10000");
                buy("53000.0"); break;
            case 7: buy("50001.0","0.02000","ioc"); break;
            case 8:
                ctx.trade.stop({instrument:"exec",side:"SELL",trigger:"49800.0",amount:"0.01000",reduce_only:true});
                ctx.trade.take({instrument:"exec",side:"SELL",trigger:"50300.0",amount:"0.01000",reduce_only:true});
                break;
        }
    },
    on_order_event(ctx,ev) {
        if(ev.type==="OrderDenied") ctx.log("denied:"+ev.reason.split(":")[0]);
        if(ev.client_order_id===resting) {
            if(ev.type==="OrderUpdated" && Number(ev.price)===49600) updated=true;
            if(ev.type==="OrderCanceled") canceled=true;
        }
    }
};
"#;

fn save(root: &Path, path: &str, value: Value) -> String {
    let bytes = serde_json::to_vec(&value).unwrap();
    fs::write(root.join(path), &bytes).unwrap();
    format!("{:x}", Sha256::digest(bytes))
}

fn fixture(root: &Path) -> Vec<Value> {
    let mut frames = Vec::new();
    let mut instruments = Vec::new();
    let mut plan = Vec::new();
    for (coin, id, sz, rate, oracle) in [
        ("ETH", ETH, 4, "0", "3100"),
        ("BTC", BTC, 5, "0.001", "51000"),
    ] {
        let rows = if coin == "ETH" {
            vec![
                (H - 1400, "2999", "3001"),
                (H - 1200, "2999", "3001"),
                (H - 1000, "2999", "3001"),
            ]
        } else {
            let mut rows: Vec<_> = [-1300, -1100, -900, -800, -700, -600, -500, -400, -350]
                .into_iter()
                .map(|offset| (H + offset, "49999", "50001"))
                .collect();
            rows.extend([
                (H - 300, "49790", "49795"),
                (H - 100, "49999", "50001"),
                (H + 100, "49999", "50001"),
                (H + 300, "50310", "50315"),
                (H + 500, "50310", "50315"),
            ]);
            rows
        };
        for (t, bid, ask) in &rows {
            frames.push(json!({"ts_ms":t,"instrument_id":id,"bid":bid,"ask":ask,"size":"2"}));
        }
        let book = format!("{coin}.parquet");
        l2::write_l2_parquet(&root.join(&book), &rows);
        let book_hash = format!("{:x}", Sha256::digest(fs::read(root.join(&book)).unwrap()));
        let receipt = format!("{coin}-receipt.json");
        let hash = save(
            root,
            &receipt,
            json!({"instrument":id,"block":1000,"event_ns":H*1_000_000,
            "settlement_oracle_price":oracle,"currency":"USD"}),
        );
        let mut shards = vec![
            json!({"source":"l2_book","time_unit":"ms","from":FROM,"to":TO,"path":book,"sha256":book_hash}),
        ];
        for (source, content) in [
            (
                "funding",
                json!([{"coin":coin,"time":PREVIOUS,"fundingRate":"0","premium":"0"},{"coin":coin,"time":H,"fundingRate":rate,"premium":"0"}]),
            ),
            (
                "settlement_oracle",
                json!([{"period_ms":H,"event_ms":H,"visible_ms":H,"rate_visible_ms":H,
                "basis":"settlement_event","source":format!("https://synthetic.invalid/{receipt}"),"path":receipt,"sha256":hash}]),
            ),
        ] {
            let path = format!("{coin}-{source}.json");
            let sha = save(root, &path, content);
            shards.push(json!({"source":source,"time_unit":"ms","from":PREVIOUS,"to":TO,"path":path,"sha256":sha}));
        }
        instruments.push(json!({"instrument_id":id,"aliases":[coin],"shards":shards,
            "specs":[{"version":1,"from":FROM,"to":TO,"szDecimals":sz}]}));
        // Verify that the previous period already settled before this window.
        plan.push(
            json!({"instrument_id":id,"event_ms":PREVIOUS,"hourly_rate":"0","oracle_price":oracle}),
        );
        plan.push(
            json!({"instrument_id":id,"event_ms":H,"hourly_rate":rate,"oracle_price":oracle}),
        );
    }
    frames.sort_by_key(|v| v["ts_ms"].as_i64().unwrap());
    save(
        root,
        "catalog.json",
        json!({"version":1,"instruments":instruments}),
    );
    save(
        root,
        "feed.json",
        json!({"from_ms":FROM,"to_ms":TO,"initial_balance":"100000",
        "max_order_notional":"2000", "max_market_exposure":"5000",
        "max_adverse_price_bps":"500","max_spread_bps":"200",
        "instruments":{(BTC):5,(ETH):4},"frames":frames,"plan":plan}),
    );
    write_test_strategy_project(root.join("pair"), STRATEGY).unwrap();
    frames
}

fn process(root: &Path, name: &str) -> Command {
    let mut cmd = Command::new(
        Path::new(env!("CARGO_BIN_EXE_velod"))
            .with_file_name(format!("{name}{}", std::env::consts::EXE_SUFFIX)),
    );
    cmd.current_dir(root)
        .env_clear()
        .env("VELO_DATA_DIR", root.join("data"))
        .env(
            "VELO_IPC_NAMESPACE",
            format!("parity-{}", std::process::id()),
        )
        .env("VELO_CI_LOOPBACK_ONLY", "1");
    for key in [
        "SystemRoot",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "XDG_RUNTIME_DIR",
        "HOME",
        "USERPROFILE",
        "LOCALAPPDATA",
    ] {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    cmd
}

struct Daemon(Child);
impl Drop for Daemon {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn checked(out: Output) -> Output {
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn paper(root: &Path, input: &str) -> Value {
    let mut cmd = process(root, "velo");
    cmd.args(["--environment", "paper", "--no-autostart", "--json"]);
    let result: Value =
        serde_json::from_slice(&checked(cli_session::run(&mut cmd, input)).stdout).unwrap();
    result["data"]["exchange"]["data"].clone()
}

fn records(root: &Path, name: &str) -> Vec<StepDecisionRecord> {
    fs::read_to_string(root.join(name))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn amount(v: &Value) -> Decimal {
    serde_json::from_value(v.clone()).unwrap()
}

#[test]
fn identical_decisions_receipts_fills_and_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let frames = fixture(root);
    let mut velot = Daemon(
        process(root, "velot")
            .arg("serve")
            .env("VELO_STEP_DECISION_TRACE", root.join("bt.jsonl"))
            .spawn()
            .unwrap(),
    );
    let mut velod = Daemon(
        process(root, "velod")
            .args(["--environment", "paper", "--offline"])
            .env("VELO_PAPER_SIM", "1")
            .env("VELO_PAPER_SIM_FEED", root.join("feed.json"))
            .env("VELO_STEP_DECISION_TRACE", root.join("paper.jsonl"))
            .stdout(Stdio::from(fs::File::create(root.join("events")).unwrap()))
            .spawn()
            .unwrap(),
    );
    for (env, child) in [("backtest", &mut velot), ("paper", &mut velod)] {
        let deadline = Instant::now() + WAIT;
        loop {
            let out = process(root, "velo")
                .args(["status", "--environment", env, "--json"])
                .output()
                .unwrap();
            let v: Value = serde_json::from_slice(&out.stdout).unwrap();
            if v["data"]["running"] == true {
                assert_eq!(v["data"]["pid"], child.0.id());
                break;
            }
            assert!(
                child.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
                "{env}: {v}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }
    let out = checked(
        process(root, "velo")
            .args([
                "strat",
                "bt",
                "run",
                "--json",
                "--strategy",
                "pair",
                "--bind",
                "signal=ETH,exec=BTC",
                "--data-dir",
                ".",
                "--from",
                &FROM.to_string(),
                "--to",
                &TO.to_string(),
                "--balance",
                "100000",
                "--max-order-notional",
                "2000",
                "--max-market-exposure",
                "5000",
                "--submit-latency-ms",
                "0",
                "--chunk-frames",
                "1",
                "--export-trades",
                "fills.csv",
            ])
            .output()
            .unwrap(),
    );
    let report = bt_report(&out);
    let bt = records(root, "bt.jsonl");
    assert_eq!(bt.len(), frames.len(), "{bt:?} {}", report["strategies"]);
    let start = paper(root, "strat start pair --bind signal=ETH,exec=BTC");
    let run = start[0]["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{start}"));
    let deadline = Instant::now() + WAIT;
    let complete = loop {
        let events = fs::read_to_string(root.join("events")).unwrap();
        if let Some(event) = events
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .find(|e| e["event"] == "paper_sim_feed_complete")
        {
            break event;
        }
        if Instant::now() > deadline || velod.0.try_wait().unwrap().is_some() {
            panic!(
                "Paper feed timeout: {} {events}",
                paper(root, &format!("strat status {run}"))
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let status = paper(root, &format!("strat status {run}"));
    paper(root, &format!("strat stop {run}"));
    let live = records(root, "paper.jsonl");
    assert_eq!(complete["frames"], frames.len());
    assert_eq!(bt.len(), live.len());
    assert!(bt.len() >= 12);
    for (i, (a, b)) in bt.iter().zip(&live).enumerate() {
        assert_eq!(a.frame_index, i as u64);
        assert_eq!(frames[i]["ts_ms"], a.ts_event_ms);
        assert_eq!(a, b, "frame {i}");
    }
    let codes: Vec<_> = bt
        .iter()
        .flat_map(|r| &r.risk_denials)
        .map(|d| d.code.as_str())
        .collect();
    assert_eq!(
        codes,
        [
            "strategy_not_warmed",
            "risk_order_notional",
            "risk_adverse_price"
        ]
    );
    assert_eq!(bt.iter().map(|r| r.actions.len()).sum::<usize>(), 9);
    let logs = &report["strategies"][0]["recent_logs"];
    assert_eq!(logs, &status[0]["recent_logs"]);
    assert_eq!(
        *logs,
        json!([
            "denied:cold_indicator",
            "ema:3000:50000",
            "denied:risk_order_limit",
            "denied:adverse_price_deviation"
        ])
    );
    let mut fills: Vec<FillRecord> = serde_json::from_value(paper(root, "query fills")).unwrap();
    fills.sort_by_key(|f| f.ts_event_ms);
    assert_eq!(fills.len(), 3);
    assert_eq!(report["summary"]["fill_count"], 3);
    assert!(fills[1].ts_event_ms < H as u64 && fills[2].ts_event_ms > H as u64);
    let csv = fs::read_to_string(root.join("fills.csv")).unwrap();
    assert_eq!(csv.lines().count(), 4);
    for (i, (f, row)) in fills.iter().zip(csv.lines().skip(1)).enumerate() {
        let c: Vec<_> = row.split(',').collect();
        assert_eq!(f.instrument_id, BTC);
        assert_eq!(f.instrument_id, c[2]);
        assert_eq!(f.side.to_string().to_uppercase(), c[3]);
        assert_eq!(f.last_qty, c[5].parse::<Decimal>().unwrap());
        assert_eq!(f.last_px, c[6].parse::<Decimal>().unwrap());
        assert_eq!(f.commission, c[7].parse::<Decimal>().unwrap());
        assert_eq!(f.last_qty, Decimal::new(if i == 0 { 2 } else { 1 }, 2));
        assert_eq!(f.last_px, Decimal::from([50001, 49790, 50310][i]));
    }
    assert_eq!(paper(root, "query positions"), json!([]));
    assert_eq!(paper(root, "query orders"), json!([]));
    let account: AccountSummary = serde_json::from_value(paper(root, "query balance")).unwrap();
    let summary = &report["summary"];
    assert_eq!(amount(&summary["funding_cashflow"]), Decimal::new(-51, 2));
    assert_eq!(complete["funding"].as_array().unwrap().len(), 1);
    let settlements: Vec<_> = report["ledger"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["event"] == "Funding")
        .collect();
    assert_eq!(settlements.len(), 1);
    assert_eq!(settlements[0]["time_ns"], H * 1_000_000);
    assert_eq!(settlements[0]["instrument"], BTC);
    assert_eq!(complete["funding"][0]["settlement"]["event_ms"], H);
    assert_eq!(
        amount(&complete["funding"][0]["cashflow"]),
        amount(&summary["funding_cashflow"])
    );
    assert_eq!(account.balances[0].currency, "USDC");
    assert_eq!(account.balances[0].total, amount(&summary["final_balance"]));
    assert_eq!(account.balances[0].total, amount(&summary["final_equity"]));
    for (env, child) in [("backtest", &mut velot), ("paper", &mut velod)] {
        checked(
            process(root, "velo")
                .args(["stop", "--environment", env])
                .output()
                .unwrap(),
        );
        assert!(child.0.wait().unwrap().success());
    }
}
