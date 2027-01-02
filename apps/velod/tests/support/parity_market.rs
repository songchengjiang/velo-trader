// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Common event clock, strategy, quote rows and funding inputs for IPC and TLS parity.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};
use velo_command::test_project::write_test_strategy_project;

pub(super) const H: i64 = 1_704_085_200_000;
const PREVIOUS: i64 = H - 3_600_000;
pub(super) const FROM: i64 = H - 1500;
pub(super) const TO: i64 = H + 900;
pub(super) const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";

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

pub(super) fn fixture(root: &Path, write_book: impl Fn(&Path, &[(i64, &str, &str)])) -> Vec<Value> {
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
        write_book(&root.join(&book), &rows);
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
