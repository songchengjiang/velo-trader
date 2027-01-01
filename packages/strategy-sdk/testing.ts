// SPDX-License-Identifier: MIT OR Apache-2.0
/** Synchronous tests shared between the Velo isolate and an editor's JS runner. */
import type { LogLevel, OrderEvent, PositionEvent, StrategyModule } from "./index";

type Row = Record<string, any>;
type Options<P> = ({ instrument: string } | { roles: Record<string, string> }) & {
  logLevel?: LogLevel;
  barInterval?: string;
  params?: Partial<P>;
  fixtures?: Row;
  /** Editor-only native indicator doubles, keyed by alias. */
  mocks?: Record<string, (event: Row) => unknown>;
};

const host = (globalThis as any).__veloTestHost;
const suites: string[] = [];
export function describe(name: string, body: () => void) {
  suites.push(name);
  try { body(); } finally { suites.pop(); }
}
export function test(name: string, body: () => void) {
  const label = [...suites, name].join(" > ");
  if (host) host.register(label, body);
  else body();
}

function same(a: any, b: any): boolean {
  if (Object.is(a, b)) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object" ||
      Array.isArray(a) !== Array.isArray(b)) return false;
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length &&
    keys.every(key => Object.hasOwn(b, key) && same(a[key], b[key]));
}
export const assert = {
  ok(value: unknown, message = "expected a truthy value") { if (!value) throw new Error(message); },
  equal(a: unknown, b: unknown, message?: string) {
    if (!Object.is(a, b)) throw new Error(message ?? ("expected " + String(b) + ", received " + String(a)));
  },
  deepEqual(a: unknown, b: unknown, message?: string) {
    if (!same(a,b)) throw new Error(message ?? ("expected " + JSON.stringify(b) + ", received " + JSON.stringify(a)));
  },
  throws(body: () => void, pattern?: RegExp | string) {
    try { body(); } catch (e: any) {
      const detail = String(e.code ?? "") + " " + String(e);
      if (!pattern || (typeof pattern === "string" ? detail.includes(pattern) : pattern.test(detail))) return e;
      throw new Error("unexpected exception: " + detail);
    }
    throw new Error("expected an exception");
  },
  approxEqual(a: number, b: number, tolerance = 1e-9) {
    if (!(Math.abs(a - b) <= tolerance)) throw new Error("expected approximately " + b + ", received " + a);
  },
};

export function createTestHarness<P extends Record<string, unknown>>(strategy: StrategyModule<P>, options: Options<P>) {
  // RolePlan assigns session indices in role-name order, independent of declaration order.
  const roles = [...(strategy.roles ?? [])].sort((a,b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
  const ids = "instrument" in options ? [options.instrument] : roles.map(r => options.roles[r.name]);
  if (!ids.length || ids.some(id => !id) || new Set(ids).size !== ids.length ||
      Boolean(roles.length) !== ("roles" in options)) throw new Error("invalid instrument bindings");
  const session = {
    session_id: 1, instrument_table: ids,
    roles: roles.map((r,i) => [r.name,i]),
    tradable_indices: roles.length ? roles.flatMap((r,i) => r.permission === "trade" ? [i] : []) : [0],
    subscriptions: ids.map((_,i) => {
      const role = roles[i];
      return {
        quote: !role || role.permission === "trade" || role.inputs.includes("quote"),
        trade: !role || role.inputs.includes("trade"),
        book_deltas: !role || role.inputs.includes("book_deltas"),
        bar: !role || role.inputs.some(input => input.startsWith("bar:")),
        mark_funding: true, timer_ms: null,
      };
    }),
  };
  const bindings = Object.fromEntries(roles.map((r,i) => [r.name, ids[i]]));
  const trades: Row[] = [], logs: string[] = [];
  const fixtures: Row = { positions:[], orders:[], order:null, fills:[], ...options.fixtures };
  const quotes = new Map<string, Row>();
  const books = new Map<string, Row>();
  function resolve(selector?: string) {
    const id = selector === undefined && !roles.length ? ids[0] :
      selector && (Object.hasOwn(bindings, selector) ? bindings[selector] : selector);
    if (!id || !ids.includes(id)) throw new Error("unknown_instrument");
    return id;
  }
  const interval = options.barInterval ?? "1m";
  function barType(id: string, tf: string) {
    const match = /^(\d+)([smhdw])$/.exec(tf);
    if (!match) throw new Error("invalid barInterval");
    const unit = ({s:"SECOND",m:"MINUTE",h:"HOUR",d:"DAY",w:"WEEK"} as Row)[match[2]];
    return [id,match[1],unit,"LAST","EXTERNAL"].join("-");
  }
  const bars: Record<string,string> = {};
  const roleBars = new Map<string,string>();
  if (roles.length) {
    for (const role of roles) {
      const id = bindings[role.name];
      for (const input of role.inputs) {
        if (!input.startsWith("bar:")) continue;
        const tf = input.slice(4);
        const type = barType(id, tf);
        bars[id + "/" + tf] = type;
        roleBars.set(type,id);
      }
    }
  } else {
    for (const decl of Object.values(strategy.indicators ?? {}) as Row[]) {
      for (const input of [decl, ...Object.values(decl.inputs ?? {})] as Row[]) {
        if (input.timeframe) {
          const id = resolve(input.instrument);
          bars[id + "/" + input.timeframe] = barType(id, input.timeframe);
        }
      }
    }
  }
  const startup = { session, bar_type:roles.length ? null : barType(ids[0],interval), indicator_bars:bars };
  let params: Row = {...Object.fromEntries(Object.entries(strategy.params ?? {}).map(([k,v]) => [k,v.default])), ...options.params};
  let version = 1;
  function book(selector?:string, depth=20) {
    if (!Number.isSafeInteger(depth) || depth < 1 || depth > 100) throw new Error("invalid book depth");
    const b = books.get(resolve(selector));
    return b ? {...b, bids:b.bids.slice(0,depth), asks:b.asks.slice(0,depth)} : null;
  }
  function query(key:string, selector?:string, depth?:number) {
    if (key === "book") {
      const snapshot = book(selector,depth);
      if (!snapshot) throw new Error("market_data_unavailable");
      return snapshot;
    }
    const fixture = fixtures[key];
    if (!["quote","instrument","funding","leverage"].includes(key)) return fixture;
    const id = resolve(selector);
    if (key === "quote" && quotes.has(id)) return {...quotes.get(id)};
    // Funding fixtures are payment history, independent of mark/rate callbacks.
    const matches = (row:Row) => {
      const target = row.instrument_id ?? row.instrument;
      return target === undefined ? !roles.length : resolve(target) === id;
    };
    if (key === "funding" && Array.isArray(fixture)) return fixture.filter(matches);
    const result = Array.isArray(fixture) ? fixture.find(matches) :
      fixture && matches(fixture) ? fixture : undefined;
    if (key === "quote" && !result) throw new Error("quote_unavailable");
    return result;
  }
  let invoke: (name:string, event?:any, details?:any)=>any;
  const minLevel = ["debug","info","warn","error"].indexOf(options.logLevel ?? "info");
  let slot: number;
  if (host) {
    const prepare = host.dispatcher({
      op_strategy_query: (raw:string) => {
        const q=JSON.parse(raw);
        return { status:"ok", data:query(q.kind,q.instrument_id,q.depth) };
      },
      op_strategy_book:(i:number,depth:number) => book(ids[i],depth),
      op_strategy_indicator_read:(alias:string) => host.read(slot,alias),
      op_strategy_trade_bin:(bytes:Uint8Array) => trades.push(host.trade(slot,bytes)),
    });
    const [dispatch,,declaration,native,,schema] = prepare({default:strategy},128,minLevel);
    slot=host.init(JSON.stringify({...startup,declaration}),native,schema);
    invoke=(name,event,details)=>{
      const lines=dispatch(name,event,details);
      for (let i=0;i<lines.length;i++) { logs.push(lines[i]); host.log(lines[i]); }
    };
  } else {
    // Pure TypeScript mode for editor breakpoints. Native indicators use explicit doubles.
    const reads:Row={}, updates:((kind:string,e:Row)=>void)[]=[];
    for (const [key,d] of Object.entries(strategy.indicators ?? {}) as [string,Row][]) {
      let latest:unknown;
      reads[key]={read:()=>latest};
      const custom=d.create?.();
      const mock=options.mocks?.[key];
      if (!custom && !mock) throw new Error("missing native indicator mock for " + key);
      updates.push((kind,e)=>{
        const matches = (input:Row) => resolve(input.instrument)===e.instrument_id &&
          (kind!=="bar" || barType(e.instrument_id,input.timeframe ?? interval)===e.bar_type);
        if (mock && d.input===kind && matches(d)) latest=mock(e);
        for (const [k,input] of Object.entries(d.inputs ?? {}) as [string,Row][]) {
          if (input.type===kind && matches(input)) latest=custom.update(k,e) ?? latest;
        }
      });
    }
    invoke=(name,event,details)=>{
      let count = 0;
      const write = (level:number) => (s:string) => {
        if (level < minLevel || count >= 16) return;
        if (typeof s !== "string") throw new TypeError("ctx.log requires a string");
        logs.push(s.slice(0,512).replace(/[\x00-\x1f\x7f-\x9f]/g,""));
        count++;
      };
      const info = write(1);
      const log = Object.freeze(Object.assign(info,{debug:write(0),info,warn:write(2),error:write(3)}));
      const ctx={roles:bindings,params:Object.freeze(params),paramVersion:version,indicators:reads,
        log,book,
        query:new Proxy({}, {get:(_,k:string)=>(id?:string | Row,depth?:number)=>
          query(k,typeof id==="object" ? id.instrument : id,depth)}),
        trade:new Proxy({}, {get:(_,kind:string)=>(o:Row={})=>{
          if(name==="__update_params") throw new Error("read-only on_param_change");
          if(!session.tradable_indices.includes(ids.indexOf(resolve(o.instrument)))) throw new Error("unauthorized_instrument");
          trades.push({...o,kind}); return "order-"+trades.length;
        }})};
      if (name.startsWith("on_") && event) for(const f of updates) f(name.slice(3),event);
      if (name==="on_bar" && startup.bar_type && event.bar_type!==startup.bar_type) return;
      (strategy as Row)[name==="__update_params"?"on_param_change":name]?.(ctx,event,details);
    };
  }
  const emit = (kind:"quote" | "trade" | "bar" | "book_deltas", event:Row) => {
    const instrument_id=resolve(event.instrument_id ?? event.instrument);
    const sub = session.subscriptions[ids.indexOf(instrument_id)];
    if (!sub[kind]) return;
    if (roles.length && kind==="bar" && roleBars.get(event.bar_type)!==instrument_id) return;
    const ts=event.ts_ms ?? event.ts_event ?? 0;
    const data={ts_event:ts,ts_init:ts,...event,instrument_id};
    if (host) host.market(slot,kind,JSON.stringify(data));
    if (kind==="quote") quotes.set(instrument_id,{
      instrument_id, ts_event_ms:ts,
      bid_price:String(event.bid_price), ask_price:String(event.ask_price),
      bid_size:String(event.bid_size), ask_size:String(event.ask_size),
    });
    invoke("on_"+kind,data);
  };
  function execution(event: Partial<OrderEvent> | Partial<PositionEvent>) {
    return { ...event, instrument_id:resolve(event.instrument_id), ts_event:event.ts_event ?? 0 };
  }
  return {
    trades,logs,
    get params(){return {...params};},
    start(){
      if(host) params=host.params(slot,JSON.stringify(params));
      invoke("on_start",undefined,{...startup,params,param_version:version});
    },
    setBook(book:Row){const id=resolve(book.instrument_id ?? book.instrument);books.set(id,{...book,instrument_id:id});},
    emitQuote:(e:Row)=>emit("quote",{bid_size:1,ask_size:1,...e}),
    emitTrade:(e:Row)=>emit("trade",{aggressor_side:"NO_AGGRESSOR",trade_id:"1",...e}),
    emitBookDeltas:(e:Row)=>emit("book_deltas",e),
    emitBar:(e:Row)=>{
      const timeframe = e.timeframe ?? interval;
      const bar_type = e.bar_type ?? barType(resolve(e.instrument_id ?? e.instrument),timeframe);
      emit("bar",{...e,type:"Bar",timeframe,bar_type});
    },
    emitTimer:(ms:number)=>invoke("on_timer",ms),
    emitMarkFunding:(e:Row)=>invoke("on_mark_funding",{...e,instrument_id:resolve(e.instrument_id ?? e.instrument)}),
    emitOrderEvent:(e:Partial<OrderEvent>)=>invoke("on_order_event",execution(e)),
    emitPositionEvent:(e:Partial<PositionEvent>)=>invoke("on_position_event",execution(e)),
    updateParams(patch:Partial<P>){
      let next={...params,...patch};
      if(host) next=host.params(slot,JSON.stringify(next));
      invoke("__update_params",next,version+1);
      if(host) invoke("__commit_params");
      params=next; version++;
    },
    stop(){invoke("on_stop");},
  };
}
