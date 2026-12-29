/** Synchronous tests shared between the Velo isolate and an editor's JS runner. */
import type { StrategyModule } from "./index";

type Row = Record<string, any>;
type Options<P> = ({ instrument: string } | { roles: Record<string, string> }) & {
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
  const roles = strategy.roles ?? [];
  const ids = "instrument" in options ? [options.instrument] : roles.map(r => options.roles[r.name]);
  if (!ids.length || ids.some(id => !id) || new Set(ids).size !== ids.length ||
      Boolean(roles.length) !== ("roles" in options)) throw new Error("invalid instrument bindings");
  const session = {
    session_id: 1, instrument_table: ids,
    roles: roles.map((r,i) => [r.name,i]),
    tradable_indices: roles.length ? roles.flatMap((r,i) => r.permission === "trade" ? [i] : []) : [0],
    subscriptions: ids.map(() => ({ quote:true, trade:true, book_deltas:true, bar:true, mark_funding:true, timer_ms:null })),
  };
  const bindings = Object.fromEntries(roles.map((r,i) => [r.name, ids[i]]));
  const trades: Row[] = [], logs: string[] = [];
  const fixtures: Row = { positions:[], orders:[], ...options.fixtures };
  const books = new Map<string, Row>();
  const resolve = (s?: string) => s ? bindings[s] ?? s : ids[0];
  const interval = options.barInterval ?? "1m";
  function barType(id: string, tf: string) {
    const match = /^(\d+)([smhd])$/.exec(tf);
    if (!match) throw new Error("invalid barInterval");
    const unit = ({s:"SECOND",m:"MINUTE",h:"HOUR",d:"DAY"} as Row)[match[2]];
    return [id,match[1],unit,"LAST","EXTERNAL"].join("-");
  }
  const bars: Row = {};
  for (const decl of Object.values(strategy.indicators ?? {}) as Row[]) {
    for (const input of [decl, ...Object.values(decl.inputs ?? {})] as Row[]) {
      if (input.timeframe) {
        const id = resolve(input.instrument);
        bars[id + "/" + input.timeframe] = barType(id, input.timeframe);
      }
    }
  }
  const startup = { session, bar_type:barType(ids[0],interval), indicator_bars:bars };
  let params: Row = {...Object.fromEntries(Object.entries(strategy.params ?? {}).map(([k,v]) => [k,v.default])), ...options.params};
  let version = 1;
  const query = (key:string, id?:string) => key === "book" ? books.get(resolve(id)) : fixtures[key];
  let invoke: (name:string, event?:any, details?:any)=>any;
  let slot: number;
  if (host) {
    const prepare = host.dispatcher({
      op_strategy_query: (raw:string) => {
        const q=JSON.parse(raw);
        return { status:"ok", data:query(q.kind,q.instrument_id) };
      },
      op_strategy_book:(i:number,depth:number) => {
        const b=books.get(ids[i]);
        return b ? {...b,bids:b.bids.slice(0,depth),asks:b.asks.slice(0,depth)} : null;
      },
      op_strategy_indicator_read:(alias:string) => host.read(slot,alias),
      op_strategy_trade_bin:(bytes:Uint8Array) => trades.push(host.trade(slot,bytes)),
    });
    const [dispatch,,,native,,schema] = prepare({default:strategy},128);
    slot=host.init(JSON.stringify(startup),native,schema);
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
        if (mock && d.input===kind) latest=mock(e);
        for (const [k,input] of Object.entries(d.inputs ?? {}) as [string,Row][]) {
          if (input.type===kind && resolve(input.instrument)===e.instrument_id) latest=custom.update(k,e) ?? latest;
        }
      });
    }
    invoke=(name,event,details)=>{
      const ctx={roles:bindings,params:Object.freeze(params),paramVersion:version,indicators:reads,
        log:(s:string)=>logs.push(s),book:(id?:string)=>books.get(resolve(id)),
        query:new Proxy({}, {get:(_,k:string)=>(id?:string)=>query(k,id)}),
        trade:new Proxy({}, {get:(_,kind:string)=>(o:Row={})=>{
          if(name==="__update_params") throw new Error("read-only on_param_change");
          if(!session.tradable_indices.includes(ids.indexOf(resolve(o.instrument)))) throw new Error("unauthorized_instrument");
          trades.push({...o,kind}); return "order-"+trades.length;
        }})};
      if (name.startsWith("on_") && event) for(const f of updates) f(name.slice(3),event);
      (strategy as Row)[name==="__update_params"?"on_param_change":name]?.(ctx,event,details);
    };
  }
  const emit = (kind:string, event:Row) => {
    const instrument_id=resolve(event.instrument_id ?? event.instrument);
    if (!ids.includes(instrument_id)) throw new Error("unknown_instrument");
    const ts=event.ts_ms ?? event.ts_event ?? 0;
    const data={instrument_id,ts_event:ts,ts_init:ts,...event};
    if (host) host.market(slot,kind,JSON.stringify(data));
    if (kind==="quote") fixtures.quote=data;
    invoke("on_"+kind,data);
  };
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
    emitBar:(e:Row)=>emit("bar",{bar_type:barType(resolve(e.instrument_id ?? e.instrument),e.timeframe ?? interval),...e}),
    emitTimer:(ms:number)=>invoke("on_timer",ms),
    emitMarkFunding:(e:Row)=>invoke("on_mark_funding",e),
    emitOrderEvent:(e:Row)=>invoke("on_order_event",e),
    emitPositionEvent:(e:Row)=>invoke("on_position_event",e),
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
