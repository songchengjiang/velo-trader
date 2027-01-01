// SPDX-License-Identifier: MIT OR Apache-2.0
const __velo_registry = (() => {
  const modules = Object.create(null);
  const records = new Map();
  function record(id, ns = Object.create(null)) {
    const m = {
      id, ns, requests: [], imports: [], views: [], stars: [], users: [],
      forwards: new Map(), locals: new Map(), cells: new Map(),
      // A cycle can expose a namespace before its importing factory resumes.
      // Cache only a complete, sealed view. Named reads use ns directly.
      get view() {
        const value = this.external ? ns : namespace(this);
        Object.defineProperty(this, "view", {value});
        return value;
      }
    };
    records.set(ns, m);
    return m;
  }
  function register(id, cjs, init, ns) {
    const m = modules[id] = record(id, ns);
    m.init = init;
    m.external = !init;
    if (cjs) m.cjs = {exports: {}};
    if (!init) for (const key of Object.keys(ns)) m.cells.set(key, () => ns[key]);
  }
  // Attributed JSON imports share the parsed value with require(), but
  // expose only default. A synthetic module's cell starts as undefined.
  function json(ns) {
    const m = records.get(ns);
    if (!m.json) {
      m.json = record(m.id).ns;
      local(m.json, "default", "default", () => m.init ? undefined : m.cjs.exports);
    }
    return m.json;
  }
  // A cell is the original getter, never a snapshot. Both ResolveExport
  // and FetchStarExports consult and populate the same module export table.
  function bind(m, key, get) {
    m.cells.set(key, get);
    Object.defineProperty(m.ns, key, {get});
  }
  function local(ns, key, name, get) {
    const m = records.get(ns);
    if (!m.locals.has(name)) m.locals.set(name, get);
    bind(m, key, m.locals.get(name));
  }
  function forward(ns, key, dep, name) {
    const m = records.get(ns), source = records.get(dep);
    m.forwards.set(key, [source, name]);
    source.users.push(m);
  }
  // Resolve one named request. A repeated (module, name) contributes
  // nothing through a star, but is an error through an explicit alias.
  // Cache successful subpaths before visiting the next sibling.
  function resolve(root, name) {
    if (root.cells.has(name)) return;
    const seen = new Map(), stack = [];
    function visit(m, key, required) {
      const get = m.cells.get(key);
      const frame = {m, key, required, get, next: 0};
      stack.push(frame);
      if (get) return;
      if (m.cjs && !m.cells.has("default")) {
        frame.pending = m;
        return;
      }
      if (!seen.has(m)) seen.set(m, new Set());
      if (seen.get(m).has(key)) return;
      seen.get(m).add(key);
      const alias = m.forwards.get(key);
      if (alias) frame.alias = alias;
      else if (key !== "default") frame.stars = m.stars;
    }
    visit(root, name, true);
    while (stack.length) {
      const frame = stack.at(-1);
      const {m, key, alias, stars, get, pending} = frame;
      if (alias && !frame.next) {
        frame.next++;
        visit(alias[0], alias[1], true);
        continue;
      }
      if (stars && frame.next < stars.length) {
        visit(stars[frame.next++], key, false);
        continue;
      }
      if (!pending) {
        if (!get && frame.required) throw new SyntaxError("Missing export " + key + " in " + m.id);
        if (get && !m.cells.has(key)) bind(m, key, get);
      }
      stack.pop();
      if (!stack.length) return pending;
      const parent = stack.at(-1);
      if (pending) parent.pending ??= pending;
      if (get) {
        if (parent.get && parent.get !== get) throw new SyntaxError("Ambiguous export " + key);
        parent.get = get;
      }
    }
  }
  // Only an unresolved path to a dynamic CJS export can delay a check.
  function check(m, key) {
    const pending = resolve(m, key);
    if (pending) (pending.waiting ??= []).push([m, key]);
  }
  // Namespace enumeration drops conflicts at each immediate star source.
  // Keep the merge private until every child has returned. Back edges can
  // observe earlier resolutions but cannot observe this pending merge.
  function collect(root) {
    const seen = new Set(), stack = [];
    function visit(m) {
      if (seen.has(m) || m.complete) return;
      seen.add(m);
      if (m.cjs) evaluate(m.id);
      for (const key of m.forwards.keys()) {
        // An early namespace read may need the keys before normal CJS
        // evaluation. Its factory may itself re-enter this namespace.
        let pending;
        while ((pending = resolve(m, key))) evaluate(pending.id);
      }
      if (!m.complete && m.stars.length) stack.push({m, next: 0, merge: new Map()});
    }
    visit(root);
    while (stack.length) {
      const frame = stack.at(-1);
      const {m, merge, next} = frame;
      if (next) {
        for (const [key, get] of m.stars[next - 1].cells) {
          if (key === "default" || m.cells.has(key)) continue;
          merge.set(key, merge.has(key) && merge.get(key) !== get ? null : get);
        }
      }
      if (next < m.stars.length) visit(m.stars[frame.next++]);
      else {
        for (const [key, get] of merge) if (get && !m.cells.has(key)) bind(m, key, get);
        stack.pop();
      }
    }
    return root.cells;
  }
  function namespace(m) {
    const cells = collect(m);
    // A CJS factory can require this same ESM while resolving its keys.
    if (m.complete) return m.view;
    const target = Object.create(null);
    Object.defineProperty(target, Symbol.toStringTag, {value: "Module"});
    for (const key of [...cells.keys()].sort()) target[key] = cells.get(key);
    // Real non-configurable, writable slots allow live values in both
    // traps. The target itself enforces deletion, prototype, enumeration
    // and extensibility invariants, even at the very first observation.
    Object.seal(target);
    const view = new Proxy(target, {
      get(target, key) {
        return typeof key === "symbol" ? target[key] : target[key]?.();
      },
      getOwnPropertyDescriptor(target, key) {
        const d = Object.getOwnPropertyDescriptor(target, key);
        if (d?.writable) d.value = d.value();
        return d;
      },
      set() { return false; },
      defineProperty(target, key, d) {
        if (typeof key === "symbol") return Reflect.defineProperty(target, key, d);
        if (!(key in target)) return false;
        const value = target[key]();
        return !d.configurable && d.enumerable !== false &&
          d.writable !== false && !("get" in d || "set" in d) &&
          (!("value" in d) || Object.is(d.value, value));
      }
    });
    m.complete = true;
    return view;
  }
  function load(id) {
    const m = modules[id];
    execute(m);
    return m.cjs ? m.cjs.exports : m.view;
  }
  function execute(m) {
    if (m.init) {
      const run = m.init;
      m.init = null;
      if (m.cjs) run.call(m.cjs.exports, m.cjs, m.cjs.exports, load);
      else run.next();
    }
  }
  function evaluate(id) {
    const m = modules[id];
    execute(m);
    if (m.cjs && !m.cells.has("default")) {
      local(m.ns, "default", "default", () => m.cjs.exports?.__esModule ? m.cjs.exports.default : m.cjs.exports);
      if (m.cjs.exports != null) for (const key of Object.keys(m.cjs.exports)) {
        if (key !== "default") local(m.ns, key, key, () => m.cjs.exports[key]);
      }
      for (const [source, key] of m.waiting ?? []) check(source, key);
    }
    return m.ns;
  }
  // FinishInstantiate resolves imports on DFS return. Namespace requests
  // run only when the entire strongly connected component is linked, in
  // reverse discovery order. Registration order is not a substitute.
  function link(entry, late) {
    let index = 0;
    const active = [], stack = [];
    function visit(m) {
      m.low = m.index = index++;
      m.active = true;
      active.push(m);
      stack.push({m, next: 0});
    }
    for (const root of [entry, ...records.values()]) {
      // require() can also reach ESM outside the entry's static graph.
      if (root.index !== undefined) continue;
      visit(root);
      while (stack.length) {
        const frame = stack.at(-1), m = frame.m;
        if (frame.next < m.requests.length) {
          const dep = m.requests[frame.next++];
          if (dep.index === undefined) visit(dep);
          else if (dep.active) m.low = Math.min(m.low, dep.low);
          continue;
        }
        for (const [source, name] of m.imports) check(source, name);
        for (const key of m.forwards.keys()) check(m, key);
        stack.pop();
        if (m.low === m.index) {
          let member;
          do {
            member = active.pop();
            member.active = false;
            for (const source of member.views) if (!late.has(source)) void source.view;
          } while (member !== m);
        } else {
          const parent = stack.at(-1).m;
          parent.low = Math.min(parent.low, m.low);
        }
      }
    }
  }
  function start(id) {
    const api = {modules, local, json, forward, evaluate,
      request(ns, dep) {
        records.get(ns).requests.push(records.get(dep));
        return dep;
      },
      record(ns, dep) {
        const source = records.get(dep);
        records.get(ns).views.push(source);
        return source;
      },
      defaultName(fn) { Object.defineProperty(fn, "name", {value: "default", configurable: true}); },
      star(ns, dep) {
        const m = records.get(ns), source = records.get(dep);
        m.stars.push(source);
        source.users.push(m);
      },
      check(ns, dep, name) { records.get(ns).imports.push([records.get(dep), name]); }
    };
    // Suspend factories after declaration instantiation. No module body
    // may run until even unused imports and indirect exports are checked.
    const late = new Set();
    for (const m of records.values()) {
      if (m.cjs) late.add(m);
      else if (m.init) {
        const factory = m.init;
        m.init = factory(api, m.ns, load);
        m.init.next();
      }
    }
    for (const m of late) for (const dest of m.users) late.add(dest);
    link(modules[id], late);
    return evaluate(id);
  }
  return {register, start};
})();
