const __velo_registry = (() => {
  const modules = Object.create(null);
  const records = new Map();
  function record(id, ns = Object.create(null)) {
    const m = {
      id, ns, stars: [], named: new Map(), requested: new Set(),
      starSources: [], explicit: new Map(), locals: new Map(), bindings: new Map(),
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
    if (!init) for (const key of Object.keys(ns)) m.bindings.set(key, () => ns[key]);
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
  function local(ns, key, name, get) {
    const m = records.get(ns);
    if (!m.locals.has(name)) m.locals.set(name, get);
    m.explicit.set(key, null);
    m.bindings.set(key, m.locals.get(name));
  }
  // V8 collects only the surviving exports of each immediate star source.
  // An ambiguous key disappears at that level. Named linking below must
  // still reject a request that reaches the conflict. Visit in depth-first
  // order, exposing only already resolved cells along back edges.
  function collect(root) {
    const seen = new Set(), stack = [[root, false]];
    while (stack.length) {
      const [m, finish] = stack.pop();
      if (finish) {
        const stars = new Map();
        for (const dep of m.starSources) for (const [key, get] of dep.cells) {
          if (key === "default" || m.cells.has(key) || m.explicit.has(key)) continue;
          stars.set(key, stars.has(key) && stars.get(key) !== get ? null : get);
        }
        // Preserve cells resolved on earlier visits through other namespace
        // imports. A back edge can see them, but not this pending merge.
        for (const [key, get] of stars) if (get) m.cells.set(key, get);
        continue;
      }
      if (seen.has(m) || m.complete) continue;
      seen.add(m);
      if (!m.cells) {
        // A cyclic early read may precede the CJS factory that supplies keys.
        if (m.cjs) evaluate(m.id);
        for (const key of m.explicit.keys()) {
          if (!m.bindings.has(key)) {
            for (const source of cjsSources(m, key)) evaluate(source.id);
          }
        }
        if (m.complete) continue;
        if (!m.starSources.length) {
          m.cells = m.bindings;
          continue;
        }
        m.cells = new Map();
        for (const key of m.explicit.keys()) {
          const get = m.bindings.get(key);
          if (get) m.cells.set(key, get);
        }
      }
      stack.push([m, true]);
      for (let i = m.starSources.length - 1; i >= 0; i--) {
        stack.push([m.starSources[i], false]);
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
  function forward(ns, key, dep, name) {
    const m = records.get(ns), source = records.get(dep);
    m.explicit.set(key, [source, name]);
    if (!source.named.has(name)) source.named.set(name, []);
    source.named.get(name).push([m, key]);
    source.requested.add(name);
  }
  // Only defer a missing name if this exact request can reach CJS. A
  // different CJS export cannot supply a shadowed name or a star default.
  function* cjsSources(module, name) {
    const seen = new Map(), stack = [[module, name]];
    while (stack.length) {
      const [m, key] = stack.pop();
      if (m.cjs) { yield m; continue; }
      if (!seen.has(m)) seen.set(m, new Set());
      if (seen.get(m).has(key)) continue;
      seen.get(m).add(key);
      if (m.explicit.has(key)) {
        const source = m.explicit.get(key);
        if (source) stack.push(source);
      } else if (key !== "default") {
        for (const source of m.starSources) stack.push([source, key]);
      }
    }
  }
  // Propagate the original getter, never its value. A binding changes at
  // most twice (absent -> unique -> ambiguous), even around a cycle.
  function link(sources) {
    const queue = [];
    function bind(m, key, get) {
      const previous = m.bindings.get(key);
      if (previous === get || previous === null) return;
      if ((previous || !get) && m.requested.has(key)) {
        throw new SyntaxError("Ambiguous export " + key);
      }
      m.bindings.set(key, previous ? null : get);
      queue.push([m, key]);
    }
    for (const m of sources) for (const key of m.bindings.keys()) queue.push([m, key]);
    for (const [m, key] of queue) {
      const get = m.bindings.get(key);
      if (!m.external) {
        if (get) Object.defineProperty(m.ns, key, {configurable: true, get});
        else delete m.ns[key];
      }
      if (key !== "default") for (const dest of m.stars) {
        if (!dest.explicit.has(key)) bind(dest, key, get);
      }
      for (const [dest, alias] of m.named.get(key) ?? []) bind(dest, alias, get);
    }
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
    if (m.cjs && !m.bindings.has("default")) {
      local(m.ns, "default", "default", () => m.cjs.exports?.__esModule ? m.cjs.exports.default : m.cjs.exports);
      if (m.cjs.exports != null) for (const key of Object.keys(m.cjs.exports)) {
        if (key !== "default") local(m.ns, key, key, () => m.cjs.exports[key]);
      }
      link([m]);
    }
    return m.ns;
  }
  function start(id) {
    const views = new Set();
    const api = {modules, local, json, forward, evaluate,
      record(ns) {
        const m = records.get(ns);
        views.add(m);
        return m;
      },
      defaultName(fn) { Object.defineProperty(fn, "name", {value: "default", configurable: true}); },
      star(ns, dep) {
        const m = records.get(ns), source = records.get(dep);
        source.stars.push(m);
        m.starSources.push(source);
      },
      check(dep, name) { records.get(dep).requested.add(name); }
    };
    // Suspend each ESM factory after declaration instantiation. All getters
    // now close over real function/var bindings and uninitialized lexicals.
    for (const m of records.values()) {
      if (m.cjs || !m.init) continue;
      const factory = m.init;
      m.init = factory(api, m.ns, load);
      m.init.next();
    }
    link(records.values());
    // An absent binding (including a forwarding cycle with no origin)
    // never entered the propagation queue. Validate before running bodies.
    for (const m of records.values()) for (const key of m.requested) {
      if (!m.bindings.has(key) && cjsSources(m, key).next().done) {
        throw new SyntaxError("Missing export " + key + " in " + m.id);
      }
    }
    // V8 initializes ESM namespaces in import order, even when later code
    // reads them in reverse. Only CJS-dependent shapes need to wait.
    const late = new Set();
    for (const m of records.values()) if (m.cjs) late.add(m);
    for (const m of late) {
      for (const dest of m.stars) late.add(dest);
      for (const edges of m.named.values()) for (const [dest] of edges) late.add(dest);
    }
    for (const m of views) if (!late.has(m)) void m.view;
    return evaluate(id);
  }
  return {register, start};
})();
