const __velo_registry = (() => {
  const modules = Object.create(null);
  const records = new Map();
  function register(id, cjs, init, ns = Object.create(null)) {
    const m = {
      id, ns, init, external: !init, cjs: cjs ? {exports: {}} : null,
      stars: [], named: new Map(), requested: new Set(),
      starSources: [], explicit: new Map(), locals: new Map(), bindings: new Map()
    };
    modules[id] = m;
    records.set(ns, m);
    if (init) Object.defineProperty(ns, Symbol.toStringTag, {value: "Module"});
    else for (const key of Object.keys(ns)) m.bindings.set(key, () => ns[key]);
  }
  function local(ns, key, name, get) {
    const m = records.get(ns);
    if (!m.locals.has(name)) m.locals.set(name, get);
    m.explicit.set(key, null);
    m.bindings.set(key, m.locals.get(name));
  }
  // Only namespace imports need exotic reflection. Named imports continue
  // to use the original getters directly. V8 reads the live value (and
  // checks the TDZ) even when Object.keys asks for a property descriptor.
  function namespace(ns) {
    const m = records.get(ns);
    if (m.external) return ns;
    if (m.view) return m.view;
    m.keys = Object.create(null);
    Object.defineProperty(m.keys, Symbol.toStringTag, {value: "Module"});
    m.view = new Proxy(m.keys, {
      get(_, key) { return ns[key]; },
      getOwnPropertyDescriptor(target, key) {
        const d = Object.getOwnPropertyDescriptor(target, key);
        if (d?.writable) d.value = ns[key];
        return d;
      },
      set() { return false; },
      defineProperty(target, key, d) {
        if (typeof key === "symbol") return Reflect.defineProperty(target, key, d);
        return key in target && !d.configurable && d.enumerable !== false &&
          d.writable !== false && !("get" in d || "set" in d) &&
          (!("value" in d) || Object.is(d.value, ns[key]));
      }
    });
    return m.view;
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
  function fromCjs(module, name) {
    const seen = new Map(), stack = [[module, name]];
    while (stack.length) {
      const [m, key] = stack.pop();
      if (m.cjs) return true;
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
    return false;
  }
  // Propagate the original getter, never its value. A binding changes at
  // most twice (absent -> unique -> ambiguous), even around a cycle.
  function link(sources) {
    const queue = [], changed = new Set();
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
      if (!m.external) changed.add(m);
      if (key !== "default") for (const dest of m.stars) {
        if (!dest.explicit.has(key)) bind(dest, key, get);
      }
      for (const [dest, alias] of m.named.get(key) ?? []) bind(dest, alias, get);
    }
    // Finish propagation before publishing any keys. CJS can add names
    // later, so rebuild affected namespaces in UTF-16 order, in place.
    for (const m of changed) {
      for (const key of Object.keys(m.ns)) {
        delete m.ns[key];
        if (m.keys) delete m.keys[key];
      }
      for (const key of [...m.bindings.keys()].sort()) {
        const get = m.bindings.get(key);
        if (!get) continue;
        Object.defineProperty(m.ns, key, {enumerable:true, configurable:true, get});
        if (m.keys) m.keys[key] = undefined;
      }
    }
  }
  function load(id) {
    const m = modules[id];
    if (m.init) {
      const run = m.init;
      m.init = null;
      if (m.cjs) run.call(m.cjs.exports, m.cjs, m.cjs.exports, load);
      else run.next();
    }
    return m.cjs ? m.cjs.exports : m.view ?? m.ns;
  }
  function evaluate(id) {
    const m = modules[id];
    load(id);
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
    const api = {modules, local, namespace, forward, evaluate,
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
      if (!m.bindings.has(key) && !fromCjs(m, key)) {
        throw new SyntaxError("Missing export " + key + " in " + m.id);
      }
    }
    // Only CJS and its re-exporters can still acquire keys during evaluation.
    const late = new Set();
    for (const m of records.values()) if (m.cjs) late.add(m);
    for (const m of late) {
      for (const dest of m.stars) late.add(dest);
      for (const edges of m.named.values()) for (const [dest] of edges) late.add(dest);
    }
    for (const m of records.values()) if (m.keys && !late.has(m)) Object.seal(m.keys);
    const result = evaluate(id);
    for (const m of late) if (m.keys) Object.seal(m.keys);
    return result;
  }
  return {register, start};
})();
