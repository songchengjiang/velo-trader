const __velo_registry = (() => {
  const modules = Object.create(null);
  const records = new Map();
  function register(id, cjs, init, ns = Object.create(null)) {
    const m = {
      ns, init, external: !init, cjs: cjs ? {exports: {}} : null,
      namespace: () => ns, stars: [], named: new Map(), requested: new Set(),
      explicit: new Set(), locals: new Map(), bindings: new Map()
    };
    modules[id] = m;
    records.set(ns, m);
    if (!init) for (const key of Object.keys(ns)) m.bindings.set(key, () => ns[key]);
  }
  function local(ns, key, name, get) {
    const m = records.get(ns);
    if (!m.locals.has(name)) m.locals.set(name, get);
    m.explicit.add(key);
    m.bindings.set(key, m.locals.get(name));
  }
  function namespace(ns, key, dep) {
    const m = records.get(ns);
    m.explicit.add(key);
    m.bindings.set(key, records.get(dep).namespace);
  }
  function forward(ns, key, dep, name) {
    const m = records.get(ns), source = records.get(dep);
    m.explicit.add(key);
    if (!source.named.has(name)) source.named.set(name, []);
    source.named.get(name).push([m, key]);
    source.requested.add(name);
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
        if (get) Object.defineProperty(m.ns, key, {enumerable:true, configurable:true, get});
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
    if (m.init) {
      const run = m.init;
      m.init = null;
      if (m.cjs) run.call(m.cjs.exports, m.cjs, m.cjs.exports, load);
      else run.next();
    }
    return m.cjs ? m.cjs.exports : m.ns;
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
      star(ns, dep) { records.get(dep).stars.push(records.get(ns)); },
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
    return evaluate(id);
  }
  return {register, start};
})();
