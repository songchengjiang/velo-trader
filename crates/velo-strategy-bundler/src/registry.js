const __velo_modules = Object.create(null);
function __velo_export(ns, key, get) {
  Object.defineProperty(ns, key, {enumerable:true, get});
}
function __velo_star(ns, dep) {
  for (const key of Object.keys(dep)) {
    if (key !== "default" && !Object.hasOwn(ns,key)) __velo_export(ns,key,()=>dep[key]);
  }
}
function __velo_register(id, cjs, init) {
  const ns = Object.create(null);
  __velo_modules[id] = {ns, cjs, init, exports:cjs ? {} : ns};
}
function __velo_require(id) {
  const m = __velo_modules[id];
  if (m.init) {
    const run = m.init;
    m.init = null;
    run.call(m.cjs ? m.exports : undefined, m, m.exports);
  }
  return m.exports;
}
function __velo_interop_cjs(m) {
  if (!Object.hasOwn(m.ns, "default")) {
    __velo_export(m.ns,"default",()=>m.exports?.__esModule ? m.exports.default : m.exports);
    if (m.exports != null) __velo_star(m.ns,m.exports);
  }
  return m.ns;
}
function __velo_import(id) {
  const m = __velo_modules[id];
  __velo_require(id);
  return m.cjs ? __velo_interop_cjs(m) : m.ns;
}
