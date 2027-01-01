// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use oxc_resolver::{
    ResolveOptions, Resolver, TsconfigDiscovery, TsconfigOptions, TsconfigReferences,
};
use oxc_sourcemap::ConcatSourceMapBuilder;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
};

const EXTENSIONS: [&str; 6] = [".ts", ".mts", ".js", ".mjs", ".cjs", ".json"];

struct Graph<'a> {
    project: &'a Project<'a>,
    root: PathBuf,
    resolver: Resolver,
    files: BTreeMap<PathBuf, String>,
    pending: Vec<(PathBuf, String)>,
    packages: BTreeMap<(String, String), BTreeSet<String>>,
}

fn posix(path: &Path) -> Result<String, String> {
    Ok(path
        .to_str()
        .ok_or("expected a UTF-8 path")?
        .replace('\\', "/"))
}

impl Graph<'_> {
    fn enqueue(&mut self, path: &Path, chain: &str) -> Result<String, String> {
        let path = path
            .canonicalize()
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let rel = path.strip_prefix(&self.root).map_err(|_| {
            format!(
                "ERR_SANDBOX_FORBIDDEN_IMPORT: outside project: {}",
                path.display()
            )
        })?;
        if !path.is_file() {
            return Err(format!("expected regular module: {}", path.display()));
        }
        if let Some(id) = self.files.get(&path) {
            return Ok(id.clone());
        }
        let relative = posix(rel)?;
        let ext = path
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        if !EXTENSIONS.iter().any(|e| e[1..] == *ext) {
            let code =
                audit::specifier(&relative, false, false).unwrap_or("ERR_SANDBOX_FORBIDDEN_IMPORT");
            return Err(format!(
                "{code}: unsupported asset {relative}, use a pure JS module"
            ));
        }
        let mut id = relative.clone();
        if let Some((_, tail)) = format!("/{relative}").rsplit_once("/node_modules/") {
            let count = if tail.starts_with('@') { 2 } else { 1 };
            let package = tail.split('/').take(count).collect::<Vec<_>>().join("/");
            let file = tail
                .get(package.len() + 1..)
                .ok_or("invalid package path")?;
            let dir = path
                .ancestors()
                .nth(file.split('/').count())
                .ok_or("missing package parent")?;
            let package_json = dir.join("package.json");
            let mut version = "unknown".to_owned();
            if package_json.is_file() {
                let data = read(&self.root, &package_json)?;
                let meta: serde_json::Value =
                    serde_json::from_str(&data).map_err(|e| e.to_string())?;
                if let Some(v) = meta["version"].as_str() {
                    version = v.into()
                }
            }
            id = format!("npm:{package}@{version}/{file}");
            self.packages
                .entry((package, version))
                .or_default()
                .insert(file.into());
        }
        if self.files.values().any(|v| v == &id) {
            return Err(format!("ambiguous module id: {id}"));
        }
        self.pending.push((
            path.clone(),
            if chain.is_empty() {
                id.clone()
            } else {
                format!("{chain} -> {id}")
            },
        ));
        self.files.insert(path, id.clone());
        Ok(id)
    }

    fn resolve(&mut self, from: &Path, chain: &str, s: &str) -> Result<String, String> {
        if let Some(code) = audit::specifier(s, self.project.test_mode, false) {
            return Err(format!("{code}: {s}"));
        }
        if s == SDK_IMPORT || s == TESTING {
            return Ok(s.into());
        }
        if let Some(name) = s.strip_prefix("@velo/indicators/") {
            if !(1..=64).contains(&name.len())
                || !name.as_bytes()[0].is_ascii_lowercase()
                || !name.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-')
                })
            {
                return Err(format!(
                    "ERR_SANDBOX_FORBIDDEN_IMPORT: invalid indicator {name}"
                ));
            }
            return self.enqueue(
                &self
                    .root
                    .join(self.project.indicators_dir)
                    .join(format!("{name}.ts")),
                chain,
            );
        }
        let resolved = self
            .resolver
            .resolve(from.parent().unwrap(), s)
            .map_err(|e| format!("ERR_SANDBOX_FORBIDDEN_IMPORT: {s}: {e}"))?;
        self.enqueue(resolved.path(), chain)
    }
}

fn read(root: &Path, path: &Path) -> Result<String, String> {
    let path = path.canonicalize().map_err(|e| e.to_string())?;
    if !path.starts_with(root) {
        return Err("module outside project".into());
    }
    fs::read_to_string(path)
        .map(|s| s.trim_start_matches('\u{feff}').replace("\r\n", "\n"))
        .map_err(|e| e.to_string())
}

fn graph<'a>(project: &'a Project<'a>) -> Result<Graph<'a>, String> {
    let root = project.root.canonicalize().map_err(|e| e.to_string())?;
    let config_file = root.join("tsconfig.json");
    let resolver = Resolver::new(ResolveOptions {
        cwd: Some(root.clone()),
        node_path: false,
        builtin_modules: true,
        condition_names: ["velo", "import", "module", "default"]
            .map(String::from)
            .into(),
        main_fields: ["module", "main"].map(String::from).into(),
        extensions: EXTENSIONS.map(String::from).into(),
        tsconfig: config_file
            .is_file()
            .then_some(TsconfigDiscovery::Manual(TsconfigOptions {
                config_file,
                references: TsconfigReferences::Disabled,
            })),
        ..Default::default()
    });
    Ok(Graph {
        root,
        resolver,
        project,
        files: BTreeMap::new(),
        pending: Vec::new(),
        packages: BTreeMap::new(),
    })
}

/// Re-resolve every recorded import, including package conditions, path aliases
/// and symlinks. A content hit skips TypeScript transformation and linking.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Inputs {
    entry: String,
    files: BTreeMap<String, (String, BTreeMap<String, String>)>,
}
impl Inputs {
    pub fn matches(&self, project: &Project) -> Result<bool, String> {
        let mut g = graph(project)?;
        if g.enqueue(&project.root.join(project.entry), "")? != self.entry {
            return Ok(false);
        }
        while let Some((path, chain)) = g.pending.pop() {
            let id = &g.files[&path];
            let Some((digest, imports)) = self.files.get(id) else {
                return Ok(false);
            };
            if *digest != sha256(read(&g.root, &path)?.as_bytes()) {
                return Ok(false);
            }
            for (specifier, expected) in imports {
                if g.resolve(&path, &chain, specifier)? != *expected {
                    return Ok(false);
                }
            }
        }
        Ok(g.files.len() == self.files.len())
    }
}

pub fn build(project: &Project) -> Result<Artifact, String> {
    let mut graph = graph(project)?;
    let entry = graph.enqueue(&project.root.join(project.entry), "")?;
    let mut inputs = Inputs {
        entry: entry.clone(),
        ..Default::default()
    };
    let mut globals = link::Names::default();
    let mut modules = BTreeMap::new();
    let mut edges = BTreeMap::new();
    let mut warnings = Vec::new();
    let mut fingerprints = BTreeMap::new();
    while let Some((path, chain)) = graph.pending.pop() {
        let id = graph.files[&path].clone();
        let source = read(&graph.root, &path).map_err(|e| format!("{chain}: {e}"))?;
        fingerprints.insert(id.clone(), sha256(source.as_bytes()));
        let mut imports = BTreeMap::new();
        let mut deps = Vec::new();
        let module = link::compile(&id, &source, project, &mut globals, |s| {
            let target = graph.resolve(&path, &chain, s)?;
            imports.insert(s.to_owned(), target.clone());
            if target != SDK_IMPORT && target != TESTING {
                deps.push(target.clone());
            }
            Ok(target)
        })
        .map_err(|e| format!("{e}\nimport chain: {chain}"))?;
        warnings.extend(module.warnings.iter().cloned());
        inputs
            .files
            .insert(id.clone(), (fingerprints[&id].clone(), imports));
        edges.insert(id.clone(), deps);
        modules.insert(id, module);
    }
    let name = project.name;
    let bundle_file = format!("{name}.velo.mjs");
    let header = Header {
        schema: 1,
        name: name.into(),
        tier: project.tier,
        sdk_version: project.sdk_version.into(),
        source_tree_sha256: sha256(&serde_json::to_vec(&fingerprints).unwrap()),
        sourcemap: project.sourcemap.then(|| format!("{bundle_file}.map")),
    };
    let p = globals.prefix();
    let mut code = format!(
        "{HEADER}{}\nimport * as {p}sdk from \"{SDK_IMPORT}\";\n",
        serde_json::to_string(&header).unwrap()
    );
    if project.test_mode {
        code.push_str(&format!("import * as {p}testing from \"{TESTING}\";\n"))
    }
    // The file header applies to the registry source, not the whole user
    // strategy. Keep the emitted bytes and source-map offsets stable.
    let registry = include_str!("registry.js").replace("\r\n", "\n");
    let registry = registry
        .strip_prefix("// SPDX-License-Identifier: MIT OR Apache-2.0\n")
        .expect("registry.js source license");
    code.push_str(&registry.replace("__velo_registry", &format!("{p}registry")));
    for (id, name) in [(SDK_IMPORT, "sdk"), (TESTING, "testing")] {
        if id == SDK_IMPORT || project.test_mode {
            code.push_str(&format!(
                "{p}registry.register({}, false, null, {p}{name});\n",
                json!(id)
            ));
        }
    }
    code.push('\n');
    let mut maps = ConcatSourceMapBuilder::default();
    let mut line = code.lines().count() as u32;
    // Stable dependency-first order. Mark on entry to break cycles, and
    // use an explicit stack so long chains never consume the Rust call stack.
    let mut visited = BTreeSet::new();
    let mut stack = vec![(&entry, false)];
    while let Some((id, emit)) = stack.pop() {
        if !emit {
            if visited.insert(id) {
                stack.push((id, true));
                stack.extend(edges[id].iter().rev().map(|dep| (dep, false)));
            }
            continue;
        }
        let module = &modules[id];
        let wrapper = format!(
            "{p}registry.register({}, {}, function{}({}) {{\n{}",
            json!(id),
            module.cjs,
            if module.cjs { "" } else { "*" },
            module.params,
            module.prefix
        );
        code.push_str(&wrapper);
        line += wrapper.lines().count() as u32;
        if let Some(map) = &module.map {
            maps.add_sourcemap(map, line)
        }
        code.push_str(&module.code);
        code.push_str("\n});\n");
        line += module.code.matches('\n').count() as u32 + 2;
        project.tier.check(code.len())?;
    }
    code.push_str(&format!(
        "export default {p}registry.start({}).default;\n",
        json!(entry)
    ));
    project.tier.check(code.len())?;
    if project.tier == Tier::Standard && code.len() > 512 * 1024 {
        warnings.push("standard bundle exceeds 512 KiB".into())
    }
    if !project.test_mode {
        audit_bundle(code.as_bytes())?;
    }
    let map = project.sourcemap.then(|| {
        let mut map = maps.into_sourcemap();
        map.set_source_contents(Vec::new());
        // The registry and wrappers add unmapped lines. OXC 6.1.1's
        // to_json_string underestimates sparse concatenated maps. Use its
        // structured VLQ output and serialize just the public v3 fields.
        let data = map.to_json();
        json!({
            "version": data.version,
            "file": bundle_file,
            "sources": data.sources,
            "names": data.names,
            "mappings": data.mappings,
        })
        .to_string()
    });
    if map.as_ref().is_some_and(|m| m.len() > MAX_MAP_BYTES) {
        return Err("SourceMap exceeds 8 MiB".into());
    }
    let dependencies: Vec<_> = graph
        .packages
        .into_iter()
        .map(|((name, version), files)| json!({"name":name,"version":version,"files":files}))
        .collect();
    let meta = json!({
        "schema_version":1,"name":name,"version":project.version,"bundler_version":env!("CARGO_PKG_VERSION"),
        "sdk_version":project.sdk_version,"tier":header.tier,"bundle_file":bundle_file,
        "bundle_bytes":code.len(),"bundle_sha256":sha256(code.as_bytes()),"source_tree_sha256":header.source_tree_sha256,
        "sourcemap_file":header.sourcemap,"sourcemap_sha256":map.as_ref().map(|m|sha256(m.as_bytes())),
        "module_count":modules.len(),"dependencies":dependencies,"sandbox_audit":{"passed":true,"warnings":warnings}
    });
    Ok(Artifact {
        inputs,
        code,
        map,
        meta,
        warnings,
    })
}
