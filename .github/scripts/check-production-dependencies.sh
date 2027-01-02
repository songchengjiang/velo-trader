#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

trees=()
rules=''
collect_tree() {
  local package=$1 forbidden=$2 direct='rmp-serde' tree status first rule
  shift 2
  if [[ ${1-} == --direct ]]; then
    direct+=" $2"
    shift 2
  fi
  # Keep depth for dependency paths, and a separator for names beginning with a digit.
  tree=$(cargo tree --locked --edges normal,build -p "$package" --prefix depth --format ' {p}' --color never "$@") || {
    status=$?
    printf '::error::Cargo could not list normal dependencies for %s\n' "$package" >&2
    return "$status"
  }
  if [[ -z $tree ]]; then
    printf '::error::Empty dependency tree for %s\n' "$package" >&2
    return 1
  fi

  # Match workspace members by Cargo's package label (version and source included).
  # Send IDs as input, not awk -v arguments, to preserve Windows path backslashes.
  first=${tree%%$'\n'*}
  printf -v rule '%s\t%s\t%s\t%s\t%s\n' "$package" "$*" "$forbidden" "$direct" "${first#0 }"
  rules+="$rule"
  trees+=("$tree")
}

live_adapters='velo-venues nautilus-hyperliquid nautilus-live nautilus-network'
v8='v8 deno_core velo-ts-runtime'
removed='rusqlite smart-orders openssl openssl-sys'
network='hyper-* reqwest sockudo-ws *tungstenite'
columnar='parquet arrow-*'
thin="$removed $v8 $live_adapters $columnar nautilus-* velo-engine-core velo-backtest velo-strategy-step velo-live-core velo-venues-core velot"
shared="$removed $live_adapters velo-live-core velo-storage velo-remote velo-cloud-gateway"
collect_tree velo-cli "$thin velo-cloud-gateway"
collect_tree velo-remote "$thin velo-storage velo-cli velod velo-cloud-gateway"
collect_tree velo-cloud-gateway "$thin velo-storage velo-cli velod"
collect_tree velo-strategy-bundler "velo-cloud-gateway velo-remote $thin $network velo-storage"
collect_tree velod "velo-cloud-gateway velo-remote $removed velo-backtest $columnar nautilus-analysis"
collect_tree velot "$shared $network nautilus-analysis velod velo-cli"
collect_tree velo-venues-core "$shared $network $v8 $columnar"
collect_tree velo-engine-core "$shared nautilus-risk $v8 velo-backtest nautilus-backtest velo-venues-core $columnar"
collect_tree velo-backtest "$shared nautilus-backtest nautilus-system nautilus-risk $v8" --no-default-features
collect_tree velo-backtest "$shared nautilus-backtest nautilus-system nautilus-risk"
collect_tree velo-live-core "velo-cloud-gateway velo-remote $removed $live_adapters $v8 velo-backtest nautilus-backtest $columnar"
collect_tree velo-command "velo-cloud-gateway velo-remote $thin velo-storage"
collect_tree velo-strategy-step "$shared $v8 velo-engine-core velo-backtest $columnar"
collect_tree velo-ts-runtime "$shared $columnar"
collect_tree velo-storage "velo-cloud-gateway velo-remote $removed $live_adapters $v8 velo-backtest nautilus-* velo-live-core $columnar"
# The live adapter shares simulation types via velo-venues-core -> nautilus-backtest.
collect_tree velo-venues "velo-cloud-gateway velo-remote $removed velo-live-core $columnar" --direct "$v8 velo-backtest nautilus-backtest"

# Each invocation resolves its own features. Never union edges across roots.
for index in "${!trees[@]}"; do
  awk -v selected="$((index + 1))" -v rule_count="${#trees[@]}" '
    BEGIN {
      package_line = "^(0|[1-9][0-9]*) [[:alnum:]_-]+ v[0-9]+\\.[0-9]+\\.[0-9]+" \
                     "(-[[:alnum:].-]+)?([+][[:alnum:].-]+)?( \\([^[:cntrl:]]+\\))*$"
    }
    { sub(/\r$/, "") }
    NR <= rule_count {
      split($0, fields, "\t")
      if (NR == selected) {
        root = fields[1]
        flags = fields[2]
      }
      # The native-only restriction belongs solely to its own backtest tree.
      if (fields[2] == "") member[fields[5]] = NR
      count = split(fields[3], names, " ")
      for (i = 1; i <= count; i++) forbidden[NR, names[i]] = 1
      count = split(fields[4], names, " ")
      for (i = 1; i <= count; i++) forbidden_direct[NR, names[i]] = 1
      next
    }
    function fail(message) {
      print "::error::" message
      failed = 1
      exit 1
    }
    {
      row = NR - rule_count
      if ($0 !~ package_line) fail("Malformed dependency tree for " root " at line " row)

      depth = $1 + 0
      name = $2
      repeated = ($0 ~ / \(\*\)$/)
      if (row == 1) {
        if (depth != 0 || name != root || repeated)
          fail("Expected dependency root " root ", got " $0)
      } else if (depth == 0 || depth > previous_depth + 1 ||
                 (previous_repeat && depth > previous_depth)) {
        fail("Malformed dependency depth for " root " at line " row)
      }

      id = $0
      sub(/^[0-9]+ /, "", id)
      sub(/ \(\*\)$/, "", id)
      if (repeated && !(id in label))
        fail("Unexpanded dependency in " root " at line " row)
      label[id] = name
      stack[depth] = id
      # A folded (*) line is still an edge to the previously expanded node.
      if (depth > 0) {
        parent = stack[depth - 1]
        child[parent, ++degree[parent]] = id
      }
      previous_depth = depth
      previous_repeat = repeated
    }
    # Upstream 0.69.0 requires risk in both the simulator and its system kernel,
    # even without default features. Pin both edges and every ingress to them.
    # Test each edge before BFS deduplication so a folded path cannot bypass it.
    function simulator_edge(owner, node, dep) {
      if (label[owner] != "velo-backtest") return 0
      if (label[dep] == "nautilus-backtest")
        return dep == "nautilus-backtest v0.69.0" &&
               (node == owner || (node in member && label[node] == "velo-venues-core"))
      if (label[dep] == "nautilus-system")
        return dep == "nautilus-system v0.69.0" && node == "nautilus-backtest v0.69.0"
      return dep == "nautilus-risk v0.69.0" &&
             (node == "nautilus-backtest v0.69.0" || node == "nautilus-system v0.69.0")
    }
    # These three upstream crates have non-optional analysis dependencies
    # even with default features off. Match full registry IDs, never just names.
    function analysis_edge(owner, node, dep) {
      return (label[owner] == "velod" || label[owner] == "velot") &&
             dep == "nautilus-analysis v0.69.0" &&
             (node == "nautilus-backtest v0.69.0" ||
              node == "nautilus-trading v0.69.0" ||
              node == "nautilus-portfolio v0.69.0")
    }
    function enqueue(owner, node, path) {
      if ((owner, node) in paths) return
      paths[owner, node] = path
      owners[++tail] = owner
      nodes[tail] = node
    }
    END {
      if (failed) exit 1
      # Breadth-first search gives a shortest diagnostic path. Visit a shared
      # node once per enclosing member, without expanding every possible path.
      member[stack[0]] = selected
      enqueue(stack[0], stack[0], root)
      for (head = 1; head <= tail; head++) {
        owner = owners[head]
        node = nodes[head]
        rule = member[owner]
        for (j = 1; j <= degree[node]; j++) {
          dep = child[node, j]
          path = paths[owner, node] " -> " label[dep]
          if (((rule, label[dep]) in forbidden &&
               !simulator_edge(owner, node, dep) && !analysis_edge(owner, node, dep)) ||
              ((rule, "hyper-*") in forbidden && (label[dep] == "hyper" || label[dep] ~ /^hyper-/)) ||
              ((rule, "*tungstenite") in forbidden && label[dep] ~ /tungstenite$/) ||
              ((rule, "arrow-*") in forbidden && (label[dep] == "arrow" || label[dep] ~ /^arrow-/)) ||
              ((rule, "nautilus-*") in forbidden && label[dep] ~ /^nautilus-/) ||
              (node == owner && (rule, label[dep]) in forbidden_direct))
            fail("Forbidden normal dependency: " path)
          enqueue(owner, dep, path)
          if (dep in member) enqueue(dep, dep, path)
        }
      }
      printf "%s%s passed normal dependency checks (%d tree entries)\n", root, (flags ? " " flags : ""), row
    }
  ' <<< "$rules${trees[index]}"
done

# Section 5.2 also excludes these packages from the lockfile, including edges
# outside the selected platform and normal production features.
awk -F '"' -v blocked=" $removed " '
  /^name = "/ && index(blocked, " " $2 " ") {
    print "::error::Forbidden package in Cargo.lock: " $2
    exit 1
  }
' Cargo.lock

# SPDX expressions describe choices. Parse both sides even when the result is
# known so a malformed expression cannot pass through short-circuit evaluation.
check_permissive_licenses() {
  local package=$1 tree
  tree=$(cargo tree --locked --edges normal,build -p "$package" --prefix none \
    --format $'{p}\t{l}' --color never) || return $?
  awk -v root="$package" -F '\t' '
    BEGIN {
      count = split("0BSD Apache-2.0 BSD-2-Clause BSD-3-Clause BSL-1.0 CC0-1.0 CDLA-Permissive-2.0 ISC MIT MIT-0 Unicode-3.0 Unicode-DFS-2016 Unlicense Zlib", ids, " ")
      for (i = 1; i <= count; i++) allowed[ids[i]] = 1
      allowed["Apache-2.0 WITH LLVM-exception"] = 1
    }
    function reject() {
      print "::error::Rejected license in " root ": " $1 " [" $2 "]"
      exit 1
    }
    function identifier(    id) {
      id = token[pos++]
      if (id !~ /^[[:alnum:]][[:alnum:].+-]*$/ || id ~ /^(AND|OR|WITH)$/) reject()
      return id
    }
    function atom(    id, value) {
      if (token[pos] == "(") {
        pos++
        value = disjunction()
        if (token[pos++] != ")") reject()
        return value
      }
      id = identifier()
      if (token[pos] == "WITH") {
        pos++
        id = id " WITH " identifier()
      }
      return id in allowed
    }
    function conjunction(    value, rhs) {
      value = atom()
      while (token[pos] == "AND") {
        pos++
        rhs = atom()
        value = value && rhs
      }
      return value
    }
    function disjunction(    value, rhs) {
      value = conjunction()
      while (token[pos] == "OR") {
        pos++
        rhs = conjunction()
        value = value || rhs
      }
      return value
    }
    {
      sub(/\r$/, "")
      sub(/ \(\*\)$/, "")
      split($1, pkg, " ")
      if (NF != 2 || !pkg[1] || (NR == 1 && pkg[1] != root)) reject()
      expression = $2
      if (expression ~ /LicenseRef-Velo-Proprietary/) {
        if (expression != "LicenseRef-Velo-Proprietary" ||
            !((root == "velo-cli" && pkg[1] ~ /^velo-(cli|storage|remote)$/) ||
              (root == "velo-remote" && pkg[1] == root) ||
              (root == "velo-cloud-gateway" && pkg[1] ~ /^velo-(cloud-gateway|remote)$/))) reject()
        next
      }
      gsub(/\//, " OR ", expression)
      gsub(/[()]/, " & ", expression)
      n = split(expression, token, " ")
      pos = 1
      if (!disjunction() || pos != n + 1) reject()
    }
    END { if (NR == 0) exit 1 }
  ' <<< "$tree"
  printf '%s passed permissive license checks\n' "$package"
}

for package in velo-cli velo-remote velo-cloud-gateway velo-command velo-strategy-bundler; do
  check_permissive_licenses "$package"
done
