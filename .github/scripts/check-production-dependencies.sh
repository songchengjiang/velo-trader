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
removed='rusqlite smart-orders'
network='hyper hyper-util hyper-rustls reqwest sockudo-ws tokio-tungstenite tungstenite'
thin="$removed $v8 $live_adapters parquet nautilus-* velo-engine-core velo-backtest velo-strategy-step"
collect_tree velo-cli "$thin"
collect_tree velo-strategy-bundler "$removed $v8 $live_adapters $network parquet nautilus-core nautilus-model nautilus-backtest velo-engine-core velo-backtest"
collect_tree velod "$removed"
collect_tree velo-venues-core "$removed $live_adapters $network $v8"
collect_tree velo-engine-core "$removed $live_adapters $v8 velo-backtest nautilus-backtest velo-venues-core parquet"
collect_tree velo-backtest "$removed $live_adapters $v8" --no-default-features
collect_tree velo-backtest "$removed $live_adapters"
collect_tree velo-command "$thin"
collect_tree velo-strategy-step "$removed $live_adapters $v8 velo-engine-core velo-backtest parquet"
collect_tree velo-ts-runtime "$removed $live_adapters"
collect_tree velo-storage "$removed $live_adapters $v8 velo-backtest nautilus-backtest"
# The live adapter shares simulation types via velo-venues-core -> nautilus-backtest.
collect_tree velo-venues "$removed" --direct "$v8 velo-backtest nautilus-backtest"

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
          if ((rule, label[dep]) in forbidden ||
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
