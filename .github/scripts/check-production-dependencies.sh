#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

check_tree() {
  local package=$1 forbidden=$2 direct='rmp-serde' tree status
  shift 2
  if [[ ${1-} == --direct ]]; then
    direct+=" $2"
    shift 2
  fi
  # Keep depth for dependency paths, and a separator for names beginning with a digit.
  tree=$(cargo tree --locked --edges normal -p "$package" --prefix depth --format ' {p}' --color never "$@") || {
    status=$?
    printf '::error::Cargo could not list normal dependencies for %s\n' "$package" >&2
    return "$status"
  }
  if [[ -z $tree ]]; then
    printf '::error::Empty dependency tree for %s\n' "$package" >&2
    return 1
  fi

  awk -v root="$package" -v blocked="$forbidden" -v direct="$direct" -v flags="$*" '
    BEGIN {
      package_line = "^(0|[1-9][0-9]*) [[:alnum:]_-]+ v[0-9]+\\.[0-9]+\\.[0-9]+" \
                     "(-[[:alnum:].-]+)?([+][[:alnum:].-]+)?( \\([^[:cntrl:]]+\\))*$"
      count = split(blocked, names, " ")
      for (i = 1; i <= count; i++) forbidden[names[i]] = 1
      count = split(direct, names, " ")
      for (i = 1; i <= count; i++) forbidden_direct[names[i]] = 1
    }
    function fail(message) {
      print "::error::" message
      failed = 1
      exit 1
    }
    {
      sub(/\r$/, "")
      if ($0 !~ package_line) fail("Malformed dependency tree for " root " at line " NR)

      depth = $1 + 0
      name = $2
      repeated = ($0 ~ / \(\*\)$/)
      if (NR == 1) {
        if (depth != 0 || name != root || repeated)
          fail("Expected dependency root " root ", got " $0)
      } else if (depth == 0 || depth > previous_depth + 1 ||
                 (previous_repeat && depth > previous_depth)) {
        fail("Malformed dependency depth for " root " at line " NR)
      }

      id = $0
      sub(/^[0-9]+ /, "", id)
      sub(/ \(\*\)$/, "", id)
      if (repeated && !(id in visited))
        fail("Unexpanded dependency in " root " at line " NR)
      visited[id] = 1

      stack[depth] = name
      if ((name in forbidden) || (depth == 1 && (name in forbidden_direct))) {
        path = stack[0]
        for (i = 1; i <= depth; i++) path = path " -> " stack[i]
        fail("Forbidden normal dependency: " path)
      }
      previous_depth = depth
      previous_repeat = repeated
    }
    END {
      if (!failed) printf "%s%s passed normal dependency checks (%d tree entries)\n", root, (flags ? " " flags : ""), NR
    }
  ' <<< "$tree"
}

live_adapters='velo-venues nautilus-hyperliquid nautilus-live nautilus-network'
v8='v8 deno_core velo-ts-runtime'
removed='rusqlite smart-orders'
network='hyper hyper-util hyper-rustls reqwest sockudo-ws tokio-tungstenite tungstenite'
check_tree velo-cli "$removed $v8 $live_adapters parquet nautilus-backtest velo-engine-core velo-backtest"
check_tree velod "$removed"
check_tree velo-venues-core "$removed $live_adapters $network $v8"
check_tree velo-engine-core "$removed $live_adapters $v8 velo-backtest nautilus-backtest velo-venues-core parquet"
check_tree velo-backtest "$removed $live_adapters $v8" --no-default-features
check_tree velo-backtest "$removed $live_adapters"
check_tree velo-command "$removed $live_adapters $v8 velo-engine-core"
check_tree velo-ts-runtime "$removed $live_adapters"
check_tree velo-storage "$removed $live_adapters $v8 velo-backtest nautilus-backtest"
# The live adapter shares simulation types via velo-venues-core -> nautilus-backtest.
check_tree velo-venues "$removed" --direct "$v8 velo-backtest nautilus-backtest"
