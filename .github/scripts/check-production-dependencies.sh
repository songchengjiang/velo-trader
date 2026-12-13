#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

check_tree() {
  local package=$1 forbidden=$2 tree status
  # Keep depth for dependency paths, and a separator for names beginning with a digit.
  tree=$(cargo tree --locked --edges normal -p "$package" --prefix depth --format ' {p}' --color never) || {
    status=$?
    printf '::error::Cargo could not list normal dependencies for %s\n' "$package" >&2
    return "$status"
  }
  if [[ -z $tree ]]; then
    printf '::error::Empty dependency tree for %s\n' "$package" >&2
    return 1
  fi

  awk -v root="$package" -v blocked="$forbidden" '
    BEGIN {
      package_line = "^(0|[1-9][0-9]*) [[:alnum:]_-]+ v[0-9]+\\.[0-9]+\\.[0-9]+" \
                     "(-[[:alnum:].-]+)?([+][[:alnum:].-]+)?( \\([^[:cntrl:]]+\\))*$"
      count = split(blocked, names, " ")
      for (i = 1; i <= count; i++) forbidden[names[i]] = 1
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
      if (name in forbidden) {
        path = stack[0]
        for (i = 1; i <= depth; i++) path = path " -> " stack[i]
        fail("Forbidden normal dependency: " path)
      }
      previous_depth = depth
      previous_repeat = repeated
    }
    END {
      if (!failed) printf "%s passed normal dependency checks (%d tree entries)\n", root, NR
    }
  ' <<< "$tree"
}

live_adapters='velo-venues nautilus-hyperliquid nautilus-live nautilus-network'
storage_adapters='velo-storage rusqlite'
# Guard the HTTP and WebSocket implementations reached through the exchange adapter as well.
network_adapters='hyper hyper-util hyper-rustls reqwest sockudo-ws tokio-tungstenite tungstenite'
check_tree velo-cli v8
check_tree velod v8
check_tree velo-replay "$live_adapters"
check_tree velo-venues-core "$live_adapters $network_adapters"
check_tree velo-engine-core "$live_adapters $storage_adapters velo-replay"
check_tree velo-runner "$live_adapters $storage_adapters"
