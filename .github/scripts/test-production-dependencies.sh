#!/usr/bin/env bash
set -euo pipefail

gate="$(cd "$(dirname "$0")" && pwd)/check-production-dependencies.sh"

# Shadow Cargo in the child Bash so every failure exercises the complete gate.
cargo() {
  if [[ $1 == tree && $2 == --locked && $3 == --edges && $4 == normal,build &&
        $5 == -p && $7 == --prefix && $8 == none && $9 == --format &&
        ${10} == $'{p}\t{l}' && ${11} == --color && ${12} == never && $# == 12 ]]; then
    if [[ $failure_package == "license:$6" ]]; then
      printf '%s' "$fixture"
      return "$cargo_status"
    fi
    printf '%s v0.1.0\tMIT\r\n' "$6"
    return 0
  fi
  if [[ $1 != tree || $2 != --locked || $3 != --edges || $4 != normal,build ||
        $5 != -p || $7 != --prefix || $8 != depth || $9 != --format ||
        ${10} != ' {p}' || ${11} != --color || ${12} != never ]]; then
    return 99
  fi
  local package=$6
  if [[ $# == 13 && $package == velo-backtest && ${13} == --no-default-features ]]; then
    package=velo-backtest-native
  elif [[ $# != 12 ]]; then
    return 99
  fi
  if [[ $failure_package == "$package" ]]; then
    printf '%s' "$fixture"
    return "$cargo_status"
  fi
  package=${package%-native}
  printf '0 %s v0.1.0 (D:/source with spaces/%s)\r\n' "$package" "$package"
  printf '%s\r\n' '1 3d-model v1.2.3-beta.1+build.5' '2 v8-helper v1.0.0' \
    '1 3d-model v1.2.3-beta.1+build.5 (*)' '1 live-tools v1.0.0' \
    '1 hyperliquid-model v1.0.0' '1 velo-venues-core-model v1.0.0'
}
export -f cargo

check_case() {
  local label=$1 failure_package=$2 cargo_status=$3 fixture=$4 expected_status=$5 expected_message=$6
  export failure_package cargo_status fixture
  local result=0 output
  output=$(bash "$gate" 2>&1) || result=$?
  if [[ $result != "$expected_status" || $output != *"$expected_message"* ]]; then
    printf 'FAIL %s (exited %s)\n%s\n' "$label" "$result" "$output" >&2
    exit 1
  fi
  printf 'PASS %s\n' "$label"
}

check_case 'valid names, sources, deduplication and CRLF' '' 0 '' 0 'velo-venues-core passed'
check_case 'native backtest is checked separately' '' 0 '' 0 'velo-backtest --no-default-features passed'
check_case 'Cargo failure with usable stdout' velo-backtest 23 '0 velo-backtest v0.1.0' 23 \
  'Cargo could not list normal dependencies for velo-backtest'
check_case 'empty tree' velo-backtest 0 '' 1 'Empty dependency tree for velo-backtest'
check_case 'wrong root' velo-backtest 0 '0 velo-venues v0.1.0' 1 'Expected dependency root velo-backtest'
check_case 'malformed descendant' velo-backtest 0 $'0 velo-backtest v0.1.0\nnot a package' 1 \
  'Malformed dependency tree for velo-backtest at line 2'
check_case 'invalid depth' velo-backtest 0 $'0 velo-backtest v0.1.0\n2 innocent v1.0.0' 1 \
  'Malformed dependency depth for velo-backtest at line 2'
check_case 'unexpanded package' velo-backtest 0 $'0 velo-backtest v0.1.0\n1 innocent v1.0.0 (*)' 1 \
  'Unexpanded dependency in velo-backtest at line 2'
check_case 'transitive Hyperliquid dependency' velo-backtest 0 \
  $'0 velo-backtest v0.1.0\n1 intermediate v0.1.0\n2 nautilus-hyperliquid v0.69.0' 1 \
  'velo-backtest -> intermediate -> nautilus-hyperliquid'
check_case 'reverse live plugin dependency' velo-backtest 0 \
  $'0 velo-backtest v0.1.0\n1 velo-venues v0.1.0' 1 'velo-backtest -> velo-venues'
for adapter in velo-venues nautilus-live nautilus-network nautilus-hyperliquid tokio-tungstenite; do
  check_case "transitive $adapter in core" velo-venues-core 0 \
    "$(printf '0 velo-venues-core v0.1.0\n1 offline-model v0.1.0\n2 %s v0.69.0' "$adapter")" 1 \
    "velo-venues-core -> offline-model -> $adapter"
done
for package in velo-cli velo-engine-core; do
  check_case "transitive V8 in $package" "$package" 0 \
    "$(printf '0 %s v0.1.0\n1 offline-model v0.1.0\n2 v8 v142.2.0' "$package")" 1 \
    "$package -> offline-model -> v8"
done
for dep in v8 deno_core velo-ts-runtime; do
  check_case "no $dep in native backtest" velo-backtest-native 0 \
    "$(printf '0 velo-backtest v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$dep")" 1 \
    "velo-backtest -> intermediate -> $dep"
done
check_case 'default backtest can use TS and venues-core' velo-backtest 0 \
  $'0 velo-backtest v0.1.0\n1 velo-engine-core v0.1.0\n1 velo-ts-runtime v0.1.0\n1 velo-venues-core v0.1.0' 0 \
  'velo-backtest passed normal dependency checks (4 tree entries)'
for dep in rusqlite smart-orders velo-venues velo-backtest nautilus-backtest velo-venues-core parquet nautilus-live nautilus-network nautilus-hyperliquid; do
  check_case "transitive $dep in velo-engine-core" velo-engine-core 0 \
    "$(printf '0 velo-engine-core v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$dep")" 1 \
    "velo-engine-core -> intermediate -> $dep"
done
for dep in rusqlite smart-orders velo-venues nautilus-live nautilus-network nautilus-hyperliquid; do
  check_case "transitive $dep in velo-backtest" velo-backtest 0 \
    "$(printf '0 velo-backtest v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$dep")" 1 \
    "velo-backtest -> intermediate -> $dep"
done

for pkg in velo-engine-core velo-backtest; do
  check_case "reject storage in $pkg" "$pkg" 0 \
    "$(printf '0 %s v0.1.0\n1 velo-storage v0.1.0' "$pkg")" 1 "$pkg -> velo-storage"
done
reject_transitive() {
  local pkg=$1 dep root=${1%-native}
  shift
  for dep in "$@"; do
    check_case "$pkg rejects transitive $dep" "$pkg" 0 \
      "$(printf '0 %s v0.1.0\n1 intermediate v0.1.0\n2 %s v0.69.0' "$root" "$dep")" 1 \
      "$root -> intermediate -> $dep"
  done
}
for pkg in velo-venues-core velo-engine-core velo-command velo-strategy-bundler velo-strategy-step velo-ts-runtime; do
  reject_transitive "$pkg" velo-storage velo-live-core parquet arrow arrow-array arrow-schema
done
reject_transitive velo-engine-core nautilus-risk
check_case 'CLI can use the remote transport' velo-cli 0 $'0 velo-cli v0.1.0\n1 velo-remote v0.1.0' 0 'velo-cli passed'
check_case 'gateway can use remote' velo-cloud-gateway 0 $'0 velo-cloud-gateway v0.1.0\n1 velo-remote v0.1.0' 0 'velo-cloud-gateway passed'
reject_transitive velo-cloud-gateway velo-backtest parquet arrow-array nautilus-core v8 deno_core velod velot velo-cli velo-storage openssl
reject_transitive velo-remote velo-cloud-gateway
reject_transitive velo-cli velo-cloud-gateway
reject_transitive velo-remote velo-storage velo-cli velod openssl openssl-sys
for pkg in velot velod velo-command velo-backtest velo-live-core velo-engine-core velo-venues velo-venues-core velo-storage velo-strategy-step velo-ts-runtime velo-strategy-bundler; do
  reject_transitive "$pkg" velo-remote velo-cloud-gateway
done
reject_transitive velo-cli arrow arrow-buffer velo-live-core
reject_transitive velo-storage nautilus-core nautilus-risk parquet arrow-array velo-live-core
reject_transitive velo-venues arrow-array parquet velo-live-core
reject_transitive velo-live-core velo-backtest nautilus-backtest parquet arrow-array v8 velo-venues
check_case 'supervisor can use storage, engine and risk' velo-live-core 0 \
  $'0 velo-live-core v0.1.0\n1 velo-engine-core v0.1.0\n1 velo-storage v0.1.0\n1 nautilus-risk v0.69.0' 0 \
  'velo-live-core passed'
for pkg in velo-backtest velo-backtest-native; do
  reject_transitive "$pkg" velo-storage velo-live-core nautilus-risk nautilus-system nautilus-backtest
  fixture_tree=$'0 velo-backtest v0.1.0\n1 nautilus-backtest v0.69.0\n2 nautilus-system v0.69.0\n3 nautilus-risk v0.69.0\n2 nautilus-risk v0.69.0 (*)'
  check_case "pinned simulator in $pkg" "$pkg" 0 "$fixture_tree" 0 'passed normal dependency checks (5 tree entries)'
  for dep in nautilus-system nautilus-risk; do
    check_case "$pkg rejects direct $dep even if folded" "$pkg" 0 \
      "$fixture_tree"$'\n'"1 $dep v0.69.0 (*)" 1 "velo-backtest -> $dep"
  done
  check_case "$pkg rejects unexpected risk version" "$pkg" 0 \
    $'0 velo-backtest v0.1.0\n1 nautilus-backtest v0.69.0\n2 nautilus-risk v0.70.0' 1 \
    'velo-backtest -> nautilus-backtest -> nautilus-risk'
done

check_case 'CLI cannot link parquet' velo-cli 0 $'0 velo-cli v0.1.0\n1 parquet v60.2.0' 1 'velo-cli -> parquet'
for dep in rusqlite smart-orders v8 deno_core velo-ts-runtime velo-venues nautilus-live nautilus-network \
           reqwest hyper sockudo-ws tungstenite parquet nautilus-core nautilus-model nautilus-backtest velo-engine-core velo-backtest; do
  check_case "bundler rejects $dep" velo-strategy-bundler 0 \
    "$(printf '0 velo-strategy-bundler v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$dep")" 1 \
    "velo-strategy-bundler -> intermediate -> $dep"
done

check_case 'CLI cannot reach model via command' velo-cli 0 \
  $'0 velo-cli v0.1.0\n1 velo-command v0.1.0 (D:/source with spaces/velo-command)\n2 nautilus-model v0.69.0' 1 \
  'velo-cli -> velo-command -> nautilus-model'
for pkg in velo-cli velo-command velo-remote; do
  for dep in nautilus-core nautilus-new-adapter velo-strategy-step; do
    check_case "$pkg rejects $dep" "$pkg" 0 \
      "$(printf '0 %s v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$pkg" "$dep")" 1 \
      "$pkg -> intermediate -> $dep"
  done
done
check_case 'strategy step cannot depend on engine' velo-strategy-step 0 \
  $'0 velo-strategy-step v0.1.0\n1 velo-engine-core v0.1.0' 1 'velo-strategy-step -> velo-engine-core'
check_case 'thin CLI' velo-cli 0 $'0 velo-cli v0.1.0\n1 velo-engine-core v0.1.0' 1 'velo-cli -> velo-engine-core'
check_case 'CLI cannot link the backtest engine' velo-cli 0 \
  $'0 velo-cli v0.1.0\n1 intermediate v0.1.0\n2 nautilus-backtest v0.69.0' 1 \
  'velo-cli -> intermediate -> nautilus-backtest'
check_case 'TS runtime cannot link live' velo-ts-runtime 0 $'0 velo-ts-runtime v0.1.0\n1 nautilus-live v0.69.0' 1 'velo-ts-runtime -> nautilus-live'
check_case 'no V8 in protocol' velo-command 0 $'0 velo-command v0.1.0\n1 v8 v1.0.0' 1 'velo-command -> v8'
check_case 'no direct MessagePack' velo-command 0 $'0 velo-command v0.1.0\n1 rmp-serde v1.3.0' 1 'velo-command -> rmp-serde'
check_case 'upstream MessagePack is allowed' velo-command 0 \
  $'0 velo-command v0.1.0\n1 intermediate v0.1.0\n2 rmp-serde v1.3.0' 0 'velo-command passed'

check_case 'storage can use the protocol and upstream MessagePack' velo-storage 0 \
  $'0 velo-storage v0.1.0\n1 velo-command v0.1.0\n2 codec v0.69.0\n3 rmp-serde v1.3.1' 0 \
  'velo-storage passed normal dependency checks (4 tree entries)'
for dep in rusqlite smart-orders velo-venues nautilus-live nautilus-network nautilus-hyperliquid \
           v8 deno_core velo-ts-runtime velo-backtest nautilus-backtest; do
  check_case "transitive $dep in storage" velo-storage 0 \
    "$(printf '0 velo-storage v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$dep")" 1 \
    "velo-storage -> intermediate -> $dep"
done
check_case 'no direct MessagePack in storage' velo-storage 0 \
  $'0 velo-storage v0.1.0\n1 rmp-serde v1.3.1' 1 'velo-storage -> rmp-serde'

check_case 'live adapter can use the SDK and shared simulation types' velo-venues 0 \
  $'0 velo-venues v0.1.0\n1 nautilus-hyperliquid v0.69.0\n2 rmp-serde v1.3.1\n1 nautilus-live v0.69.0\n1 velo-venues-core v0.1.0\n2 nautilus-backtest v0.69.0' 0 \
  'velo-venues passed normal dependency checks (6 tree entries)'
for dep in rusqlite smart-orders v8 deno_core velo-ts-runtime velo-backtest nautilus-backtest rmp-serde; do
  check_case "direct $dep in live adapter" velo-venues 0 \
    "$(printf '0 velo-venues v0.1.0\n1 %s v0.1.0' "$dep")" 1 "velo-venues -> $dep"
done
for dep in rusqlite smart-orders; do
  check_case "transitive $dep in live adapter" velo-venues 0 \
    "$(printf '0 velo-venues v0.1.0\n1 intermediate v0.1.0\n2 %s v0.1.0' "$dep")" 1 \
    "velo-venues -> intermediate -> $dep"
done
check_case 'a repeated direct edge still fails in the live adapter' velo-venues 0 \
  $'0 velo-venues v0.1.0\n1 velo-venues-core v0.1.0\n2 nautilus-backtest v0.69.0\n1 nautilus-backtest v0.69.0 (*)' 1 \
  'velo-venues -> nautilus-backtest'

# Only the entry point enables these edges. The standalone member trees stay clean.
venues='velo-venues v0.1.0 (D:/source with spaces/velo-venues)'
storage='velo-storage v0.1.0 (D:/source with spaces/velo-storage)'
check_case 'velod enables optional direct MessagePack in venues' velod 0 \
  "$(printf '%s\n' '0 velod v0.1.0' '1 nautilus-core v0.69.0' '2 rmp-serde v1.3.1' \
    "1 $venues" '2 rmp-serde v1.3.1 (*)')" 1 \
  'velod -> velo-venues -> rmp-serde'
check_case 'velod enables optional live in storage, both nodes folded' velod 0 \
  "$(printf '%s\n' '0 velod v0.1.0' '1 nautilus-live v0.69.0' '2 nautilus-network v0.69.0' \
    '1 wrapper v1.0.0' "2 $storage" '3 nautilus-live v0.69.0 (*)' "1 $storage (*)")" 1 \
  'velod -> velo-storage -> nautilus-live'
check_case 'storage reaches a forbidden descendant expanded under a sibling' velod 0 \
  "$(printf '0 velod v0.1.0\n1 shared v1.0.0\n2 nautilus-network v0.69.0\n1 %s\n2 shared v1.0.0 (*)' "$storage")" 1 \
  'velod -> velo-storage -> shared -> nautilus-network'
check_case 'nested CLI protocol still rejects direct MessagePack' velo-cli 0 \
  $'0 velo-cli v0.1.0\n1 velo-command v0.1.0 (D:/source with spaces/velo-command)\n2 rmp-serde v1.3.1' 1 \
  'velo-cli -> velo-command -> rmp-serde'
check_case 'nested engine core still rejects transitive parquet' velod 0 \
  $'0 velod v0.1.0\n1 velo-engine-core v0.1.0 (D:/source with spaces/velo-engine-core)\n2 helper v1.0.0\n3 parquet v60.2.0' 1 \
  'velod -> velo-engine-core -> helper -> parquet'

check_case 'versions, sources and sibling branches have distinct edges' velod 0 \
  "$(printf '%s\n' '0 velod v0.1.0' '1 shared v2.0.0' '2 nautilus-live v0.69.0' \
    '1 shared v1.0.0 (D:/one)' '2 nautilus-network v0.69.0' '1 shared v1.0.0 (D:/two)' \
    "1 $storage" '2 shared v1.0.0 (D:/two) (*)' '2 shared v1.0.0' \
    '1 velo-storage v0.2.0' '2 nautilus-live v0.69.0 (*)' '1 v8 v142.2.0')" 0 'velod passed'
check_case 'nested venues allow upstream MessagePack and shared simulation' velod 0 \
  "$(printf '%s\r\n' '0 velod v0.1.0' '1 nautilus-core v0.69.0' '2 rmp-serde v1.3.1' \
    '1 velo-venues-core v0.1.0 (D:/source with spaces/velo-venues-core)' '2 nautilus-backtest v0.69.0' \
    "1 $venues" '2 nautilus-core v0.69.0 (*)' '2 velo-venues-core v0.1.0 (D:/source with spaces/velo-venues-core) (*)')" 0 'velod passed'
check_case 'velod cannot enable TS via backtest' velod 0 \
  $'0 velod v0.1.0\n1 velo-backtest v0.1.0 (D:/source with spaces/velo-backtest)\n2 velo-ts-runtime v0.1.0 (D:/source with spaces/velo-ts-runtime)\n3 v8 v142.2.0' 1 \
  'velod -> velo-backtest'
for dep in velo-backtest parquet arrow arrow-array arrow-schema nautilus-analysis; do
  check_case "velod rejects direct $dep" velod 0 \
    "$(printf '0 velod v0.1.0\n1 %s v0.69.0' "$dep")" 1 "velod -> $dep"
  reject_transitive velod "$dep"
done
for pkg in velo-cli velo-command velo-remote; do
  reject_transitive "$pkg" velot velo-venues-core
done
reject_transitive velot velo-live-core velo-storage velo-venues velod velo-cli \
  nautilus-hyperliquid nautilus-live nautilus-network reqwest hyper hyper-util \
  hyper-rustls sockudo-ws tungstenite tokio-tungstenite async-tungstenite nautilus-analysis
check_case 'offline binary with nested simulation, protocol and runtime' velot 0 \
  $'0 velot v0.1.0\n1 velo-backtest v0.1.0 (D:/source with spaces/velo-backtest)\n2 nautilus-backtest v0.69.0\n3 nautilus-risk v0.69.0\n3 nautilus-analysis v0.69.0\n2 parquet v60.2.0\n1 velo-command v0.1.0 (D:/source with spaces/velo-command)\n1 velo-ts-runtime v0.1.0 (D:/source with spaces/velo-ts-runtime)\n2 v8 v142.2.0' 0 \
  'velot passed'
check_case 'nested backtest retains simulator checks' velot 0 \
  $'0 velot v0.1.0\n1 velo-backtest v0.1.0 (D:/source with spaces/velo-backtest)\n2 nautilus-risk v0.69.0' 1 \
  'velot -> velo-backtest -> nautilus-risk'
for pkg in velot velod; do
  for parent in nautilus-portfolio nautilus-trading nautilus-backtest; do
    fixture_tree=$(printf '0 %s v0.1.0\n1 %s v0.69.0\n2 nautilus-analysis v0.69.0' "$pkg" "$parent")
    check_case "$pkg permits pinned $parent analysis" "$pkg" 0 "$fixture_tree" 0 "$pkg passed"
    check_case "$pkg rejects folded direct analysis via $parent" "$pkg" 0 \
      "$fixture_tree"$'\n1 nautilus-analysis v0.69.0 (*)' 1 "$pkg -> nautilus-analysis"
    check_case "$pkg rejects unpinned analysis" "$pkg" 0 \
      "${fixture_tree%0.69.0}0.70.0" 1 "$pkg -> $parent -> nautilus-analysis"
    check_case "$pkg rejects unpinned $parent" "$pkg" 0 \
      "${fixture_tree/0.69.0/0.70.0}" 1 "$pkg -> $parent -> nautilus-analysis"
  done
done

# A package can be present in the lockfile without being in a normal tree.
scratch=$(mktemp -d)
trap 'rm -f "$scratch/Cargo.lock"; rmdir "$scratch"' EXIT
(
  cd "$scratch"
  for dep in rusqlite smart-orders; do
    printf '[[package]]\r\nname = "%s"\r\nversion = "1.0.0"\r\n' "$dep" > Cargo.lock
    check_case "lockfile-only $dep" '' 0 '' 1 "Forbidden package in Cargo.lock: $dep"
  done
)

# Use actual Cargo output shapes, including the suffix for a folded package.
license_case() {
  local root=$1 dep=$2 expression=$3 status=$4 message='passed permissive license checks' lines
  if [[ $status != 0 ]]; then message="Rejected license in $root: $dep"; fi
  printf -v lines '%s v0.1.0\tMIT\r\n%s v1.3.0\t%s (*)\r\n' "$root" "$dep" "$expression"
  check_case "$root checks $dep [$expression]" "license:$root" 0 "$lines" "$status" "$message"
}
for expression in 'MIT OR Apache-2.0' '(MIT OR Apache-2.0) AND Unicode-3.0' \
    'Apache-2.0 WITH LLVM-exception OR BSL-1.0' 'Unlicense/MIT' 'MIT/Apache-2.0' \
    'MIT OR Apache-2.0 AND GPL-2.0-only' 'GPL-2.0-only OR (MIT AND ISC)'; do
  license_case velo-command example "$expression" 0
done
license_case velo-cli self_cell 'Apache-2.0 OR GPL-2.0-only' 0
license_case velo-cli velo-remote LicenseRef-Velo-Proprietary 0
license_case velo-remote velo-remote LicenseRef-Velo-Proprietary 0
license_case velo-remote velo-storage LicenseRef-Velo-Proprietary 1
license_case velo-cloud-gateway velo-cloud-gateway LicenseRef-Velo-Proprietary 0
license_case velo-cloud-gateway velo-remote LicenseRef-Velo-Proprietary 0
license_case velo-cloud-gateway velo-storage LicenseRef-Velo-Proprietary 1
license_case velo-cloud-gateway third-party LGPL-3.0-or-later 1
license_case velo-remote third-party LGPL-3.0-only 1
license_case velo-remote third-party GPL-3.0-only 1
license_case velo-cli velo-storage LicenseRef-Velo-Proprietary 0
for expression in LGPL-3.0-only LGPL-3.0-or-later GPL-2.0-only GPL-3.0-or-later \
    AGPL-3.0-only MPL-2.0 'Apache-2.0 AND GPL-2.0-only' '' 'Unknown' \
    'MIT AND (LGPL-3.0-only OR GPL-3.0-only)' 'MIT WITH Unknown' 'MIT OR' \
    'MIT OR ()' 'MIT Apache-2.0' 'MIT OR (GPL-2.0-only' 'MIT OR GPL-2.0-only)' \
    'LicenseRef-Velo-Proprietary' 'LicenseRef-Velo-Proprietary OR MIT'; do
  license_case velo-cli third-party "$expression" 1
done
license_case velo-command velo-command LicenseRef-Velo-Proprietary 1
license_case velo-strategy-bundler velo-remote LicenseRef-Velo-Proprietary 1
check_case 'license listing failure' license:velo-cli 23 $'velo-cli v0.1.0\tMIT' 23 ''
