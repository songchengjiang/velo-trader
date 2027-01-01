#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true

root=$(cd "$(dirname "$0")/.." && pwd -P)
tests=false
self_test=false
for flag in "$@"; do
  case "$flag" in
    --run-tests) tests=true ;;
    --self-test) self_test=true ;;
    *) echo "Usage: $0 [--run-tests] [--self-test]" >&2; exit 2 ;;
  esac
done
tmp=${RUNNER_TEMP:-${TMPDIR:-/tmp}}
python=python3
case "${OSTYPE:-}" in
  msys*|cygwin*) python=python; tmp=$(cygpath -u "$tmp") ;;
esac
verify_dir=$(mktemp -d "$tmp/velot-oss-verify.XXXXXX")
trap 'rm -rf -- "$verify_dir"' EXIT
bash "$root/scripts/export-velot-oss.sh" "$verify_dir"
"$python" "$root/scripts/velot_oss.py" verify "$verify_dir"
if $self_test; then
  "$python" "$root/scripts/velot_oss.py" self-test "$verify_dir"
  # The next CI step does the build. Avoid compiling two identical cold trees.
  if ! $tests; then exit 0; fi
fi

(
  cd "$verify_dir"
  native_root=$(pwd -P)
  if command -v cygpath >/dev/null; then native_root=$(cygpath -m "$native_root"); fi
  export CARGO_TARGET_DIR="$native_root/target"
  export VELO_CI_LOOPBACK_ONLY=1 RUST_TEST_THREADS=1
  export VELO_DATA_DIR="$native_root/test-data" VELO_IPC_NAMESPACE="oss-$$-$RANDOM"
  cargo check --locked --offline --workspace --all-targets
  if $tests; then
    cargo test --locked --offline -p velo-command -p velo-strategy-bundler -p velo-strategy-step
    cargo test --locked --offline -p velo-backtest --no-default-features
    cargo test --locked --offline -p velo-backtest --test golden_parity
    cargo test --locked --offline -p velot --test commands
  fi
)
