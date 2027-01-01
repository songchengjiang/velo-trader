#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C VELO_CI_LOOPBACK_ONLY=1 RUST_TEST_THREADS=1
unset VELO_DAEMON_BIN VELO_VELOT_BIN

root=$(cd "$(dirname "$0")/../.." && pwd -P)
dist=$(cd "${1:?expected distribution directory}" && pwd -P)
temp=${RUNNER_TEMP:-${TMPDIR:-/tmp}}
windows=false
python=python3
case "${OSTYPE:-}" in
  msys*|cygwin*) windows=true; python=python; temp=$(cygpath -u "$temp") ;;
esac
smoke=$(mktemp -d "$temp/clean-install-smoke.XXXXXX")
trap 'rm -rf -- "$smoke"' EXIT
cp "$root/crates/velo-backtest/tests/fixtures/opt_l2.parquet" "$smoke/"
cd "$dist"
if command -v sha256sum >/dev/null; then
  sha256sum -c SHA256SUMS
else
  shasum -a 256 -c SHA256SUMS
fi
archive=$(cut -c67- SHA256SUMS)
[[ "$archive" == velo-v* && "$archive" != */* ]]
cd "$smoke"
if $windows; then
  unzip -q "$dist/$archive"
else
  tar -xzf "$dist/$archive"
fi
packages=(velo-v*)
[[ ${#packages[@]} == 1 && -d "${packages[0]}" ]]
package=$smoke/${packages[0]}
[[ ! -e "$package/bin/velod" && ! -e "$package/bin/velod.exe" ]]

check_install() (
  local home=$smoke/velo-home-$1
  local client=$home/bin/velo
  mkdir "$smoke/work-$1"
  cd "$smoke/work-$1"
  export VELO_IPC_NAMESPACE="smoke-$$-$RANDOM" VELO_DATA_DIR="$smoke/data-$1"
  if $windows; then
    VELO_DATA_DIR=$(cygpath -m "$VELO_DATA_DIR")
  fi
  if [[ $1 == ps ]]; then
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -w "$package/install.ps1")" \
      -Prefix "$(cygpath -w "$home")" -NoModifyPath
  else
    bash "$package/install.sh" --prefix "$home" --no-modify-path
  fi
  [[ ! -e "$home/bin/velod" && ! -e "$home/bin/velod.exe" ]]
  "$client" --version
  "$home/bin/velot" --build-info
  "$client" strat init smoke-strat
  "$client" strat test smoke-strat --json > tests.json
  trap '"$client" stop --environment backtest' EXIT
  "$client" strat bt run --json --strategy smoke-strat --funding disabled \
    --parquet "$smoke/opt_l2.parquet" --from 1704083260000 --to 1704083278000 > replay.json
  trap - EXIT
  "$client" stop --environment backtest
  "$python" - <<'PY'
import json
from pathlib import Path

tests = json.loads(Path("tests.json").read_text(encoding="utf-8"))
replay = json.loads(Path("replay.json").read_text(encoding="utf-8"))
if not tests["ok"] or not tests["data"]["passed"] or tests["data"]["failed"]:
    raise SystemExit("Installed strategy tests failed")
if (not replay["ok"] or replay["data"]["status"] != "completed"
        or replay["data"]["summary"]["frames"] != 18):
    raise SystemExit("Unexpected installed replay result")
print(f'{tests["data"]["passed"]} strategy tests passed, 18 frames completed')
PY
)
check_install bash
if $windows; then check_install ps; fi
cd "$dist"
