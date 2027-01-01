#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true

root=$(cd "$(dirname "$0")/.." && pwd -P)
case "${OSTYPE:-}" in
  msys*|cygwin*) python=python ;;
  *) python=python3 ;;
esac
exec "$python" "$root/scripts/velot_oss.py" export "$@"
