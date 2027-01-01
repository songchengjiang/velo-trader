#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd -P)
case "${OSTYPE:-}" in
  msys*|cygwin*) python=python ;;
  *) python=python3 ;;
esac
exec "$python" "$here/package_local_release.py" "$@"
