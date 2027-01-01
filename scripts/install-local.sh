#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
src=$(cd "$(dirname "$0")" && pwd -P)
prefix=${VELO_INSTALL_DIR:-"$HOME/.velo"}
modify=true
while (($#)); do
  case "$1" in
    --prefix) prefix=${2:?missing installation prefix}; shift 2 ;;
    --no-modify-path) modify=false; shift ;;
    *) echo "Usage: $0 [--prefix DIR] [--no-modify-path]" >&2; exit 2 ;;
  esac
done

ext=
if [[ -f "$src/bin/velo.exe" ]]; then ext=.exe; fi
licenses=(LICENSE-APACHE LICENSE-LGPL-3.0 LICENSE-MIT NOTICE THIRD_PARTY_LICENSES.md)
binaries=("bin/velo$ext" "bin/velot$ext")
# Derive the expected paths here. A truncated manifest or a path outside
# the unpacked directory must never be accepted by a checksum utility.
(
  cd "$src"
  [[ ! -L bin && ! -e bin/velod && ! -e bin/velod.exe && ! -L SHA256SUMS ]] || exit 1
  if command -v sha256sum >/dev/null; then hash=(sha256sum); else hash=(shasum -a 256); fi
  for file in "${licenses[@]}" "${binaries[@]}" install.ps1 install.sh; do
    [[ -f "$file" && ! -L "$file" ]] || exit 1
    # Git Bash marks binary files with "*". Use the two-space format on all hosts.
    digest=$("${hash[@]}" "$file") || exit 1
    printf '%s  %s\n' "${digest%% *}" "$file"
  done | cmp -s - SHA256SUMS
) || { echo 'Invalid local package or SHA256SUMS' >&2; exit 1; }

mkdir -p "$prefix/bin" "$prefix/share/velo/licenses"
for file in "${binaries[@]}"; do
  install -m 0755 "$src/$file" "$prefix/$file"
done
for file in "${licenses[@]}"; do
  install -m 0644 "$src/$file" "$prefix/share/velo/licenses/$file"
done
"$prefix/bin/velo$ext" --version
"$prefix/bin/velot$ext" --build-info
printf 'Installed velo and velot in %s/bin\n' "$prefix"
if $modify && [[ ":${PATH:-}:" != *":$prefix/bin:"* ]]; then
  printf 'To add the tools to your PATH, run export PATH=%q:"$PATH"\n' "$prefix/bin"
fi
