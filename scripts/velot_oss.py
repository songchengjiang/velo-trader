"""File policy for the velot export scripts. Requires Python 3.11+ and Git."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
FOUNDATION = "MIT OR Apache-2.0"
ENGINE = "LGPL-3.0-or-later"
MEMBERS = {
    "apps/velot": ENGINE,
    "crates/velo-backtest": ENGINE,
    "crates/velo-command": FOUNDATION,
    "crates/velo-engine-core": ENGINE,
    "crates/velo-strategy-bundler": FOUNDATION,
    "crates/velo-strategy-step": ENGINE,
    "crates/velo-ts-runtime": ENGINE,
    "crates/velo-venues-core": ENGINE,
}
TREES = {**MEMBERS, "packages/strategy-sdk": FOUNDATION,
         "examples/strategies": FOUNDATION, "skills/velo-quant": FOUNDATION}
FILES = {
    "Cargo.toml": "Cargo.oss.toml",
    "Cargo.lock": "Cargo.lock",
    "README.md": "README.oss.md",
    **{name: name for name in (
        "rust-toolchain.toml", "LICENSE-LGPL-3.0", "LICENSE-APACHE",
        "LICENSE-MIT", "NOTICE", "THIRD_PARTY_LICENSES.md",
    )},
}
GENERATED = {
    ".gitignore": """/target/
**/.velo/cache/
**/.velo/sdk/
**/dist/*.velo.mjs*
**/dist/*.velo.meta.json
""",
    ".gitattributes": """/packages/strategy-sdk/*.ts text eol=lf
/packages/strategy-sdk/package.json text eol=lf
/crates/velo-backtest/tests/fixtures/historical_decoder_baseline.txt text eol=lf
""",
}
SKIP = {".git", "target", "node_modules", ".velo", "dist", ".DS_Store", "Thumbs.db"}


class Violation(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Violation(message)


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT).decode("utf-8")


def checked_destination(raw, force):
    require(raw.strip(), "Empty destination")
    path = Path(raw).absolute()
    dest = path.resolve()
    require(dest != Path(dest.anchor) and not Path.home().is_relative_to(dest),
            "Refusing a filesystem root, home directory or ancestor")
    require(not path.is_symlink() and not (hasattr(path, "is_junction") and path.is_junction()),
            "Refusing a symlink destination")
    for entry in git("worktree", "list", "--porcelain", "-z").split("\0"):
        if entry.startswith("worktree "):
            tree = Path(entry.removeprefix("worktree ")).resolve()
            require(not dest.is_relative_to(tree) and not tree.is_relative_to(dest),
                    "Destination overlaps a source worktree")
    if dest.exists():
        require(dest.is_dir(), "Destination is not a directory")
        require(force or not any(dest.iterdir()), "Destination is not empty (use --force)")
        require(not (dest / ".git").exists(), "Refusing to overwrite a Git checkout")
    return dest


def sources():
    # Only indexed paths can be exported. Copy their working bytes so that
    # local checks see unstaged edits without including untracked credentials.
    paths = dict(FILES)
    for name in git("ls-files", "-z", "--", *TREES).split("\0"):
        if name and SKIP.isdisjoint(Path(name).parts):
            paths[name] = name
    return paths


def read_toml(path):
    return tomllib.loads(path.read_text(encoding="utf-8"))


def check_lock(root):
    def versions(packages):
        return {(p["name"], p["version"], p["source"], p["checksum"])
                for p in packages if "source" in p}

    packages = read_toml(root / "Cargo.lock")["package"]
    local = {p["name"] for p in packages if "source" not in p}
    require(local == {Path(name).name for name in MEMBERS}, "Unexpected local packages")
    require(versions(packages) <= versions(read_toml(ROOT / "Cargo.lock")["package"]),
            "Third-party version or checksum drift")


def export_tree(dest, force):
    dest = checked_destination(dest, force)
    dest.parent.mkdir(parents=True, exist_ok=True)
    # Resolve the lock in a fresh tree. Never expose a partially pruned lock
    # at the requested path, or clear previous output on a failed export.
    with tempfile.TemporaryDirectory(dir=dest.parent, prefix=".velot-") as temp:
        stage = Path(temp) / "export"
        for name, source in sources().items():
            src = ROOT / source
            require(src.resolve(strict=True) == src and src.is_file(),
                    f"Not a regular source file: {source}")
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, target)
        for name, content in GENERATED.items():
            (stage / name).write_text(content, encoding="utf-8", newline="\n")
        subprocess.run(["cargo", "update", "--workspace", "--offline", "--quiet"],
                       cwd=stage, check=True)
        check_lock(stage)
        require(not (stage / ".git").exists(), "Unexpected Git metadata")
        if dest.exists():
            if force:
                shutil.rmtree(dest)
            else:
                dest.rmdir()
        stage.rename(dest)
    print(f"Exported {len(MEMBERS)} Rust packages to {dest}")


FORBIDDEN = re.compile(
    r"nautilus-hyperliquid|ApproveBuilderFee|NAUTILUS_BUILDER_ADDRESS|VELO_BUILDER|"
    r"VeloManualDesk|LiveNodeHost|NukeManager|LiveRiskSupervisor|"
    r"velo[-_]live[-_]core|velo[-_](remote|storage|cli|cloud[-_]gateway)|"
    r"KmsEnvelopeSecretInjector|"
    r"LicenseRef-Velo-Proprietary|apps/(cli|velod|velo-cloud-gateway)|deploy/cloud(?:/|\b)|"
    r"tools/velo-collector|vendor/|doc/(design|implementation)/|\[\s*patch\.crates-io\s*\]|"
    r"velo-venues(?!-core\b)|velo_venues(?!_core(?:\b|_))|"
    r"velo_pat_[A-Za-z0-9_-]{16,}|"
    r"0x[0-9a-fA-F]{64}|AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9_]{20,}|"
    r"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----|\.env\.mainnet"
)
LINK = re.compile(r'\]\(\s*(?:<([^>]+)>|((?:[^()\s]|\([^()]*\))+))'
                  r'''(?:\s+["'][^"']*["'])?\s*\)''')


def check_links(root, path, content):
    for match in LINK.finditer(content):
        href = match.group(1) or match.group(2)
        url = urlsplit(href)
        if url.scheme in ("http", "https", "mailto"):
            continue
        target = Path(unquote(url.path).replace("\\", "/"))
        resolved = (path.parent / target).resolve()
        require(not url.scheme and not url.netloc and not target.is_absolute()
                and resolved.is_relative_to(root) and resolved.exists(),
                f"Invalid local link in {path.relative_to(root)}: {href}")


def verify(root):
    expected = set(sources()) | set(GENERATED)
    directories = {parent.as_posix() for name in expected for parent in Path(name).parents}
    for path in root.rglob("*"):
        name = path.relative_to(root).as_posix()
        require(not path.is_symlink() and path.resolve() == path, f"Link in export: {name}")
        if path.is_dir():
            require(name in directories, f"Unexpected directory: {name}")
            continue
        require(name in expected and path.is_file(), f"Unexpected file: {name}")
        expected.remove(name)
        if name == "crates/velo-backtest/tests/fixtures/opt_l2.parquet":
            require(path.read_bytes() == (ROOT / name).read_bytes(), f"Fixture drift: {name}")
            continue
        content = path.read_text(encoding="utf-8")
        hit = FORBIDDEN.search(content.replace("\\", "/"))
        if hit:
            line = content.count("\n", 0, hit.start()) + 1
            raise Violation(f"Forbidden content in {name}:{line}")
        if path.suffix in (".rs", ".ts", ".js"):
            license_id = TREES["/".join(name.split("/")[:2])]
            require(content.startswith(f"// SPDX-License-Identifier: {license_id}\n"),
                    f"Incorrect SPDX header: {name}")
        if path.suffix == ".md":
            check_links(root, path, content)
    require(not expected, f"Missing files: {sorted(expected)}")
    workspace = read_toml(root / "Cargo.toml")
    require(workspace["workspace"]["members"] == list(MEMBERS)
            and "patch" not in workspace and "exclude" not in workspace["workspace"],
            "Unexpected workspace configuration")
    for name, license_id in MEMBERS.items():
        package = read_toml(root / name / "Cargo.toml")["package"]
        require(package.get("license") == license_id, f"Incorrect license: {name}")
    sdk = json.loads((root / "packages/strategy-sdk/package.json").read_text(encoding="utf-8"))
    require(sdk.get("license") == FOUNDATION, "Incorrect SDK license")
    check_lock(root)


def self_test(root):
    cases = [
        ("README.md", "ApproveBuilderFee"),
        ("Cargo.lock", "velo-live-core"),
        ("Cargo.lock", "velo-remote"),
        ("README.md", "velo_remote"),
        ("README.md", "KmsEnvelopeSecretInjector"),
        ("Cargo.lock", "velo-cloud-gateway"),
        ("README.md", "velo_cloud_gateway"),
        ("README.md", "apps/velo-cloud-gateway"),
        ("README.md", "deploy/cloud/Containerfile.velod"),
        ("README.md", "velo_pat_" + "x" * 16),
        (".gitattributes", "velo-venues"),
        (".gitignore", "velo_venues"),
        ("README.md", "doc/design/foo.md"),
        ("README.md", "apps/velod"),
        ("Cargo.lock", "[patch.crates-io]"),
        ("packages/strategy-sdk/index.ts", "LicenseRef-Velo-Proprietary"),
        ("README.md", "[broken](missing.md)"),
        ("skills/velo-quant/SKILL.md", "[escape](../../../outside.md)"),
        ("README.md", "0x" + "a" * 64),
        ("packages/strategy-sdk/index.ts", None),
        ("crates/velo-ts-runtime/src/bootstrap.js", None),
        ("apps/velot/src/main.rs", None),
    ]
    with tempfile.TemporaryDirectory(dir=root.parent) as tmp:
        copy = Path(tmp) / "copy"
        shutil.copytree(root, copy)
        (Path(tmp) / "outside.md").touch()
        verify(copy)
        for name, injection in cases:
            target = copy / name
            data = target.read_bytes()
            try:
                if injection is None:
                    target.write_bytes(data.split(b"\n", 1)[1])
                else:
                    target.write_bytes(data + b"\n" + injection.encode())
                verify(copy)
            except Violation as error:
                print(f"PASS {error}")
            else:
                raise Violation(f"Gate D missed injected violation in {name}")
            finally:
                target.write_bytes(data)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["export", "verify", "self-test"])
    parser.add_argument("destination")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    try:
        if args.action == "export":
            export_tree(args.destination, args.force)
        elif args.action == "verify":
            verify(Path(args.destination).resolve())
            print("Gate D passed structure, SPDX, content and link checks")
        else:
            self_test(Path(args.destination).resolve())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"Export error: {error}", file=sys.stderr)
        return 2 if args.action == "export" else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
