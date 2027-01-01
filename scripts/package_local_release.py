"""Build a two-binary local archive for either shell front end (Python 3.11+)."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import tomllib
import zipfile

ROOT = Path(__file__).resolve().parents[1]
LICENSES = ("NOTICE", "THIRD_PARTY_LICENSES.md", "LICENSE-LGPL-3.0",
            "LICENSE-APACHE", "LICENSE-MIT")


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True, encoding="utf-8")


def build(target, profile):
    args = ["cargo", "build", "--locked", "-p", "velo-cli", "-p", "velot", "--bins"]
    if target:
        args.extend(["--target", target])
    if profile == "release":
        args.append("--release")
    subprocess.run(args, cwd=ROOT, check=True)
    metadata = json.loads(output("cargo", "metadata", "--locked", "--no-deps",
                                 "--format-version", "1"))
    return Path(metadata["target_directory"]) / (target or "") / (
        "release" if profile == "release" else "debug")


def checksum(path, name):
    with path.open("rb") as f:
        return f"{hashlib.file_digest(f, 'sha256').hexdigest()}  {name}\n"


def package(out, binaries, target, version):
    windows = "-windows-" in target
    ext = ".exe" if windows else ""
    stem = f"velo-v{version}-{target}"
    filename = stem + (".zip" if windows else ".tar.gz")
    files = {name: ROOT / name for name in LICENSES}
    files.update({"install.sh": ROOT / "scripts/install-local.sh",
                  "install.ps1": ROOT / "scripts/install-local.ps1"})
    for binary in ("velo", "velot"):
        files[f"bin/{binary}{ext}"] = binaries / (binary + ext)

    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        base = Path(tmp) / stem
        (base / "bin").mkdir(parents=True)
        for name, src in files.items():
            if not src.is_file() or src.is_symlink():
                raise SystemExit(f"Missing or unsafe package input: {src}")
            shutil.copyfile(src, base / name)
        sums = "".join(checksum(base / name, name) for name in sorted(files))
        (base / "SHA256SUMS").write_text(sums, encoding="ascii", newline="\n")
        archive = Path(tmp) / filename
        names = sorted([*files, "SHA256SUMS"])
        if windows:
            with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
                for name in names:
                    z.write(base / name, f"{stem}/{name}")
                entries = z.namelist()
        else:
            with tarfile.open(archive, "w:gz") as tar:
                for name in names:
                    info = tar.gettarinfo(base / name, f"{stem}/{name}")
                    # Use target permissions even on a host without Unix mode bits.
                    info.mode = 0o755 if name.startswith("bin/") or name == "install.sh" else 0o644
                    info.uid = info.gid = 0
                    info.uname = info.gname = ""
                    with (base / name).open("rb") as f:
                        tar.addfile(info, f)
                entries = tar.getnames()
        if (entries != [f"{stem}/{name}" for name in names] or
                any(Path(n).name.lower() in ("velod", "velod.exe") for n in entries)):
            raise SystemExit("Unexpected archive contents")
        digest = checksum(archive, filename)
        os.replace(archive, out / filename)
        (out / "SHA256SUMS").write_text(digest, encoding="ascii", newline="\n")
        print(digest, end="")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "dist")
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--profile", choices=["release", "dev"], default="release")
    args = parser.parse_args()
    target = args.target or re.search(r"^host: (.+)$", output("rustc", "-vV"), re.M)[1]
    version = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))[
        "workspace"]["package"]["version"]
    if not re.fullmatch(r"[A-Za-z0-9_]+(?:-[A-Za-z0-9_]+)+", target):
        parser.error("Invalid target triple")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.+-]+)?", version):
        parser.error("Invalid workspace version")
    package(args.out_dir, args.bin_dir or build(args.target, args.profile), target, version)


if __name__ == "__main__":
    main()
