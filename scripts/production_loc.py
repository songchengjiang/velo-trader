"""Count production Rust LOC for Git revisions or the current --worktree."""
import io
import re
import subprocess
import sys
import tarfile
from collections import Counter
from pathlib import Path


def count(text):
    total, skip, depth, block = 0, False, 0, False
    for line in text.splitlines():
        line = line.strip()
        if block or line.startswith("/*"):
            block = "*/" not in line
            continue
        if not line or line.startswith("//"):
            continue
        if line == "#[cfg(test)]" or line == "#[test]":
            skip = True
        if skip:
            depth += line.count("{") - line.count("}")
            if depth == 0 and ("}" in line or line.endswith(";")):
                skip = False
            continue
        total += 1
    return total


def production(name):
    return re.fullmatch(r"(apps|crates)/[^/]+/src/.+\.rs", name) and not re.search(
        r"/tests?[/.]|_tests?(?:/|\.rs$)", name
    )


def sources(revision):
    if revision == "--worktree":
        names = subprocess.check_output([
            "git", "ls-files", "--cached", "--others", "--exclude-standard",
            "-z", "--", "apps", "crates",
        ])
        for name in sorted(set(names.decode().split("\0"))):
            if production(name) and Path(name).is_file():
                yield name, Path(name).read_text(encoding="utf-8")
        return
    archive = subprocess.check_output(["git", "archive", revision, "apps", "crates"])
    with tarfile.open(fileobj=io.BytesIO(archive)) as tree:
        for file in tree:
            if file.isfile() and production(file.name):
                yield file.name, tree.extractfile(file).read().decode()


if __name__ == "__main__":
    for revision in sys.argv[1:] or ["HEAD"]:
        counts = Counter()
        for name, source in sources(revision):
            counts[name.split("/")[1]] += count(source)
        print(revision, counts.total(), dict(sorted(counts.items())))
