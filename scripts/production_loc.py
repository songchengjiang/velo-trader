"""Count nonblank, non-comment lines under workspace src trees for a Git revision."""
import io
import re
import subprocess
import sys
import tarfile
from collections import Counter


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


for revision in sys.argv[1:] or ["HEAD"]:
    archive = subprocess.check_output(["git", "archive", revision, "apps", "crates"])
    counts = Counter()
    with tarfile.open(fileobj=io.BytesIO(archive)) as tree:
        for file in tree:
            if not re.fullmatch(r"(apps|crates)/[^/]+/src/.+\.rs", file.name):
                continue
            if re.search(r"/tests?[/.]|_tests?\.rs$", file.name):
                continue
            counts[file.name.split("/")[1]] += count(tree.extractfile(file).read().decode())
    print(revision, counts.total(), dict(sorted(counts.items())))
