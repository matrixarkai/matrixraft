#!/usr/bin/env python3
"""Collect baseline WAL segment lengths from configured benchmark voters."""

import concurrent.futures
from functools import partial
import json
import os
import shlex
import subprocess
import sys


SCAN = """
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
print(json.dumps({
    str(path.relative_to(root)): path.stat().st_size
    for path in (root / "wal").rglob("*.seg")
    if path.is_file()
}))
"""

ALLOCATIONS = """
import os
import struct
import sys

path, phase = sys.argv[1:]
with open(path, "r+b", buffering=0) as counter:
    assert os.fstat(counter.fileno()).st_size == 24
    counter.write(struct.pack("<Q", int(phase == "alloc-start")))
    if phase == "alloc-stop":
        calls, requested = struct.unpack("<QQ", counter.read(16))
        print(f'{{"calls": {calls}, "requested_bytes": {requested}}}')
    else:
        print("{}")
"""


def sample(voter, phase):
    prefix = f"MATRIXRAFT_BENCH_VOTER_{voter}_"
    host = os.environ[prefix + "SSH"]
    directory = os.environ[prefix + "DIR"]
    if phase in {"alloc-start", "alloc-stop"}:
        counter = os.path.join(directory, f"{voter}.alloc")
        arguments = [ALLOCATIONS, counter, phase]
    else:
        arguments = [SCAN, directory]
    command = shlex.join(["python3", "-c", *arguments])
    output = subprocess.check_output(
        ["ssh", "-T", "-o", "BatchMode=yes", "--", host, command],
        stdin=subprocess.DEVNULL,
        text=True,
        timeout=15,
    )
    result = json.loads(output)
    if phase in {"alloc-start", "alloc-stop"}:
        return {f"node-{voter}": result}
    return {f"node-{voter}/{path}": size for path, size in result.items()}


def main():
    phase, _, count = sys.argv[1:]
    voters = range(1, int(count) + 1)
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(voters)) as workers:
        segments = {
            path: size
            for sample_result in workers.map(partial(sample, phase=phase), voters)
            for path, size in sample_result.items()
        }
    print(json.dumps(segments, sort_keys=True))


if __name__ == "__main__":
    main()
