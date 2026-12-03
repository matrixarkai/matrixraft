#!/usr/bin/env python3
"""Launch a benchmark voter on an explicitly configured SSH host."""

import os
import shlex
import signal
import subprocess
import sys


SUPERVISOR = """
import os
import select
import subprocess
import sys

environment = os.environ.copy()
preload = environment.pop("MATRIXRAFT_BENCH_PEER_PRELOAD", None)
if preload is not None:
    environment["LD_PRELOAD"] = preload
with subprocess.Popen(sys.argv[1:], stdin=subprocess.DEVNULL, env=environment) as voter:
    try:
        while voter.poll() is None:
            readable, _, _ = select.select([sys.stdin], [], [], 0.1)
            if readable and not os.read(sys.stdin.fileno(), 4096):
                voter.kill()
                voter.wait()
                sys.exit(0)
        sys.exit(voter.returncode)
    finally:
        if voter.poll() is None:
            voter.kill()
"""


def main():
    voter_id, _, *arguments = sys.argv[1:]
    prefix = f"MATRIXRAFT_BENCH_VOTER_{voter_id}_"
    host = os.environ[prefix + "SSH"]
    binary = os.environ[prefix + "BIN"]
    directory = os.environ[prefix + "DIR"]
    forwarded = {
        name: value
        for name, value in os.environ.items()
        if name.startswith("MATRIXRAFT_PROCESS_TEST_")
        or (name.startswith("MATRIXRAFT_BENCH_VOTER_") and name.endswith("_ADDR"))
        or name in {"MATRIXRAFT_BENCH_EARLY_SEND", "MATRIXRAFT_BENCH_DEFERRED_PARALLEL",
                    "MATRIXRAFT_BENCH_OVERLAP_WRITE_REPLIES",
                    "MATRIXRAFT_BENCH_LEASE_HTTP",
                    "MATRIXRAFT_BENCH_HTTP_FRESH_READS",
                    "MATRIXRAFT_BENCH_LEASE_ROCKSDB_LIB",
                    "MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST",
                    "MATRIXRAFT_BENCH_WAL_ZERO_FILL_BYTES",
                    "MATRIXRAFT_BENCH_COMPACT_WATERMARKS",
                    "MATRIXRAFT_BENCH_EARLY_QUORUM_ONLY",
                    "MATRIXRAFT_BENCH_ELECTION_TICK_MS",
                    "MATRIXRAFT_BENCH_WAL_PREALLOCATE_BYTES"}
    }
    baseline = os.environ.get("MATRIXRAFT_BENCH_BASELINE_VOTER") == "1"
    if baseline:
        if os.environ.get("RAFT_EXAMPLE_BOOT") == "1":
            forwarded["RAFT_EXAMPLE_BOOT"] = "1"
        paths = {
            "-wal_dir": "wal",
            "-fsm_dir": "fsm",
            "-snapshot_dir": "snapshot",
            "-log_file": "LOG",
        }
        for index, argument in enumerate(arguments):
            flag = argument.partition("=")[0]
            if flag in paths:
                arguments[index] = f"{flag}={os.path.join(directory, paths[flag])}"
    else:
        forwarded["MATRIXRAFT_PROCESS_TEST_DIR"] = directory
    if "MATRIXRAFT_BENCH_REMOTE_ALLOCATIONS" in os.environ:
        forwarded["MATRIXRAFT_BENCH_PEER_PRELOAD"] = os.environ[prefix + "ALLOC_PRELOAD"]
        forwarded["MATRIXRAFT_ALLOC_FILE"] = os.path.join(directory, f"{voter_id}.alloc")
    remote = shlex.join([
        "env", *(f"{name}={value}" for name, value in forwarded.items()),
        "python3", "-c", SUPERVISOR, binary, *arguments,
    ])
    command = ["ssh", "-T", "-o", "BatchMode=yes", "--", host, remote]
    if not baseline:
        os.execvp("ssh", command)

    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with subprocess.Popen(command, stdin=subprocess.PIPE) as connection:
        while not stopping:
            try:
                return connection.wait(timeout=0.1)
            except subprocess.TimeoutExpired:
                pass
        connection.stdin.close()
        try:
            return connection.wait(timeout=5)
        except subprocess.TimeoutExpired:
            connection.kill()
            return connection.wait()


if __name__ == "__main__":
    sys.exit(main())
