#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: baseline_raft_native_kvbench_adapter.sh --workload ID --node-count 3|5 --iterations N --batch-size N [--payload-size-bytes N] [--wal-dir PATH] [--snapshot-dir PATH] [--baseline_raft-root PATH]

Runs BaselineRaft's native example/kv kvserver+kvbench path for the workloads that
the native example can honestly cover, then emits one RustRaft benchmark sample
JSON object on stdout.

This adapter is a bridge, not production parity. It reports unsupported
production workloads as correctness_failed samples so the full
BaselineRaft-vs-RustRaft report remains fail-closed until a complete
baseline_raft_parity_benchmark harness exists.
USAGE
}

workload=""
node_count=3
iterations=128
batch_size=16
payload_size_bytes="${BASELINE_RAFT_NATIVE_RECORD_LENGTH:-128}"
wal_dir=""
snapshot_dir=""
baseline_raft_root="${BASELINE_RAFT_ROOT:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --workload)
      workload="$2"
      shift 2
      ;;
    --node-count)
      node_count="$2"
      shift 2
      ;;
    --iterations)
      iterations="$2"
      shift 2
      ;;
    --batch-size)
      batch_size="$2"
      shift 2
      ;;
    --payload-size-bytes)
      payload_size_bytes="$2"
      shift 2
      ;;
    --wal-dir)
      wal_dir="$2"
      shift 2
      ;;
    --snapshot-dir)
      snapshot_dir="$2"
      shift 2
      ;;
    --baseline_raft-root)
      baseline_raft_root="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -z "$workload" ]]; then
  echo "missing --workload" >&2
  exit 2
fi

json_string() {
  python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$1"
}

blockers_json() {
  python3 - "$1" <<'PY'
import json
import os
import sys

blockers = [
    line.strip()
    for line in os.environ.get("BASELINE_RAFT_NATIVE_PREFLIGHT_BLOCKERS", "").splitlines()
    if line.strip()
]
specific = sys.argv[1]
if specific:
    blockers.append(specific)
deduped = []
for blocker in blockers:
    if blocker not in deduped:
        deduped.append(blocker)
print(json.dumps(deduped))
PY
}

emit_sample() {
  local correctness="$1"
  local operation_count="$2"
  local p50="$3"
  local p99="$4"
  local throughput="$5"
  local binary_path="$6"
  local revision="$7"
  local profile="$8"
  local blocker="${9:-}"
  local sample_blockers_json
  sample_blockers_json="$(blockers_json "$blocker")"
  cat <<JSON
{
  "workload": $(json_string "$workload"),
  "engine": "baseline_raft",
  "engine_source": "real_baseline_raft",
  "binary_path": $(json_string "$binary_path"),
  "git_revision": $(json_string "$revision"),
  "build_profile": $(json_string "$profile"),
  "harness_kind": "native_kvbench_partial",
  "node_count": $node_count,
  "operation_count": $operation_count,
  "p50_latency_micros": $p50,
  "p99_latency_micros": $p99,
  "throughput_ops_per_sec": $throughput,
  "correctness_passed": $correctness,
  "blockers": $sample_blockers_json
}
JSON
}

unsupported_workload_sample() {
  local reason="$1"
  local blocker="benchmark:baseline_raft_native_kvbench_unsupported:$workload:$reason"
  echo "$blocker" >&2
  emit_sample false "$operation_count" 1000000000 1000000000 1.0 "" "" "native-kvbench-partial" "$blocker"
}

operation_count="$iterations"
if [[ "$workload" == "batched_writes" || "$workload" == "replication_batching" ]]; then
  operation_count=$((iterations * batch_size))
fi

case "$workload" in
  single_key_writes)
    ;;
  read_index_reads|lease_reads)
    unsupported_workload_sample "native Get waits for a leader-local applied index and does not select this read guarantee"
    exit 0
    ;;
  batched_writes|replication_batching)
    unsupported_workload_sample "single-key RPC with one in-flight request cannot measure batching"
    exit 0
    ;;
  wal_fsync|snapshot_install_catchup|snapshot_streaming|leader_transfer_under_load)
    unsupported_workload_sample "requires full BaselineRaft parity harness"
    exit 0
    ;;
  *)
    unsupported_workload_sample "unknown workload"
    exit 0
    ;;
esac

if [[ "$node_count" != "3" && "$node_count" != "5" ]]; then
  blocker="benchmark:baseline_raft_native_kvbench_unsupported_node_count:$node_count"
  echo "$blocker" >&2
  emit_sample false "$operation_count" 1000000000 1000000000 1.0 "" "" "native-kvbench-partial" "$blocker"
  exit 0
fi

if [[ -z "$baseline_raft_root" || ! -d "$baseline_raft_root" ]]; then
  blocker="benchmark:real_baseline_raft_missing:${baseline_raft_root:-unset}"
  echo "$blocker" >&2
  emit_sample false "$operation_count" 1000000000 1000000000 1.0 "" "" "native-kvbench-partial" "$blocker"
  exit 0
fi

kvserver="${BASELINE_RAFT_KVSERVER_BIN:-$baseline_raft_root/build/example/kv/kvserver}"
kvbench="${BASELINE_RAFT_KVBENCH_BIN:-$baseline_raft_root/build/example/kv/kvbench}"

if [[ ! -x "$kvserver" && ! -f "$kvserver" ]]; then
  blocker="benchmark:baseline_raft_kvserver_binary_missing:$kvserver"
  echo "$blocker" >&2
  emit_sample false "$operation_count" 1000000000 1000000000 1.0 "" "" "native-kvbench-partial" "$blocker"
  exit 0
fi

if [[ ! -x "$kvbench" && ! -f "$kvbench" ]]; then
  blocker="benchmark:baseline_raft_kvbench_binary_missing:$kvbench"
  echo "$blocker" >&2
  emit_sample false "$operation_count" 1000000000 1000000000 1.0 "" "" "native-kvbench-partial" "$blocker"
  exit 0
fi

revision="$(git -C "$baseline_raft_root" rev-parse HEAD 2>/dev/null || true)"
build_profile="${BASELINE_RAFT_BUILD_PROFILE:-native-kvbench}"
if [[ -n "$wal_dir" ]]; then
  work_dir="$wal_dir"
elif [[ -n "${BASELINE_RAFT_NATIVE_WORK_DIR:-}" ]]; then
  work_dir="$BASELINE_RAFT_NATIVE_WORK_DIR"
else
  work_dir="$(mktemp -d "${TMPDIR:-/tmp}/rustraft-baseline_raft-kvbench.XXXXXX")"
fi
mkdir -p "$work_dir"
if [[ -n "$snapshot_dir" ]]; then
  mkdir -p "$snapshot_dir"
fi

cleanup() {
  if [[ -n "${server_pids:-}" ]]; then
    for pid in $server_pids; do
      kill "$pid" >/dev/null 2>&1 || true
    done
    wait $server_pids >/dev/null 2>&1 || true
  fi
  if [[ -z "${BASELINE_RAFT_NATIVE_KEEP_WORK_DIR:-}" ]]; then
    rm -rf "$work_dir"
  fi
}
trap cleanup EXIT

server_pids=""
peers=""
addresses=""
voter_hosts=()
if [[ -n "${BASELINE_RAFT_NATIVE_VOTER_HOSTS:-}" ]]; then
  IFS=, read -r -a voter_hosts <<< "$BASELINE_RAFT_NATIVE_VOTER_HOSTS"
  if [[ ${#voter_hosts[@]} -ne $node_count || "$BASELINE_RAFT_NATIVE_VOTER_HOSTS" == *, ]]; then
    echo "BASELINE_RAFT_NATIVE_VOTER_HOSTS requires one host per voter" >&2
    exit 2
  fi
  for host in "${voter_hosts[@]}"; do
    if [[ ! "$host" =~ ^[a-zA-Z0-9.-]+$ ]]; then
      echo "invalid baseline voter host: $host" >&2
      exit 2
    fi
  done
fi

for ((id = 1; id <= node_count; id++)); do
  base_port=$((19390 + id * 100))
  host="${voter_hosts[id-1]:-127.0.0.1}"
  peers="${peers:+$peers,}$id,$host:$((base_port + 1)),$host:$((base_port + 2))"
  addresses="${addresses:+$addresses,}$id,$host:$base_port"
done

for ((id = 1; id <= node_count; id++)); do
  base_port=$((19390 + id * 100))
  host="${voter_hosts[id-1]:-127.0.0.1}"
  node_dir="$work_dir/node-$id"
  mkdir -p "$node_dir"
  command=("$kvserver")
  if [[ -n "${BASELINE_RAFT_NATIVE_VOTER_LAUNCHER:-}" ]]; then
    command=("$BASELINE_RAFT_NATIVE_VOTER_LAUNCHER" "$id" "$kvserver")
  fi
  boot=(env RAFT_EXAMPLE_BOOT=1)
  if [[ "${BASELINE_RAFT_NATIVE_REOPEN:-0}" == 1 ]]; then
    boot=(env -u RAFT_EXAMPLE_BOOT)
  fi
  "${boot[@]}" MATRIXRAFT_BENCH_BASELINE_VOTER=1 "${command[@]}" \
    -id="$id" \
    -kv_addr="$host:$base_port" \
    -raft_addr="$host:$((base_port + 1))" \
    -snapshot_addr="$host:$((base_port + 2))" \
    -peers="$peers" \
    -wal_dir="$node_dir/wal" \
    -fsm_dir="$node_dir/fsm" \
    -snapshot_dir="$node_dir/snapshot" \
    -shard=1 \
    -log_file="$node_dir/LOG" \
    -log_level=2 \
    -metrics_on=false \
    >"$node_dir/stdout.log" 2>"$node_dir/stderr.log" &
  server_pids="$server_pids $!"
done

sleep "${BASELINE_RAFT_NATIVE_STARTUP_SECONDS:-5}"

if ! kill -0 $server_pids >/dev/null 2>&1; then
  blocker="benchmark:baseline_raft_native_cluster_start_failed:$work_dir"
  echo "$blocker" >&2
  emit_sample false "$operation_count" 1000000000 1000000000 1.0 "$kvbench" "$revision" "$build_profile" "$blocker"
  exit 0
fi

scan_wal_segments() {
  if [[ -n "${BASELINE_RAFT_NATIVE_WAL_SCANNER:-}" ]]; then
    "$BASELINE_RAFT_NATIVE_WAL_SCANNER" "$1" "$work_dir" "$node_count"
    return
  fi
  python3 - "$work_dir" <<'PY'
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
segments = {
    str(path.relative_to(root)): path.stat().st_size
    for path in root.glob("node-*/wal/**/*.seg")
    if path.is_file()
}
print(json.dumps(segments))
PY
}

wal_before="$(scan_wal_segments before)" || wal_before=""
allocation_sample=""
allocation_started=false
if [[ -n "${MATRIXRAFT_BENCH_REMOTE_ALLOCATIONS:-}" && -n "${BASELINE_RAFT_NATIVE_WAL_SCANNER:-}" ]]; then
  if "$BASELINE_RAFT_NATIVE_WAL_SCANNER" alloc-start "$work_dir" "$node_count" >/dev/null; then
    allocation_started=true
  fi
fi
bench_log="$work_dir/kvbench.log"
bench_status=0
"$kvbench" \
  -begin_threads=1 \
  -threads=1 \
  -threads_step=1 \
  -threads_per_step_sleep_seconds=0 \
  -threads_step_sleep_seconds=0 \
  -num_connection_group=1 \
  -address="$addresses" \
  -log_detail=false \
  -shard_num=1 \
  -data_begin=0 \
  -data_end=100000000 \
  -operation="$operation_count" \
  -read_write_ratio=0 \
  -record_length="$payload_size_bytes" \
  -report_intervals="${BASELINE_RAFT_NATIVE_REPORT_INTERVAL_SECONDS:-0}" \
  >"$bench_log" 2>&1 || bench_status=$?

if [[ "$allocation_started" == true ]]; then
  allocation_sample="$("$BASELINE_RAFT_NATIVE_WAL_SCANNER" alloc-stop "$work_dir" "$node_count")" || allocation_sample=""
fi
wal_after="$(scan_wal_segments after)" || wal_after=""
python3 - "$bench_log" "$operation_count" "$kvbench" "$revision" "$build_profile" "$workload" "$node_count" "$payload_size_bytes" "$wal_before" "$wal_after" "${BASELINE_RAFT_NATIVE_WAL_SCANNER:-}" "${MATRIXRAFT_BENCH_REMOTE_ALLOCATIONS:-}" "$allocation_sample" "$bench_status" "$iterations" "$batch_size" <<'PY'
from decimal import Decimal
import json
import re
import sys

(
    log_path, operation_count, binary_path, revision, profile, workload,
    node_count, payload_size, wal_before_json, wal_after_json, wal_scanner,
    remote_allocations, allocation_json, bench_status, iterations, batch_size,
) = sys.argv[1:]
text = open(log_path, "r", encoding="utf-8", errors="replace").read()
pattern = re.compile(
    r"(READ|WRITE)\s+Takes\(s\):\s*([0-9.]+),\s*Count:\s*(\d+),"
    r"\s*OPS:\s*[0-9.]+,\s*Avg\(us\):\s*\d+,"
    r"(?:\s*P50\(us\):\s*(\d+),)?"
    r"\s*P95\(us\):\s*\d+,\s*P99\(us\):\s*(\d+)"
)
method = "WRITE"
matches = [entry for entry in pattern.findall(text) if entry[0] == method]
completed = sum(int(entry[2]) for entry in matches)
duration_micros = sum(int(Decimal(entry[1]) * 1_000_000) for entry in matches)
blockers = []
if int(bench_status) != 0:
    blockers.append(f"benchmark:baseline_raft_native_kvbench_exit_status:{bench_status}")
if not matches:
    blockers.append("benchmark:baseline_raft_native_kvbench_no_matching_report")
if completed != int(operation_count):
    blockers.append("benchmark:baseline_raft_native_kvbench_operation_count_mismatch")
if len(matches) > 1:
    blockers.append("benchmark:baseline_raft_native_kvbench_multiple_latency_windows")
median = int(matches[0][3] or 0) if len(matches) == 1 else 0
tail = int(matches[0][4]) if len(matches) == 1 else 0
if len(matches) == 1 and (median <= 0 or tail < median):
    blockers.append("benchmark:baseline_raft_native_kvbench_percentiles_unavailable")
if duration_micros <= 0:
    blockers.append("benchmark:baseline_raft_native_kvbench_elapsed_unavailable")
elif duration_micros < max(completed, tail):
    blockers.append("benchmark:baseline_raft_native_kvbench_elapsed_too_short")
def load_segments(raw):
    try:
        segments = json.loads(raw)
    except ValueError:
        return {}
    if not isinstance(segments, dict) or any(
        type(size) is not int or size < 0 for size in segments.values()
    ):
        return {}
    return segments

wal_before = load_segments(wal_before_json)
wal_after = load_segments(wal_after_json)
wal_growth = None
if wal_before and all(wal_after.get(path, -1) >= size for path, size in wal_before.items()):
    wal_growth = sum(wal_after.values()) - sum(wal_before.values())
voters = {f"node-{index}" for index in range(1, int(node_count) + 1)}
if wal_scanner:
    if wal_growth is None or any(
        {path.partition("/")[0] for path in segments} != voters
        for segments in (wal_before, wal_after)
    ):
        wal_growth = None
        blockers.append("benchmark:baseline_raft_native_remote_wal_sample_unavailable")
allocation_totals = {}
if remote_allocations:
    try:
        rows = json.loads(allocation_json)
        fields = ("calls", "requested_bytes")
        if set(rows) != voters or any(
            type(row[field]) is not int or row[field] < 0
            for row in rows.values()
            for field in fields
        ):
            raise ValueError("incomplete allocation sample")
        allocation_totals = {
            f"process_allocation_{field}": sum(row[field] for row in rows.values())
            for field in fields
        }
        if not all(allocation_totals.values()):
            raise ValueError("empty allocation sample")
    except (ValueError, AttributeError, KeyError, TypeError):
        allocation_totals = {}
        blockers.append("benchmark:baseline_raft_native_remote_allocation_sample_unavailable")
completed_payload_bytes = completed * int(payload_size)
sample = {
    **allocation_totals,
    "workload": workload,
    "engine": "baseline_raft",
    "engine_source": "real_baseline_raft",
    "binary_path": binary_path,
    "git_revision": revision or None,
    "build_profile": profile,
    "harness_kind": "native_kvbench_partial",
    "implementation": "baseline_raft",
    "node_count": int(node_count),
    "group_count": 1,
    "iterations_per_workload": int(iterations),
    "batch_size": int(batch_size),
    "payload_size_bytes": int(payload_size),
    "timed_iteration_count": completed,
    "operations_per_timed_iteration": 1,
    "total_duration_micros": duration_micros,
    "operation_count": completed,
    "p50_latency_micros": median,
    "p99_latency_micros": tail,
    "throughput_ops_per_sec": completed * 1_000_000 / duration_micros if duration_micros > 0 else 0,
    "wal_segment_growth_bytes": wal_growth,
    "wal_segment_bytes_per_completed_payload_byte": (
        wal_growth / completed_payload_bytes
        if method == "WRITE" and wal_growth is not None and completed_payload_bytes > 0
        else None
    ),
    "correctness_passed": not blockers,
    "blockers": blockers,
}
print(json.dumps(sample, indent=2))
PY
