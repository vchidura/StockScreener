#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ] || [[ "$1" != "flow" && "$1" != "market" ]]; then
  echo "usage: run-capacity-replay-monitored.sh <flow|market>" >&2
  exit 2
fi

command_name="$1"
runtime_root="/data/runtime"
output_root="${runtime_root}/replay-output"
container_name="capacity-replay-azure-${command_name}-monitored"
iostat_output="${output_root}/iostat-${command_name}.txt"
cpu_output="${output_root}/cpu-${command_name}.txt"
running_flag="$(mktemp)"
iostat_pid=""
cpu_pid=""

cleanup() {
  rm -f "${running_flag}"
  if [ -n "${iostat_pid}" ]; then
    kill "${iostat_pid}" >/dev/null 2>&1 || true
  fi
  if [ -n "${cpu_pid}" ]; then
    wait "${cpu_pid}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

install -d -m 0700 "${output_root}"
iostat -dxm -y 1 > "${iostat_output}" &
iostat_pid="$!"
(
  while [ -e "${running_flag}" ]; do
    if docker inspect "${container_name}" >/dev/null 2>&1; then
      docker stats \
        --no-stream \
        --format '{{.CPUPerc}}' \
        "${container_name}" \
        || true
    fi
    sleep 1
  done
) > "${cpu_output}" &
cpu_pid="$!"

docker run \
  --rm \
  --name "${container_name}" \
  --network none \
  --cpus=1 \
  --memory 6g \
  --memory-swap 6g \
  --env PYTHONPATH=/backend \
  --env REALTIME_V3_MARKET_STATE_ENCODE=CACHED \
  --env REALTIME_V3_MARKET_STATE_HASH=CHECKPOINT \
  --env REALTIME_V3_MARKET_STATE_LOOP=V3 \
  --env REALTIME_V3_FLOW_LOOP=V3 \
  --env REALTIME_V3_OPTIONS_LATE_START=ON \
  --volume "${runtime_root}/replay-backend:/backend:ro" \
  --volume "${runtime_root}/replay-tools:/runner:ro" \
  --volume "${runtime_root}/replay-journal:/journal:ro" \
  --volume "${output_root}:/out" \
  sha256:e78957c5616d21fdc06228ce5db35417ed98e5fce5a31515d1403a2797264233 \
  python -B /runner/v4_capacity_replay.py \
  "${command_name}" \
  --journal /journal/options.sqlite \
  --out /out \
  --start 2026-11-20T15:10:00+00:00 \
  --end 2026-11-20T15:25:00+00:00 \
  --tag "_azure_monitored_1510_1525"

rm -f "${running_flag}"
wait "${cpu_pid}" || true
cpu_pid=""
kill "${iostat_pid}" >/dev/null 2>&1 || true
wait "${iostat_pid}" >/dev/null 2>&1 || true
iostat_pid=""

cpu_peak="$(
  awk '
    {
      gsub(/%/, "", $1)
      if (($1 + 0) > peak) peak = $1 + 0
    }
    END { printf "%.2f", peak }
  ' "${cpu_output}"
)"
disk_summary="$(
  awk '
    $1 == "sda" {
      iops = $2 + $8
      await = ($6 > $12 ? $6 : $12)
      if (iops > peak_iops) peak_iops = iops
      if ($3 > peak_read) peak_read = $3
      if ($9 > peak_write) peak_write = $9
      if (await > peak_await) peak_await = await
      if ($23 > peak_util) peak_util = $23
    }
    END {
      printf "peak_iops=%.2f peak_read_mib_s=%.2f peak_write_mib_s=%.2f peak_await_ms=%.2f peak_util_pct=%.2f",
        peak_iops, peak_read, peak_write, peak_await, peak_util
    }
  ' "${iostat_output}"
)"
echo "REPLAY_MONITOR command=${command_name} peak_cpu_pct=${cpu_peak} ${disk_summary}"
