#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: run-cpu-benchmarks.sh <image-id> <benchmark-script>" >&2
  exit 2
fi

image_id="$1"
benchmark_script="$2"
if [ ! -f "${benchmark_script}" ]; then
  echo "benchmark script is missing: ${benchmark_script}" >&2
  exit 1
fi

lscpu | grep -E '^(Model name|CPU\\(s\\)|Thread\\(s\\) per core|Core\\(s\\) per socket):'
for iteration in 1 2 3; do
  printf 'SINGLE iteration=%s ' "${iteration}"
  docker run \
    --rm \
    --network none \
    --cpus=1 \
    --entrypoint python \
    --volume "${benchmark_script}:/benchmark.py:ro" \
    "${image_id}" \
    /benchmark.py
done

result_directory="$(mktemp -d)"
trap 'rm -rf "${result_directory}"' EXIT
for iteration in $(seq 1 8); do
  docker run \
    --rm \
    --network none \
    --cpus=1 \
    --entrypoint python \
    --volume "${benchmark_script}:/benchmark.py:ro" \
    "${image_id}" \
    /benchmark.py \
    > "${result_directory}/${iteration}.txt" &
done
wait
for iteration in $(seq 1 8); do
  printf 'PARALLEL iteration=%s ' "${iteration}"
  cat "${result_directory}/${iteration}.txt"
done
