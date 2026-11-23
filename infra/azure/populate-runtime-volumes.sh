#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: populate-runtime-volumes.sh <runtime-root>" >&2
  exit 2
fi
if [ "$(id -u)" -ne 0 ]; then
  echo "populate-runtime-volumes.sh must run as root" >&2
  exit 1
fi

runtime_root="$1"
for mapping in \
  "advanced-journals:alpha-research-realtime-v2-advanced-journals" \
  "advanced-reports:alpha-research-realtime-v2-advanced-reports" \
  "retention:alpha-research-realtime-v2-retention-production-v1"; do
  source_name="${mapping%%:*}"
  volume_name="${mapping#*:}"
  source_directory="${runtime_root}/restore/${source_name}"
  if [ ! -d "${source_directory}" ]; then
    echo "staged runtime input is missing: ${source_directory}" >&2
    exit 1
  fi
  docker volume create "${volume_name}" >/dev/null
  target_directory="$(
    docker volume inspect \
      --format '{{.Mountpoint}}' \
      "${volume_name}"
  )"
  rsync \
    --archive \
    --hard-links \
    --delete \
    --no-owner \
    --no-group \
    --info=stats2 \
    "${source_directory}/" \
    "${target_directory}/"
done

docker network inspect alpha-research-realtime-v2-application >/dev/null 2>&1 \
  || docker network create alpha-research-realtime-v2-application >/dev/null
echo "AZURE_RUNTIME_VOLUMES_POPULATED"
