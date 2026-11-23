#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "verify-post-nvme-conversion.sh must run as root" >&2
  exit 1
fi

lscpu | grep -E '^(Model name|CPU\(s\)|Thread\(s\) per core|Core\(s\) per socket):'
if [ "$(nproc)" -ne 8 ]; then
  echo "unexpected vCPU count: $(nproc)" >&2
  exit 1
fi

echo "DATA_MOUNT"
findmnt --noheadings --output SOURCE,UUID,TARGET /data
if [ "$(findmnt --noheadings --output UUID /data | xargs)" != \
  "9731ff11-3f0f-41a9-8246-73f1b8fb6081" ]; then
  echo "data disk UUID changed or is not mounted" >&2
  exit 1
fi

echo "SWAP"
cat /proc/swaps
if ! awk '
  NR > 1 && $1 == "/data/swapfile" { found = 1 }
  END { exit !found }
' /proc/swaps; then
  echo "data-disk swapfile is not active" >&2
  exit 1
fi

for service in postgresql docker; do
  state="$(systemctl is-active "${service}.service")"
  echo "SERVICE ${service}=${state}"
  if [ "${state}" != "active" ]; then
    exit 1
  fi
done
for service in alphaprocreener alphaprocreener-edge; do
  state="$(systemctl is-active "${service}.service" || true)"
  enabled="$(systemctl is-enabled "${service}.service" || true)"
  echo "PROVIDER_SERVICE ${service} active=${state} enabled=${enabled}"
  if [ "${state}" != "inactive" ] || [ "${enabled}" != "disabled" ]; then
    exit 1
  fi
done

database_bytes="$(
  sudo -u postgres psql \
    --dbname=stocks_realtime_v2 \
    --tuples-only \
    --no-align \
    --set ON_ERROR_STOP=1 \
    --command 'SELECT pg_database_size(current_database())'
)"
echo "DATABASE stocks_realtime_v2 bytes=${database_bytes}"

docker_root="$(docker info --format '{{.DockerRootDir}}')"
echo "DOCKER_ROOT=${docker_root}"
if [ "${docker_root}" != "/data/docker" ]; then
  exit 1
fi

image_count=0
while IFS= read -r image; do
  docker image inspect "${image}" >/dev/null
  echo "RUNTIME_IMAGE ${image}=present"
  image_count=$((image_count + 1))
done < <(
  jq --raw-output '.services[].image' /data/runtime/compose.azure.json \
    | sort -u
)
if [ "${image_count}" -ne 7 ]; then
  echo "unexpected runtime image count: ${image_count}" >&2
  exit 1
fi

clock_state="$(timedatectl show --property=NTPSynchronized --value)"
echo "CLOCK_NTP_SYNCHRONIZED=${clock_state}"
if [ "${clock_state}" != "yes" ]; then
  exit 1
fi
echo "POST_NVME_CONVERSION=PASS"
