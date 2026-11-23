#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: validate-restored-runtime.sh <runtime-root> <runtime-compose> <database-name>" >&2
  exit 2
fi
if [ "$(id -u)" -ne 0 ]; then
  echo "validate-restored-runtime.sh must run as root" >&2
  exit 1
fi

runtime_root="$1"
runtime_compose="$2"
database_name="$3"
secret_root="${runtime_root}/docker-secrets"
required_secrets=(
  realtime_v2_admin_dsn
  realtime_v2_api_dsn
  realtime_v2_app_dsn
  realtime_v2_provider_key
  realtime_v2_finnhub_key
)

reference_metadata=""
for name in "${required_secrets[@]}"; do
  path="${secret_root}/${name}"
  if [ ! -s "${path}" ]; then
    echo "runtime secret is missing or empty: ${name}" >&2
    exit 1
  fi
  metadata="$(stat --format='%u:%g:%a' "${path}")"
  if [ -z "${reference_metadata}" ]; then
    reference_metadata="${metadata}"
  elif [ "${metadata}" != "${reference_metadata}" ]; then
    echo "runtime secret metadata differs: ${name}=${metadata} expected=${reference_metadata}" >&2
    exit 1
  fi
  echo "RUNTIME_SECRET ${name} nonempty=yes metadata=${metadata}"
done

docker compose -f "${runtime_compose}" config --quiet
echo "RUNTIME_COMPOSE_CONFIG=PASS"

inventory() {
  directory="$1"
  files="$(find "${directory}" -type f -printf '.' | wc -c)"
  bytes="$(
    find "${directory}" -type f -printf '%s\n' \
      | awk '{ total += $1 } END { print total + 0 }'
  )"
  printf '%s:%s' "${files}" "${bytes}"
}

for mapping in \
  "advanced-journals:alpha-research-realtime-v2-advanced-journals" \
  "advanced-reports:alpha-research-realtime-v2-advanced-reports" \
  "retention:alpha-research-realtime-v2-retention-production-v1"; do
  source_name="${mapping%%:*}"
  volume_name="${mapping#*:}"
  source_directory="${runtime_root}/restore/${source_name}"
  volume_directory="$(
    docker volume inspect --format '{{.Mountpoint}}' "${volume_name}"
  )"
  source_inventory="$(inventory "${source_directory}")"
  volume_inventory="$(inventory "${volume_directory}")"
  if [ "${source_inventory}" != "${volume_inventory}" ]; then
    echo "runtime volume differs: ${volume_name} staged=${source_inventory} volume=${volume_inventory}" >&2
    exit 1
  fi
  echo "RUNTIME_VOLUME ${volume_name} inventory=${source_inventory} match=yes"
done

database_validation="$(
  sudo -u postgres psql \
    --dbname="${database_name}" \
    --tuples-only \
    --no-align \
    --set ON_ERROR_STOP=1 <<'SQL'
SELECT json_build_object(
  'database_bytes', pg_database_size(current_database()),
  'advanced_options_flow_package_evidence',
    (SELECT COUNT(*) FROM rt.advanced_options_flow_package_evidence),
  'detector_event_inputs',
    (SELECT COUNT(*) FROM rt.detector_event_inputs)
)::text;
SQL
)"
echo "DATABASE_VALIDATION=${database_validation}"
