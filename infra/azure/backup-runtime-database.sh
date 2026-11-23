#!/usr/bin/env bash
set -euo pipefail

database_name="${1:-stocks_realtime_v2}"
backup_directory="${2:-/data/backups}"
retention_days="${3:-14}"

if [ "$(id -u)" -ne "$(id -u postgres)" ]; then
  echo "backup-runtime-database.sh must run as postgres" >&2
  exit 1
fi
if ! [[ "${retention_days}" =~ ^[0-9]+$ ]]; then
  echo "retention days must be a non-negative integer" >&2
  exit 2
fi

umask 077
timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
target="${backup_directory}/${database_name}-${timestamp}.dump"
temporary="${target}.partial"
mkdir -p "${backup_directory}"
trap 'rm -f "${temporary}"' EXIT

pg_dump \
  --dbname="${database_name}" \
  --format=custom \
  --compress=6 \
  --no-owner \
  --no-privileges \
  --file="${temporary}"
pg_restore --list "${temporary}" >/dev/null
mv "${temporary}" "${target}"
trap - EXIT

find "${backup_directory}" \
  -maxdepth 1 \
  -type f \
  -name "${database_name}-*.dump" \
  -mtime "+${retention_days}" \
  -delete

printf 'DATABASE_BACKUP_COMPLETE path=%s bytes=%s\n' \
  "${target}" \
  "$(stat --format='%s' "${target}")"
