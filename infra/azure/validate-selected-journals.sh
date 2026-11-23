#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: validate-selected-journals.sh <journal-root> <generation> <generation...>" >&2
  exit 2
fi

journal_root="$1"
shift

for generation in "$@"; do
  generation_root="${journal_root}/options-acquisition/${generation}"
  if [ ! -d "${generation_root}" ]; then
    echo "selected generation is missing: ${generation}" >&2
    exit 1
  fi

  file_count="$(
    find "${generation_root}" -type f -printf '.' | wc -c
  )"
  byte_count="$(
    find "${generation_root}" -type f -printf '%s\n' \
      | awk '{ total += $1 } END { print total + 0 }'
  )"
  manifest_sha256="$(
    (
      cd "${generation_root}"
      find . -type f -printf '%P\t%s\n' \
        | LC_ALL=C sort \
        | sha256sum \
        | awk '{ print $1 }'
    )
  )"

  validation_parent="$(dirname "${journal_root}")"
  validation_root="$(
    mktemp -d "${validation_parent}/sqlite-integrity.XXXXXX"
  )"
  trap 'rm -rf "${validation_root}"' EXIT
  sqlite_count=0
  while IFS= read -r -d '' database; do
    sqlite_count=$((sqlite_count + 1))
    database_name="$(basename "${database}")"
    cp --archive "${database}" "${validation_root}/${database_name}"
    for suffix in -wal -shm; do
      if [ -f "${database}${suffix}" ]; then
        cp --archive \
          "${database}${suffix}" \
          "${validation_root}/${database_name}${suffix}"
      fi
    done
    result="$(
      sqlite3 \
        -readonly \
        "${validation_root}/${database_name}" \
        'PRAGMA quick_check;'
    )"
    if [ "${result}" != "ok" ]; then
      echo "SQLite quick check failed: ${database}: ${result}" >&2
      exit 1
    fi
  done < <(
    find "${generation_root}" \
      -type f \
      -name '*.sqlite' \
      -print0
  )
  rm -rf "${validation_root}"
  trap - EXIT

  printf \
    'GENERATION=%s FILES=%s BYTES=%s MANIFEST_SHA256=%s SQLITE_FILES=%s INTEGRITY=ok\n' \
    "${generation}" \
    "${file_count}" \
    "${byte_count}" \
    "${manifest_sha256}" \
    "${sqlite_count}"
done
