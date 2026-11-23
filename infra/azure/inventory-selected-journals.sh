#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: inventory-selected-journals.sh <journal-root> <generation> <generation...>" >&2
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

  manifest="$(mktemp)"
  trap 'rm -f "${manifest}"' EXIT
  while IFS= read -r -d '' path; do
    relative_path="${path#"${generation_root}/"}"
    printf '%s\t%s\n' \
      "${relative_path}" \
      "$(stat -c '%s' "${path}")"
  done < <(find "${generation_root}" -type f -print0) > "${manifest}"
  LC_ALL=C sort -o "${manifest}" "${manifest}"
  file_count="$(wc -l < "${manifest}")"
  byte_count="$(
    awk -F '\t' '{ total += $2 } END { print total + 0 }' "${manifest}"
  )"
  manifest_sha256="$(sha256sum "${manifest}" | awk '{ print $1 }')"
  rm -f "${manifest}"
  trap - EXIT
  printf 'GENERATION=%s FILES=%s BYTES=%s MANIFEST_SHA256=%s\n' \
    "${generation}" \
    "${file_count}" \
    "${byte_count}" \
    "${manifest_sha256}"
done
