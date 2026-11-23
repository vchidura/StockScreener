#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: hash-selected-journals.sh <journal-root> <generation> <generation...>" >&2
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
  while IFS= read -r path; do
    relative_path="${path#"${generation_root}/"}"
    hash="$(sha256sum "${path}" | awk '{ print $1 }')"
    printf 'GENERATION=%s FILE=%s SHA256=%s\n' \
      "${generation}" \
      "${relative_path}" \
      "${hash}"
  done < <(find "${generation_root}" -type f -print | LC_ALL=C sort)
done
