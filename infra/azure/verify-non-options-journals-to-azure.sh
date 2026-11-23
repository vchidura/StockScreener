#!/bin/sh
set -eu

if [ "$#" -ne 3 ]; then
  echo "usage: verify-non-options-journals-to-azure.sh <host> <user> <target-directory>" >&2
  exit 2
fi

host="$1"
user="$2"
target_directory="$3"

apk add --no-cache openssh-client rsync >/dev/null
cp /ssh/private_key /tmp/private_key
chmod 600 /tmp/private_key
remote_shell="ssh -i /tmp/private_key -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/ssh/known_hosts"
changes="/tmp/non-options-journal-changes.txt"

rsync \
  --recursive \
  --links \
  --times \
  --checksum \
  --delete \
  --dry-run \
  --itemize-changes \
  --exclude='/options-acquisition/***' \
  --out-format='%i %n%L' \
  --rsh="${remote_shell}" \
  /source/ \
  "${user}@${host}:${target_directory}/" \
  > "${changes}"

if [ -s "${changes}" ]; then
  echo "non-Options Azure journal state differs from local:" >&2
  cat "${changes}" >&2
  exit 1
fi

echo "NON_OPTIONS_JOURNALS_MATCH"
