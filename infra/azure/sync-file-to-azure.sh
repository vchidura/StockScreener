#!/bin/sh
set -eu

if [ "$#" -ne 3 ]; then
  echo "usage: sync-file-to-azure.sh <host> <user> <target-file>" >&2
  exit 2
fi

host="$1"
user="$2"
target_file="$3"

apk add --no-cache openssh-client rsync >/dev/null
cp /ssh/private_key /tmp/private_key
chmod 600 /tmp/private_key
remote_shell="ssh -i /tmp/private_key -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/ssh/known_hosts"

ssh \
  -i /tmp/private_key \
  -o BatchMode=yes \
  -o StrictHostKeyChecking=yes \
  -o UserKnownHostsFile=/ssh/known_hosts \
  "${user}@${host}" \
  "mkdir -p '$(dirname "${target_file}")'"

rsync \
  --times \
  --partial \
  --inplace \
  --no-owner \
  --no-group \
  --info=stats2 \
  --rsh="${remote_shell}" \
  /source/file \
  "${user}@${host}:${target_file}"
