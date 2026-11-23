#!/bin/sh
set -eu

if [ "$#" -ne 3 ]; then
  echo "usage: sync-deployment-bundle-to-azure.sh <host> <user> <target-directory>" >&2
  exit 2
fi

host="$1"
user="$2"
target_directory="$3"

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
  "mkdir -p '${target_directory}'"

rsync \
  --recursive \
  --links \
  --times \
  --compress \
  --delete \
  --delete-excluded \
  --no-owner \
  --no-group \
  --chmod=Du=rwx,Dgo=rx,Fu=rw,Fgo=r \
  --include='/infra/' \
  --include='/infra/azure/***' \
  --include='/backend/' \
  --include='/backend/.env.live-switches' \
  --include='/frontend/' \
  --include='/frontend/nginx.realtime-v2.conf' \
  --exclude='/***' \
  --info=stats2 \
  --rsh="${remote_shell}" \
  /source/ \
  "${user}@${host}:${target_directory}/"
