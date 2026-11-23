#!/bin/sh
set -eu

if [ "$#" -lt 4 ]; then
  echo "usage: sync-selected-journals-to-azure.sh <host> <user> <target-directory> <generation> <generation...>" >&2
  exit 2
fi

host="$1"
user="$2"
target_directory="$3"
shift 3

apk add --no-cache openssh-client rsync >/dev/null
cp /ssh/private_key /tmp/private_key
chmod 600 /tmp/private_key

remote_shell="ssh -i /tmp/private_key -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/ssh/known_hosts"

rsync \
  --recursive \
  --links \
  --times \
  --compress \
  --delete-delay \
  --partial \
  --inplace \
  --no-owner \
  --no-group \
  --chmod=Du=rwx,Dgo=,Fu=rw,Fgo= \
  --exclude='/options-acquisition/***' \
  --info=stats2 \
  --rsh="${remote_shell}" \
  /source/ \
  "${user}@${host}:${target_directory}/"

for generation in "$@"; do
  source_directory="/source/options-acquisition/${generation}"
  if [ ! -d "${source_directory}" ]; then
    echo "selected journal generation is missing: ${generation}" >&2
    exit 1
  fi
  destination="${target_directory}/options-acquisition/${generation}"
  ssh \
    -i /tmp/private_key \
    -o BatchMode=yes \
    -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile=/ssh/known_hosts \
    "${user}@${host}" \
    "mkdir -p '${destination}'"
  rsync \
    --recursive \
    --links \
    --times \
    --compress \
    --delete-delay \
    --partial \
    --inplace \
    --no-owner \
    --no-group \
    --chmod=Du=rwx,Dgo=,Fu=rw,Fgo= \
    --info=stats2 \
    --rsh="${remote_shell}" \
    "${source_directory}/" \
    "${user}@${host}:${destination}/"
done
