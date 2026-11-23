#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "validate-host-state.sh must run as root" >&2
  exit 1
fi

sudo -u postgres psql --tuples-only --no-align --set ON_ERROR_STOP=1 <<'SQL'
SELECT name || '=' || current_setting(name)
FROM pg_settings
WHERE name IN (
  'shared_buffers',
  'effective_cache_size',
  'max_wal_size'
)
ORDER BY name;
SQL

docker info --format 'docker_root={{.DockerRootDir}}'
df -h /data
du -sh /data/docker
du -sh /data/runtime/restore
printf 'sqlite_version='
sqlite3 --version | awk '{ print $1 }'
echo "package_holds:"
apt-mark showhold \
  | grep -E \
    '^(containerd.io|docker-buildx-plugin|docker-ce|docker-ce-cli|docker-compose-plugin|postgresql-17|postgresql-client-17)$' \
  | sort
printf 'image_count='
docker image ls --quiet | sort -u | wc -l
docker image ls \
  --no-trunc \
  --format 'image={{.Repository}}:{{.Tag}} id={{.ID}} size={{.Size}}'
printf 'container_count='
docker ps --all --quiet | wc -l

build_log="/data/runtime/build-cb74353d5727.log"
if [ -f "${build_log}" ]; then
  echo "build_log=present"
  tail -n 12 "${build_log}"
else
  echo "build_log=missing"
fi
