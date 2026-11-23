#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "configure-host-operations.sh must run as root" >&2
  exit 1
fi

private_ip="${1:-10.42.1.4}"
postgres_config="/etc/postgresql/17/main/postgresql.conf"
postgres_tuning="/etc/postgresql/17/main/conf.d/90-alphaprocreener.conf"

if [ ! -f "${postgres_config}" ]; then
  echo "PostgreSQL 17 configuration is missing: ${postgres_config}" >&2
  exit 1
fi

if ! command -v sqlite3 >/dev/null 2>&1; then
  apt-get update
  apt-get install -y sqlite3
fi

sed -i \
  '/^# AlphaProcreener Azure development host$/,/^shared_buffers = .*$/d' \
  "${postgres_config}"
cat > "${postgres_tuning}" <<EOF
# AlphaProcreener Azure development host (32 GiB)
listen_addresses = '127.0.0.1,${private_ip}'
password_encryption = 'scram-sha-256'
max_connections = 160
shared_buffers = '8GB'
effective_cache_size = '20GB'
max_wal_size = '16GB'
EOF

for package in \
  docker-ce \
  docker-ce-cli \
  containerd.io \
  docker-buildx-plugin \
  docker-compose-plugin \
  postgresql-17 \
  postgresql-client-17; do
  if dpkg-query --show --showformat='${db:Status-Status}' "${package}" \
    2>/dev/null | grep -qx installed; then
    apt-mark hold "${package}" >/dev/null
  fi
done

install -d -o postgres -g postgres -m 0750 /data/backups
systemctl restart postgresql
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
