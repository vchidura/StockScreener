#!/usr/bin/env bash
set -euo pipefail

admin_user="__ADMIN_USERNAME__"
private_ip="__PRIVATE_IP__"
data_mount="/data"
data_device_link=""

export DEBIAN_FRONTEND=noninteractive

for _ in $(seq 1 60); do
  for candidate in \
    /dev/disk/azure/data/by-lun/0 \
    /dev/disk/azure/scsi1/lun0; do
    if [ -e "${candidate}" ]; then
      data_device_link="${candidate}"
      break 2
    fi
  done
  sleep 2
done

if [ -z "${data_device_link}" ]; then
  echo "Azure data disk was not attached at LUN 0" >&2
  exit 1
fi

data_device="$(readlink -f "${data_device_link}")"
if ! blkid "${data_device}" >/dev/null 2>&1; then
  mkfs.ext4 -F -L alphaprocreener-data "${data_device}"
fi

data_uuid="$(blkid -s UUID -o value "${data_device}")"
mkdir -p "${data_mount}"
if ! grep -q "UUID=${data_uuid}" /etc/fstab; then
  printf 'UUID=%s %s ext4 defaults,nofail,discard 0 2\n' \
    "${data_uuid}" "${data_mount}" >> /etc/fstab
fi
mount -a

mkdir -p \
  "${data_mount}/backups" \
  "${data_mount}/docker" \
  "${data_mount}/postgresql" \
  "${data_mount}/runtime" \
  "${data_mount}/secrets"
chmod 700 "${data_mount}/secrets"

if [ ! -f "${data_mount}/swapfile" ]; then
  fallocate -l 8G "${data_mount}/swapfile"
  chmod 600 "${data_mount}/swapfile"
  mkswap "${data_mount}/swapfile"
fi
if ! grep -q "${data_mount}/swapfile" /etc/fstab; then
  printf '%s none swap sw 0 0\n' "${data_mount}/swapfile" >> /etc/fstab
fi
swapon -a
printf 'vm.swappiness=10\n' > /etc/sysctl.d/80-alphaprocreener.conf

apt-get update
apt-get install -y \
  ca-certificates \
  curl \
  git \
  gnupg \
  jq \
  lsb-release \
  rsync \
  sqlite3 \
  sysstat \
  unzip

install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
. /etc/os-release
printf '%s\n' \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
  > /etc/apt/sources.list.d/docker.list

curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
  | gpg --dearmor -o /etc/apt/keyrings/postgresql.gpg
printf '%s\n' \
  "deb [signed-by=/etc/apt/keyrings/postgresql.gpg] https://apt.postgresql.org/pub/repos/apt ${VERSION_CODENAME}-pgdg main" \
  > /etc/apt/sources.list.d/postgresql.list

apt-get update
apt-get install -y \
  docker-ce \
  docker-ce-cli \
  containerd.io \
  docker-buildx-plugin \
  docker-compose-plugin \
  postgresql-17 \
  postgresql-client-17

apt-mark hold \
  docker-ce \
  docker-ce-cli \
  containerd.io \
  docker-buildx-plugin \
  docker-compose-plugin \
  postgresql-17 \
  postgresql-client-17

systemctl stop docker
cat > /etc/docker/daemon.json <<EOF
{
  "data-root": "${data_mount}/docker",
  "log-driver": "local",
  "log-opts": {
    "max-size": "20m",
    "max-file": "5"
  }
}
EOF
systemctl enable --now docker
usermod -aG docker "${admin_user}"

systemctl stop postgresql
postgres_source="/var/lib/postgresql/17/main"
postgres_target="${data_mount}/postgresql/17/main"
mkdir -p "${postgres_target}"
if [ ! -f "${postgres_target}/PG_VERSION" ]; then
  rsync -aHAX "${postgres_source}/" "${postgres_target}/"
fi
chown -R postgres:postgres "${data_mount}/postgresql"
chmod 700 "${postgres_target}"

postgres_config="/etc/postgresql/17/main/postgresql.conf"
sed -i \
  "s|^[#[:space:]]*data_directory[[:space:]]*=.*|data_directory = '${postgres_target}'|" \
  "${postgres_config}"
sed -i \
  '/^# AlphaProcreener Azure development host$/,/^shared_buffers = .*$/d' \
  "${postgres_config}"
postgres_tuning="/etc/postgresql/17/main/conf.d/90-alphaprocreener.conf"
cat > "${postgres_tuning}" <<EOF
# AlphaProcreener Azure development host (32 GiB)
listen_addresses = '127.0.0.1,${private_ip}'
password_encryption = 'scram-sha-256'
max_connections = 160
shared_buffers = '8GB'
effective_cache_size = '20GB'
max_wal_size = '16GB'
EOF

postgres_hba="/etc/postgresql/17/main/pg_hba.conf"
cat >> "${postgres_hba}" <<'EOF'

# AlphaProcreener Docker and VNet clients
host all all 172.16.0.0/12 scram-sha-256
host all all 10.42.0.0/16 scram-sha-256
EOF

chown postgres:postgres "${data_mount}/backups"
systemctl enable --now postgresql
install -d -m 0755 /var/lib/alphaprocreener
touch /var/lib/alphaprocreener/bootstrap-complete
chown -R "${admin_user}:${admin_user}" "${data_mount}/runtime"
