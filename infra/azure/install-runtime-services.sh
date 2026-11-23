#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: install-runtime-services.sh <deployment-root>" >&2
  exit 2
fi
if [ "$(id -u)" -ne 0 ]; then
  echo "install-runtime-services.sh must run as root" >&2
  exit 1
fi

deployment_root="$1"

install -m 0755 \
  "${deployment_root}/infra/azure/backup-runtime-database.sh" \
  /usr/local/sbin/alphaprocreener-backup

cat > /etc/systemd/system/alphaprocreener.service <<EOF
[Unit]
Description=AlphaProcreener Advanced Realtime V3
Requires=docker.service postgresql.service
After=docker.service postgresql.service network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=${deployment_root}
EnvironmentFile=/etc/alphaprocreener/runtime.env
ExecStart=/usr/bin/docker compose -f \${REALTIME_V2_RUNTIME_COMPOSE} up -d --no-build
ExecStop=/usr/bin/docker compose -f \${REALTIME_V2_RUNTIME_COMPOSE} stop --timeout 60
TimeoutStartSec=900
TimeoutStopSec=180

[Install]
WantedBy=multi-user.target
EOF

cat > /etc/systemd/system/alphaprocreener-edge.service <<EOF
[Unit]
Description=AlphaProcreener authenticated HTTPS edge
Requires=docker.service alphaprocreener.service
After=docker.service alphaprocreener.service network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=${deployment_root}/infra/azure
EnvironmentFile=/etc/alphaprocreener/runtime.env
EnvironmentFile=/etc/alphaprocreener/edge.env
ExecStart=/usr/bin/docker compose -f ${deployment_root}/infra/azure/docker-compose.edge.yml up -d
ExecStop=/usr/bin/docker compose -f ${deployment_root}/infra/azure/docker-compose.edge.yml stop --timeout 30
TimeoutStartSec=300
TimeoutStopSec=90

[Install]
WantedBy=multi-user.target
EOF

cat > /etc/systemd/system/alphaprocreener-backup.service <<EOF
[Unit]
Description=AlphaProcreener PostgreSQL backup
Requires=postgresql.service
After=postgresql.service

[Service]
Type=oneshot
User=postgres
Group=postgres
ExecStart=/usr/local/sbin/alphaprocreener-backup
TimeoutStartSec=3300
EOF

cat > /etc/systemd/system/alphaprocreener-backup.timer <<'EOF'
[Unit]
Description=AlphaProcreener post-close PostgreSQL backup schedule

[Timer]
OnCalendar=Mon..Fri *-*-* 19:30:00 America/New_York
Persistent=false
AccuracySec=1min
Unit=alphaprocreener-backup.service

[Install]
WantedBy=timers.target
EOF

systemctl daemon-reload
systemctl enable alphaprocreener.service alphaprocreener-edge.service
systemctl enable --now alphaprocreener-backup.timer
echo "AZURE_RUNTIME_SERVICES_INSTALLED"
