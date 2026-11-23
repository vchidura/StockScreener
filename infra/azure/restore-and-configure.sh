#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 4 ]; then
  echo "usage: restore-and-configure.sh <deployment-root> <secret-file> <database-dump> <frozen-compose>" >&2
  exit 2
fi

deployment_root="$1"
secret_file="$2"
database_dump="$3"
frozen_compose="$4"
database_name="stocks_realtime_v2"
runtime_root="/data/runtime"
backend_env="${runtime_root}/backend.env"
docker_secret_dir="${runtime_root}/docker-secrets"
runtime_compose="${runtime_root}/compose.azure.json"
retention_volume="alpha-research-realtime-v2-retention-production-v1"

if [ "$(id -u)" -ne 0 ]; then
  echo "restore-and-configure.sh must run as root" >&2
  exit 1
fi
for path in \
  "${deployment_root}/infra/azure/prepare-runtime-parity.py" \
  "${deployment_root}/infra/azure/populate-runtime-volumes.sh" \
  "${deployment_root}/infra/azure/reconcile-empty-detached-flow-partitions.sql" \
  "${secret_file}" \
  "${database_dump}" \
  "${frozen_compose}" \
  "${deployment_root}/backend/.env.live-switches" \
  "${deployment_root}/frontend/nginx.realtime-v2.conf"; do
  if [ ! -e "${path}" ]; then
    echo "required restore input is missing: ${path}" >&2
    exit 1
  fi
done

backend_image="$(
  jq --raw-output \
    '.services["realtime-v2-advanced-api"].image // empty' \
    "${frozen_compose}"
)"
if [ -z "${backend_image}" ]; then
  echo "frozen Compose does not define the API image" >&2
  exit 1
fi
while IFS= read -r image; do
  if ! docker image inspect "${image}" >/dev/null 2>&1; then
    echo "required frozen runtime image is not loaded: ${image}" >&2
    exit 1
  fi
done < <(jq --raw-output '.services[].image' "${frozen_compose}" | sort -u)

set -a
# shellcheck disable=SC1090
. "${secret_file}"
set +a

for name in \
  POSTGRES_ADMIN_USER \
  POSTGRES_ADMIN_PASSWORD \
  POLYGON_API_KEY \
  FINNHUB_API_KEY; do
  if [ -z "${!name:-}" ]; then
    echo "required secret is missing: ${name}" >&2
    exit 1
  fi
done

if sudo -u postgres psql --tuples-only --no-align --command \
  "SELECT 1 FROM pg_database WHERE datname='${database_name}'" \
  | grep -q 1; then
  echo "refusing to overwrite existing database ${database_name}" >&2
  exit 1
fi

sudo -u postgres psql --set ON_ERROR_STOP=1 <<SQL
ALTER ROLE postgres WITH PASSWORD '${POSTGRES_ADMIN_PASSWORD}';
SQL
sudo -u postgres createdb --template=template0 "${database_name}"
sudo -u postgres pg_restore \
  --dbname="${database_name}" \
  --exit-on-error \
  --no-owner \
  --no-privileges \
  --jobs=4 \
  "${database_dump}"
sudo -u postgres psql \
  --dbname="${database_name}" \
  --set ON_ERROR_STOP=1 \
  --file="${deployment_root}/infra/azure/reconcile-empty-detached-flow-partitions.sql"

install -m 0600 /dev/null "${backend_env}"
cat > "${backend_env}" <<EOF
APP_ENV=production
DB_HOST=10.42.1.4
DB_PORT=5432
DB_NAME=${database_name}
POSTGRES_ADMIN_USER=${POSTGRES_ADMIN_USER}
POSTGRES_ADMIN_PASSWORD=${POSTGRES_ADMIN_PASSWORD}
REALTIME_V2_EQUITY_PIPELINE=MASSIVE_ADVANCED
REALTIME_V2_OPTIONS_PIPELINE=DISABLED
REALTIME_V3_VALIDATION_MODE=PRODUCTION_STRICT
REALTIME_V2_ADVANCED_JOURNAL_DIR=/var/lib/realtime-v2-advanced
REALTIME_V2_ADVANCED_INGRESS_POLICY_PATH=/app/realtime/policies/advanced_equity_ingress_v1.json
REALTIME_V2_ADVANCED_INGRESS_POLICY_VERSION=advanced-equity-ingress-v1
REALTIME_API_HOST=127.0.0.1
REALTIME_API_PORT=8002
POLYGON_API_KEY=${POLYGON_API_KEY}
REALTIME_UNIVERSE_MAX_NAMES=400
REALTIME_OPTIONS_MAX_UNDERLYINGS=50
REALTIME_OPTIONS_MAX_CONTRACTS_PER_CONNECTION=1000
EOF

docker run --rm --network host \
  --volume "${backend_env}:/app/.env" \
  --workdir /app \
  "${backend_image}" \
  python -B scripts/apply_realtime_v2_security.py \
  --database "${database_name}" \
  --confirm-database-name "${database_name}" \
  --apply

docker run --rm --network host \
  --volume "${backend_env}:/app/.env" \
  --workdir /app \
  "${backend_image}" \
  python -B scripts/provision_realtime_v2_credentials.py \
  --database "${database_name}" \
  --confirm-database-name "${database_name}" \
  --authorization-reference azure-dev-cutover-20261122 \
  --execute

docker run --rm --network host \
  --volume "${backend_env}:/app/.env" \
  --workdir /app \
  "${backend_image}" \
  python -B scripts/validate_realtime_v2_schema.py \
  --database "${database_name}" \
  --confirm-database-name "${database_name}" \
  --security-mode hardened \
  --validate-existing \
  --execute

rm -rf "${docker_secret_dir}"
docker run --rm --network host \
  --volume "${backend_env}:/app/.env" \
  --volume "${runtime_root}:${runtime_root}" \
  --workdir /app \
  "${backend_image}" \
  python -B scripts/prepare_realtime_v2_docker_secrets.py \
  --env-file /app/.env \
  --output-directory "${docker_secret_dir}" \
  --include-provider-key \
  --include-admin-dsn \
  --derive-admin-dsn-from-bootstrap \
  --execute

finnhub_secret="${docker_secret_dir}/realtime_v2_finnhub_key"
provider_secret="${docker_secret_dir}/realtime_v2_provider_key"
install -m 0600 /dev/null "${finnhub_secret}"
printf '%s' "${FINNHUB_API_KEY}" > "${finnhub_secret}"
chown --reference="${provider_secret}" "${finnhub_secret}"
chmod --reference="${provider_secret}" "${finnhub_secret}"

python3 "${deployment_root}/infra/azure/prepare-runtime-parity.py" \
  --source-compose "${frozen_compose}" \
  --live-switches "${deployment_root}/backend/.env.live-switches" \
  --deployment-root "${deployment_root}" \
  --secret-directory "${docker_secret_dir}" \
  --output "${runtime_compose}"

bash \
  "${deployment_root}/infra/azure/populate-runtime-volumes.sh" \
  "${runtime_root}"

install -d -m 0755 /etc/alphaprocreener
cat > /etc/alphaprocreener/runtime.env <<EOF
REALTIME_V2_BACKEND_IMAGE=${backend_image}
REALTIME_V2_RUNTIME_COMPOSE=${runtime_compose}
REALTIME_V2_DOCKER_SECRET_DIR=${docker_secret_dir}
REALTIME_V2_RETENTION_VOLUME_NAME=${retention_volume}
REALTIME_V2_APPLICATION_NETWORK_NAME=alpha-research-realtime-v2-application
REALTIME_V2_ADVANCED_OPTIONS_READS=ENABLED
EOF
chmod 600 /etc/alphaprocreener/runtime.env

edge_root="${runtime_root}/edge"
install -d -m 0700 "${edge_root}"
cat > "${edge_root}/Caddyfile" <<EOF
alpha-screener-pro.com {
	encode zstd gzip
	reverse_proxy stock-screener-realtime-v2-advanced-frontend:80
}
EOF
chmod 600 "${edge_root}/Caddyfile"
printf 'CADDYFILE_PATH=%s\n' "${edge_root}/Caddyfile" \
  > /etc/alphaprocreener/edge.env
chmod 600 /etc/alphaprocreener/edge.env

echo "AZURE_RESTORE_CONFIGURED database=${database_name} compose=${runtime_compose}"
