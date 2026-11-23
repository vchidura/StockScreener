#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "configure-cloudflare-access-edge.sh must run as root" >&2
  exit 1
fi

secret_file="/data/secrets/deployment.env"
caddyfile="/data/runtime/edge/Caddyfile"
secret_staged="$(mktemp)"
caddy_staged="$(mktemp)"
trap 'rm -f "${secret_staged}" "${caddy_staged}"' EXIT

grep -Ev '^BASIC_AUTH_(USERNAME|PASSWORD)=' "${secret_file}" \
  > "${secret_staged}"
for name in \
  POSTGRES_ADMIN_USER \
  POSTGRES_ADMIN_PASSWORD \
  POLYGON_API_KEY \
  FINNHUB_API_KEY; do
  if ! grep -Eq "^${name}=.+" "${secret_staged}"; then
    echo "required deployment secret is missing: ${name}" >&2
    exit 1
  fi
done

cat > "${caddy_staged}" <<'EOF'
alpha-screener-pro.com {
	encode zstd gzip
	reverse_proxy stock-screener-realtime-v2-advanced-frontend:80
}
EOF

install -o root -g root -m 0600 "${secret_staged}" "${secret_file}"
install -o root -g root -m 0600 "${caddy_staged}" "${caddyfile}"
systemctl restart alphaprocreener-edge.service

origin_status=""
for _ in $(seq 1 30); do
  origin_status="$(
    curl \
      --silent \
      --output /dev/null \
      --write-out '%{http_code}' \
      --resolve alpha-screener-pro.com:443:127.0.0.1 \
      https://alpha-screener-pro.com/ \
      || true
  )"
  if [ "${origin_status}" = "200" ]; then
    break
  fi
  sleep 1
done
if [ "${origin_status}" != "200" ]; then
  echo "Access-only origin validation failed: ${origin_status}" >&2
  exit 1
fi
echo "CLOUDFLARE_ACCESS_EDGE_CONFIGURED origin=200"
