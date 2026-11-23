#!/usr/bin/env bash
set -euo pipefail

secret_file="${1:-/data/secrets/deployment.env}"
if [ "$(id -u)" -ne 0 ]; then
  echo "validate-deployment-secrets.sh must run as root" >&2
  exit 1
fi
if [ ! -f "${secret_file}" ]; then
  echo "deployment secret bundle is missing: ${secret_file}" >&2
  exit 1
fi

for name in \
  POSTGRES_ADMIN_USER \
  POSTGRES_ADMIN_PASSWORD \
  POLYGON_API_KEY \
  FINNHUB_API_KEY; do
  if ! grep -Eq "^${name}=.+" "${secret_file}"; then
    echo "deployment secret is missing or empty: ${name}" >&2
    exit 1
  fi
  echo "SECRET ${name} nonempty=yes"
done

stat --format='SECRET_BUNDLE mode=%a owner=%U:%G' "${secret_file}"
