#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "validate-public-edge.sh must run as root" >&2
  exit 1
fi

origin_status="$(
  curl \
    --silent \
    --show-error \
    --output /dev/null \
    --write-out '%{http_code}' \
    --resolve alpha-screener-pro.com:443:127.0.0.1 \
    https://alpha-screener-pro.com/
)"
if [ "${origin_status}" != "200" ]; then
  echo "unexpected origin status: ${origin_status}" >&2
  exit 1
fi
echo "ORIGIN_TLS_PORTAL=PASS status=200"

public_headers="$(mktemp)"
trap 'rm -f "${public_headers}"' EXIT
public_status="$(
  curl \
    --silent \
    --show-error \
    --dump-header "${public_headers}" \
    --output /dev/null \
    --write-out '%{http_code}' \
    https://alpha-screener-pro.com/
)"
if [ "${public_status}" != "302" ]; then
  echo "unexpected public Access status: ${public_status}" >&2
  exit 1
fi
if ! grep -Eiq '^location: https://[^/]*cloudflareaccess\.com/' "${public_headers}"; then
  echo "public redirect is not a Cloudflare Access login" >&2
  exit 1
fi
echo "CLOUDFLARE_ACCESS=PASS status=302"
