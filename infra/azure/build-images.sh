#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: build-images.sh <repository-root> <image-tag>" >&2
  exit 2
fi

repository_root="$1"
image_tag="$2"
build_log="/data/runtime/build-${image_tag}.log"
backend_image="alpha-research-realtime-v2-backend:${image_tag}"
frontend_image="alpha-research-realtime-v2-frontend:${image_tag}"

cd "${repository_root}"

if ! docker build -t "${backend_image}" ./backend >"${build_log}" 2>&1; then
  tail -n 200 "${build_log}"
  exit 1
fi

if ! docker build \
  --build-arg VITE_API_BASE_URL=/api \
  --build-arg VITE_REALTIME_ONLY=true \
  -t "${frontend_image}" \
  ./frontend >>"${build_log}" 2>&1; then
  tail -n 200 "${build_log}"
  exit 1
fi

docker tag \
  "${frontend_image}" \
  alpha-research-realtime-v2-frontend:latest

docker image inspect \
  "${backend_image}" \
  "${frontend_image}" \
  --format '{{json .RepoTags}} {{.Id}}'
