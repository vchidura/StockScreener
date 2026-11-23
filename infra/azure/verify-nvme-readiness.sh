#!/usr/bin/env bash
set -euo pipefail

kernel="$(uname -r)"
echo "KERNEL=${kernel}"
echo "INITRAMFS_NVME"
nvme_modules="$(
  lsinitramfs "/boot/initrd.img-${kernel}" \
    | grep -E '/nvme(_core)?\.ko(\.zst)?$' \
    || true
)"
if [ -n "${nvme_modules}" ]; then
  printf '%s\n' "${nvme_modules}"
elif grep -Eq \
  '^CONFIG_(NVME_CORE|BLK_DEV_NVME)=y$' \
  "/boot/config-${kernel}" \
  && [ "$(
    grep -Ec \
      '^CONFIG_(NVME_CORE|BLK_DEV_NVME)=y$' \
      "/boot/config-${kernel}"
  )" -eq 2 ]; then
  echo "NVME_DRIVER=built-in"
else
  echo "NVMe driver is neither built in nor present in initramfs" >&2
  exit 1
fi

echo "FSTAB"
grep -Ev '^[[:space:]]*(#|$)' /etc/fstab
if grep -Ev '^[[:space:]]*(#|$)' /etc/fstab \
  | awk '$2 ~ /^\// && $2 != "none" && $1 !~ /^(UUID=|LABEL=|\/data\/swapfile$)/ { exit 1 }'; then
  echo "FSTAB_PERSISTENT_IDENTIFIERS=PASS"
else
  echo "fstab contains a device-path mount" >&2
  exit 1
fi

echo "MOUNTS"
findmnt --noheadings --output SOURCE,UUID,TARGET /
findmnt --noheadings --output SOURCE,UUID,TARGET /data
echo "SWAP"
swapon --show --noheadings --output NAME,TYPE,SIZE,USED
if ! awk '
  NR > 1 && $1 == "/data/swapfile" { found = 1 }
  END { exit !found }
' /proc/swaps; then
  echo "data-disk swapfile is not active" >&2
  exit 1
fi
echo "NVME_READINESS=PASS"
