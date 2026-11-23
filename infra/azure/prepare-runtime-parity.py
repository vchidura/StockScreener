#!/usr/bin/env python3
"""Create an Azure Compose manifest from the frozen local runtime."""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
from pathlib import Path, PurePosixPath
from typing import Any


SECTION_RE = re.compile(r"^\[([^\]]+)\]\s+image\s+([0-9a-f]{12})$")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_switches(path: Path) -> dict[str, dict[str, Any]]:
    services: dict[str, dict[str, Any]] = {}
    current: dict[str, Any] | None = None
    for line_number, raw_line in enumerate(
        path.read_text(encoding="utf-8").splitlines(),
        start=1,
    ):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        section = SECTION_RE.fullmatch(line)
        if section:
            name, image_prefix = section.groups()
            current = {"image_prefix": image_prefix, "environment": {}}
            services[name] = current
            continue
        if current is None or "=" not in line:
            raise ValueError(f"invalid live-switch line {line_number}: {raw_line}")
        key, value = line.split("=", 1)
        current["environment"][key] = value
    return services


def _validate_switches(
    compose: dict[str, Any],
    switches: dict[str, dict[str, Any]],
) -> None:
    compose_services = compose.get("services", {})
    if set(compose_services) != set(switches):
        missing = sorted(set(compose_services) - set(switches))
        extra = sorted(set(switches) - set(compose_services))
        raise ValueError(
            f"live-switch service mismatch: missing={missing} extra={extra}"
        )

    for name, switch in switches.items():
        service = compose_services[name]
        image = service.get("image", "")
        expected_prefix = f"sha256:{switch['image_prefix']}"
        if not image.startswith(expected_prefix):
            raise ValueError(
                f"{name} image mismatch: compose={image} "
                f"live-switch={expected_prefix}"
            )
        environment = service.get("environment") or {}
        for key, expected_value in switch["environment"].items():
            actual_value = str(environment.get(key, ""))
            if actual_value != expected_value:
                raise ValueError(
                    f"{name} environment mismatch for {key}: "
                    f"compose={actual_value!r} live-switch={expected_value!r}"
                )


def _rewrite_for_azure(
    compose: dict[str, Any],
    deployment_root: PurePosixPath,
    secret_directory: PurePosixPath,
) -> dict[str, Any]:
    result = copy.deepcopy(compose)
    for service in result["services"].values():
        service.pop("build", None)
        for mount in service.get("volumes") or []:
            if (
                mount.get("type") == "bind"
                and mount.get("target")
                == "/etc/nginx/conf.d/default.conf"
            ):
                mount["source"] = str(
                    deployment_root / "frontend" / "nginx.realtime-v2.conf"
                )

    for name, secret in result.get("secrets", {}).items():
        secret["file"] = str(secret_directory / name)

    result["x-alphaprocreener-parity"] = {
        "allowed_differences": [
            "database endpoints and credentials inside Docker secret files",
            "host source paths for secrets and bind mounts",
            "Docker-generated HOSTNAME values",
        ]
    }
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-compose", type=Path, required=True)
    parser.add_argument("--live-switches", type=Path, required=True)
    parser.add_argument("--deployment-root", required=True)
    parser.add_argument("--secret-directory", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    compose = json.loads(args.source_compose.read_text(encoding="utf-8"))
    switches = _load_switches(args.live_switches)
    _validate_switches(compose, switches)
    azure_compose = _rewrite_for_azure(
        compose,
        PurePosixPath(args.deployment_root),
        PurePosixPath(args.secret_directory),
    )
    azure_compose["x-alphaprocreener-parity"].update(
        {
            "source_compose_sha256": _sha256(args.source_compose),
            "source_live_switches_sha256": _sha256(args.live_switches),
        }
    )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(
        json.dumps(azure_compose, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.chmod(temporary, 0o600)
    temporary.replace(args.output)

    images = sorted(
        {service["image"] for service in azure_compose["services"].values()}
    )
    print(
        json.dumps(
            {
                "status": "AZURE_RUNTIME_PARITY_PREPARED",
                "services": len(azure_compose["services"]),
                "images": images,
                "output": str(args.output),
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
