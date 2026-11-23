#!/usr/bin/env python3
"""Snapshot and compare local and Azure Compose container parity."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from typing import Any


DEFAULT_ALLOWED_ENVIRONMENT_KEYS = {"DB_HOST", "HOSTNAME"}


def _environment_map(values: list[str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in values:
        key, separator, value = item.partition("=")
        if separator:
            result[key] = value
    return result


def _snapshot(compose_path: Path) -> dict[str, Any]:
    compose = json.loads(compose_path.read_text(encoding="utf-8"))
    services = compose.get("services", {})
    container_names = [
        service["container_name"] for service in services.values()
    ]
    completed = subprocess.run(
        ["docker", "inspect", *container_names],
        check=True,
        capture_output=True,
        text=True,
    )
    inspected = {
        container["Name"].lstrip("/"): container
        for container in json.loads(completed.stdout)
    }

    snapshot_services: dict[str, Any] = {}
    for service_name, service in sorted(services.items()):
        container_name = service["container_name"]
        container = inspected.get(container_name)
        if container is None:
            raise RuntimeError(f"container is missing: {container_name}")
        actual_environment = _environment_map(
            container.get("Config", {}).get("Env") or []
        )
        expected_image = service.get("image")
        if container["Image"] != expected_image:
            raise RuntimeError(
                f"{service_name} image differs from Compose: "
                f"container={container['Image']} compose={expected_image}"
            )
        for key, expected_value in (service.get("environment") or {}).items():
            actual_value = actual_environment.get(key)
            if actual_value != str(expected_value):
                raise RuntimeError(
                    f"{service_name} environment differs from Compose for "
                    f"{key}: container={actual_value!r} "
                    f"compose={expected_value!r}"
                )
        snapshot_services[service_name] = {
            "container_name": container_name,
            "environment": actual_environment,
            "image": container["Image"],
            "mounts": {
                mount["Destination"]: {
                    "source": mount["Source"],
                    "type": mount["Type"],
                }
                for mount in container.get("Mounts") or []
            },
        }
    return {"services": snapshot_services}


def _compare(
    local: dict[str, Any],
    azure: dict[str, Any],
    allowed_environment_keys: set[str],
) -> dict[str, Any]:
    differences: list[dict[str, Any]] = []
    allowed: list[dict[str, Any]] = []
    local_services = local.get("services", {})
    azure_services = azure.get("services", {})
    if set(local_services) != set(azure_services):
        differences.append(
            {
                "kind": "service_set",
                "local_only": sorted(set(local_services) - set(azure_services)),
                "azure_only": sorted(set(azure_services) - set(local_services)),
            }
        )

    for name in sorted(set(local_services) & set(azure_services)):
        local_service = local_services[name]
        azure_service = azure_services[name]
        if local_service["image"] != azure_service["image"]:
            differences.append(
                {
                    "service": name,
                    "kind": "image",
                    "local": local_service["image"],
                    "azure": azure_service["image"],
                }
            )

        local_environment = local_service["environment"]
        azure_environment = azure_service["environment"]
        for key in sorted(set(local_environment) | set(azure_environment)):
            local_value = local_environment.get(key)
            azure_value = azure_environment.get(key)
            if local_value == azure_value:
                continue
            item = {
                "service": name,
                "kind": "environment",
                "key": key,
                "local": local_value,
                "azure": azure_value,
            }
            if key in allowed_environment_keys:
                allowed.append(item)
            else:
                differences.append(item)

        local_mounts = local_service["mounts"]
        azure_mounts = azure_service["mounts"]
        if set(local_mounts) != set(azure_mounts):
            differences.append(
                {
                    "service": name,
                    "kind": "mount_targets",
                    "local": sorted(local_mounts),
                    "azure": sorted(azure_mounts),
                }
            )
            continue
        for target in sorted(local_mounts):
            local_mount = local_mounts[target]
            azure_mount = azure_mounts[target]
            if local_mount["type"] != azure_mount["type"]:
                differences.append(
                    {
                        "service": name,
                        "kind": "mount_type",
                        "target": target,
                        "local": local_mount["type"],
                        "azure": azure_mount["type"],
                    }
                )
            elif local_mount["source"] != azure_mount["source"]:
                allowed.append(
                    {
                        "service": name,
                        "kind": "host_mount_source",
                        "target": target,
                        "local": local_mount["source"],
                        "azure": azure_mount["source"],
                    }
                )

    return {
        "status": "PASS" if not differences else "FAIL",
        "allowed_differences": allowed,
        "unexpected_differences": differences,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    snapshot_parser = subparsers.add_parser("snapshot")
    snapshot_parser.add_argument("--compose", type=Path, required=True)
    snapshot_parser.add_argument("--output", type=Path, required=True)

    compare_parser = subparsers.add_parser("compare")
    compare_parser.add_argument("--local", type=Path, required=True)
    compare_parser.add_argument("--azure", type=Path, required=True)
    compare_parser.add_argument(
        "--allow-environment-key",
        action="append",
        default=[],
    )

    args = parser.parse_args()
    if args.command == "snapshot":
        snapshot = _snapshot(args.compose)
        args.output.write_text(
            json.dumps(snapshot, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(
            json.dumps(
                {
                    "status": "RUNTIME_PARITY_SNAPSHOT_WRITTEN",
                    "services": len(snapshot["services"]),
                    "output": str(args.output),
                },
                sort_keys=True,
            )
        )
        return 0

    local = json.loads(args.local.read_text(encoding="utf-8"))
    azure = json.loads(args.azure.read_text(encoding="utf-8"))
    result = _compare(
        local,
        azure,
        DEFAULT_ALLOWED_ENVIRONMENT_KEYS
        | set(args.allow_environment_key),
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
