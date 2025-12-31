#!/usr/bin/env python3
"""Apply Pulsar namespace/topic configuration from YAML."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

ROOT_DIR = Path(__file__).resolve().parent.parent
CONFIG_PATH = Path(os.environ.get("PULSAR_TOPICS_CONFIG", ROOT_DIR / "config" / "pulsar_topics.yaml"))
PULSAR_CONTAINER = os.environ.get("PULSAR_CONTAINER", "pulsar-standalone")


def log(message: str) -> None:
    print(f"[[pulsar]] {message}")


def run_admin(args: list[str], *, ignore_errors: tuple[str, ...] = ()) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "exec", PULSAR_CONTAINER, "bin/pulsar-admin", *args]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        stderr = result.stderr.strip()
        if any(token in stderr for token in ignore_errors):
            return result
        raise RuntimeError(
            f"Command failed: {' '.join(cmd)}\nstdout: {result.stdout}\nstderr: {stderr}"
        )
    return result


def ensure_namespace(namespace_cfg: dict[str, Any]) -> None:
    name = namespace_cfg.get("name", "public/default")
    tenant = name.split("/")[0]

    log(f"Ensuring namespace {name} exists")
    existing = run_admin(["namespaces", "list", tenant]).stdout.strip().splitlines()
    if name not in existing:
        run_admin(["namespaces", "create", name], ignore_errors=("already exists",))

    retention_cfg = namespace_cfg.get("retention", {}) or {}
    retention_time = _time_to_seconds(retention_cfg.get("time", -1))
    retention_size = str(retention_cfg.get("size", -1))
    log(f"Applying namespace retention ({retention_time}s, {retention_size})")
    run_admin(
        [
            "namespaces",
            "set-retention",
            name,
            "--time",
            str(retention_time),
            "--size",
            retention_size,
        ]
    )

    ttl = namespace_cfg.get("message_ttl_seconds")
    if ttl is not None and int(ttl) >= 0:
        log(f"Setting namespace message TTL to {ttl}s")
        run_admin(["namespaces", "set-message-ttl", name, "--messageTTL", str(int(ttl))])


def ensure_topic(topic_cfg: dict[str, Any]) -> None:
    name = topic_cfg["name"]
    log(f"Ensuring topic {name} exists")
    run_admin(["topics", "create", name], ignore_errors=("already exists", "MetadataAlreadyExistsException"))

    retention_cfg = topic_cfg.get("retention")
    if retention_cfg:
        time_value = _time_to_seconds(retention_cfg.get("time", -1))
        size_value = str(retention_cfg.get("size", -1))
        try:
            run_admin(
                [
                    "topics",
                    "set-retention",
                    "--time",
                    str(time_value),
                    "--size",
                    size_value,
                    name,
                ]
            )
        except RuntimeError as exc:  # pulsar-standalone may reject per-topic retention
            log(f"NOTE: Unable to set retention for {name}; relying on namespace policy ({exc})")

    compaction_threshold = topic_cfg.get("compaction_threshold")
    if compaction_threshold is not None:
        log(f"Configuring compaction threshold for {name} ({compaction_threshold} bytes)")
        run_admin(
            [
                "topics",
                "set-compaction-threshold",
                name,
                "--threshold",
                str(int(compaction_threshold)),
            ]
        )

    if topic_cfg.get("compact_on_boot"):
        log(f"Triggering compaction on {name} (non-blocking)")
        run_admin(["topics", "compact", name], ignore_errors=("Triggered compaction", "another compaction"))


def _time_to_seconds(value: Any) -> int:
    if value in (None, "", -1, "-1"):
        return -1
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip()
    if s == "-1":
        return -1
    unit_multipliers = {
        "s": 1,
        "m": 60,
        "h": 60 * 60,
        "d": 60 * 60 * 24,
        "w": 60 * 60 * 24 * 7,
    }
    if s[-1].lower() in unit_multipliers:
        number = float(s[:-1])
        return int(number * unit_multipliers[s[-1].lower()])
    return int(float(s))


def main() -> int:
    if not CONFIG_PATH.exists():
        print(f"ERROR: Pulsar topics config not found at {CONFIG_PATH}", file=sys.stderr)
        return 1

    with CONFIG_PATH.open() as fh:
        config = yaml.safe_load(fh) or {}

    namespace_cfg = config.get("namespace", {})
    ensure_namespace(namespace_cfg)

    topics = config.get("topics", []) or []
    for topic in topics:
        ensure_topic(topic)

    log("Pulsar topics configured")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
