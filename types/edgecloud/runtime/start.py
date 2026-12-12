#!/usr/bin/env python3
"""nfleet EdgeCloud container startup adapter.

Reads /nfleet-node.json, configures environment variables for kubelet resource
advertising and DNS fallbacks, launches background first-run onboarding if the
node has not been onboarded yet, and execs /usr/local/sbin/experiment-boot so
systemd (/sbin/init) runs as PID 1.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

NODE_JSON = Path("/nfleet-node.json")
BOOT_BIN = "/usr/local/sbin/experiment-boot"
ONBOARD_SCRIPT = "/managed/onboard.py"
RETAINED_SERVICE_SCRIPT = Path("/root/.edgecloud/experiment-service-script.sh")
KEYSTORE_DIR = Path("/root/.edgecloud/key/encrypted")


def load_node_config(path: Path = NODE_JSON) -> dict:
    """The rendered node.json.j2, which nfleet nests under "application" in /nfleet-node.json."""
    try:
        app = json.loads(path.read_text(encoding="utf-8"))["application"]
        return app if isinstance(app, dict) else {}
    except Exception:
        return {}


def has_onboarded_state(
    service_script: Path = RETAINED_SERVICE_SCRIPT,
    keystore_dir: Path = KEYSTORE_DIR,
) -> bool:
    if not service_script.is_file() or service_script.stat().st_size == 0:
        return False
    if not keystore_dir.is_dir():
        return False
    return any(p.is_file() for p in keystore_dir.iterdir())


def configure_environment(cfg: dict, env: dict[str, str] | None = None) -> dict[str, str]:
    target_env = os.environ if env is None else env
    cpus = cfg.get("cpus", 8)
    try:
        adv_cpus = max(1, int(round(float(cpus))))
    except (TypeError, ValueError):
        adv_cpus = 8

    memory_bytes = cfg.get("memory_bytes", 17179869184)
    try:
        adv_mem_kib = max(4194304, int(memory_bytes) // 1024)
    except (TypeError, ValueError):
        adv_mem_kib = 16777216

    storage_gib = cfg.get("ephemeral_storage_gib", 256)
    try:
        adv_storage_kib = max(20971520, int(storage_gib) * 1024 * 1024)
    except (TypeError, ValueError):
        adv_storage_kib = 268435456

    dns_fallbacks = str(cfg.get("dns_fallbacks", "1.1.1.1 8.8.8.8") or "1.1.1.1 8.8.8.8").strip()

    target_env["EDGECLOUD_ADVERTISED_CPUS"] = str(adv_cpus)
    target_env["EDGECLOUD_ADVERTISED_MEM_KIB"] = str(adv_mem_kib)
    target_env["EDGECLOUD_ADVERTISED_STORAGE_KIB"] = str(adv_storage_kib)
    target_env["EDGECLOUD_DNS_FALLBACKS"] = dns_fallbacks
    return target_env


def maybe_spawn_onboard(cfg: dict) -> None:
    auto_onboard = bool(cfg.get("auto_onboard", True))
    if not auto_onboard or has_onboarded_state():
        return
    if not Path(ONBOARD_SCRIPT).is_file():
        return
    subprocess.Popen(
        [sys.executable, ONBOARD_SCRIPT],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )


def sync_runtime_scripts(
    runtime_dir: Path = Path("/managed"),
    sbin_dir: Path = Path("/usr/local/sbin"),
) -> None:
    """Install updated kubelet-limits/recovery/monitor scripts from /managed into /usr/local/sbin."""
    for src_name, dst_name in (
        ("kubelet-limits.sh", "experiment-kubelet-limits"),
        ("recovery.sh", "experiment-recovery"),
        ("monitor.sh", "experiment-monitor"),
    ):
        src = runtime_dir / src_name
        dst = sbin_dir / dst_name
        try:
            if not src.is_file():
                continue
            data = src.read_bytes()
            if dst.is_file() and dst.read_bytes() == data:
                continue
            tmp = sbin_dir / f".{dst_name}.tmp"
            tmp.write_bytes(data)
            os.chmod(tmp, 0o755)
            os.replace(tmp, dst)
        except Exception:
            pass


def main() -> None:
    sync_runtime_scripts()
    cfg = load_node_config()
    configure_environment(cfg)
    maybe_spawn_onboard(cfg)
    os.execv(BOOT_BIN, [BOOT_BIN, *sys.argv[1:]])


if __name__ == "__main__":
    main()

