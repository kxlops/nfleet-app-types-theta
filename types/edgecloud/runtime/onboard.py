#!/usr/bin/env python3
"""Container-internal first-run EdgeCloud onboarding helper.

Waits for systemd and containerd.service to become active inside the container,
then uses pexpect with /run/secrets/node_password to complete first-run
`edgecloud start` onboarding and retain `/root/.edgecloud/experiment-service-script.sh`
and `/root/.edgecloud/experiment-containerd.toml` across future container recreations.
"""

from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

PASSWORD_FILE = Path("/run/secrets/node_password")
LOG_DIR = Path("/var/lib/edgecloud-experiment/onboarding")
LOG_FILE = LOG_DIR / "onboard.log"
LOCK_FILE = LOG_DIR / "onboard.lock"
KEYSTORE_DIR = Path("/root/.edgecloud/key/encrypted")
SERVICE_SCRIPT = Path("/usr/local/sbin/edgecloud-service-script.sh")
RETAINED_SERVICE_SCRIPT = Path("/root/.edgecloud/experiment-service-script.sh")
CONTAINERD_TOML = Path("/etc/containerd/config.toml")
RETAINED_CONTAINERD_TOML = Path("/root/.edgecloud/experiment-containerd.toml")
CONFIG_YAML = Path("/root/.edgecloud/config.yaml")
_RPC_WILDCARD_RE = re.compile(r"^(\s*address:\s*)['\"]?0\.0\.0\.0['\"]?\s*$", re.MULTILINE)


def log_msg(message: str) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with LOG_FILE.open("a", encoding="utf-8") as handle:
        handle.write(f"[{ts}] {message}\n")


def is_already_onboarded() -> bool:
    if not RETAINED_SERVICE_SCRIPT.is_file() or RETAINED_SERVICE_SCRIPT.stat().st_size == 0:
        return False
    if not KEYSTORE_DIR.is_dir():
        return False
    return any(p.is_file() for p in KEYSTORE_DIR.iterdir())


def wait_for_systemd_and_containerd(timeout_sec: int = 120) -> bool:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        sys_proc = subprocess.run(
            ["systemctl", "is-system-running"],
            capture_output=True,
            text=True,
            check=False,
        )
        sys_state = sys_proc.stdout.strip()
        proc = subprocess.run(
            ["systemctl", "is-active", "containerd"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip() == "active" and sys_state in ("running", "degraded"):
            return True
        time.sleep(2)
    return False


def retain_onboarding_artifacts() -> None:
    RETAINED_SERVICE_SCRIPT.parent.mkdir(parents=True, exist_ok=True)
    if SERVICE_SCRIPT.is_file() and SERVICE_SCRIPT.stat().st_size > 0:
        shutil.copy2(SERVICE_SCRIPT, RETAINED_SERVICE_SCRIPT)
        # The vendor script can carry the node password on its command line; keep it root-only.
        RETAINED_SERVICE_SCRIPT.chmod(0o700)
    if CONTAINERD_TOML.is_file() and CONTAINERD_TOML.stat().st_size > 0:
        shutil.copy2(CONTAINERD_TOML, RETAINED_CONTAINERD_TOML)
        RETAINED_CONTAINERD_TOML.chmod(0o644)
    enforce_loopback_rpc(CONFIG_YAML)


def enforce_loopback_rpc(config_path: Path = CONFIG_YAML) -> bool:
    if not config_path.is_file():
        return False
    original = config_path.read_text(encoding="utf-8")
    updated, count = _RPC_WILDCARD_RE.subn(r"\g<1>127.0.0.1", original)
    if count == 0 or updated == original:
        return False
    config_path.write_text(updated, encoding="utf-8")
    return True


def run_onboarding() -> int:
    if is_already_onboarded():
        return 0
    if not PASSWORD_FILE.is_file():
        log_msg("node_password secret missing at /run/secrets/node_password; skipping auto-onboard.")
        return 1
    password = PASSWORD_FILE.read_text(encoding="utf-8").strip()
    if len(password) < 8:
        log_msg("node_password is shorter than 8 characters; refusing auto-onboard.")
        return 1

    if not wait_for_systemd_and_containerd():
        log_msg("systemd/containerd did not become active within timeout.")
        return 1

    if is_already_onboarded():
        return 0

    try:
        import pexpect
    except ImportError as exc:
        log_msg(f"pexpect unavailable: {exc}")
        return 1

    log_msg("Starting interactive edgecloud onboarding via pexpect...")
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with LOG_FILE.open("a", encoding="utf-8") as log_handle:
        child = pexpect.spawn(
            "/usr/local/bin/edgecloud",
            ["start"],
            encoding="utf-8",
            codec_errors="replace",
            timeout=900,
        )
        child.logfile_read = log_handle
        prompts = [
            re.compile(r"(?i)(choose|create|enter|new|input|set)[^\r\n]{0,80}(password|passphrase)[^\r\n]{0,60}:"),
            re.compile(r"(?i)(confirm|repeat|re-enter|retype|again)[^\r\n]{0,80}(password|passphrase)[^\r\n]{0,60}:"),
            re.compile(r"(?i)Would you like to (?:install|reboot)[^\r\n]*\(yes/no\)\s*:?"),
            re.compile(
                r"(?i)(edgecloud(?:\.service)?\s+is\s+running|Theta Edge Cloud is up and running|Your machine is (?:already )?(?:connecting|connected) to the Theta Edge Cloud network)"
            ),
            pexpect.EOF,
        ]
        sent = 0
        while True:
            idx = child.expect(prompts)
            if idx in (0, 1):
                sent += 1
                if sent > 4:
                    log_msg("Too many password prompts during onboarding; aborting.")
                    child.close(force=True)
                    return 1
                child.sendline(password)
            elif idx == 2:
                child.sendline("no")
            elif idx == 3:
                log_msg("EdgeCloud reported connecting/running; waiting for edgecloud start to exit cleanly.")
                try:
                    child.expect(pexpect.EOF, timeout=60)
                except Exception:
                    pass
                break
            else:
                break
        child.close()

    if not KEYSTORE_DIR.is_dir() or not any(p.is_file() for p in KEYSTORE_DIR.iterdir()):
        log_msg("Onboarding finished without generating an encrypted keystore; marking failed.")
        return 1

    retain_onboarding_artifacts()
    subprocess.run(["/usr/local/sbin/experiment-kubelet-limits"], check=False)
    subprocess.run(["systemctl", "daemon-reload"], check=False)
    subprocess.run(["systemctl", "restart", "kubelet"], check=False)
    subprocess.run(["systemctl", "restart", "edgecloud"], check=False)
    log_msg("Onboarding completed and service artifacts retained.")
    return 0


def main() -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    # Advisory flock instead of a marker file: a SIGKILL during first-run onboarding used to leave
    # onboard.lock behind on the persistent data volume and silently disable auto-onboard forever.
    lock_fh = open(LOCK_FILE, "a+", encoding="utf-8")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock_fh.close()
        return 0
    try:
        lock_fh.seek(0)
        lock_fh.truncate()
        lock_fh.write(str(os.getpid()))
        lock_fh.flush()
        return run_onboarding()
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        finally:
            lock_fh.close()


if __name__ == "__main__":
    raise SystemExit(main())

