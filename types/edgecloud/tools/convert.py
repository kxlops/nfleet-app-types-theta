#!/usr/bin/env python3
"""Type-owned archive converter tool for Theta EdgeCloud (`edgecloud:convert`).

Implements the `archive-converter-v1` contract so universal Linux OS / container
archives preserving real OS paths (`root/.edgecloud`, `root/.kube/config`,
`usr/local/sbin/edgecloud-service-script.sh`, `etc/containerd/config.toml`,
`etc/machine-id`, `etc/kubernetes`, `etc/cni/net.d`, `var/lib/kubelet`, plus
optional `observations.sqlite3`) are converted into verified `nfleet` backup
archives ready for `nfleet app import` with zero external files required.
"""

from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import fnmatch
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import sys
import tarfile
import tempfile
import zipfile

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "runtime"))
from observation_store import (  # noqa: E402
    BASE_TABLES_SCHEMA,
    Store,
    canonical_json,
    iso_z,
    record_fields,
    record_key,
    sha256_text,
)

HEX40_RE = re.compile(r"^[0-9a-fA-F]{40}$")
PROFILES_DIR = Path(__file__).resolve().parent / "profiles"
KUBELET_SKIP_DIRS = {"pods", "plugins", "plugins_registry", "pod-resources", "device-plugins"}

DEFAULT_EDGECLOUD_CONFIG_YAML = """tec:
  joinTecUrl: https://network.thetaedgecloud.com/api
  rpc:
    address: 127.0.0.1
    enabled: true
    port: '9545'
  wgPort: '51820'
"""

DEFAULT_SERVICE_SCRIPT = """#!/bin/bash

CONFIG=/root/.edgecloud

edgecloud rpc --config $CONFIG &>> /var/log/edgecloud.log &
while true; do
    sleep 30
    edgecloud reconcile --config $CONFIG &>> /var/log/edgecloud.log
done
"""


def load_profiles(profiles_dir: Path = PROFILES_DIR) -> dict[str, dict]:
    profiles: dict[str, dict] = {}
    if not profiles_dir.is_dir():
        return profiles
    for path in sorted(profiles_dir.glob("*.yaml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        name = str(data.get("name") or data.get("profile") or path.stem)
        profiles[name] = data
        stem = path.stem
        if stem not in profiles:
            profiles[stem] = data
    return profiles


def derive_hex_6_2(wallet: str) -> str:
    w = wallet.strip().lower()
    if not w.startswith("0x"):
        w = "0x" + w
    if len(w) < 10:
        return w
    return f"{w[:8]}-{w[-2:]}"


def validate_ethereum_v3_keystore(path: Path) -> tuple[str, str]:
    """Return (0x_address_preserving_case, raw_filename_address)."""
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: keystore is not a JSON object")
    crypto = data.get("crypto") or data.get("Crypto")
    if not isinstance(crypto, dict):
        raise ValueError(f"{path}: missing crypto section in Ethereum v3 keystore")
    raw_addr = str(data.get("address") or "").strip()
    if raw_addr.lower().startswith("0x"):
        raw_addr = raw_addr[2:]
    if not HEX40_RE.match(raw_addr):
        raise ValueError(f"{path}: invalid 40-hex wallet address in keystore")
    stem = path.name.strip()
    if HEX40_RE.match(stem) or (stem.lower().startswith("0x") and HEX40_RE.match(stem[2:])):
        keystore_filename = stem
    else:
        keystore_filename = raw_addr
    return f"0x{raw_addr}", keystore_filename


def extract_source_to_dir(src: Path, work_dir: Path) -> Path:
    if src.is_dir():
        return src
    extract_root = work_dir / "extracted"
    extract_root.mkdir(parents=True, exist_ok=True)
    name_lower = src.name.lower()
    if name_lower.endswith(".zip"):
        with zipfile.ZipFile(src, "r") as zf:
            for info in zf.infolist():
                mode = (info.external_attr >> 16) & 0o170000
                if mode == 0o120000:
                    target_path = extract_root / info.filename
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    link_target = zf.read(info).decode("utf-8")
                    if target_path.exists() or target_path.is_symlink():
                        target_path.unlink()
                    os.symlink(link_target, target_path)
                else:
                    zf.extract(info, extract_root)
    elif name_lower.endswith((".tar.gz", ".tgz", ".tar")):
        with tarfile.open(src, "r:*") as tf:
            tf.extractall(extract_root)
    else:
        raise ValueError(f"Unsupported archive format: {src}")
    return extract_root


def find_first_matching_file(root: Path, patterns: list[str]) -> Path | None:
    all_files = [p for p in sorted(root.rglob("*")) if p.is_file() and not p.is_symlink()]
    for pat in patterns:
        clean_pat = pat[3:] if pat.startswith("**/") else pat
        for file_path in all_files:
            rel = file_path.relative_to(root).as_posix()
            if (
                fnmatch.fnmatch(rel, pat)
                or fnmatch.fnmatch(rel, clean_pat)
                or fnmatch.fnmatch(rel, f"*/{clean_pat}")
                or fnmatch.fnmatch(file_path.name, pat)
            ):
                return file_path
    return None


def copy_tree_contents(
    src_dir: Path,
    dst_dir: Path,
    source_root: Path,
    stage_root: Path,
    mapped_sources: dict[str, str],
    skip_top_dirs: set[str] | None = None,
) -> int:
    count = 0
    for item in sorted(src_dir.rglob("*")):
        rel = item.relative_to(src_dir)
        if skip_top_dirs and rel.parts and rel.parts[0] in skip_top_dirs:
            continue
        if rel.parts and rel.parts[:2] == (".kube", "cache"):
            continue
        target = dst_dir / rel
        if item.is_symlink():
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists() or target.is_symlink():
                target.unlink()
            os.symlink(os.readlink(item), target)
            count += 1
        elif item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif item.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)
            mapped_sources[target.relative_to(stage_root).as_posix()] = item.relative_to(source_root).as_posix()
            count += 1
    return count


def migrate_observations_db(path: Path) -> dict:
    """Bring an observations.sqlite3 to the current observation_store schema, once, at conversion.

    Handles an edgecloud-docker `.local/observations.sqlite3` and an nfleet store from before
    edgecloud 0.3.8 alike: `records` is rebuilt without the legacy payload/observed/revision/priority
    columns (deployments re-keyed as id@start, emitted-event markers following the new key),
    `record_revisions` is dropped, and the newest GetStatus/pending rows from edgecloud-docker's
    `snapshots` table seed empty status/pending tables. Other edgecloud-docker tables are left as they are.
    """
    conn = sqlite3.connect(path, isolation_level=None, timeout=10.0)
    rekeyed = 0
    try:
        conn.execute("BEGIN IMMEDIATE")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        rows: list[tuple] = []
        if "records" in tables:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(records)")}
            payload = [c for c in ("payload_json", "payload") if c in cols]
            payload_expr = f"COALESCE({', '.join(payload)})" if len(payload) > 1 else payload[0]
            seen = [c if c in cols else "NULL" for c in ("first_seen_at", "last_seen_at", "observed")]
            rows = conn.execute(f"SELECT identity, kind, record_id, {payload_expr}, {', '.join(seen)} FROM records").fetchall()
            conn.execute("DROP INDEX IF EXISTS idx_records_event_time")
            conn.execute("ALTER TABLE records RENAME TO records_before_migration")
        if "nfleet_emitted_events" in tables:
            if "payload_sha256" not in {r[1] for r in conn.execute("PRAGMA table_info(nfleet_emitted_events)")}:
                conn.execute("ALTER TABLE nfleet_emitted_events ADD COLUMN payload_sha256 TEXT NOT NULL DEFAULT ''")
        for stmt in BASE_TABLES_SCHEMA.split(";"):
            if stmt.strip():
                conn.execute(stmt)
        now_s = iso_z(datetime.now(timezone.utc))
        for identity, kind, rid, raw_payload, first_seen, last_seen, observed in rows:
            try:
                item = json.loads(raw_payload) if isinstance(raw_payload, str) else {}
            except ValueError:
                item = {}
            if not isinstance(item, dict):
                item = {}
            raw = canonical_json(item) if item else str(raw_payload or "{}")
            digest = sha256_text(raw)
            try:
                new_rid = record_key(str(kind), item) if item else str(rid)
            except RuntimeError:
                new_rid = str(rid)
            event_at, start_at, end_at, reward_s, service, state = record_fields(str(kind), item)
            obs_s = str(observed or first_seen or last_seen or now_s)
            conn.execute(
                """
                INSERT OR REPLACE INTO records (
                  identity, kind, record_id, first_seen_at, last_seen_at, event_time, start_time, end_time,
                  reward_usd, service_name, state, payload_sha256, payload_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (identity, kind, new_rid, str(first_seen or obs_s), str(last_seen or obs_s),
                 event_at, start_at, end_at, reward_s, service, state, digest, raw),
            )
            if new_rid != rid:
                rekeyed += 1
                conn.execute(
                    "UPDATE OR IGNORE nfleet_emitted_events SET record_id=?, payload_sha256=? WHERE identity=? AND kind=? AND record_id=?",
                    (new_rid, digest, identity, kind, rid),
                )
                conn.execute(
                    "DELETE FROM nfleet_emitted_events WHERE identity=? AND kind=? AND record_id=?",
                    (identity, kind, rid),
                )
        conn.execute("DROP TABLE IF EXISTS records_before_migration")
        conn.execute("DROP TABLE IF EXISTS record_revisions")
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        conn.close()
        raise
    conn.close()

    store = Store(path)
    try:
        has_snapshots = store.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='snapshots'").fetchone()
        if has_snapshots and store.conn.execute("SELECT 1 FROM status_snapshots LIMIT 1").fetchone() is None:
            for ident, observed, payload in store.conn.execute(
                "SELECT identity, observed, payload FROM snapshots WHERE kind='GetStatus' ORDER BY observed DESC LIMIT 5"
            ).fetchall():
                try:
                    data = json.loads(payload)
                except ValueError:
                    continue
                if isinstance(data, dict) and data.get("wallet_address") and data.get("machine_id"):
                    store.save_status(str(ident), str(observed), data)
                    break
            for ident, observed, payload in store.conn.execute(
                "SELECT identity, observed, payload FROM snapshots WHERE kind='pending' ORDER BY observed DESC LIMIT 5"
            ).fetchall():
                try:
                    data = json.loads(payload)
                except ValueError:
                    continue
                if isinstance(data, dict):
                    store.save_pending(str(ident), str(observed), data if "body" in data else {"status": "success", "body": data})
                    break
            store.conn.commit()
        store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        store.conn.execute("VACUUM")
    finally:
        store.close()
    return {"records": len(rows), "rekeyed": rekeyed}


def parse_secret_overrides(items: list[str]) -> dict[str, Path]:
    out: dict[str, Path] = {}
    for raw in items:
        if "=" not in raw:
            raise ValueError(f"Invalid --secret-file {raw!r}; expected NAME=PATH")
        k, v = raw.split("=", 1)
        p = Path(v).expanduser().resolve()
        if not p.is_file():
            raise ValueError(f"Secret file for {k!r} not found: {p}")
        out[k.strip()] = p
    return out


def convert_archive(
    profile: dict,
    src: Path,
    out_archive: Path | None,
    app_id: str,
    secret_overrides: dict[str, Path],
    dry_run: bool = False,
) -> dict:
    with tempfile.TemporaryDirectory(prefix="nfleet-edgecloud-convert-") as tmp:
        tmp_path = Path(tmp)
        source_root = extract_source_to_dir(src, tmp_path)
        stage_root = tmp_path / "stage"

        for sub in (
            "identity/.edgecloud/key/encrypted",
            "identity/.kube",
            "machine/recovery",
            "machine/monitor",
            "kubernetes",
            "kubelet",
            "cni",
            ".nfleet/secrets",
        ):
            (stage_root / sub).mkdir(parents=True, exist_ok=True)

        mapped_sources: dict[str, str] = {}
        mappings = profile.get("directory_mappings") or {}
        copied_files = 0
        for src_sub, dst_sub in mappings.items():
            for candidate in (source_root / src_sub, source_root / "data" / src_sub):
                if candidate.is_dir():
                    skip = KUBELET_SKIP_DIRS if dst_sub == "kubelet" else None
                    copied_files += copy_tree_contents(
                        candidate, stage_root / dst_sub, source_root, stage_root, mapped_sources, skip
                    )
                    break

        # Copy OS-level root/.kube/config if present
        kube_cfg = find_first_matching_file(source_root, ["root/.kube/config", ".kube/config"])
        if kube_cfg is not None:
            dst_kube = stage_root / "identity/.kube/config"
            dst_kube.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(kube_cfg, dst_kube)
            os.chmod(dst_kube, 0o600)
            mapped_sources[dst_kube.relative_to(stage_root).as_posix()] = kube_cfg.relative_to(source_root).as_posix()

        # Ensure identity/.edgecloud/config.yaml exists
        cfg_dst = stage_root / "identity/.edgecloud/config.yaml"
        if not cfg_dst.is_file():
            cfg_dst.write_text(DEFAULT_EDGECLOUD_CONFIG_YAML, encoding="utf-8")
            os.chmod(cfg_dst, 0o644)

        # Map OS-level /usr/local/sbin/edgecloud-service-script.sh -> identity/.edgecloud/experiment-service-script.sh
        svc_dst = stage_root / "identity/.edgecloud/experiment-service-script.sh"
        if not svc_dst.is_file():
            svc_src = find_first_matching_file(
                source_root,
                [
                    "root/.edgecloud/experiment-service-script.sh",
                    "usr/local/sbin/edgecloud-service-script.sh",
                    "edgecloud-service-script.sh",
                ],
            )
            if svc_src is not None:
                shutil.copy2(svc_src, svc_dst)
                os.chmod(svc_dst, 0o755)
                mapped_sources[svc_dst.relative_to(stage_root).as_posix()] = svc_src.relative_to(source_root).as_posix()
            else:
                svc_dst.write_text(DEFAULT_SERVICE_SCRIPT, encoding="utf-8")
                os.chmod(svc_dst, 0o755)

        # Map OS-level /etc/containerd/config.toml -> identity/.edgecloud/experiment-containerd.toml
        ctd_dst = stage_root / "identity/.edgecloud/experiment-containerd.toml"
        if not ctd_dst.is_file():
            ctd_src = find_first_matching_file(
                source_root,
                [
                    "root/.edgecloud/experiment-containerd.toml",
                    "etc/containerd/config.toml",
                ],
            )
            if ctd_src is not None:
                shutil.copy2(ctd_src, ctd_dst)
                os.chmod(ctd_dst, 0o644)
                mapped_sources[ctd_dst.relative_to(stage_root).as_posix()] = ctd_src.relative_to(source_root).as_posix()

        # Map OS-level /etc/machine-id -> machine/machine-id
        mid_dst = stage_root / "machine/machine-id"
        if not mid_dst.is_file():
            mid_src = find_first_matching_file(
                source_root,
                [
                    "var/lib/edgecloud-experiment/machine-id",
                    "etc/machine-id",
                    "machine/machine-id",
                    "machine-id",
                ],
            )
            if mid_src is not None:
                shutil.copy2(mid_src, mid_dst)
                os.chmod(mid_dst, 0o644)
                mapped_sources[mid_dst.relative_to(stage_root).as_posix()] = mid_src.relative_to(source_root).as_posix()

        keystore_src = find_first_matching_file(
            source_root, list(profile.get("keystore_candidates") or [])
        )
        if keystore_src is None:
            raise RuntimeError("No Ethereum v3 keystore found matching profile candidates")
        wallet_address, keystore_filename = validate_ethereum_v3_keystore(keystore_src)
        app_key = derive_hex_6_2(wallet_address)

        keystore_dst = stage_root / "identity/.edgecloud/key/encrypted" / keystore_filename
        keystore_dst.parent.mkdir(parents=True, exist_ok=True)
        if keystore_src.resolve() != keystore_dst.resolve():
            shutil.copy2(keystore_src, keystore_dst)
        os.chmod(keystore_dst, 0o600)
        mapped_sources[keystore_dst.relative_to(stage_root).as_posix()] = keystore_src.relative_to(source_root).as_posix()

        pw_dst = stage_root / ".nfleet/secrets/node_password"
        pw_src = secret_overrides.get("node_password") or find_first_matching_file(
            source_root, list(profile.get("password_candidates") or [])
        )
        if pw_src is not None:
            shutil.copy2(pw_src, pw_dst)
            os.chmod(pw_dst, 0o400)
            if pw_src.is_relative_to(source_root):
                mapped_sources[pw_dst.relative_to(stage_root).as_posix()] = pw_src.relative_to(source_root).as_posix()
        else:
            pw_dst.write_text(secrets.token_hex(24) + "\n", encoding="utf-8")
            os.chmod(pw_dst, 0o400)

        obs_src = find_first_matching_file(
            source_root, list(profile.get("observations_candidates") or [])
        )
        if obs_src is not None:
            obs_dst = stage_root / "machine/observations.sqlite3"
            if obs_src.resolve() != obs_dst.resolve():
                shutil.copy2(obs_src, obs_dst)
            os.chmod(obs_dst, 0o600)
            observations_migration = migrate_observations_db(obs_dst)
            mapped_sources[obs_dst.relative_to(stage_root).as_posix()] = obs_src.relative_to(source_root).as_posix()

        for rec_name in ("state.json", "status.json"):
            rec_src = find_first_matching_file(
                source_root, [f"var/lib/edgecloud-experiment/recovery/{rec_name}"]
            )
            if rec_src is not None:
                rec_dst = stage_root / "machine/recovery" / rec_name
                shutil.copy2(rec_src, rec_dst)
                mapped_sources[rec_dst.relative_to(stage_root).as_posix()] = rec_src.relative_to(source_root).as_posix()

        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        profile_name = str(profile.get("name") or profile.get("profile") or "edgecloud-linux-os")
        resolved_app_id = app_id.strip() or f"edgecloud-{app_key[-2:]}"
        source_sha = hashlib.sha256(src.read_bytes()).hexdigest() if src.is_file() else ""
        warnings: list[str] = []
        origin = {
            "converted_at": now_iso,
            "source_archive": src.name,
            "source_sha256": source_sha,
            "profile": profile_name,
            "source_platform": "linux",
            "source_variant": profile_name,
            "source_version": "0.1.28",
            "target_type": "edgecloud",
            "chain_db": "none",
        }
        origin_path = stage_root / ".nfleet/origin.json"
        origin_path.write_text(json.dumps(origin, indent=2) + "\n", encoding="utf-8")

        tar_buf = io.BytesIO()
        with tarfile.open(fileobj=tar_buf, mode="w:gz") as tf:
            for item in sorted(stage_root.rglob("*")):
                if item.is_file() or item.is_symlink():
                    rel_arc = item.relative_to(stage_root).as_posix()
                    tf.add(item, arcname=rel_arc, recursive=False)
        tar_bytes = tar_buf.getvalue()
        sha256_hex = hashlib.sha256(tar_bytes).hexdigest()

        if out_archive is not None and not dry_run:
            out_archive.parent.mkdir(parents=True, exist_ok=True)
            out_archive.write_bytes(tar_bytes)

        return {
            "status": "ok",
            "target_type": "edgecloud",
            "profile": profile_name,
            "app_id": resolved_app_id,
            "app_key": app_key,
            "app_type": "edgecloud",
            "identity": wallet_address,
            "origin": origin,
            "mapped_sources": mapped_sources,
            "warnings": warnings,
            "tar_gz_base64": base64.b64encode(tar_bytes).decode("ascii"),
            "observations_included": obs_src is not None,
            "observations_migration": observations_migration if obs_src is not None else None,
            "copied_files": copied_files,
            "output_archive": str(out_archive) if out_archive else "",
            "sha256": sha256_hex,
            "dry_run": dry_run,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Convert external EdgeCloud archives to nfleet backup format")
    parser.add_argument("source", nargs="?", default="", help="Input directory or archive path")
    parser.add_argument("--list-profiles", action="store_true", help="List supported conversion profiles")
    parser.add_argument("--profile", default="", help="Conversion profile name")
    parser.add_argument("--file", "-f", default="", help="Input directory or archive path")
    parser.add_argument("--in", dest="src", default="", help="Input directory or archive path")
    parser.add_argument("--out", dest="dst", default="", help="Output .tar.gz archive path")
    parser.add_argument("--app-id", default="", help="Optional target app ID")
    parser.add_argument("--secret-file", action="append", default=[], help="Secret file override NAME=PATH")
    parser.add_argument("--dry-run", action="store_true", help="Validate without writing output archive")
    parser.add_argument("--json", action="store_true", help="Emit JSON result on stdout")
    args, _ = parser.parse_known_args()

    profiles = load_profiles(PROFILES_DIR)
    if args.list_profiles:
        seen = set()
        unique_profiles = []
        for p in profiles.values():
            pname = str(p.get("name") or p.get("profile") or "")
            if pname and pname not in seen:
                seen.add(pname)
                unique_profiles.append({"name": pname, "description": str(p.get("description") or "")})
        payload = {
            "contract": "archive-converter-v1",
            "type_code": "edgecloud",
            "profiles": unique_profiles,
        }
        if args.json:
            print(json.dumps(payload, indent=2))
        else:
            for item in payload["profiles"]:
                print(f"{item['name']}: {item['description']}")
        return 0

    src_str = (args.src or args.file or args.source).strip()
    if not src_str:
        parser.error("--in or --file is required unless --list-profiles is set")
    prof_name = args.profile or "edgecloud-linux-os"
    if prof_name not in profiles:
        parser.error(f"Unknown profile {prof_name!r}; available: {', '.join(sorted(profiles))}")

    out_path = Path(args.dst).expanduser().resolve() if args.dst else None
    result = convert_archive(
        profile=profiles[prof_name],
        src=Path(src_str).expanduser().resolve(),
        out_archive=out_path,
        app_id=args.app_id,
        secret_overrides=parse_secret_overrides(args.secret_file),
        dry_run=args.dry_run,
    )
    if args.json or out_path is None:
        print(json.dumps(result, indent=2))
    else:
        print(
            f"Converted EdgeCloud archive ({result['profile']}): "
            f"identity={result['identity']} key={result['app_key']} -> {result['output_archive']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
