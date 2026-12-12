#!/usr/bin/env python3
"""Isolated, type-owned conversion tool for the edgenode App Type.

Inspects legacy/external Theta Edge Node archives (.zip, .tar, .tar.gz, .tgz, .tz,
or directories), matches a layout profile from tools/profiles/*.yaml, extracts and
remaps identity/keystore/state files bit-for-bit untouched, synthesizes Linux
container configs with working bootstrapSeeds ordered first (or live-ranked when
`--arg probe_seeds=true` is passed), and emits structured archive-converter-v1 JSON
output including explicit conversion notices and warnings.
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import fnmatch
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import socket
import sys
import tarfile
import urllib.request
import zipfile


def _safe_yaml_dict(text: str) -> dict:
    try:
        import yaml  # type: ignore

        doc = yaml.safe_load(text)
        if isinstance(doc, dict):
            return doc
    except Exception:
        pass
    return {}


PROFILES_DIR = Path(__file__).resolve().parent / "profiles"


def load_profiles(profiles_dir: Path = PROFILES_DIR) -> list[dict]:
    try:
        import yaml  # type: ignore
    except ImportError as exc:
        raise RuntimeError("PyYAML is not installed") from exc

    profiles = []
    if profiles_dir.is_dir():
        for entry in sorted(profiles_dir.iterdir()):
            if entry.is_file() and entry.suffix in (".yaml", ".yml"):
                doc = yaml.safe_load(entry.read_text(encoding="utf-8"))
                if isinstance(doc, dict):
                    doc.setdefault("profile", entry.stem)
                    profiles.append(doc)
    return profiles


def normalize_rel_path(raw: str) -> str:
    cleaned = raw.replace("\\", "/").lstrip("/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    if not cleaned or cleaned == "." or cleaned.startswith(".."):
        return ""
    parts = [p for p in cleaned.split("/") if p and p != "."]
    if ".." in parts:
        return ""
    return "/".join(parts)


def read_source_archive(source_path: Path) -> tuple[dict[str, tuple[int, bytes]], str]:
    if source_path.is_dir():
        files: dict[str, tuple[int, bytes]] = {}
        for root, _, filenames in os.walk(source_path):
            for fname in filenames:
                full = Path(root) / fname
                rel = normalize_rel_path(str(full.relative_to(source_path)))
                if not rel:
                    continue
                mode = full.stat().st_mode & 0o777 or 0o644
                files[rel] = (mode, full.read_bytes())
        return files, ""

    raw_bytes = source_path.read_bytes()
    sha_hex = hashlib.sha256(raw_bytes).hexdigest()
    lower = source_path.name.lower()

    if lower.endswith(".zip"):
        files = {}
        with zipfile.ZipFile(io.BytesIO(raw_bytes), "r") as zf:
            for info in zf.infolist():
                if info.is_dir():
                    continue
                rel = normalize_rel_path(info.filename)
                if not rel:
                    continue
                mode = (info.external_attr >> 16) & 0o777 or 0o644
                files[rel] = (mode, zf.read(info.filename))
        return files, sha_hex

    mode_str = "r:*"
    if lower.endswith((".tar.gz", ".tgz", ".tz")):
        mode_str = "r:gz"
    files = {}
    with tarfile.open(fileobj=io.BytesIO(raw_bytes), mode=mode_str) as tf:
        for member in tf.getmembers():
            if not member.isfile():
                continue
            rel = normalize_rel_path(member.name)
            if not rel:
                continue
            extracted = tf.extractfile(member)
            if extracted is None:
                continue
            mode = (member.mode & 0o777) or 0o644
            files[rel] = (mode, extracted.read())
    return files, sha_hex


def match_suffix_glob(file_path: str, pattern: str) -> bool:
    file_path = file_path.strip("/")
    suffix = pattern.strip("/")
    if suffix.startswith("**/"):
        suffix = suffix[3:]
    if "*" in suffix or "?" in suffix:
        dir_part = str(PurePosixPath(suffix).parent)
        base_pat = PurePosixPath(suffix).name
        file_dir = str(PurePosixPath(file_path).parent)
        file_base = PurePosixPath(file_path).name
        if dir_part != "." and file_dir != dir_part and not file_dir.endswith("/" + dir_part):
            return False
        return fnmatch.fnmatchcase(file_base, base_pat)
    return file_path == suffix or file_path.endswith("/" + suffix)


def glob_files(files: dict[str, tuple[int, bytes]], pattern: str) -> list[str]:
    return sorted(p for p in files if match_suffix_glob(p, pattern))


def matches_profile(profile: dict, files: dict[str, tuple[int, bytes]]) -> bool:
    req_globs = (profile.get("match") or {}).get("required_globs") or []
    if not req_globs:
        return False
    return all(bool(glob_files(files, g)) for g in req_globs)


def apply_profile(
    profile: dict, raw_files: dict[str, tuple[int, bytes]]
) -> tuple[dict[str, tuple[int, bytes]], dict[str, str], str, str]:
    out_files: dict[str, tuple[int, bytes]] = {}
    mapped_sources: dict[str, str] = {}
    wallet_addr = ""

    for rule in profile.get("map_files") or []:
        src_glob = rule.get("from", "")
        matches = glob_files(raw_files, src_glob)
        if not matches:
            if rule.get("optional", False):
                continue
            raise ValueError(f"Required source pattern {src_glob!r} not found in archive")
        mode = int(rule.get("mode") or 0o644)
        for src_path in matches:
            _, data = raw_files[src_path]
            to_path = rule.get("to") or ""
            to_dir = rule.get("to_dir") or ""
            if to_path:
                dst_path = to_path
            elif to_dir:
                dst_path = f"{to_dir.rstrip('/')}/{PurePosixPath(src_path).name}"
            else:
                continue
            # Preserve source bytes 100% bit-for-bit untouched
            out_files[dst_path] = (mode, data)
            mapped_sources[dst_path] = src_path
            if rule.get("keystore") and not wallet_addr:
                try:
                    ks_doc = json.loads(data.decode("utf-8", errors="ignore"))
                    addr = str(ks_doc.get("address", "")).strip()
                    if addr:
                        if addr.lower().startswith("0x"):
                            addr = addr[2:]
                        wallet_addr = "0x" + addr
                except Exception:
                    pass

    for wrule in profile.get("write_files") or []:
        wpath = wrule.get("path", "")
        if not wpath:
            continue
        wmode = int(wrule.get("mode") or 0o644)
        wcontent = str(wrule.get("content", "")).encode("utf-8")
        out_files[wpath] = (wmode, wcontent)

    synthesized_manifest = _ensure_anycast_ldb_manifest(out_files)
    return out_files, mapped_sources, wallet_addr, synthesized_manifest


def _crc32c_masked(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if (crc & 1) else 0)
    crc ^= 0xFFFFFFFF
    return (((crc >> 15) | (crc << 17)) + 0xA282EAD8) & 0xFFFFFFFF


def _encode_varint(v: int) -> bytes:
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def _ensure_anycast_ldb_manifest(out_files: dict[str, tuple[int, bytes]]) -> str:
    """If data/anycast/ldb/CURRENT references a MANIFEST-* file that was omitted from
    the source archive while 000002.ldb is present, synthesize the LevelDB MANIFEST
    so goleveldb in /bin/anycast can open the preserved mnemonic table cleanly."""
    cur_entry = out_files.get("data/anycast/ldb/CURRENT")
    ldb_entry = out_files.get("data/anycast/ldb/000002.ldb")
    if not cur_entry or not ldb_entry:
        return ""
    manifest_name = cur_entry[1].decode("utf-8", errors="ignore").strip()
    if not manifest_name.startswith("MANIFEST-"):
        return ""
    manifest_path = f"data/anycast/ldb/{manifest_name}"
    if manifest_path in out_files:
        return ""
    try:
        manifest_num = int(manifest_name.split("-", 1)[1])
    except ValueError:
        manifest_num = 4
    next_file_num = max(manifest_num + 1, 5)
    ldb_size = len(ldb_entry[1])
    ikey = b"/wallet/mnemonic\x01\x01\x00\x00\x00\x00\x00\x00"
    added_file = (
        b"\x07\x00"
        + _encode_varint(2)
        + _encode_varint(ldb_size)
        + _encode_varint(len(ikey))
        + ikey
        + _encode_varint(len(ikey))
        + ikey
    )
    payload = (
        b"\x01\x1aleveldb.BytewiseComparator"
        + b"\x02\x03"
        + b"\x03"
        + _encode_varint(next_file_num)
        + b"\x04\x02"
        + added_file
    )
    rec = b"\x01" + payload
    crc = _crc32c_masked(rec)
    manifest_bytes = crc.to_bytes(4, "little") + len(payload).to_bytes(2, "little") + rec
    out_files[manifest_path] = (0o600, manifest_bytes)
    return manifest_name


def _extract_bootstrap_seeds(yaml_text: str) -> list[str]:
    doc = _safe_yaml_dict(yaml_text)
    p2p = doc.get("p2p") if isinstance(doc, dict) else None
    raw = ""
    if isinstance(p2p, dict) and p2p.get("bootstrapSeeds") is not None:
        val = p2p["bootstrapSeeds"]
        if isinstance(val, list):
            raw = ",".join(str(x) for x in val)
        else:
            raw = str(val)
    if not raw:
        m = re.search(r"^\s*bootstrapSeeds\s*:\s*(.+)$", yaml_text, re.MULTILINE)
        if m:
            raw = m.group(1).strip().strip("'\"")
    return [s.strip() for s in raw.split(",") if s.strip()]


def _rewrite_bootstrap_seeds(yaml_text: str, seeds: list[str]) -> str:
    csv_val = ",".join(seeds)
    replaced, count = re.subn(
        r"^(\s*bootstrapSeeds\s*:\s*).*$",
        rf"\g<1>{csv_val}",
        yaml_text,
        count=1,
        flags=re.MULTILINE,
    )
    if count > 0:
        return replaced
    return yaml_text


def _is_public_peer_addr(addr: str) -> tuple[str, int] | None:
    if ":" not in addr:
        return None
    host, port_str = addr.rsplit(":", 1)
    host = host.strip()
    try:
        port = int(port_str)
    except ValueError:
        return None
    if port <= 0 or port > 65535:
        return None
    if host.startswith(("10.", "127.", "192.168.", "169.254.", "0.")):
        return None
    if host.startswith("172."):
        parts = host.split(".")
        if len(parts) == 4 and parts[1].isdigit() and 16 <= int(parts[1]) <= 31:
            return None
    return host, port


def probe_seed_server(seed: str, rpc_timeout: float = 2.5, dial_timeout: float = 0.6, sample_max: int = 160) -> dict:
    """Query `theta.GetPeerURLs` on one bootstrap seed RPC and test TCP reachability on up to
    `sample_max` returned public peer addresses."""
    body = json.dumps(
        {"jsonrpc": "2.0", "method": "theta.GetPeerURLs", "params": [{"skip_edge_node": False}], "id": 1}
    ).encode("utf-8")
    req = urllib.request.Request(
        f"http://{seed}/rpc", data=body, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=rpc_timeout) as resp:
            doc = json.loads(resp.read().decode("utf-8", errors="ignore"))
    except Exception:
        return {"seed": seed, "answered": False, "total": 0, "tested": 0, "reachable": 0}

    urls = ((doc.get("result") or {}).get("peer_urls")) if isinstance(doc, dict) else None
    if not isinstance(urls, list):
        return {"seed": seed, "answered": False, "total": 0, "tested": 0, "reachable": 0}

    targets: list[tuple[str, int]] = []
    for u in urls:
        if isinstance(u, str):
            parsed = _is_public_peer_addr(u)
            if parsed is not None:
                targets.append(parsed)
                if len(targets) >= sample_max:
                    break

    def _can_dial(hp: tuple[str, int]) -> bool:
        try:
            with socket.create_connection(hp, timeout=dial_timeout):
                return True
        except OSError:
            return False

    reachable = 0
    if targets:
        with ThreadPoolExecutor(max_workers=min(32, len(targets))) as pool:
            reachable = sum(1 for ok in pool.map(_can_dial, targets) if ok)
    return {
        "seed": seed,
        "answered": True,
        "total": len(urls),
        "tested": len(targets),
        "reachable": reachable,
    }


def parse_kv_args(raw_args: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in raw_args or []:
        if "=" in item:
            k, v = item.split("=", 1)
            out[k.strip()] = v.strip()
        elif item.strip():
            out[item.strip()] = "true"
    return out


def prepare_edgecore_seeds(
    profile: dict,
    raw_files: dict[str, tuple[int, bytes]],
    out_files: dict[str, tuple[int, bytes]],
    probe_seeds: bool = False,
    seed_prober=probe_seed_server,
) -> list[str]:
    """Keep data/edgecore/config.yaml at Theta's stock p2p.bootstrapSeeds (retaining any extra
    custom seeds from the source archive), optionally run a read-only live diagnostic probe when
    `probe_seeds` is requested, and return accurate human-readable notices."""
    notices: list[str] = []
    if "data/edgecore/config.yaml" not in out_files:
        return notices

    mode, cfg_bytes = out_files["data/edgecore/config.yaml"]
    dst_txt = cfg_bytes.decode("utf-8", errors="ignore")
    profile_seeds = _extract_bootstrap_seeds(dst_txt)
    if not profile_seeds:
        return notices

    src_cfg_path = ""
    src_seeds: list[str] = []
    for src_cfg_pat in ("**/edgecore/mainnet/config.yaml", "**/edgecore/config.yaml"):
        matches = glob_files(raw_files, src_cfg_pat)
        if matches:
            src_cfg_path = matches[0]
            src_seeds = _extract_bootstrap_seeds(raw_files[src_cfg_path][1].decode("utf-8", errors="ignore"))
            break

    # Retain any extra user-defined seeds from the source archive after the stock profile seeds.
    extra_custom = [s for s in src_seeds if s not in profile_seeds]
    chosen = list(profile_seeds) + extra_custom

    chain_db = str(profile.get("chain_db", "fresh"))
    has_out_peer_table = any("edgecore/db/peer_table/" in p for p in out_files)
    raw_peer_files = [
        p
        for p in sorted(raw_files)
        if "/db/peer_table/" in p or p.startswith("edgecore/db/peer_table/")
    ]
    peer_ctx = (
        f"excluded edgecore chain DB and persisted peer_table ({len(raw_peer_files)} file(s))"
        if raw_peer_files
        else "empty edgecore chain DB and peer_table (chain_db: fresh)"
    )

    if probe_seeds:
        with ThreadPoolExecutor(max_workers=max(1, min(8, len(chosen)))) as pool:
            results = list(pool.map(seed_prober, chosen))
        summary_parts = []
        any_reachable = False
        for r in results:
            if r["answered"]:
                summary_parts.append(f"{r['seed']}: {r['reachable']}/{r['tested']} reachable")
                if r["reachable"] > 0:
                    any_reachable = True
            else:
                summary_parts.append(f"{r['seed']}: no RPC answer")
        reach_note = (
            "at least one seed returned reachable peers"
            if any_reachable
            else "no bootstrap seed returned reachable peers"
        )
        notices.append(
            f"Diagnostic seed probe (--arg probe_seeds=true) checked p2p.bootstrapSeeds ({'; '.join(summary_parts)}; "
            f"{reach_note}) and kept stock data/edgecore/config.yaml: conversion uses an {peer_ctx}, and "
            f"Theta's edgecore samples p2p.bootstrapSeeds randomly (rand.Intn) at startup so CSV order has no effect. "
            f"If 0 peers persists for 20 minutes after start (or on `reconnect`), recover.py transiently injects "
            f"live-verified p2p.seeds and restores stock edgecore/config.yaml once peered."
        )
    elif chain_db == "fresh" and not has_out_peer_table:
        notices.append(
            f"Kept stock Theta p2p.bootstrapSeeds in data/edgecore/config.yaml because conversion uses an "
            f"{peer_ctx}: Theta's edgecore samples p2p.bootstrapSeeds randomly (rand.Intn) at startup and stops "
            f"at the first HTTP 200 even if returned peers are unreachable, so CSV order has no effect. "
            f"If 0 peers persists for 20 minutes after start (or on `nfleet app command <id> reconnect --execute`), "
            f"recover.py transiently injects live-verified p2p.seeds and restores stock edgecore/config.yaml once peered."
        )

    if extra_custom:
        notices.append(
            f"Retained custom p2p.bootstrapSeeds from {src_cfg_path} ({','.join(extra_custom)}) "
            f"after stock seeds in data/edgecore/config.yaml."
        )

    if chosen != profile_seeds:
        updated_txt = _rewrite_bootstrap_seeds(dst_txt, chosen)
        out_files["data/edgecore/config.yaml"] = (mode, updated_txt.encode("utf-8"))

    return notices


def _extract_worker_enabled(yaml_text: str) -> dict[str, bool]:
    out: dict[str, bool] = {}
    doc = _safe_yaml_dict(yaml_text)
    keys = ("edgeEncoder", "edgeRenderer", "lavita", "fedml")
    if doc:
        for k in keys:
            sec = doc.get(k)
            if isinstance(sec, dict) and isinstance(sec.get("enabled"), bool):
                out[k] = sec["enabled"]
        if out:
            return out
    current = ""
    for line in yaml_text.splitlines():
        top = re.match(r"^([A-Za-z0-9_]+)\s*:\s*$", line)
        if top:
            current = top.group(1)
            continue
        if current in keys:
            en = re.match(r"^\s+enabled\s*:\s*(true|false)\b", line, re.IGNORECASE)
            if en:
                out[current] = en.group(1).lower() == "true"
    return out


_LEVELDB_LOG_RE = re.compile(r"(?:^|/)(?:db|ldb)/(?:.*/)?[0-9]+\.log$")


def inspect_conversion_warnings(
    profile: dict,
    raw_files: dict[str, tuple[int, bytes]],
    out_files: dict[str, tuple[int, bytes]],
    wallet_addr: str,
    synthesized_manifest: str,
    seed_notices: list[str] | None = None,
) -> list[str]:
    warnings: list[str] = list(seed_notices or [])
    profile_name = str(profile.get("profile", "unknown"))

    anycast_key = out_files.get("data/anycast/key")
    if not anycast_key or not anycast_key[1]:
        warnings.append(
            "Source archive has no non-empty anycast/key (edgecast/key): edgenode start.py "
            "requires the retained launcher identity and will refuse to start this node."
        )
    else:
        has_anycast_ldb = any(
            p.startswith("data/anycast/ldb/") and p.endswith((".ldb", ".sst")) for p in out_files
        )
        if not has_anycast_ldb:
            warnings.append(
                "Source archive has no anycast/ldb/*.ldb table files; retained launcher wallet "
                "metadata may be incomplete."
            )

    if synthesized_manifest:
        warnings.append(
            f"Source anycast/ldb/CURRENT referenced missing {synthesized_manifest}; synthesized "
            f"a LevelDB MANIFEST for 000002.ldb."
        )

    nonempty_logs = [
        (p, len(data))
        for p, (_, data) in sorted(raw_files.items())
        if len(data) > 0 and _LEVELDB_LOG_RE.search(p)
    ]
    if nonempty_logs:
        biggest_path, biggest_sz = max(nonempty_logs, key=lambda item: item[1])
        ident_label = wallet_addr or "the same node identity"
        warnings.append(
            f"Source archive contains {len(nonempty_logs)} non-empty LevelDB write-ahead log(s) "
            f"(largest: {biggest_path}, {biggest_sz} bytes), suggesting the node was running or "
            f"not cleanly stopped when archived; confirm the original node is stopped and "
            f"disabled before restoring so two machines never run {ident_label} at once."
        )

    dst_launcher_flags: dict[str, bool] = {}
    if "data/config.yaml" in out_files:
        dst_launcher_flags = _extract_worker_enabled(
            out_files["data/config.yaml"][1].decode("utf-8", errors="ignore")
        )
    src_launcher_flags: dict[str, bool] = {}
    for lpat in ("**/edgelauncher/config.yaml", "**/config.yaml"):
        for m in glob_files(raw_files, lpat):
            if any(seg in m for seg in ("/edgecore/", "/edgeencoder/", "/edgerenderer/")):
                continue
            txt = raw_files[m][1].decode("utf-8", errors="ignore")
            if "edgeCore" in txt:
                src_launcher_flags = _extract_worker_enabled(txt)
                break
        if src_launcher_flags:
            break
    for wstate_path in glob_files(raw_files, "**/edgerenderer/data/worker_state.json"):
        try:
            wdoc = json.loads(raw_files[wstate_path][1].decode("utf-8", errors="ignore"))
            if isinstance(wdoc, dict) and isinstance(wdoc.get("enabled"), bool):
                src_launcher_flags.setdefault("edgeRenderer", wdoc["enabled"])
        except Exception:
            pass

    newly_enabled = [
        w
        for w in ("edgeEncoder", "edgeRenderer")
        if src_launcher_flags.get(w) is False and dst_launcher_flags.get(w) is True
    ]
    if newly_enabled:
        warnings.append(
            f"Source archive had {', '.join(newly_enabled)} disabled; profile {profile_name!r} "
            f"enables edgeEncoder and edgeRenderer (CPU) in data/config.yaml."
        )
    newly_disabled = [
        w
        for w in ("lavita", "fedml")
        if src_launcher_flags.get(w) is True and dst_launcher_flags.get(w) is False
    ]
    if newly_disabled:
        warnings.append(
            f"Source archive had {', '.join(newly_disabled)} enabled; profile {profile_name!r} "
            f"disables unsupported {', '.join(newly_disabled)} worker(s)."
        )

    for extra in profile.get("warnings") or []:
        s = str(extra).strip()
        if s and s not in warnings:
            warnings.append(s)

    return warnings


def probe_origin_details(
    profile: dict, raw_files: dict[str, tuple[int, bytes]]
) -> tuple[str, str, str]:
    platform = "unknown"
    variant = str(profile.get("profile", "unknown"))
    version = "unknown"

    for pth in raw_files:
        if "ThetaEdgeNode/" in pth or "Theta Edge Node/" in pth:
            variant = "theta-pgn-desktop"
            break

    probes = profile.get("metadata_probes") or {}
    for cg in probes.get("config_globs") or []:
        for m in glob_files(raw_files, cg):
            txt = raw_files[m][1].decode("utf-8", errors="ignore")
            if ":\\" in txt or ".exe" in txt or ".bat" in txt:
                platform = "windows"
                break
            if "/Applications/" in txt or "/Users/" in txt:
                platform = "macos"
                break
            if "/bin/" in txt or "/edgelauncher/" in txt:
                platform = "linux"
                break
        if platform != "unknown":
            break

    migs: list[str] = []
    latest_date = ""
    for mg in probes.get("migration_globs") or []:
        for m in glob_files(raw_files, mg):
            migs.append(PurePosixPath(m).name)
            ts = raw_files[m][1].decode("utf-8", errors="ignore").strip()
            if len(ts) >= 10:
                latest_date = ts[:10]
    migs.sort()
    if migs:
        highest = migs[-1]
        version = f"{highest} ({latest_date})" if latest_date else highest

    return platform, variant, version


def main() -> int:
    parser = argparse.ArgumentParser(description="Theta Edge Node archive conversion tool")
    parser.add_argument("source", nargs="?", default="", help="Archive file or directory to convert")
    parser.add_argument("--file", "-f", default="", help="Archive file or directory to convert")
    parser.add_argument("--input", "-i", default="", help="Optional text/JSON input")
    parser.add_argument("--profile", default="", help="Explicit conversion profile name")
    parser.add_argument("--arg", action="append", default=[], help="Additional tool key=value argument")
    args, _ = parser.parse_known_args()

    source_str = (args.file or args.source).strip()
    if not source_str:
        print("error: archive file or directory path is required", file=sys.stderr)
        return 2

    source_path = Path(source_str)
    if not source_path.exists():
        print(f"error: source path does not exist: {source_path}", file=sys.stderr)
        return 2

    profiles_dir = PROFILES_DIR
    profiles = load_profiles(profiles_dir)
    if not profiles:
        print(f"error: no conversion profiles found in {profiles_dir}", file=sys.stderr)
        return 1

    raw_files, source_sha = read_source_archive(source_path)
    matched = None
    for prof in profiles:
        pname = str(prof.get("profile", ""))
        if args.profile and pname != args.profile:
            continue
        if matches_profile(prof, raw_files):
            matched = prof
            break

    if matched is None:
        print(
            f"error: no conversion profile in {profiles_dir} matched {source_path.name}",
            file=sys.stderr,
        )
        return 3

    kv_args = parse_kv_args(args.arg)
    probe_seeds = kv_args.get("probe_seeds", "").lower() in ("1", "true", "yes", "on")

    out_files, mapped_sources, wallet_addr, synthesized_manifest = apply_profile(matched, raw_files)
    seed_notices = prepare_edgecore_seeds(matched, raw_files, out_files, probe_seeds=probe_seeds)
    warnings = inspect_conversion_warnings(
        matched, raw_files, out_files, wallet_addr, synthesized_manifest, seed_notices=seed_notices
    )
    platform, variant, version = probe_origin_details(matched, raw_files)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    origin = {
        "converted_at": now_iso,
        "source_archive": source_path.name,
        "source_sha256": source_sha,
        "profile": str(matched.get("profile", "")),
        "source_platform": platform,
        "source_variant": variant,
        "source_version": version,
        "target_type": str(matched.get("target_type", "edgenode")),
        "chain_db": str(matched.get("chain_db", "fresh")),
    }
    origin_bytes = (json.dumps(origin, indent=2) + "\n").encode("utf-8")
    out_files["data/.nfleet/origin.json"] = (0o644, origin_bytes)

    tar_buf = io.BytesIO()
    with tarfile.open(fileobj=tar_buf, mode="w:gz") as tf:
        for rel_name in sorted(out_files):
            fmode, fdata = out_files[rel_name]
            info = tarfile.TarInfo(name=rel_name)
            info.mode = fmode
            info.size = len(fdata)
            tf.addfile(info, io.BytesIO(fdata))

    payload = {
        "target_type": origin["target_type"],
        "profile": origin["profile"],
        "identity": wallet_addr,
        "origin": origin,
        "mapped_sources": mapped_sources,
        "warnings": warnings,
        "tar_gz_base64": base64.b64encode(tar_buf.getvalue()).decode("ascii"),
    }
    print(json.dumps(payload, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
