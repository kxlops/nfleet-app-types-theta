#!/usr/bin/env python3
"""Unit tests for edgenode archive conversion stock config preservation and warnings (tools/convert.py)."""
import base64
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile

TYPE_DIR = Path(__file__).resolve().parents[1]
CONVERT_PY = TYPE_DIR / "tools" / "convert.py"
PROFILES_DIR = TYPE_DIR / "tools" / "profiles"

_SPEC = importlib.util.spec_from_file_location("edgenode_convert", CONVERT_PY)
assert _SPEC and _SPEC.loader
convert_mod = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(convert_mod)

STOCK_SEEDS = [
    "34.72.110.87:16888",
    "34.82.100.2:16888",
    "34.71.142.231:16888",
    "3.140.71.3:16888",
    "52.14.127.89:16888",
]

KEYSTORE_JSON = json.dumps(
    {
        "address": "0123456789abcdef0123456789abcdef01234567",
        "crypto": {
            "cipher": "aes-128-ctr",
            "ciphertext": "0123456789abcdef" * 4,
            "cipherparams": {"iv": "0123456789abcdef" * 2},
            "kdf": "scrypt",
            "kdfparams": {"dklen": 32, "n": 262144, "p": 1, "r": 8, "salt": "0123456789abcdef" * 4},
            "mac": "0123456789abcdef" * 4,
        },
        "id": "01234567-89ab-cdef-0123-456789abcdef",
        "version": 3,
    }
).encode("utf-8")


def run_convert_on_zip(files: dict[str, bytes]) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        zpath = Path(tmp) / "ThetaEdgeNode.zip"
        with zipfile.ZipFile(zpath, "w") as zf:
            for rel, data in files.items():
                zf.writestr(rel, data)
        clean_env = {k: v for k, v in os.environ.items() if k != "NFLEET_TOOL_PROFILES_JSON"}
        proc = subprocess.run(
            [sys.executable, str(CONVERT_PY), "--file", str(zpath)],
            capture_output=True,
            text=True,
            env=clean_env,
            check=True,
        )
        return json.loads(proc.stdout)


def extract_tar_text(out: dict, member_path: str) -> str:
    raw = base64.b64decode(out["tar_gz_base64"])
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:
        extracted = tf.extractfile(member_path)
        assert extracted is not None, f"missing {member_path}"
        return extracted.read().decode("utf-8")


class ConvertWarningsAndSeedsTest(unittest.TestCase):
    def test_windows_archive_keeps_stock_edgecore_config_and_explains_runtime_recovery(self):
        out = run_convert_on_zip(
            {
                "ThetaEdgeNode/edgecast/key": b"K" * 128,
                "ThetaEdgeNode/edgecast/ldb/CURRENT": b"MANIFEST-000004\n",
                "ThetaEdgeNode/edgecast/ldb/MANIFEST-000004": b"manifest",
                "ThetaEdgeNode/edgecast/ldb/000002.ldb": b"/wallet/mnemonic",
                "ThetaEdgeNode/edgecast/ldb/000493.log": b"",
                "ThetaEdgeNode/edgecore/mainnet/key/encrypted/0123456789abcdef0123456789abcdef01234567": KEYSTORE_JSON,
                "ThetaEdgeNode/edgecore/mainnet/config.yaml": (
                    b"p2p:\n  bootstrapSeeds: 34.72.110.87:16888,34.82.100.2:16888,34.71.142.231:16888\n"
                ),
                "ThetaEdgeNode/edgecore/mainnet/db/peer_table/000766.ldb": b"peers",
                "ThetaEdgeNode/edgecore/mainnet/db/peer_table/000764.log": b"L" * 2285,
                "ThetaEdgeNode/edgelauncher/config.yaml": (
                    b"edgeCore:\n  binaryPath: C:\\edgecore.exe\n"
                    b"edgeEncoder:\n  enabled: true\n"
                    b"edgeRenderer:\n  enabled: false\n"
                    b"lavita:\n  enabled: true\n"
                ),
                "ThetaEdgeNode/edgerenderer/data/worker_state.json": b'{"enabled":false}',
                "ThetaEdgeNode/migrations/migration_003": b"2023-09-22T14:53:09.092Z",
            }
        )
        edgecore_cfg = extract_tar_text(out, "data/edgecore/config.yaml")
        self.assertEqual(out["identity"], "0x0123456789abcdef0123456789abcdef01234567")
        self.assertNotIn("wallet_address", out)
        seeds = convert_mod._extract_bootstrap_seeds(edgecore_cfg)
        self.assertEqual(seeds, STOCK_SEEDS)
        self.assertIn("maxInitiallyAttemptedPeers: 48", edgecore_cfg)
        self.assertNotIn("\n  seeds:", edgecore_cfg)

        warnings = out.get("warnings") or []
        joined = "\n".join(warnings)
        self.assertIn("Kept stock Theta p2p.bootstrapSeeds in data/edgecore/config.yaml", joined)
        self.assertIn("excluded edgecore chain DB and persisted peer_table (2 file(s))", joined)
        self.assertIn("samples p2p.bootstrapSeeds randomly (rand.Intn)", joined)
        self.assertIn("transiently injects live-verified p2p.seeds and restores stock edgecore/config.yaml", joined)
        self.assertNotIn("Reordered p2p.bootstrapSeeds", joined)
        self.assertIn("non-empty LevelDB write-ahead log(s)", joined)
        self.assertIn("000764.log, 2285 bytes", joined)
        self.assertIn("0x0123456789abcdef0123456789abcdef01234567", joined)
        self.assertIn("edgeRenderer disabled", joined)
        self.assertIn("lavita enabled", joined)

    def test_both_profiles_ship_stock_bootstrap_seeds_and_no_p2p_seeds(self):
        profiles = convert_mod.load_profiles(PROFILES_DIR)
        self.assertEqual({p["profile"] for p in profiles}, {"theta-anycast-layout", "theta-edgecast-layout"})
        for prof in profiles:
            entry = next(w for w in prof["write_files"] if w["path"] == "data/edgecore/config.yaml")
            cfg = entry["content"]
            self.assertEqual(convert_mod._extract_bootstrap_seeds(cfg), STOCK_SEEDS, prof["profile"])
            self.assertIn("maxInitiallyAttemptedPeers: 48", cfg, prof["profile"])
            self.assertNotIn("  seeds:", cfg, prof["profile"])

    def test_retains_custom_seeds_and_warns_on_missing_anycast_key_and_synthesized_manifest(self):
        # 1. Missing anycast/key + custom user bootstrapSeeds retained after stock seeds
        out_missing = run_convert_on_zip(
            {
                "ThetaEdgeNode/edgecore/mainnet/key/encrypted/0123456789abcdef0123456789abcdef01234567": KEYSTORE_JSON,
                "ThetaEdgeNode/edgecore/mainnet/config.yaml": (
                    b"p2p:\n  bootstrapSeeds: 192.0.2.1:16888,192.0.2.2:16888\n"
                ),
            }
        )
        edgecore_cfg = extract_tar_text(out_missing, "data/edgecore/config.yaml")
        seeds = convert_mod._extract_bootstrap_seeds(edgecore_cfg)
        self.assertEqual(seeds[:5], STOCK_SEEDS)
        self.assertEqual(seeds[5:], ["192.0.2.1:16888", "192.0.2.2:16888"])

        joined_missing = "\n".join(out_missing.get("warnings") or [])
        self.assertIn("no non-empty anycast/key", joined_missing)
        self.assertIn("Kept stock Theta p2p.bootstrapSeeds in data/edgecore/config.yaml", joined_missing)
        self.assertIn(
            "Retained custom p2p.bootstrapSeeds from ThetaEdgeNode/edgecore/mainnet/config.yaml (192.0.2.1:16888,192.0.2.2:16888) after stock seeds",
            joined_missing,
        )

        # 2. Synthesized MANIFEST-* when 000002.ldb is present without MANIFEST and no source edgecore/config.yaml
        out_synth = run_convert_on_zip(
            {
                "ThetaEdgeNode/edgecast/key": b"K" * 128,
                "ThetaEdgeNode/edgecast/ldb/CURRENT": b"MANIFEST-000009\n",
                "ThetaEdgeNode/edgecast/ldb/000002.ldb": b"/wallet/mnemonic",
                "ThetaEdgeNode/edgecore/mainnet/key/encrypted/0123456789abcdef0123456789abcdef01234567": KEYSTORE_JSON,
            }
        )
        joined_synth = "\n".join(out_synth.get("warnings") or [])
        self.assertIn("Kept stock Theta p2p.bootstrapSeeds in data/edgecore/config.yaml", joined_synth)
        self.assertIn("referenced missing MANIFEST-000009", joined_synth)

    def test_diagnostic_seed_probe_reports_reachability_without_reordering_stock_config(self):
        profiles = convert_mod.load_profiles(PROFILES_DIR)
        edgecast = next(p for p in profiles if p["profile"] == "theta-edgecast-layout")
        raw_files = {
            "ThetaEdgeNode/edgecore/mainnet/db/peer_table/000001.ldb": (0o644, b"peers"),
        }
        orig_cfg = (
            "p2p:\n  port: 40011\n"
            "  bootstrapSeeds: 34.72.110.87:16888,34.82.100.2:16888,34.71.142.231:16888\n"
        )
        out_files = {"data/edgecore/config.yaml": (0o644, orig_cfg.encode("utf-8"))}
        fake_scores = {
            "34.72.110.87:16888": {"seed": "34.72.110.87:16888", "answered": True, "total": 48, "tested": 25, "reachable": 0},
            "34.82.100.2:16888": {"seed": "34.82.100.2:16888", "answered": True, "total": 58, "tested": 25, "reachable": 5},
            "34.71.142.231:16888": {"seed": "34.71.142.231:16888", "answered": True, "total": 141, "tested": 25, "reachable": 1},
        }
        notices = convert_mod.prepare_edgecore_seeds(
            edgecast,
            raw_files,
            out_files,
            probe_seeds=True,
            seed_prober=lambda s: fake_scores[s],
        )
        # Stock config order is kept verbatim (no reordering).
        self.assertEqual(out_files["data/edgecore/config.yaml"][1].decode("utf-8"), orig_cfg)
        self.assertEqual(len(notices), 1)
        self.assertIn("Diagnostic seed probe (--arg probe_seeds=true)", notices[0])
        self.assertIn("34.82.100.2:16888: 5/25 reachable", notices[0])
        self.assertIn("kept stock data/edgecore/config.yaml", notices[0])
        self.assertIn("rand.Intn", notices[0])

        # Also reports cleanly when no bootstrap seed returns reachable peers.
        out_unreachable = {"data/edgecore/config.yaml": (0o644, orig_cfg.encode("utf-8"))}
        fallback_notices = convert_mod.prepare_edgecore_seeds(
            edgecast,
            raw_files,
            out_unreachable,
            probe_seeds=True,
            seed_prober=lambda s: {"seed": s, "answered": False, "total": 0, "tested": 0, "reachable": 0},
        )
        self.assertEqual(out_unreachable["data/edgecore/config.yaml"][1].decode("utf-8"), orig_cfg)
        self.assertIn("no bootstrap seed returned reachable peers", fallback_notices[0])

    def test_preserves_mixed_case_identity_and_emits_archive_converter_v1_fields(self):
        mixed_addr = "0123456789ABCDEF0123456789abcdef01234567"
        mixed_ks = json.dumps(
            {
                "address": mixed_addr,
                "crypto": json.loads(KEYSTORE_JSON.decode("utf-8"))["crypto"],
                "id": "01234567-89ab-cdef-0123-456789abcdef",
                "version": 3,
            }
        ).encode("utf-8")
        out = run_convert_on_zip(
            {
                "ThetaEdgeNode/edgecast/key": b"K" * 128,
                "ThetaEdgeNode/edgecast/ldb/CURRENT": b"MANIFEST-000004\n",
                "ThetaEdgeNode/edgecast/ldb/MANIFEST-000004": b"manifest",
                "ThetaEdgeNode/edgecast/ldb/000002.ldb": b"/wallet/mnemonic",
                f"ThetaEdgeNode/edgecore/mainnet/key/encrypted/{mixed_addr}": mixed_ks,
            }
        )
        self.assertEqual(out["identity"], f"0x{mixed_addr}")
        self.assertNotIn("wallet_address", out)
        self.assertIsInstance(out["origin"], dict)
        self.assertEqual(out["origin"]["target_type"], "edgenode")
        self.assertEqual(out["origin"]["profile"], "theta-edgecast-layout")
        self.assertTrue(out["origin"]["source_sha256"])
        self.assertIsInstance(out["mapped_sources"], dict)
        self.assertIsInstance(out["warnings"], list)
        self.assertTrue(out["tar_gz_base64"])
        origin_json = json.loads(extract_tar_text(out, "data/.nfleet/origin.json"))
        self.assertEqual(origin_json["profile"], "theta-edgecast-layout")


if __name__ == "__main__":
    unittest.main()
