#!/usr/bin/env python3
"""Fail when a file of this repository holds something that looks private.

Everything in this repository is public. This check needs no list of private words: it looks for the
shapes private things have (an e-mail address, a computer's address or local name, a network card's
address, a home folder, a wallet address or transaction hash, a long hexadecimal id, a UUID, a key or
token, a phrase of seed words). A value of such a shape that is meant to be here (a public service's
address) is listed in tools/public-allow.txt with the reason.

Run from the repository's root: python3 tools/public_check.py   (make test runs it)
It reads the files git would commit (tracked, and new ones not ignored) and the inside of .gz files;
outside a git checkout, every file below the current folder. The pre-push hook runs it that way in
each commit it unpacks, in a folder that holds only the commit's message, and in the catalog's files.

This file is the same in every nfleet App Type repository.
"""
import fnmatch
import gzip
import ipaddress
import os
import re
import subprocess
import sys

ALLOW_FILE = "tools/public-allow.txt"

# Placeholders tests and examples use: never a real value.
PLACEHOLDER = re.compile(r"^(.)\1+$")  # one character repeated
COUNTING = "0123456789abcdef" * 8  # or the hex digits counted up, cut anywhere

RULES = [
    ("e-mail address", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")),
    ("IPv4 address", re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])")),
    ("IPv6 address", re.compile(r"(?<![0-9A-Za-z:.])[0-9A-Fa-f]{0,4}(?::[0-9A-Fa-f]{0,4}){2,7}(?![0-9A-Za-z:])")),
    ("network card address", re.compile(r"(?<![0-9A-Za-z:-])[0-9A-Fa-f]{2}(?:[:-][0-9A-Fa-f]{2}){5}(?![0-9A-Za-z:-])")),
    ("local computer name", re.compile(r"(?<![A-Za-z0-9_.-])[A-Za-z0-9][A-Za-z0-9-]*\.(?:local|lan|localdomain|home\.arpa)(?![A-Za-z0-9_(.-])")),
    ("home folder", re.compile(r"/home/[A-Za-z0-9_.-]+|/Users/[A-Za-z0-9_.-]+|[A-Za-z]:\\Users\\[A-Za-z0-9_.-]+")),
    ("0x address or hash", re.compile(r"0x[0-9a-fA-F]{40}(?:[0-9a-fA-F]{24})?(?![0-9a-fA-F])")),
    ("long hexadecimal value", re.compile(r"(?<![0-9a-fA-Fx])[0-9a-fA-F]{32,}(?![0-9a-fA-F])")),
    ("UUID", re.compile(r"(?<![0-9a-fA-F-])[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}(?![0-9a-fA-F-])")),
    ("private key", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----|\bssh-(?:ed25519|rsa) AAAA[0-9A-Za-z+/]{20,}|untrusted comment: minisign (?:encrypted )?secret key")),
    ("token", re.compile(r"\b(?:ghp_|gho_|ghs_|github_pat_|xox[abp]-|AKIA[0-9A-Z]{12}|sk-[A-Za-z0-9]{20})")),
    ("seed phrase", re.compile(r"[\"'](?:[a-z]{3,8} ){11,23}[a-z]{3,8}[\"']")),
]

# Addresses that are never a person's computer.
FREE_NETS = [ipaddress.ip_network(n) for n in (
    "192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24",  # documentation ranges
    "127.0.0.0/8", "0.0.0.0/32", "255.255.255.255/32",
    "172.16.0.0/12",  # Docker's default networks: a container's own address
    "2001:db8::/32", "::1/128", "::/128",  # the IPv6 documentation range, this computer, no address
)]
# A digest is public by nature: what comes right before one ("sha256:", "sha256: ", "SHA256 = ").
DIGEST_LABEL = re.compile(r"sha-?256[\"']?\s*[:=]?\s*[\"']?$", re.I)
# The network card addresses kept for documentation (RFC 7042).
DOC_MAC = "00005e0053"


def files():
    """The files git would commit, or, outside a git checkout (a commit unpacked by the pre-push
    hook), every file below the current folder."""
    got = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
                         capture_output=True)
    if got.returncode == 0 and os.path.isdir(".git"):
        return sorted(p for p in got.stdout.decode().split("\0") if p and os.path.isfile(p))
    out = []
    for top, dirs, names in os.walk("."):
        dirs[:] = [d for d in dirs if d not in (".git", "__pycache__")]
        out += [os.path.relpath(os.path.join(top, n)) for n in names]
    return sorted(out)


def read(path):
    data = open(path, "rb").read()
    if path.endswith(".gz"):
        data = gzip.decompress(data)
    return data.decode("utf-8", "replace")


def load_allow():
    """Lines: <path glob> <TAB> <exact text>  # reason. The text is allowed in matching files."""
    allow = []
    if not os.path.exists(ALLOW_FILE):
        return allow
    for n, line in enumerate(open(ALLOW_FILE, encoding="utf-8"), 1):
        line = line.rstrip("\n")
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) < 2 or "#" not in parts[-1]:
            sys.exit(f"{ALLOW_FILE}:{n}: want '<path glob><TAB><text><TAB># reason'")
        allow.append((parts[0], parts[1]))
    return allow


def allowed(kind, value, path, context, allow):
    if kind in ("IPv4 address", "IPv6 address"):
        try:
            ip = ipaddress.ip_address(value)
        except ValueError:
            return True  # not an address: a part above 255, a time of day, a slice such as [::2]
        if kind == "IPv6 address" and len([part for part in value.split(":") if part]) < 2:
            return True  # "::2" in a slice of code
        if any(ip in net for net in FREE_NETS if net.version == ip.version):
            return True
    if kind == "e-mail address" and re.search(r"@(?:[a-z0-9-]+\.)*example\.(?:com|org|net)$", value, re.I):
        return True
    if kind == "e-mail address" and re.search(r"^(?:\d+\+)?[A-Za-z0-9-]+@users\.noreply\.github\.com$", value):
        return True  # GitHub's no-reply address of an account: what a public commit is signed with
    if kind in ("long hexadecimal value", "0x address or hash", "UUID", "network card address"):
        bare = value[2:] if value.startswith("0x") else re.sub(r"[:-]", "", value)
        if PLACEHOLDER.match(bare) or COUNTING.startswith(bare.lower()):
            return True
        if kind == "network card address" and bare.lower().startswith(DOC_MAC):
            return True
        if kind == "long hexadecimal value" and len(bare) == 64 and DIGEST_LABEL.search(context):
            return True  # a pinned image, an archive's checksum
        if kind == "long hexadecimal value" and context.endswith("@") and fnmatch.fnmatch(path, ".github/workflows/*"):
            return True  # an action pinned to its commit
    return any(fnmatch.fnmatch(path, glob) and text == value for glob, text in allow)


def main():
    allow = load_allow()
    found = 0
    for path in files():
        if path in (ALLOW_FILE, "tools/public_check.py"):  # the rules and the list themselves
            continue
        text = read(path)
        for kind, rx in RULES:
            for m in rx.finditer(text):
                context = text[max(0, m.start() - 16):m.start()]
                if allowed(kind, m.group(0), path, context, allow):
                    continue
                line = text.count("\n", 0, m.start()) + 1
                print(f"{path}:{line}: {kind}: {m.group(0)[:80]}")
                found += 1
    if found:
        print(f"\n{found} place(s) that look private. Replace the value with a made-up one of the same form, "
              f"or, if it is public by nature, list it in {ALLOW_FILE} with the reason.")
        return 1
    print("public check: nothing that looks private")
    return 0


if __name__ == "__main__":
    sys.exit(main())
