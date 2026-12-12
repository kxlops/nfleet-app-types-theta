#!/usr/bin/env python3
"""Initialize one Guardian identity, fetch its snapshot, then exec the vendor node."""
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit

ROOT = Path('/theta')
USER_AGENT = 'Mozilla/5.0 nfleet-guardian/0.1'
MAX_SNAPSHOT_BYTES = 32 * 1024 ** 3


def load_settings(path):
    settings = json.loads(path.read_text())['application']
    if not isinstance(settings, dict) or not isinstance(settings.get('snapshot_endpoint'), str):
        raise ValueError('Invalid Guardian runtime settings')
    return settings


def prepare_temp(root):
    temporary = root / 'tmp'
    temporary.mkdir(mode=0o700, exist_ok=True)
    # The vendor's snapshot validator creates tmpdb* here; an interrupted import
    # can leave gigabytes behind. No other app data is disposable.
    for path in temporary.glob('tmpdb*'):
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    with temporary.open('w') as handle:
        json.dump(value, handle)
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def key_address(directory):
    files = list(directory.iterdir()) if directory.is_dir() else []
    if len(files) != 1 or files[0].is_symlink() or not files[0].is_file():
        raise ValueError('Expected exactly one retained Guardian key; refusing identity regeneration')
    key = json.loads(files[0].read_text())
    if key.get('version') != 3 or not isinstance(key.get('crypto'), dict):
        raise ValueError('Invalid retained Guardian keystore')
    address = key.get('address', '').removeprefix('0x')
    if not re.fullmatch('[a-fA-F0-9]{40}', address):
        raise ValueError('Invalid retained Guardian key address')
    return '0x' + address.lower()


def generate_key(directory, password):
    # thetacli supports a password on stdin. It never appears in argv or Docker ENV.
    result = subprocess.run(['/usr/local/bin/thetacli', 'key', 'new', '--config', str(directory)],
                            input=password + '\n', text=True, capture_output=True, timeout=60)
    if result.returncode:
        raise ValueError('Guardian signing-key creation failed; inspect the retained initialization folder')


def prepare_identity(root, password, generate=generate_key):
    data = root / 'data'
    data.mkdir(parents=True, exist_ok=True)
    saved = root / 'state/identity.json'
    keys = data / 'key'
    encrypted = keys / 'encrypted'
    if saved.exists() or any(p.name != '.keygen' for p in data.iterdir()):
        address = key_address(encrypted)
    else:
        staging = data / '.keygen'
        if staging.exists():
            # A completed staging key survives an interruption between creation and rename.
            key_address(staging / 'keys/encrypted')
        else:
            staging.mkdir(mode=0o700)
            generate(staging, password)
            key_address(staging / 'keys/encrypted')
        (staging / 'keys').rename(keys)
        shutil.rmtree(staging)
        address = key_address(encrypted)
    if saved.exists():
        if json.loads(saved.read_text()).get('address') != address:
            raise ValueError('Retained Guardian key differs from its recorded identity')
    else:
        atomic_json(saved, {'address': address})
    return address


def download(url, path, open_url=urllib.request.urlopen):
    """Resume only the same snapshot and atomically publish a complete response."""
    partial, source = path.with_suffix('.part'), path.with_suffix('.source')
    if path.is_file() and path.stat().st_size:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    if not source.is_file() or source.read_text() != url:
        partial.unlink(missing_ok=True)
        source.write_text(url)
    offset = partial.stat().st_size if partial.exists() else 0
    headers = {'User-Agent': USER_AGENT, 'Accept-Encoding': 'identity'}
    if offset:
        headers['Range'] = f'bytes={offset}-'
    try:
        response = open_url(urllib.request.Request(url, headers=headers), timeout=60)
    except urllib.error.HTTPError as exc:
        if exc.code != 416 or not offset:
            raise
        complete = exc.headers.get('Content-Range') == f'bytes */{offset}'
        exc.close()
        if complete and offset <= MAX_SNAPSHOT_BYTES:
            partial.replace(path)
            return
        partial.unlink()
        return download(url, path, open_url)
    with response:
        if response.status == 206:
            match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)', response.headers.get('Content-Range', ''))
            if not match or int(match[1]) != offset or int(match[2]) + 1 != int(match[3]):
                raise ValueError('Unexpected snapshot range response')
            total = int(match[3])
        elif response.status == 200:
            offset = 0
            total = int(response.headers.get('Content-Length', '0'))
        else:
            raise ValueError('Unexpected snapshot HTTP status')
        if total <= 0 or total > MAX_SNAPSHOT_BYTES:
            raise ValueError('Invalid snapshot length')
        with partial.open('ab' if offset else 'wb') as handle:
            while True:
                block = response.read(1024 * 1024)
                if not block:
                    break
                offset += len(block)
                if offset > total:
                    raise ValueError('Snapshot response exceeds its declared length')
                handle.write(block)
            handle.flush()
            os.fsync(handle.fileno())
        if offset != total:
            raise ValueError('Snapshot download is incomplete; retained for resume')
    partial.replace(path)


def snapshot_url(endpoint):
    # Resolve only the vendor's HTTPS discovery endpoint; TLS verification stays enabled.
    if endpoint != 'https://mainnet-data.thetatoken.org/snapshot':
        raise ValueError('Unsupported snapshot discovery endpoint')
    request = urllib.request.Request(endpoint, headers={'User-Agent': USER_AGENT})
    with urllib.request.urlopen(request, timeout=20) as response:
        url = response.read(2048).decode().strip()
    parsed = urlsplit(url)
    if (parsed.scheme != 'https' or parsed.hostname not in
            {'drzm1v2r1c2e3.cloudfront.net', 'theta-downloader.s3.amazonaws.com'}
            or parsed.username or parsed.password):
        raise ValueError('Unrecognized official snapshot URL')
    return url


def main():
    os.umask(0o077)
    state = ROOT / 'state/startup.json'
    started = int(time.time())
    def phase(name, **extra):
        atomic_json(state, {'phase': name, 'started_at': started,
                            'phase_started_at': int(time.time()), **extra})
        print('[nfleet] Guardian ' + name, flush=True)
    try:
        password = (ROOT / '.nfleet/secrets/node_password').read_text().strip()
        if not password or '\x00' in password or '\n' in password:
            raise ValueError('Invalid Guardian node password file')
        phase('initializing')
        prepare_temp(ROOT)
        address = prepare_identity(ROOT, password)
        config = ROOT / 'data/config.yaml'
        # Config is owned by the type; identity and ledger state are retained.
        shutil.copyfile('/managed/guardian.yaml', config)
        snapshot = ROOT / 'data/snapshot'
        if not snapshot.exists():
            phase('downloading snapshot', address=address)
            settings = load_settings(Path('/nfleet-node.json'))
            download(snapshot_url(settings['snapshot_endpoint']), snapshot)
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft < 4096:
            resource.setrlimit(resource.RLIMIT_NOFILE, (min(4096, hard), hard))
        phase('starting ledger', address=address)
        environment = dict(os.environ, THETA_NODE_PASSWORD=password)
        os.execve('/usr/local/bin/theta', ['theta', 'start', '--config=/theta/data'], environment)
    except Exception as exc:
        phase('error', error=str(exc))
        print('[nfleet] ' + str(exc), flush=True)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
