"""Each damage shape on a database made by real goleveldb: mend it with the type's check(), then
open it with real goleveldb and compare every key, value length and value hash with before."""
import json, os, shutil, subprocess, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..', 'runtime'))
import anycast_db as a

REF = './ldbref'  # go build -o ldbref main.go (go mod init ldbref; go get github.com/syndtr/goleveldb@v1.0.0)
WORDS = 'made up words ' * 9

def make(name, manifest, keys):
    shutil.rmtree(name, ignore_errors=True)
    os.makedirs(name + '/anycast')
    subprocess.run([REF, 'make', name + '/anycast/ldb', str(manifest)] + ['%s=%s' % (k, WORDS + k) for k in keys], check=True)
    return name + '/anycast/ldb'

def opened(ldb):
    copy = ldb + '.opened'
    shutil.rmtree(copy, ignore_errors=True)
    shutil.copytree(ldb, copy)
    out = subprocess.run([REF, 'open', copy], capture_output=True, text=True)
    shutil.rmtree(copy)
    return out.stdout.strip()

def failed_open(ldb, drop_previous):
    """What the power cut left: the next start's journal and MANIFEST with 0 bytes, CURRENT on the
    new MANIFEST, CURRENT.bak on the one before; `drop_previous` when that one is gone (0009)."""
    cur = open(ldb + '/CURRENT').read().strip()
    n = int(cur.split('-')[1])
    open('%s/%06d.log' % (ldb, n + 1), 'w').close()
    open('%s/MANIFEST-%06d' % (ldb, n + 2), 'w').close()
    shutil.copy(ldb + '/CURRENT', ldb + '/CURRENT.bak')
    open(ldb + '/CURRENT', 'w').write('MANIFEST-%06d\n' % (n + 2))
    if drop_previous:
        os.remove('%s/%s' % (ldb, cur))
        os.remove('%s/%06d.log' % (ldb, n - 1))

def names(ldb):
    return ' '.join('%s:%d' % (f, os.path.getsize(ldb + '/' + f)) for f in sorted(os.listdir(ldb)))

cases = [
    ('0008 shape: empty MANIFEST, previous one there, 1 table', 98, ['/wallet/mnemonic'], lambda l: failed_open(l, False), 'previous_manifest'),
    ('0009 shape: empty MANIFEST, previous one gone, 3 tables', 192, ['/wallet/mnemonic', '/stream/info', '/api/stream_followed'], lambda l: failed_open(l, True), 'rebuilt_manifest'),
    ('0009 shape with 1 table', 48, ['/wallet/mnemonic'], lambda l: failed_open(l, True), 'rebuilt_manifest'),
    ('MANIFEST missing, previous one gone', 48, ['/wallet/mnemonic', '/stream/info'],
     lambda l: (failed_open(l, True), os.remove(l + '/' + open(l + '/CURRENT').read().strip())), 'rebuilt_manifest'),
    ('previous MANIFEST there but a table is not in it', 20, ['/wallet/mnemonic'], None, 'rebuilt_manifest'),
]
bad = 0
for title, manifest, keys, damage, want in cases:
    ldb = make('case', manifest, keys)
    if damage is None:
        # A put that was flushed to a table by the failed start, after the previous MANIFEST.
        shutil.copytree(ldb, 'case/older')
        subprocess.run([REF, 'make', ldb, '0', '/stream/info=' + WORDS], check=True)
        subprocess.run([REF, 'make', ldb, str(manifest + 6)], check=True)
        old = open('case/older/CURRENT').read().strip()
        shutil.copy('case/older/' + old, ldb + '/' + old)
        failed_open(ldb, True)
        open(ldb + '/CURRENT.bak', 'w').write(old + '\n')
        keys = keys + ['/stream/info']
    before = None
    if damage:
        before = opened(ldb)
        damage(ldb)
    untouched = opened(ldb)
    found = names(ldb)
    result = a.check('case/anycast')
    after = opened(ldb)
    if before is None:
        before = after
        good = all(k in after for k in keys)
    else:
        good = before == after
    good = good and result['state'] == 'repaired' and result['action'] == want
    bad += not good
    print('==', title, '\n   found:', found, '\n   goleveldb before the repair:', (untouched or '(opens, no keys)').replace('\n', ' | ')[:150],
          '\n   check():', result['state'], result.get('action'), '\n   ', result['summary'],
          '\n   now:', names(ldb), '\n   goleveldb after:', 'SAME KEYS AND VALUES' if good else 'DIFFERENT: ' + after, '\n   again:', a.check('case/anycast')['state'])
print('FAILED' if bad else 'all shapes mended and opened by goleveldb with every key and value as before')
print('real manifest of a fresh reference db:', {k: v for k, v in a.read_manifest(open(make('case2', 10, ['/wallet/mnemonic']) + '/MANIFEST-000010', 'rb').read()).items() if k != 'tables'})
