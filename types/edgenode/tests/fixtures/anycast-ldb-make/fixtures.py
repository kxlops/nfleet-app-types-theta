"""Make the two fixture folders for the type's tests with real goleveldb: the file names and
sizes are those captured after a power cut during startup, the values are made-up text."""
import os, random, shutil, subprocess, sys
OUT = sys.argv[1]
REF = "./ldbref"  # go build -o ldbref main.go (go mod init ldbref; go get github.com/syndtr/goleveldb@v1.0.0)
rng = random.Random(20261119)

def text(n):
    return ''.join(rng.choice('abcdefghijklmnopqrstuvwxyz ') for _ in range(n))

def table_size(key, value, opens):
    shutil.rmtree('probe', ignore_errors=True)
    subprocess.run([REF, 'make', 'probe', '0'] + opens + ['%s=%s' % (key, value), '@1'], check=True)
    return max((os.path.getsize('probe/' + f), f) for f in os.listdir('probe') if f.endswith('.ldb'))

def value_for(key, target):
    base = 'made up ' + text(400)
    for n in range(1, 400):
        size, _ = table_size(key, base[:n], [])
        if size == target:
            return base[:n]
    raise SystemExit('no value gives %d bytes for %s' % (target, key))

def failed_open(ldb, drop_previous):
    cur = open(ldb + '/CURRENT').read().strip()
    n = int(cur.split('-')[1])
    open('%s/%06d.log' % (ldb, n + 1), 'w').close()
    open('%s/MANIFEST-%06d' % (ldb, n + 2), 'w').close()
    shutil.copy(ldb + '/CURRENT', ldb + '/CURRENT.bak')
    open(ldb + '/CURRENT', 'w').write('MANIFEST-%06d\n' % (n + 2))
    if drop_previous:
        os.remove('%s/%s' % (ldb, cur))
        os.remove('%s/%06d.log' % (ldb, n - 1))

def finish(ldb, name):
    # goleveldb's own LOG of the making is not part of what was captured: one line stands for it.
    for f in ('LOG', 'LOG.old'):
        if os.path.exists(ldb + '/' + f):
            os.remove(ldb + '/' + f)
    open(ldb + '/LOG', 'w').write('=============== fixture: the LOG of the real folder is not kept ===============\n')
    target = os.path.join(OUT, name)
    shutil.rmtree(target, ignore_errors=True)
    shutil.copytree(ldb, target)
    print(name, ' '.join('%s:%d' % (f, os.path.getsize(target + '/' + f)) for f in sorted(os.listdir(target))))

# edgenode-0008: 000002.ldb 204 B, MANIFEST-000098 96 B whole, MANIFEST-000100 empty.
shutil.rmtree('fx', ignore_errors=True)
subprocess.run([REF, 'make', 'fx', '98', '/wallet/mnemonic=' + value_for('/wallet/mnemonic', 204)], check=True)
failed_open('fx', False)
finish('fx', 'anycast-ldb-edgenode-0008')

# edgenode-0009: tables 000002 (202 B), 000009 (136 B), 000016 (177 B); MANIFEST-000194 empty,
# MANIFEST-000192 gone.
shutil.rmtree('fx', ignore_errors=True)
subprocess.run([REF, 'make', 'fx', '192',
                '/wallet/mnemonic=' + value_for('/wallet/mnemonic', 202), '@2',
                '/stream/info=' + value_for('/stream/info', 136), '@2',
                '/api/stream_followed=' + value_for('/api/stream_followed', 177)], check=True)
failed_open('fx', True)
finish('fx', 'anycast-ldb-edgenode-0009')
