"""Look at anycast's LevelDB before the launcher starts, and mend what a power cut leaves there.

What the folder holds, measured 18-19 Nov 2026 (README, "Power cut during startup"):
`<config>/anycast/ldb` is a goleveldb database of a few hundred bytes. Its tables hold the
launcher wallet's mnemonic (`/wallet/mnemonic`, written once when the node was made) and, on
some nodes, `/stream/info` and `/api/stream_followed`. anycast writes a new MANIFEST and points
CURRENT at it every time it starts, and a power cut within seconds of a start left that new
MANIFEST with 0 bytes on three nodes of one host. anycast then panics at every start
("leveldb: manifest corrupted (field 'comparer'): missing"), and the launcher starts no edgecore.

The tables were whole on all three nodes: only the list of them was lost. So nothing is moved
aside and no new database is made (a new one would get a new mnemonic, and goleveldb deletes
every table its MANIFEST does not list). check() mends the list, in this order:

  1. the MANIFEST that CURRENT.bak names, when it is there, reads whole and lists exactly the
     tables in the folder: CURRENT points at it again (anycast's own list, one start old);
  2. otherwise a MANIFEST written anew from the tables themselves: each table says which keys
     it holds, and every journal in the folder is read again by goleveldb when it opens.

It acts only when CURRENT names a MANIFEST that is missing or has 0 bytes, and only when every
table reads whole to the last checksum. A copy of the folder as found is kept beside it first
(`ldb.before-repair-<UTC time>`, the newest COPIES_KEPT of them). Anything else it does not
know is told and left as it is. It never reads or touches `anycast/key`.
"""
from pathlib import Path
import os
import re
import shutil
import stat
import time

COMPARER = b'leveldb.BytewiseComparator'
TABLE_MAGIC = bytes.fromhex('57fb808b247547db')
LOG_BLOCK = 32768
COPY_PREFIX = 'ldb.before-repair-'
COPY_NAME = re.compile(r'^ldb\.before-repair-\d{8}T\d{6}Z(-\d+)?$')
COPIES_KEPT = 3

_TABLE = re.compile(r'^(\d+)\.(ldb|sst)$')
_JOURNAL = re.compile(r'^(\d+)\.log$')
_MANIFEST = re.compile(r'^MANIFEST-(\d+)$')
_PENDING = re.compile(r'^CURRENT\.(\d+)$')
_CURRENT_TEXT = re.compile(rb'^(MANIFEST-\d+)\n$')
_KNOWN = ('CURRENT', 'CURRENT.bak', 'LOCK', 'LOG', 'LOG.old')


def _crc_table():
    table = []
    for n in range(256):
        for _ in range(8):
            n = (n >> 1) ^ (0x82F63B78 if n & 1 else 0)
        table.append(n)
    return table


_CRC = _crc_table()


def _checksum(data):
    """LevelDB's stored checksum of `data`: CRC-32C, masked."""
    crc = 0xFFFFFFFF
    for byte in data:
        crc = _CRC[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    crc ^= 0xFFFFFFFF
    return (((crc >> 15) | (crc << 17)) + 0xA282EAD8) & 0xFFFFFFFF


def _uvarint(buf, pos):
    value = shift = 0
    while True:
        if pos >= len(buf) or shift > 63:
            raise ValueError('a number runs past the end')
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, pos
        shift += 7


def _varint(value):
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _take(buf, pos, count):
    if count < 0 or pos + count > len(buf):
        raise ValueError('a field runs past the end')
    return buf[pos:pos + count], pos + count


def _snappy(data):
    """Uncompress one Snappy block (goleveldb's default for a table block)."""
    size, pos = _uvarint(data, 0)
    out = bytearray()
    while pos < len(data):
        tag = data[pos]
        pos += 1
        kind = tag & 3
        if kind == 0:
            count = tag >> 2
            if count >= 60:
                raw, pos = _take(data, pos, count - 59)
                count = int.from_bytes(raw, 'little')
            raw, pos = _take(data, pos, count + 1)
            out += raw
            continue
        if kind == 1:
            count = ((tag >> 2) & 7) + 4
            raw, pos = _take(data, pos, 1)
            offset = ((tag >> 5) << 8) | raw[0]
        else:
            count = (tag >> 2) + 1
            raw, pos = _take(data, pos, 2 if kind == 2 else 4)
            offset = int.from_bytes(raw, 'little')
        if not 0 < offset <= len(out):
            raise ValueError('a compressed block refers before its start')
        for _ in range(count):
            out.append(out[-offset])
    if len(out) != size:
        raise ValueError('a compressed block has another length than it says')
    return bytes(out)


def _block(data, offset, size):
    body, end = _take(data, offset, size)
    trailer, _ = _take(data, end, 5)
    if _checksum(data[offset:end + 1]) != int.from_bytes(trailer[1:], 'little'):
        raise ValueError('a block fails its checksum')
    if trailer[0] == 0:
        return body
    if trailer[0] == 1:
        return _snappy(body)
    raise ValueError('a block is compressed in a way that is not known (%d)' % trailer[0])


def _entries(block):
    if len(block) < 4:
        raise ValueError('a block is too short')
    end = len(block) - 4 - 4 * int.from_bytes(block[-4:], 'little')
    if end < 0:
        raise ValueError('a block is too short for its restart points')
    pos, key = 0, b''
    while pos < end:
        shared, pos = _uvarint(block, pos)
        unshared, pos = _uvarint(block, pos)
        length, pos = _uvarint(block, pos)
        if shared > len(key) or pos + unshared + length > end:
            raise ValueError('an entry runs past its block')
        key = key[:shared] + block[pos:pos + unshared]
        pos += unshared
        yield key, block[pos:pos + length]
        pos += length


def read_table(data):
    """What a table file says about itself: its first and last key as LevelDB orders them
    (each a user key and 8 bytes of sequence number and kind), the highest sequence number in
    it and how many entries it has. Every block is checked against its checksum; a table that
    does not read whole is a ValueError. The values are passed over and not kept."""
    if len(data) < 48 or data[-8:] != TABLE_MAGIC:
        raise ValueError('it does not end as a LevelDB table does')
    footer = data[-48:]
    _, pos = _uvarint(footer, 0)
    _, pos = _uvarint(footer, pos)
    index_offset, pos = _uvarint(footer, pos)
    index_size, pos = _uvarint(footer, pos)
    smallest = largest = None
    last_sequence = entries = 0
    for _, handle in _entries(_block(data, index_offset, index_size)):
        offset, pos = _uvarint(handle, 0)
        size, pos = _uvarint(handle, pos)
        for key, _ in _entries(_block(data, offset, size)):
            if len(key) < 8:
                raise ValueError('a key is shorter than its sequence number')
            if smallest is None:
                smallest = key
            largest = key
            last_sequence = max(last_sequence, int.from_bytes(key[-8:], 'little') >> 8)
            entries += 1
    if smallest is None:
        raise ValueError('it has no entries')
    return {'smallest': smallest, 'largest': largest, 'last_sequence': last_sequence, 'entries': entries}


def _records(data):
    """The whole records of a LevelDB log file, which is what a MANIFEST is."""
    records, parts, pos = [], None, 0
    while pos < len(data):
        left = LOG_BLOCK - pos % LOG_BLOCK
        if left < 7:
            pos += left
            continue
        header, body_at = _take(data, pos, 7)
        length, kind = int.from_bytes(header[4:6], 'little'), header[6]
        if 7 + length > left:
            raise ValueError('a record runs past its block')
        body, pos = _take(data, body_at, length)
        if _checksum(header[6:] + body) != int.from_bytes(header[:4], 'little'):
            raise ValueError('a record fails its checksum')
        if kind == 1 and parts is None:
            records.append(body)
        elif kind == 2 and parts is None:
            parts = [body]
        elif kind in (3, 4) and parts is not None:
            parts.append(body)
            if kind == 4:
                records.append(b''.join(parts))
                parts = None
        else:
            raise ValueError('a record of kind %d is out of place' % kind)
    if parts is not None:
        raise ValueError('the last record is not whole')
    return records


def read_manifest(data):
    """What a MANIFEST lists after all its records: the comparer, the journal number, the next
    file number, the last sequence number, and the tables by number with level, size and first
    and last key. A MANIFEST that does not read whole, or holds a field that is not known, is a
    ValueError."""
    listed = {'comparer': None, 'journal': None, 'next_file': None, 'last_sequence': None, 'tables': {}}
    for record in _records(data):
        pos = 0
        while pos < len(record):
            tag, pos = _uvarint(record, pos)
            if tag == 1:
                length, pos = _uvarint(record, pos)
                listed['comparer'], pos = _take(record, pos, length)
            elif tag in (2, 3, 4, 9):
                value, pos = _uvarint(record, pos)
                if tag != 9:
                    listed[{2: 'journal', 3: 'next_file', 4: 'last_sequence'}[tag]] = value
            elif tag == 5:
                _, pos = _uvarint(record, pos)
                length, pos = _uvarint(record, pos)
                _, pos = _take(record, pos, length)
            elif tag == 6:
                _, pos = _uvarint(record, pos)
                number, pos = _uvarint(record, pos)
                listed['tables'].pop(number, None)
            elif tag == 7:
                level, pos = _uvarint(record, pos)
                number, pos = _uvarint(record, pos)
                size, pos = _uvarint(record, pos)
                length, pos = _uvarint(record, pos)
                smallest, pos = _take(record, pos, length)
                length, pos = _uvarint(record, pos)
                largest, pos = _take(record, pos, length)
                listed['tables'][number] = {'level': level, 'bytes': size, 'smallest': smallest, 'largest': largest}
            else:
                raise ValueError('it holds a field that is not known (%d)' % tag)
    for field in ('comparer', 'journal', 'next_file', 'last_sequence'):
        if listed[field] is None:
            raise ValueError('it does not give its %s' % field.replace('_', ' '))
    return listed


def build_manifest(journal, next_file, last_sequence, tables):
    """A MANIFEST of one record that lists `tables` ({number: read_table() and 'bytes'}), all on
    level 0, where tables may hold the same keys and the newer entry wins."""
    record = bytearray()
    record += _varint(1) + _varint(len(COMPARER)) + COMPARER
    record += _varint(2) + _varint(journal) + _varint(3) + _varint(next_file) + _varint(4) + _varint(last_sequence)
    for number in sorted(tables):
        table = tables[number]
        record += _varint(7) + _varint(0) + _varint(number) + _varint(table['bytes'])
        for key in (table['smallest'], table['largest']):
            record += _varint(len(key)) + key
    if len(record) > LOG_BLOCK - 7:
        raise ValueError('the tables do not fit one MANIFEST record')
    body = bytes([1]) + bytes(record)
    return _checksum(body).to_bytes(4, 'little') + len(record).to_bytes(2, 'little') + body


def listing(folder):
    """The folder as found: every name with its size, in name order."""
    found = []
    for entry in sorted(Path(folder).iterdir(), key=lambda e: e.name):
        info = entry.lstat()
        item = {'name': entry.name, 'bytes': info.st_size}
        if not stat.S_ISREG(info.st_mode):
            item['kind'] = 'not a regular file'
        found.append(item)
    return found


def _named(path):
    """The MANIFEST name a CURRENT file holds, or None."""
    try:
        match = _CURRENT_TEXT.match(path.read_bytes())
    except OSError:
        return None
    return match.group(1).decode() if match else None


def _sync_folder(folder):
    fd = os.open(folder, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write(path, data):
    """Put `data` at `path` whole or not at all, and on the disk before this returns."""
    temporary = path.with_name('.nfleet-' + path.name + '.tmp')
    try:
        with temporary.open('wb') as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    _sync_folder(path.parent)


def _keep_copy(ldb, now):
    """Copy the folder as found beside itself and keep the newest COPIES_KEPT such copies."""
    stamp = time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(now))
    target, count = ldb.parent / (COPY_PREFIX + stamp), 1
    while target.exists():
        count += 1
        target = ldb.parent / ('%s%s-%d' % (COPY_PREFIX, stamp, count))
    target.mkdir(mode=0o700)
    for entry in ldb.iterdir():
        if entry.name == 'LOCK' or entry.is_symlink() or not entry.is_file():
            continue
        shutil.copy2(entry, target / entry.name)
        with (target / entry.name).open('rb') as handle:
            os.fsync(handle.fileno())
    _sync_folder(target)
    _sync_folder(ldb.parent)
    copies = sorted(p.name for p in ldb.parent.iterdir()
                    if COPY_NAME.match(p.name) and p.is_dir() and not p.is_symlink())
    for name in copies[:-COPIES_KEPT]:
        shutil.rmtree(ldb.parent / name, ignore_errors=True)
    return target.name


def _plural(count, word):
    return '%d %s%s' % (count, word, '' if count == 1 else 's')


def check(anycast_dir, now=None):
    """Look at `<anycast_dir>/ldb` and mend it when CURRENT names a MANIFEST that is missing or
    empty. Returns what was found and done:

      state    'absent' (no database yet), 'ok', 'repaired', 'damaged' (the damage that is
               known, not mended) or 'unrecognized' (something else, left as it is)
      summary  one sentence for an operator; empty for 'absent' and a plain 'ok'
      notes    what else was seen that is not known; never acted on
      found    the folder as found, names and sizes; present whenever something was wrong
      action   'previous_manifest' or 'rebuilt_manifest', with `manifest`, `tables` and `copy`
               (the folder of the copy that was kept), for 'repaired'

    Nothing is raised for what the folder holds; an OSError while looking is 'unrecognized'."""
    now = time.time() if now is None else now
    ldb = Path(anycast_dir) / 'ldb'
    result = {'state': 'absent', 'summary': '', 'notes': []}
    try:
        if ldb.is_symlink() or (ldb.exists() and not ldb.is_dir()):
            return dict(result, state='unrecognized', summary='anycast/ldb is not a folder; left as it is')
        if not ldb.exists():
            return result
        return _check(ldb, now, result)
    except OSError as exc:
        return dict(result, state='unrecognized',
                    summary='anycast/ldb could not be looked at (%s); left as it is' % (exc.strerror or exc))


def _check(ldb, now, result):
    found = listing(ldb)
    sizes = {item['name']: item['bytes'] for item in found if 'kind' not in item}
    tables, journals, manifests, unknown = {}, {}, {}, []
    highest = 0
    for item in found:
        name = item['name']
        for pattern, group in ((_TABLE, tables), (_JOURNAL, journals), (_MANIFEST, manifests), (_PENDING, None)):
            match = pattern.match(name) if 'kind' not in item else None
            if match:
                highest = max(highest, int(match.group(1)))
                if group is not None:
                    group[int(match.group(1))] = name
                break
        else:
            if name not in _KNOWN or 'kind' in item:
                unknown.append(name)
    if unknown:
        result['notes'].append('anycast/ldb holds what nfleet does not know: ' + ', '.join(unknown))

    def wrong(state, summary):
        return dict(result, state=state, summary=summary, found=found)

    if 'CURRENT' not in sizes:
        if not tables and not journals and not manifests:
            return result
        return wrong('unrecognized', 'anycast database: no CURRENT file beside %s; left as it is'
                     % _plural(len(tables), 'table'))
    current = _named(ldb / 'CURRENT')
    if current is None:
        return wrong('unrecognized', 'anycast database: CURRENT (%d bytes) does not name a MANIFEST; left as it is'
                     % sizes['CURRENT'])
    on_disk = {number: sizes[name] for number, name in tables.items()}

    if sizes.get(current):
        try:
            listed = read_manifest((ldb / current).read_bytes())
        except ValueError as exc:
            return wrong('unrecognized', 'anycast database: %s (%d bytes) does not read as a MANIFEST (%s); left as it is'
                         % (current, sizes[current], exc))
        missing = sorted(n for n in listed['tables'] if n not in on_disk)
        if missing:
            return wrong('unrecognized', 'anycast database: %s lists %s that the folder does not hold (%s); left as it is'
                         % (current, _plural(len(missing), 'table'), ', '.join('%06d' % n for n in missing)))
        return dict(result, state='ok')

    damage = '%s is %s' % (current, 'empty' if current in sizes else 'missing')

    def damaged(why):
        return wrong('damaged', 'anycast database corrupted: %s; not repaired: %s' % (damage, why))

    read = {}
    for number, name in sorted(tables.items()):
        try:
            read[number] = dict(read_table((ldb / name).read_bytes()), bytes=on_disk[number])
        except (ValueError, IndexError) as exc:
            return damaged('table %s does not read whole (%s), so the folder is left as it is' % (name, exc))
    try:
        copy = _keep_copy(ldb, now)
    except OSError as exc:
        return damaged('no copy of the folder could be kept first (%s)' % (exc.strerror or exc))

    action, manifest = 'rebuilt_manifest', current
    previous = _named(ldb / 'CURRENT.bak')
    if previous and previous != current and sizes.get(previous):
        try:
            listed = read_manifest((ldb / previous).read_bytes())
        except (ValueError, IndexError):
            listed = None
        # anycast's own list is taken only when it is the list of exactly these tables: a table
        # it does not list would be deleted by goleveldb at the next start.
        if listed and listed['comparer'] == COMPARER and set(listed['tables']) == set(read) and all(
                listed['tables'][n]['bytes'] == read[n]['bytes']
                and listed['tables'][n]['smallest'] == read[n]['smallest']
                and listed['tables'][n]['largest'] == read[n]['largest'] for n in read):
            action, manifest = 'previous_manifest', previous
    try:
        if action == 'previous_manifest':
            _write(ldb / 'CURRENT', manifest.encode() + b'\n')
        else:
            # Every journal in the folder is read again by goleveldb from this number on: what a
            # journal holds that is already in a table comes to the same entry again. The
            # sequence number is one past the highest in the tables, as in all 29 MANIFESTs
            # anycast wrote itself that were compared (README).
            _write(ldb / manifest, build_manifest(
                journal=min(journals, default=highest + 1), next_file=highest + 1,
                last_sequence=max((t['last_sequence'] + 1 for t in read.values()), default=0), tables=read))
        listed = read_manifest((ldb / _named(ldb / 'CURRENT')).read_bytes())
        if set(listed['tables']) != set(read):
            raise ValueError('the MANIFEST does not list the tables of the folder')
    except (OSError, ValueError, TypeError) as exc:
        return dict(damaged('%s; the folder as found is in %s' % (getattr(exc, 'strerror', None) or exc, copy)), copy=copy)

    if action == 'previous_manifest':
        done = 'anycast reads %s again, its list of one start before, which lists the %s in the folder' % (
            manifest, _plural(len(read), 'table'))
    else:
        done = 'nfleet wrote %s anew from the %s in the folder' % (manifest, _plural(len(read), 'table'))
    return dict(result, state='repaired', found=found, action=action, manifest=manifest, copy=copy,
                tables=[{'name': tables[n], 'bytes': read[n]['bytes'], 'entries': read[n]['entries'],
                         'last_sequence': read[n]['last_sequence']} for n in sorted(read)],
                summary='anycast database repaired at start: %s; %s (the folder as found is kept in anycast/%s)'
                        % (damage, done, copy))
