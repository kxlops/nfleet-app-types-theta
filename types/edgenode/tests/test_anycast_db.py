#!/usr/bin/env python3
"""anycast's LevelDB after a power cut during startup: what check() mends, and what it leaves.

The two fixture folders have the file names and sizes captured after a power cut during startup
(fixtures/captured-anycast-ldb-listing.json) and were made with the real goleveldb library with
made-up values; fixtures/README.md says how, and how each repair here was also opened with
goleveldb itself.
"""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

TYPE_DIR = Path(__file__).resolve().parents[1]
FIXTURES = TYPE_DIR / 'tests' / 'fixtures'
sys.path.insert(0, str(TYPE_DIR / 'runtime'))

import anycast_db  # noqa: E402

NOW = 1795047861  # 2026-11-19T00:24:21Z
KEY_BYTES = b'not a real key, and never read'


def snapshot(folder):
    """Every file under `folder` with a hash of what it holds."""
    return {str(p.relative_to(folder)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(Path(folder).rglob('*')) if p.is_file()}


class Case(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.anycast = self.folder / 'anycast'
        self.anycast.mkdir()
        (self.anycast / 'key').write_bytes(KEY_BYTES)
        self.ldb = self.anycast / 'ldb'

    def given(self, node):
        shutil.copytree(FIXTURES / ('anycast-ldb-edgenode-' + node), self.ldb)
        return snapshot(self.ldb)

    def check(self, now=NOW):
        return anycast_db.check(self.anycast, now=now)

    def copies(self):
        return sorted(p.name for p in self.anycast.iterdir() if p.name.startswith('ldb.before-repair-'))

    def tables(self):
        return {int(p.name.split('.')[0]): dict(anycast_db.read_table(p.read_bytes()), bytes=p.stat().st_size)
                for p in self.ldb.glob('*.ldb')}

    def assert_lists_every_table(self):
        current = (self.ldb / 'CURRENT').read_text().strip()
        listed = anycast_db.read_manifest((self.ldb / current).read_bytes())
        self.assertEqual(listed['comparer'], b'leveldb.BytewiseComparator')
        tables = self.tables()
        self.assertEqual(set(listed['tables']), set(tables))
        for number, table in tables.items():
            for field in ('bytes', 'smallest', 'largest'):
                self.assertEqual(listed['tables'][number][field], table[field], (number, field))
        return listed


class FixtureTests(Case):
    def test_the_fixtures_are_the_folders_captured_on_the_host(self):
        captured = json.loads((FIXTURES / 'captured-anycast-ldb-listing.json').read_text())
        for node in ('0008', '0009'):
            found = {f['name']: f['bytes'] for f in anycast_db.listing(FIXTURES / ('anycast-ldb-edgenode-' + node))}
            want = {f['name']: f['bytes'] for f in captured['edgenode-' + node]['files']}
            found.pop('LOG'), want.pop('LOG')  # goleveldb's own text log is not kept in the fixture
            self.assertEqual(found, want, node)
            for name in ('CURRENT', 'CURRENT.bak'):
                self.assertEqual((FIXTURES / ('anycast-ldb-edgenode-' + node) / name).read_text().strip(),
                                 captured['edgenode-' + node][name])

    def test_the_tables_hold_the_key_names_that_were_captured(self):
        self.given('0009')
        names = {number: table['smallest'][:-8] for number, table in self.tables().items()}
        self.assertEqual(names, {2: b'/wallet/mnemonic', 9: b'/stream/info', 16: b'/api/stream_followed'})


class RepairTests(Case):
    def test_edgenode_0008_current_goes_back_to_the_manifest_of_one_start_before(self):
        before = self.given('0008')
        result = self.check()
        self.assertEqual(result['state'], 'repaired')
        self.assertEqual(result['action'], 'previous_manifest')
        self.assertEqual(result['manifest'], 'MANIFEST-000098')
        self.assertEqual(result['summary'],
                         'anycast database repaired at start: MANIFEST-000100 is empty; anycast reads MANIFEST-000098 '
                         'again, its list of one start before, which lists the 1 table in the folder (the folder as '
                         'found is kept in anycast/ldb.before-repair-20261119T002421Z)')
        # Only CURRENT changed: every other file is there as it was, the empty MANIFEST too.
        after = snapshot(self.ldb)
        self.assertEqual({n for n in before if before[n] != after.get(n)}, {'CURRENT'})
        self.assertEqual(set(after), set(before))
        self.assertEqual((self.ldb / 'CURRENT').read_text(), 'MANIFEST-000098\n')
        self.assert_lists_every_table()
        self.assertEqual(result['tables'], [{'name': '000002.ldb', 'bytes': 204, 'entries': 1, 'last_sequence': 1}])
        self.assertEqual([f['name'] for f in result['found'] if f['bytes'] == 0 and f['name'].startswith('MANIFEST')],
                         ['MANIFEST-000100'])

    def test_edgenode_0009_the_manifest_is_written_anew_from_the_three_tables(self):
        before = self.given('0009')
        result = self.check()
        self.assertEqual(result['state'], 'repaired')
        self.assertEqual(result['action'], 'rebuilt_manifest')
        self.assertEqual(result['manifest'], 'MANIFEST-000194')
        self.assertIn('MANIFEST-000194 is empty; nfleet wrote MANIFEST-000194 anew from the 3 tables', result['summary'])
        after = snapshot(self.ldb)
        self.assertEqual({n for n in before if before[n] != after.get(n)}, {'MANIFEST-000194'})
        self.assertEqual(set(after), set(before))
        listed = self.assert_lists_every_table()
        # As anycast's own MANIFEST of the same folder had it in the backup of 20 Oct 2026: 208
        # bytes, every table on level 0, the sequence number one past the highest in the tables;
        # the journal that is there is read again, and no file number is given out twice.
        self.assertEqual((self.ldb / 'MANIFEST-000194').stat().st_size, 208)
        self.assertEqual({t['level'] for t in listed['tables'].values()}, {0})
        self.assertEqual(listed['last_sequence'], max(t['last_sequence'] for t in self.tables().values()) + 1)
        self.assertEqual(listed['journal'], 193)
        self.assertEqual(listed['next_file'], 195)

    def test_a_copy_of_the_folder_as_found_is_kept_and_the_key_is_not_touched(self):
        for node in ('0008', '0009'):
            with self.subTest(node=node):
                shutil.rmtree(self.ldb, ignore_errors=True)
                for name in self.copies():
                    shutil.rmtree(self.anycast / name)
                before = self.given(node)
                key_before = (self.anycast / 'key').stat()
                result = self.check()
                self.assertEqual(self.copies(), [result['copy']])
                kept = snapshot(self.anycast / result['copy'])
                before.pop('LOCK')  # goleveldb's lock file holds nothing
                self.assertEqual(kept, before)
                self.assertEqual((self.anycast / 'key').read_bytes(), KEY_BYTES)
                self.assertEqual((self.anycast / 'key').stat().st_mtime_ns, key_before.st_mtime_ns)
                self.assertEqual(sorted(p.name for p in self.anycast.iterdir()), ['key', 'ldb', result['copy']])

    def test_a_mended_folder_is_in_order_and_is_not_touched_again(self):
        for node in ('0008', '0009'):
            with self.subTest(node=node):
                shutil.rmtree(self.ldb, ignore_errors=True)
                self.given(node)
                self.check()
                mended, copies = snapshot(self.ldb), self.copies()
                again = self.check(now=NOW + 60)
                self.assertEqual(again, {'state': 'ok', 'summary': '', 'notes': []})
                self.assertEqual(snapshot(self.ldb), mended)
                self.assertEqual(self.copies(), copies)

    def test_a_manifest_that_is_missing_is_written_anew_as_an_empty_one_is(self):
        self.given('0009')
        (self.ldb / 'MANIFEST-000194').unlink()
        result = self.check()
        self.assertEqual((result['state'], result['action']), ('repaired', 'rebuilt_manifest'))
        self.assertIn('MANIFEST-000194 is missing', result['summary'])
        self.assert_lists_every_table()

    def test_a_previous_manifest_that_does_not_list_every_table_is_not_taken(self):
        # goleveldb deletes a table its MANIFEST does not list: anycast's older list is used
        # only when it is the list of exactly the tables in the folder.
        self.given('0008')
        shutil.copy(FIXTURES / 'anycast-ldb-edgenode-0009' / '000009.ldb', self.ldb / '000009.ldb')
        result = self.check()
        self.assertEqual((result['state'], result['action']), ('repaired', 'rebuilt_manifest'))
        self.assertEqual(result['manifest'], 'MANIFEST-000100')
        listed = self.assert_lists_every_table()
        self.assertEqual(sorted(listed['tables']), [2, 9])
        self.assertEqual(listed['journal'], 97)   # both journals in the folder are read again
        self.assertEqual(listed['next_file'], 101)

    def test_at_most_three_copies_are_kept(self):
        made = []
        for run in range(5):
            shutil.rmtree(self.ldb, ignore_errors=True)
            self.given('0008')
            made.append(self.check(now=NOW + run * 3600)['copy'])
        self.assertEqual(self.copies(), sorted(made)[-3:])
        # A second repair in the same second gets a folder of its own.
        shutil.rmtree(self.ldb)
        self.given('0008')
        self.assertEqual(self.check(now=NOW + 4 * 3600)['copy'], made[-1] + '-2')

    def test_something_else_in_the_folder_is_told_and_left(self):
        self.given('0008')
        (self.ldb / 'notes.txt').write_text('left by someone')
        result = self.check()
        self.assertEqual(result['state'], 'repaired')
        self.assertEqual(result['notes'], ['anycast/ldb holds what nfleet does not know: notes.txt'])
        self.assertEqual((self.ldb / 'notes.txt').read_text(), 'left by someone')


class LeftAloneTests(Case):
    def unchanged(self, before, state, words):
        result = self.check()
        self.assertEqual(result['state'], state)
        self.assertIn(words, result['summary'])
        self.assertEqual(snapshot(self.ldb), before)
        self.assertEqual(self.copies(), [])
        self.assertTrue(result['found'])
        return result

    def test_no_folder_and_an_empty_folder_are_a_node_that_has_no_database_yet(self):
        self.assertEqual(self.check(), {'state': 'absent', 'summary': '', 'notes': []})
        self.ldb.mkdir()
        self.assertEqual(self.check(), {'state': 'absent', 'summary': '', 'notes': []})

    def test_a_table_that_does_not_read_whole_stops_the_repair(self):
        self.given('0009')
        table = bytearray((self.ldb / '000009.ldb').read_bytes())
        table[10] ^= 0xFF
        (self.ldb / '000009.ldb').write_bytes(bytes(table))
        result = self.unchanged(snapshot(self.ldb), 'damaged',
                                'anycast database corrupted: MANIFEST-000194 is empty; not repaired: table 000009.ldb '
                                'does not read whole (a block fails its checksum)')
        self.assertNotIn('action', result)

    def test_a_table_cut_short_stops_the_repair(self):
        self.given('0008')
        (self.ldb / '000002.ldb').write_bytes((self.ldb / '000002.ldb').read_bytes()[:100])
        self.unchanged(snapshot(self.ldb), 'damaged', 'table 000002.ldb does not read whole')

    def test_a_manifest_that_is_not_empty_and_does_not_read_is_not_a_shape_that_was_captured(self):
        self.given('0008')
        (self.ldb / 'MANIFEST-000100').write_bytes((self.ldb / 'MANIFEST-000098').read_bytes()[:40])
        self.unchanged(snapshot(self.ldb), 'unrecognized',
                       'anycast database: MANIFEST-000100 (40 bytes) does not read as a MANIFEST')

    def test_a_current_file_that_names_no_manifest_is_left(self):
        self.given('0008')
        (self.ldb / 'CURRENT').write_bytes(b'')
        self.unchanged(snapshot(self.ldb), 'unrecognized', 'CURRENT (0 bytes) does not name a MANIFEST')

    def test_tables_without_a_current_file_are_left(self):
        self.given('0009')
        (self.ldb / 'CURRENT').unlink()
        self.unchanged(snapshot(self.ldb), 'unrecognized', 'no CURRENT file beside 3 tables')

    def test_a_manifest_that_lists_a_table_the_folder_does_not_hold_is_told(self):
        self.given('0009')
        self.check()
        shutil.rmtree(self.anycast / self.copies()[0])
        (self.ldb / '000016.ldb').unlink()
        self.unchanged(snapshot(self.ldb), 'unrecognized', 'MANIFEST-000194 lists 1 table that the folder does not hold (000016)')

    def test_a_folder_that_is_a_link_is_left(self):
        self.given('0008')
        self.ldb.rename(self.anycast / 'elsewhere')
        self.ldb.symlink_to(self.anycast / 'elsewhere')
        result = self.check()
        self.assertEqual((result['state'], result['summary']), ('unrecognized', 'anycast/ldb is not a folder; left as it is'))


class FormatTests(unittest.TestCase):
    def test_a_manifest_that_was_built_reads_back_as_it_was_given(self):
        tables = {2: {'bytes': 204, 'smallest': b'/a\x01' + bytes(7), 'largest': b'/b\x01' + bytes(7)},
                  300: {'bytes': 70000, 'smallest': b'/c\x01\x05' + bytes(6), 'largest': b'/c\x01\x05' + bytes(6)}}
        listed = anycast_db.read_manifest(anycast_db.build_manifest(journal=7, next_file=301, last_sequence=1281, tables=tables))
        self.assertEqual({k: listed[k] for k in ('journal', 'next_file', 'last_sequence')},
                         {'journal': 7, 'next_file': 301, 'last_sequence': 1281})
        self.assertEqual(listed['tables'], {n: dict(t, level=0) for n, t in tables.items()})

    def test_a_manifest_with_a_flipped_bit_or_an_unknown_field_does_not_read(self):
        whole = (FIXTURES / 'anycast-ldb-edgenode-0008' / 'MANIFEST-000098').read_bytes()
        anycast_db.read_manifest(whole)
        flipped = bytearray(whole)
        flipped[20] ^= 1
        with self.assertRaisesRegex(ValueError, 'checksum'):
            anycast_db.read_manifest(bytes(flipped))
        with self.assertRaisesRegex(ValueError, 'comparer'):
            anycast_db.read_manifest(b'')
        body = bytes([1]) + bytes([8, 1])
        record = anycast_db._checksum(body).to_bytes(4, 'little') + (2).to_bytes(2, 'little') + body
        with self.assertRaisesRegex(ValueError, r'not known \(8\)'):
            anycast_db.read_manifest(record)

    def test_a_compressed_block_is_read(self):
        # "abcabcabcabc": a literal of 3 and a copy of 9 from 3 back, which overlaps itself.
        self.assertEqual(anycast_db._snappy(bytes([12, 2 << 2]) + b'abc' + bytes([((9 - 4) << 2) | 1, 3])), b'abcabcabcabc')
        with self.assertRaises(ValueError):
            anycast_db._snappy(bytes([12, 2 << 2]) + b'abc' + bytes([((9 - 4) << 2) | 1, 9]))


if __name__ == '__main__':
    unittest.main()
