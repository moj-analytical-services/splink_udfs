#!/usr/bin/env python3
"""Validate generation, then optionally exercise a test-only extension with synthetic versions.

Generate the fixture header with --fixtures test/nicknames/versions.json, build with
-DSPLINK_NICKNAME_TEST_HEADER=/absolute/path/test-data.hpp, and pass --library/--extension.
Never distribute that test artifact.
"""
import argparse
import ast
import concurrent.futures
import ctypes as c
import json
import sys
import tempfile
import unicodedata
from pathlib import Path
import generate_nicknames as g
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "test/nicknames"))
from duckdb_capi import Database, Result, literal


def sigma_context():
    """Probe Python's Final_Sigma rule, compressing consecutive equal contexts."""
    ranges = []
    for cp in range(0x110000):
        c = chr(cp)
        # An immediate cased neighbour prevents final sigma. An ignorable
        # neighbour only prevents it when another cased character follows.
        if ('AΣ' + c).lower()[1] == 'σ':
            kind = 1
        elif ('AΣ' + c + 'A').lower()[1] == 'σ':
            kind = -1
        else:
            kind = 0
        if not ranges or ranges[-1][1] != kind:
            ranges.append([cp, kind])
    return ranges


def tiered_checks(path, original_pairs):
    manifest = path / 'versions.json'
    config = json.loads(manifest.read_text())
    snapshot = next(v for v in config['versions'] if v['version'] == 'v2')
    behavior = json.loads((path / snapshot['behavior']).read_bytes())
    if unicodedata.unidata_version == behavior['unicode_version']:
        assert behavior['sigma_context'] == sigma_context()
    csv_path = path / 'future.csv'
    future = dict(snapshot, version='v99998', baseline=csv_path.name, source_file='data/nicknames/future.csv')

    def write(rows):
        data = f'name_a,name_b,tier\n{rows}\n'.encode()
        csv_path.write_bytes(data)
        future.update(mapping_count=len(rows.splitlines()), mapping_sha256=g.sha(data))

    for bad in ('a,a,low', 'b,a,medium', 'A,b,high', 'a b,c,low', 'a,b,other',
                'a,b,low\na,b,high', 'a,c,low\na,b,low'):
        write(bad)
        try:
            g.read_tiered(csv_path, future, behavior)
        except ValueError:
            continue
        raise AssertionError(f'Invalid tiered dictionary accepted: {bad}')

    write('bob,robert,medium')
    config['versions'].append(future)
    manifest.write_text(json.dumps(config))
    _, snapshots = g.load_versions(manifest)
    assert snapshots['v2'] == original_pairs
    assert snapshots['v99998'] == {('bob', 'robert'): 2}
    csv_path.write_bytes(b'name_a,name_b,tier\nbob,robert,low\n')
    try:
        g.read_tiered(csv_path, future, behavior)
    except ValueError as error:
        assert 'checksum mismatch' in str(error)
    else:
        raise AssertionError('Changed tier accepted without updating checksum')


def generator_checks():
    # Validate exact C++ escaping, including adjacent digits after octal escapes.
    for data in (bytes(range(256)), b'quote" backslash\\ null\x00012 trigraph??/', 'António אברהם'.encode('utf8')):
        assert ast.literal_eval('b' + g.cpp_string_literal(data)) == data
    manifest = ROOT / 'test/nicknames/versions.json'
    versions, states = g.load_versions(manifest, synthetic=True)
    assert states['fixture_a'] == {('alice', 'ally'), ('robert', 'bob'), ('robert', 'rob')}
    assert states['fixture_b'] == {('carol', 'caz'), ('robert', 'bobby'), ('robert', 'rob')}
    assert g.generate(manifest) == g.generate(manifest)
    assert 'fixture_a' not in g.generate()
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        for source in manifest.parent.iterdir():
            if source.is_file():
                (path / source.name).write_bytes(source.read_bytes())
        config = json.loads((path / 'versions.json').read_text())
        for version in config['versions']:
            version['behavior'] = str((manifest.parent / version['behavior']).resolve())
        def write():
            (path / 'versions.json').write_text(json.dumps(config))
        def rejected():
            try:
                g.load_versions(path / 'versions.json', synthetic=True)
            except ValueError:
                return
            raise AssertionError('Invalid immutable data accepted')
        write()
        config['versions'][0]['mapping_sha256'] = '0' * 64
        write(); rejected()
        config['versions'][0]['mapping_sha256'] = versions[0]['mapping_sha256']
        write()
        (path / 'fixture-b-remove.csv').write_bytes(g.mapping_bytes({('absent', 'missing')}))
        rejected()
        (path / 'fixture-b-remove.csv').write_bytes((manifest.parent / 'fixture-b-remove.csv').read_bytes())
        (path / 'fixture-b-add.csv').write_bytes(g.mapping_bytes({('robert', 'rob')}))
        rejected()
        (path / 'fixture-b-add.csv').write_bytes((manifest.parent / 'fixture-b-add.csv').read_bytes())
        config['versions'][0]['behavior_sha256'] = '0' * 64
        write(); rejected()
    # Import a new version only in a temporary repository.
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        for source in (ROOT / 'data/nicknames').iterdir():
            (path / source.name).write_bytes(source.read_bytes())
        before = {source.name: source.read_bytes() for source in path.iterdir()}
        production = g.load_versions(path / 'versions.json')[1]['v1']
        changed = set(production)
        changed.remove(('robert', 'bob'))
        changed.add(('newperson', 'newnick'))
        import csv, argparse
        upstream = path / 'external.csv'
        with upstream.open('w', newline='', encoding='utf8') as handle:
            writer = csv.writer(handle)
            writer.writerow(['base_given_name', 'nickname'])
            writer.writerows(sorted(changed))
        old_data = g.DATA
        try:
            g.DATA = path
            arguments = argparse.Namespace(version='v99999', parent='v1', commit='1' * 40, import_upstream=upstream)
            g.import_upstream(arguments)
            versions, states = g.load_versions(path / 'versions.json')
            assert states['v1'] == production and states['v99999'] == changed
            assert g.read_pairs(path / 'v99999-add.csv') == {('newperson', 'newnick')}
            assert g.read_pairs(path / 'v99999-remove.csv') == {('robert', 'bob')}
            for name, data in before.items():
                if name != 'versions.json':
                    assert (path / name).read_bytes() == data
            assert json.loads((path / 'versions.json').read_text())['versions'][0] == json.loads(before['versions.json'])['versions'][0]
            try:
                g.import_upstream(arguments)
            except ValueError:
                pass
            else:
                raise AssertionError('Published version overwritten')
        finally:
            g.DATA = old_data
        tiered_checks(path, states['v2'])
    print('Generation: deterministic; production excludes fixtures; checksum and invalid delta rejection passed')


def runtime_checks(library, extension):
    a, b = Database(library.resolve()), Database(library.resolve())
    try:
        for db in (a, b):
            db.query('LOAD ' + literal(extension.resolve()))
        assert a.query("SELECT _nickname_tier('Robert','Bob'), "
                       "_nickname_tier('Robert','Bob','fixture_tiers')", True)[2] == [['3', '2']]
        for name, other, score in [('ΑΛΈΞΗΣ-ΓΙΏΡΓΟΣ', 'alexis', 3), ("Α’Σ", 'sigma', 3),
                                   ("ΑΣ'Α", 'sigmatest', 2), ('Α-Σ', 'compound', 3)]:
            sql = f"SELECT _nickname_tier({literal(name)}, {literal(other)}, 'fixture_tiers')"
            assert a.query(sql, True)[2] == [[str(score)]], name
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(db.query, f"SELECT count(*) FROM range(10000) WHERE len(_get_nicknames(range::VARCHAR, '{version}'))=0", True) for db, version in ((a, 'fixture_a'), (b, 'fixture_b'))]
            for task in tasks:
                assert task.result()[2] == [['10000']]
        a.query("PREPARE lookup_a AS SELECT count(*) FROM range(10000) WHERE _get_nicknames(CASE WHEN range%2=0 THEN 'Robert' ELSE '  ROBERT  ' END, 'fixture_a') = ['bob','rob']")
        b.query("PREPARE lookup_b AS SELECT count(*) FROM range(10000) WHERE _get_nicknames(CASE WHEN range%2=0 THEN 'Robert' ELSE '  ROBERT  ' END, 'fixture_b') = ['bobby','rob']")
        # Evict each version from its database's one-entry cache before executing the prepared queries.
        a.query("SELECT _get_nicknames('Robert','fixture_b')")
        b.query("SELECT _get_nicknames('Robert','fixture_a')")
        def run(db, statement):
            for _ in range(50):
                assert db.query(statement, True)[2] == [['10000']]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(run, a, 'EXECUTE lookup_a'), pool.submit(run, b, 'EXECUTE lookup_b')]
            for task in tasks:
                task.result()
        for db, version, score in [(a, 'v2', 3), (b, 'fixture_tiers', 2)]:
            db.query(f"""PREPARE check_tiers AS
                SELECT count(*) FROM (
                  SELECT CASE WHEN i%2=0 THEN 'Robert' ELSE ' ROBERT ' END AS name FROM range(10000) t(i)
                ) WHERE _nickname_tier(name, 'Bob', '{version}') = {score}
                  AND list_contains(_get_nicknames(name, 'medium', '{version}'), 'bob')
                  AND list_contains(_get_nicknames(name, 'high', '{version}'), 'bob') = ({score}=3)""")
        # Evict both tiered dictionaries while the prepared statements retain their lookups.
        a.query("SELECT _get_nicknames('Alice','fixture_a')")
        b.query("SELECT _get_nicknames('Alice','fixture_a')")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(run, db, 'EXECUTE check_tiers') for db in (a, b)]
            for task in tasks:
                task.result()
        expected = [['[ally]', '[]', '[]', '[caz]', '[bob, rob]', '[bobby, rob]']]
        assert a.query("SELECT _get_nicknames('Alice','fixture_a')::VARCHAR, _get_nicknames('Alice','fixture_b')::VARCHAR, _get_nicknames('Carol','fixture_a')::VARCHAR, _get_nicknames('Carol','fixture_b')::VARCHAR, _get_nicknames('Robert','fixture_a')::VARCHAR, _get_nicknames('Robert','fixture_b')::VARCHAR", True)[2] == expected
        # Retain a materialized list result, evict its lookup, then read the result.
        result = Result()
        try:
            assert not a.lib.duckdb_query(a.connection, b"SELECT _get_nicknames(name,'fixture_a') FROM (VALUES ('Alice'),('Robert')) t(name)", c.byref(result))
            a.query("SELECT _get_nicknames('Robert','fixture_b')")
            signatures = {
                'duckdb_result_get_chunk': (c.c_void_p, [Result, c.c_uint64]),
                'duckdb_data_chunk_get_vector': (c.c_void_p, [c.c_void_p, c.c_uint64]),
                'duckdb_list_vector_get_child': (c.c_void_p, [c.c_void_p]),
                'duckdb_vector_get_data': (c.c_void_p, [c.c_void_p]),
                'duckdb_destroy_data_chunk': (None, [c.POINTER(c.c_void_p)]),
            }
            for name, (restype, argtypes) in signatures.items():
                function = getattr(a.lib, name)
                function.restype, function.argtypes = restype, argtypes
            chunk = c.c_void_p(a.lib.duckdb_result_get_chunk(result, 0))
            try:
                vector = a.lib.duckdb_data_chunk_get_vector(chunk, 0)
                entries = c.cast(a.lib.duckdb_vector_get_data(vector), c.POINTER(c.c_uint64))
                offset, length = entries[0], entries[1]
                assert length == 1
                child = a.lib.duckdb_list_vector_get_child(vector)
                # duckdb_string_t: uint32 length followed by 12 inline bytes.
                data = a.lib.duckdb_vector_get_data(child) + offset * 16
                assert c.c_uint32.from_address(data).value == 4
                assert c.string_at(data + 4, 4) == b'ally'
            finally:
                a.lib.duckdb_destroy_data_chunk(c.byref(chunk))
        finally:
            a.lib.duckdb_destroy_result(c.byref(result))
        for _ in range(10):
            assert a.query("SELECT _get_nicknames('Alice','fixture_a')::VARCHAR,_get_nicknames('Alice','fixture_b')::VARCHAR", True)[2] == [['[ally]', '[]']]
        print('Runtime: additions/removals, old results, simultaneous prepared queries, eviction/reconstruction and retained result ownership passed')
    finally:
        a.close(); b.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--library', type=Path)
    parser.add_argument('--extension', type=Path)
    args = parser.parse_args()
    generator_checks()
    if args.library and args.extension:
        runtime_checks(args.library, args.extension)
