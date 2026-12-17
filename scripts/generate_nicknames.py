#!/usr/bin/env python3
"""Validate immutable nickname snapshots and generate compact embedded data."""
import argparse
import csv
import hashlib
import io
import json
import re
import unicodedata
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data/nicknames'
TARGET = ROOT / 'src/include/nicknames/nickname_data.hpp'
TIERS = {'low': 1, 'medium': 2, 'high': 3}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def mapping_bytes(pairs):
    stream = io.StringIO(newline='')
    writer = csv.writer(stream, lineterminator='\n')
    writer.writerow(['name', 'nickname'])
    writer.writerows(sorted(pairs, key=lambda pair: tuple(x.encode('utf8') for x in pair)))
    return stream.getvalue().encode('utf8')


def read_pairs(path):
    with path.open(encoding='utf8', newline='') as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != ['name', 'nickname']:
            raise ValueError(f'{path}: expected name,nickname columns')
        rows = [(r['name'], r['nickname']) for r in reader]
    pairs = set(rows)
    if len(pairs) != len(rows) or any(not a or not b or '\0' in a or '\0' in b for a, b in pairs):
        raise ValueError(f'{path}: duplicate or empty mappings')
    if path.read_bytes() != mapping_bytes(pairs):
        raise ValueError(f'{path}: noncanonical CSV bytes or ordering')
    return pairs


def normalize(text, behavior, nickname=False):
    spaces = set(behavior['space_codepoints'])
    start, end = 0, len(text)
    while start < end and ord(text[start]) in spaces:
        start += 1
    while end > start and ord(text[end - 1]) in spaces:
        end -= 1
    table = dict(behavior['nickname_lower_map' if nickname else 'case_map'])
    return ''.join(chr(table.get(ord(c), ord(c) + 32 if 'A' <= c <= 'Z' else ord(c))) for c in text[start:end])


def read_tiered(path, version, behavior):
    if version['parent'] is not None or behavior['direction'] != 'symmetric direct pairs':
        raise ValueError(f'{path}: expected an independent, symmetric dictionary')
    if (behavior['id'] != 'nfc-lower-15.1-punctuation-symmetric-tiers-v2'
            or behavior['ordering'] != 'descending tier then ascending UTF-8 bytes'):
        raise ValueError(f'{path}: unsupported tiered normalization')
    for field in ('case_map', 'sigma_context'):
        keys = [cp for cp, _ in behavior[field]]
        if not keys or keys != sorted(set(keys)):
            raise ValueError(f'{path}: invalid {field}')
    spaces = set(behavior['space_codepoints'])
    if sorted(spaces) != behavior['space_codepoints']:
        raise ValueError(f'{path}: invalid space_codepoints')
    if behavior['sigma_context'][0] != [0, 0] or any(v not in (-1, 0, 1) for _, v in behavior['sigma_context']):
        raise ValueError(f'{path}: invalid final sigma context')
    data = path.read_bytes()
    if sha(data) != version['mapping_sha256']:
        raise ValueError(f'{path}: dictionary checksum mismatch')
    if b'\r' in data or not data.endswith(b'\n'):
        raise ValueError(f'{path}: expected LF line endings')
    reader = csv.reader(io.StringIO(data.decode('utf8')))
    if next(reader, None) != ['name_a', 'name_b', 'tier']:
        raise ValueError(f'{path}: expected name_a,name_b,tier')
    pairs = {}
    previous = None
    table = dict(behavior['case_map'])
    for a, b, tier in reader:
        if a >= b or (previous and previous >= (a, b)) or tier not in TIERS:
            raise ValueError(f'{path}:{reader.line_num}: invalid, duplicate or unsorted pair')
        for name in (a, b):
            if (not name or '\0' in name or any(ord(c) in spaces for c in name)
                    or unicodedata.normalize('NFC', name.translate(table).lower()) != name):
                raise ValueError(f'{path}:{reader.line_num}: invalid name')
        pairs[a, b] = TIERS[tier]
        previous = (a, b)
    if not pairs or len(pairs) != version['mapping_count']:
        raise ValueError(f'{path}: dictionary count mismatch')
    return pairs


def load_versions(path, synthetic=False):
    manifest = json.loads(path.read_text())
    if manifest['format'] != 1:
        raise ValueError('Unsupported nickname manifest format')
    versions, states = [], {}
    pattern = r'fixture_[a-z0-9_]+' if synthetic else r'v[1-9][0-9]*'
    last_tiered = 0
    for item in manifest['versions']:
        version = dict(item)
        name = version['version']
        if name in states or not re.fullmatch(pattern, name):
            raise ValueError(f'Invalid or duplicate version: {name}')
        behavior_path = path.parent / version['behavior']
        behavior_bytes = behavior_path.read_bytes()
        if sha(behavior_bytes) != version['behavior_sha256']:
            raise ValueError(f'{name}: frozen behavior checksum mismatch')
        behavior = json.loads(behavior_bytes)
        if version.get('tiered'):
            if not synthetic:
                number = int(name[1:])
                if number <= last_tiered:
                    raise ValueError('Tiered snapshots must be in increasing version order')
                last_tiered = number
            pairs = read_tiered(path.parent / version['baseline'], version, behavior)
            version.update(behavior_data=behavior, tier_pairs=pairs, additions_data=set(), removals_data=set())
            versions.append(version)
            states[name] = pairs
            continue
        supported = {
            'normalization': 'per-codepoint simple uppercase then lowercase; trim leading/trailing space separators; no accent stripping or NFC',
            'ordering': 'ascending UTF-8 bytes',
            'deduplication': 'unique normalized directional pairs',
            'null_input': 'NULL',
            'unknown_or_empty_input': 'empty VARCHAR list',
            'direction': 'name -> nickname only',
        }
        if any(behavior.get(key) != value for key, value in supported.items()):
            raise ValueError(f'{name}: unsupported behavior; implement a new runtime algorithm first')
        for key in ('case_map', 'nickname_lower_map'):
            table = behavior[key]
            if table != sorted(table) or len({a for a, _ in table}) != len(table):
                raise ValueError(f'{name}: invalid frozen character map')
        if behavior['space_codepoints'] != sorted(set(behavior['space_codepoints'])):
            raise ValueError('Invalid frozen space map')
        parent = version['parent']
        if parent is None:
            if versions and not synthetic:
                raise ValueError('Only the first published version can have a full baseline')
            additions = read_pairs(path.parent / version['baseline'])
            removals = set()
            state = set()
        else:
            if parent not in states or isinstance(states[parent], dict):
                raise ValueError(f'{name}: parent must precede this version')
            additions = read_pairs(path.parent / version['additions'])
            removals = read_pairs(path.parent / version['removals'])
            state = set(states[parent])
            if not removals.issubset(state) or additions & state or additions & removals:
                raise ValueError(f'{name}: invalid additions/removals')
        for a, b in additions | removals:
            if normalize(a, behavior) != a or normalize(b, behavior, True) != b:
                raise ValueError(f'{name}: mappings do not match frozen normalization')
        state.difference_update(removals)
        state.update(additions)
        if any(normalize(a, behavior) != a or normalize(b, behavior, True) != b for a, b in state):
            raise ValueError(f'{name}: inherited mappings do not match frozen normalization')
        if sha(mapping_bytes(state)) != version['mapping_sha256'] or len(state) != version['mapping_count']:
            raise ValueError(f'{name}: immutable mapping checksum/count mismatch')
        if not synthetic and not re.fullmatch('[0-9a-f]{40}', version['upstream_commit']):
            raise ValueError(f'{name}: upstream commit must be an exact SHA')
        version.update(behavior_data=behavior, additions_data=additions, removals_data=removals)
        versions.append(version)
        states[name] = state
    return versions, states


def cpp_string_literal(data):
    """Readable ASCII with byte-exact escapes for UTF-8/control bytes on all compilers."""
    characters = []
    for byte in data:
        if byte == ord('"'):
            characters.append('\\"')
        elif byte == ord('\\'):
            characters.append('\\\\')
        elif 32 <= byte < 127 and byte != ord('?'):
            characters.append(chr(byte))
        else:
            # Exactly three octal digits: a following digit cannot extend the escape.
            characters.append('\\%03o' % byte)
    return '"' + ''.join(characters) + '"'


def wrapped_entries(entries, width=100):
    """Pack generated records without splitting literals or records across lines."""
    lines, line = [], '    '
    for entry in entries:
        if len(line) > 4 and len(line) + 1 + len(entry) > width:
            lines.append(line)
            line = '    '
        line += (' ' if len(line) > 4 else '') + entry
    if len(line) > 4:
        lines.append(line)
    return lines


def tiered_arrays(version):
    graph = defaultdict(list)
    for (a, b), tier in version['tier_pairs'].items():
        graph[a].append((b, tier))
        graph[b].append((a, tier))
    names = sorted(graph)
    ids = {n: i for i, n in enumerate(names)}
    edges, offsets = [], [0]
    for name in names:
        neighbours = sorted(graph[name], key=lambda pair: (-pair[1], pair[0]))
        edges.extend((ids[other], tier) for other, tier in neighbours)
        offsets.append(len(edges))
    if len(edges) >= 2**32:
        raise ValueError('Too many nickname edges')
    prefix = version['version'].upper()
    lines = [f'static constexpr const char *{prefix}_NAMES[] = {{']
    lines += wrapped_entries(cpp_string_literal(n.encode('utf8')) + ',' for n in names)
    lines += ['};', f'static constexpr uint32_t {prefix}_OFFSETS[] = {{']
    lines += wrapped_entries(f'{offset},' for offset in offsets)
    lines += ['};', f'static constexpr TierEdge {prefix}_EDGES[] = {{']
    lines += wrapped_entries(f'{{{i}, {t}}},' for i, t in edges)
    lines += ['};', f'static constexpr TierDictionary {prefix} = '
              f'{{{prefix}_NAMES, {prefix}_OFFSETS, {prefix}_EDGES, {len(names)}}};']
    return lines


def generate(fixtures=None):
    versions, _ = load_versions(DATA / 'versions.json')
    latest = max(i for i, v in enumerate(versions) if v.get('tiered'))
    if fixtures:
        test_versions, _ = load_versions(fixtures, synthetic=True)
        versions += test_versions
    ids = {v['version']: i for i, v in enumerate(versions)}
    if len(ids) != len(versions):
        raise ValueError('Duplicate published/test version IDs')
    strings = sorted({s for v in versions for pair in v['additions_data'] | v['removals_data'] for s in pair}, key=lambda s: s.encode('utf8'))
    string_ids = {s: i for i, s in enumerate(strings)}
    pool, offsets = bytearray(), []
    for value in strings:
        offsets.append(len(pool))
        pool.extend(value.encode('utf8') + b'\0')
    if len(pool) >= 2**32 or len(strings) >= 2**32:
        raise ValueError('Nickname string pool exceeds uint32 capacity')
    behaviors = {}
    for v in versions:
        ident = v['behavior_data']['id']
        if ident in behaviors and behaviors[ident] != v['behavior_data']:
            raise ValueError('One behavior ID cannot describe different behavior')
        behaviors[ident] = v['behavior_data']
    lines = ['// Generated by scripts/generate_nicknames.py; immutable sources are in data/nicknames/.', '#pragma once', '', '#include "duckdb/common/typedefs.hpp"', '', 'namespace duckdb {', 'namespace nicknames {', '',
             'struct Relationship {', '\tuint32_t name;', '\tuint32_t nickname;', '};',
             'struct CharacterMapping {', '\tuint32_t source;', '\tuint32_t target;', '};',
             'struct FrozenBehavior {', '\tconst char *id;', '\tconst CharacterMapping *characters;', '\tidx_t character_count;', '\tconst uint32_t *spaces;', '\tidx_t space_count;', '};',
             'struct TierEdge {', '\tuint32_t target;', '\tuint8_t tier;', '};',
             'struct TierDictionary {', '\tconst char *const *names;', '\tconst uint32_t *offsets;',
             '\tconst TierEdge *edges;', '\tidx_t count;', '};',
             'struct DatasetVersion {', '\tconst char *version;', '\tconst char *repository;', '\tconst char *commit;', '\tconst char *source_file;', '\tconst char *checksum;', '\tconst char *behavior_checksum;', '\tidx_t behavior;', '\tint32_t parent;', '\tidx_t add_offset;', '\tidx_t add_count;', '\tidx_t remove_offset;', '\tidx_t remove_count;', '\tidx_t mapping_count;', '\tconst TierDictionary *tiered;', '};', '',
             '// Generated arrays are packed for review; the CSV and manifest are the sources.',
             '// Non-ASCII bytes are escaped so the pool does not depend on compiler source encoding.',
             '// clang-format off', 'static constexpr char STRING_POOL[] =']
    lines += wrapped_entries(cpp_string_literal(value.encode('utf8') + b'\0') for value in strings)
    lines[-1] += ';'
    lines += ['static constexpr uint32_t STRING_OFFSETS[] = {']
    lines += wrapped_entries(f'{offset},' for offset in offsets)
    lines += ['};']
    behavior_ids = {}
    for index, (ident, behavior) in enumerate(behaviors.items()):
        behavior_ids[ident] = index
        lines += [f'static constexpr CharacterMapping CASE_MAP_{index}[] = {{']
        lines += wrapped_entries(f'{{{a}, {b}}},' for a, b in behavior['case_map'])
        lines += ['};', f'static constexpr uint32_t SPACES_{index}[] = {{' + ', '.join(map(str, behavior['space_codepoints'])) + '};']
    quote = lambda s: json.dumps(s, ensure_ascii=True)
    lines += ['static constexpr FrozenBehavior BEHAVIORS[] = {']
    for ident, index in behavior_ids.items():
        behavior = behaviors[ident]
        lines.append(f'    {{{quote(ident)}, CASE_MAP_{index}, {len(behavior["case_map"])}, SPACES_{index}, {len(behavior["space_codepoints"])}}},')
    lines += ['};']
    lines += ['struct SigmaRange { uint32_t start; int8_t context; };',
              'static constexpr SigmaRange SIGMA_CONTEXT[] = {']
    lines += wrapped_entries(f'{{{start}, {context}}},' for start, context in
                             versions[latest]['behavior_data']['sigma_context'])
    lines += ['};', f'static constexpr idx_t LATEST_TIERED_VERSION = {latest};']
    additions, removals, descriptors = [], [], []
    for version in versions:
        a = sorted((string_ids[x], string_ids[y]) for x, y in version['additions_data'])
        r = sorted((string_ids[x], string_ids[y]) for x, y in version['removals_data'])
        parent = -1 if version['parent'] is None else ids[version['parent']]
        fields = [quote(version[k]) if version[k] is not None else 'nullptr'
                  for k in ('version','upstream_repository','upstream_commit','source_file','mapping_sha256','behavior_sha256')]
        fields += list(map(str, [behavior_ids[version['behavior_data']['id']], parent, len(additions), len(a), len(removals), len(r), version['mapping_count']]))
        if version.get('tiered'):
            lines += tiered_arrays(version)
            fields.append('&' + version['version'].upper())
        else:
            fields.append('nullptr')
        descriptors.append('    {' + ', '.join(fields) + '},')
        additions += a
        removals += r
    for label, records in [('ADDITIONS', additions), ('REMOVALS', removals)]:
        lines += [f'static constexpr Relationship {label}[] = {{']
        lines += wrapped_entries(f'{{{a}, {b}}},' for a, b in records) or ['    {0, 0}, // Unused sentinel for an empty action array.']
        lines += ['};']
    lines += ['static constexpr DatasetVersion VERSIONS[] = {'] + descriptors + ['};', '// clang-format on', '', '} // namespace nicknames', '} // namespace duckdb', '']
    return '\n'.join(lines)


def import_upstream(args):
    manifest_path = DATA / 'versions.json'
    manifest = json.loads(manifest_path.read_text())
    versions, states = load_versions(manifest_path)
    if not re.fullmatch(r'v[1-9][0-9]*', args.version or '') or args.version in states:
        raise ValueError('Specify a new, never-published --version')
    if args.parent not in states or not re.fullmatch('[0-9a-f]{40}', args.commit or ''):
        raise ValueError('Specify an existing --parent and exact upstream --commit')
    parent = next(v for v in versions if v['version'] == args.parent)
    if parent.get('tiered'):
        raise ValueError('Tiered dictionaries require independent snapshots')
    behavior = parent['behavior_data']
    with args.import_upstream.open(encoding='utf8', newline='') as handle:
        pairs = {(normalize(r['base_given_name'], behavior), normalize(r['nickname'], behavior, True)) for r in csv.DictReader(handle)}
    if any(not a or not b or '\0' in a or '\0' in b for a, b in pairs):
        raise ValueError('Upstream contains empty normalized mappings')
    additions, removals = pairs - states[args.parent], states[args.parent] - pairs
    version = {k: parent[k] for k in ('behavior', 'behavior_sha256', 'upstream_repository', 'source_file')}
    version.update(version=args.version, parent=args.parent, additions=args.version+'-add.csv', removals=args.version+'-remove.csv', upstream_commit=args.commit, source_sha256=sha(args.import_upstream.read_bytes()), mapping_sha256=sha(mapping_bytes(pairs)), mapping_count=len(pairs))
    if any((DATA / version[k]).exists() for k in ('additions', 'removals')):
        raise ValueError('Delta files already exist; immutable files cannot be overwritten')
    for key, values in [('additions', additions), ('removals', removals)]:
        path = DATA / version[key]
        with path.open('xb') as handle:
            handle.write(mapping_bytes(values))
    manifest['versions'].append(version)
    manifest_path.write_text(json.dumps(manifest, indent=2)+'\n')
    print(f'{args.version}: {len(additions)} additions, {len(removals)} removals; {version["mapping_sha256"]}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    parser.add_argument('--fixtures', type=Path, help='Test-only manifest; never used for the published header')
    parser.add_argument('--output', type=Path, default=TARGET)
    parser.add_argument('--import-upstream', type=Path, help='Read an upstream file from outside the vendored baseline')
    parser.add_argument('--version')
    parser.add_argument('--parent')
    parser.add_argument('--commit')
    args = parser.parse_args()
    if args.import_upstream:
        import_upstream(args)
    content = generate(args.fixtures)
    if args.check:
        if not args.output.exists() or args.output.read_text() != content:
            parser.exit(1, 'Generated nickname data is stale; run scripts/generate_nicknames.py\n')
    else:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_bytes(content.encode('utf8'))


if __name__ == '__main__':
    main()
