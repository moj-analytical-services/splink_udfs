"""Run with a local extension path, matching DuckDB Python package and PyArrow."""

import argparse
import struct
from pathlib import Path

import duckdb
import pyarrow as pa


def arrow_input(raw):
    # Construct the buffers directly so Arrow doesn't reject the input first.
    offsets = pa.py_buffer(struct.pack('<ii', 0, len(raw)))
    names = pa.Array.from_buffers(pa.string(), 1, [None, offsets, pa.py_buffer(raw)])
    return pa.table({'name': names})


def check(connection):
    for name in (b'\x85Robert', b'\xa0Robert', b'Robert\xa0', b'Bob\0\xff', b'\xff'):
        connection.register('names', arrow_input(name))
        for expr in (
            "_get_nicknames(name, 'low')",
            "_nickname_tier(name, 'Bob')",
            "_nickname_tier('unknown-person', name)",
        ):
            try:
                connection.execute(f"SELECT {expr} FROM names").fetchall()
            except duckdb.InvalidInputException as error:
                assert 'invalid UTF-8' in str(error), error
            else:
                raise AssertionError(f'{expr} accepted {name!r}')
        connection.unregister('names')
    connection.register('names', arrow_input('\u0085Robert\u00a0'.encode()))
    assert connection.execute("SELECT _nickname_tier(name,'Bob') FROM names").fetchall() == [(3,)]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('extension', type=Path)
    extension = parser.parse_args().extension.resolve(strict=True)
    with duckdb.connect(config={'allow_unsigned_extensions': 'true'}) as con:
        con.execute("LOAD '" + extension.as_posix().replace("'", "''") + "'")
        check(con)
