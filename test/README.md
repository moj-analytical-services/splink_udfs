# Testing this extension
This directory contains all the tests for this extension. The `sql` directory holds tests that are written as [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html). DuckDB aims to have most its tests in this format as SQL statements, so for the quack extension, this should probably be the goal too.

The root makefile contains targets to build and run all of these tests. To run the SQLLogicTests:
```bash
make test
```
or 
```bash
make test_debug
```

The `sql_native` directory is registered only on native targets. To verify
complete Leiden memberships and spill behavior on DuckDB 2.0.1, build the
extension with `-DSPLINK_LEIDEN_DIAGNOSTICS=ON` (not for distribution) and run
with `duckdb==2.0.1` and `psutil` installed:

```sh
python test/native/verify_leiden.py \
  build/release/extension/splink_udfs/splink_udfs.duckdb_extension \
  ../splink_graph_udfs/build/splink_graph.duckdb_extension
```

After building `wasm_eh`, the smoke test takes an installed DuckDB-WASM
distribution's `dist` directory and the actual side module. For example,
`@duckdb/duckdb-wasm@1.33.1-dev129.0` contains the DuckDB 2.0.1 engine:

```sh
node test/wasm/smoke.cjs path/to/node_modules/@duckdb/duckdb-wasm/dist \
  build/wasm_eh/extension/splink_udfs/splink_udfs.duckdb_extension.wasm
```