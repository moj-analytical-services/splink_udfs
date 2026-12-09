# Splink UDFs Extension for DuckDB

The `splink_udfs` extension provides a collection of user-defined functions for DuckDB focused on string matching, phonetic encoding, and text processing - useful for data linking and fuzzy matching tasks.

This repo is based on the [DuckDB Extension Template](https://github.com/duckdb/extension-template)
## Installation

The published extension is available from the [DuckDB community extension repository](https://duckdb.org/community_extensions/extensions/splink_udfs):

```sql
INSTALL splink_udfs FROM community;
LOAD splink_udfs;
SELECT soundex('Robert'); -- returns 'R163'
```

This branch targets DuckDB 2.0.1. The community descriptor currently points to the older revision [`cf00056`](https://github.com/moj-analytical-services/splink_udfs/commit/cf00056f887486d0aee0a853a764f9775aa40438); installing from community does not install this branch. This branch intentionally removes `build_suffix_trie` and `find_address`, which are still present in the older published revision.

For a locally built extension, use the matching DuckDB binary with unsigned extensions enabled:

```bash
./build/release/duckdb -unsigned
```

```sql
LOAD 'build/release/extension/splink_udfs/splink_udfs.duckdb_extension';
```

## API

### `soundex(VARCHAR) → VARCHAR`

Computes the Soundex code of a string. Always returns a 4-character string (e.g., `S540`, `J200`, `0000` for empty input).

Note that soundex ignores non-ascii chacters.  This means, for example, that `soundex('Émilie')` returns M400, which is the same as `soundex('milie')`.

If you have diacritics or other special characters, you should wrap you call like `soundex(strip_diacritics(first_name))`

### `strip_diacritics(VARCHAR) → VARCHAR`

Removes diacritical marks from a string using Unicode normalization. For example, `Jürgen` becomes `Jurgen`. This function does not transliterate distinct letters like `ø` or `ß`.

### `unaccent(VARCHAR) → VARCHAR`

Provides a more comprehensive transliteration of a string. It first strips all diacritics and then converts other special characters and ligatures (e.g., `Æ` → `AE`, `ø` → `o`, `ß` → `ss`) to their basic Latin equivalents.

### `double_metaphone(VARCHAR) → LIST(VARCHAR)`

Computes the Double Metaphone phonetic codes for a string. Double Metaphone is an advanced phonetic algorithm that generates up to two alternative pronunciations for English words, making it more accurate than Soundex for matching names that may have different pronunciations.

The function returns a list containing:
- The primary phonetic code (always present if input is non-empty)
- The alternate phonetic code (only included if different from the primary)

This allows for more flexible matching - you can check if any code from one word matches any code from another word.

### `levenshtein(VARCHAR, VARCHAR) → BIGINT`
### `levenshtein(VARCHAR, VARCHAR, BIGINT) → BIGINT`

Computes the Levenshtein distance between two strings. The Levenshtein distance is the minimum number of single-character edits (insertions, deletions, or substitutions) required to change one string into another.

The function has two variants:
- Two-argument version: Returns the exact Levenshtein distance
- Three-argument version: Returns the distance capped at the specified threshold (useful for performance when you only care if strings are within a certain distance)

### `damerau_levenshtein(VARCHAR, VARCHAR) → BIGINT`
### `damerau_levenshtein(VARCHAR, VARCHAR, BIGINT) → BIGINT`

Computes the Damerau-Levenshtein distance between two strings. This extends the Levenshtein distance by also allowing transposition of two adjacent characters as a single edit operation, making it more suitable for detecting common typing errors.

Like the Levenshtein function, it has two variants:
- Two-argument version: Returns the exact Damerau-Levenshtein distance
- Three-argument version: Returns the distance capped at the specified threshold

Both distance functions are implemented using the [rapidfuzz-cpp](https://github.com/rapidfuzz/rapidfuzz-cpp) library, which provides high-performance string similarity algorithms.

### `ngrams(LIST(any), BIGINT) → LIST(ARRAY(any, n))`

Generates n-grams from a list of elements. An n-gram is a contiguous sequence of `n` elements from the input list.

- The first argument must be a list of any type or `NULL`.
- The second argument is a constant positive integer `n` specifying the size of the n-grams.

The function returns a list of arrays, where each array contains `n` elements from the input list.

#### Example Usage

```sql
-- Soundex examples
SELECT soundex('William'); -- returns 'W450'
SELECT soundex('Joe');     -- returns 'J000'
SELECT soundex('Charlie'); -- returns 'C640'

-- Diacritic and Unaccent examples
SELECT strip_diacritics('Jürgen Thérèse'); -- returns 'Jurgen Therese'
SELECT unaccent('Ærøskøbing Groß');       -- returns 'AEroskobing Gross'

-- Comparing the behavior of strip_diacritics and unaccent
SELECT
    strip_diacritics('Ærø') AS stripped,
    unaccent('Ærø') AS unaccented;
-- returns 'Ærø', 'AEro'

-- Double Metaphone examples
SELECT double_metaphone('Smith'); -- returns ['SM0', 'XMT']
SELECT double_metaphone('Schmidt'); -- returns ['XMT', 'SMT']
SELECT double_metaphone('Johnson'); -- returns ['JNSN']
SELECT double_metaphone('Jackson'); -- returns ['JKSN']

-- Levenshtein distance examples
SELECT levenshtein('kitten', 'sitting'); -- returns 3
SELECT levenshtein('Saturday', 'Sunday'); -- returns 3
SELECT levenshtein('hello', 'hello'); -- returns 0

-- Levenshtein with max threshold (performance optimization)
SELECT levenshtein('kitten', 'sitting', 2); -- returns 3 (exceeds threshold)
SELECT levenshtein('hello', 'helo', 2); -- returns 1 (within threshold)

-- Damerau-Levenshtein distance examples
SELECT damerau_levenshtein('CA', 'AC'); -- returns 1 (transposition)
SELECT damerau_levenshtein('kitten', 'sitting'); -- returns 3
SELECT damerau_levenshtein('hello', 'ehllo'); -- returns 1 (transposition)

-- Damerau-Levenshtein with max threshold
SELECT damerau_levenshtein('CA', 'AC', 2); -- returns 1

-- ngrams
SELECT ngrams([1, 2, 3, 4], 2); -- returns [[1, 2], [2, 3], [3, 4]]
SELECT ngrams(['a', 'b', 'c', 'd'], 3); -- returns [['a', 'b', 'c'], ['b', 'c', 'd']]

```

## Testing

This extension uses [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html) for validation.

To run the tests:

```bash
make test
```

You’ll find the test cases in the `test/sql/` directory.

## Leiden CPM clustering (native only)

```text
leiden_cpm_list(STRUCT(src BIGINT, dst BIGINT, weight DOUBLE)[],
                resolution DOUBLE, seed BIGINT)
    -> STRUCT(node_id BIGINT, cluster_id BIGINT)[]
```

Pass one list of unique undirected edges per connected component. Endpoints
can be any signed BIGINT. Reversed duplicates, self-loops, NULL edge elements
or fields, and weights outside the finite interval `[0,1]` are errors. A NULL
or empty list returns `[]`. Resolution and seed must be foldable non-NULL query
constants (including bound parameters); resolution must be finite and positive.

The result contains one row per endpoint, in node-ID order. Each cluster is
labelled by its smallest original node ID. The solver uses two Leiden CPM
iterations, beta `0.01`, and PCG32 seeded from the supplied seed and the
component's smallest node ID. Input order and edge orientation do not affect
the result.

Use DuckDB's built-in `list` aggregate and then unnest the memberships:

```sql
WITH grouped AS (
    SELECT component_id,
           list(struct_pack(src := src::BIGINT, dst := dst::BIGINT,
                            weight := weight::DOUBLE)) AS edges
    FROM component_edges
    GROUP BY component_id
), clustered AS (
    SELECT component_id, unnest(leiden_cpm_list(edges, 0.5, 42)) AS member
    FROM grouped
), memberships AS (
    SELECT component_id, member.node_id AS node_id, member.cluster_id AS cluster_id
    FROM clustered
)
SELECT component_id, node_id, cluster_id FROM memberships
UNION ALL
-- Include nodes absent from the edge lists without inventing self-loops.
SELECT n.component_id, n.node_id, n.node_id
FROM all_nodes n
ANTI JOIN memberships m USING (component_id, node_id);
```

DuckDB can spill the grouped aggregation, and different components can run on
different workers. A single component's input list, native graph and scratch
allocations, and its membership result must still fit in memory; the native
solver does not spill. `memory_limit` is not a process RSS cap. Reduce worker
count if several large components overlap. Cancellation may wait for a native
call to return. The default per-component caps are 2,000,000 edges and 200,000
vertices; override with positive integer process environment variables
`SPLINK_GRAPH_MAX_EDGES` and `SPLINK_GRAPH_MAX_VERTICES` before the extension
first loads.

Leiden is built on native targets. Emscripten omits the function entirely and
does not build or link igraph; the existing functions remain available.

## Build Instructions

Build with CMake, Ninja and a C++ compiler. Initialise the submodules pinned
to DuckDB `v2.0.1` and the extension's other dependencies:

```bash
git submodule update --init --recursive
GEN=ninja make release
make test
```

This produces:

* `build/release/duckdb` — DuckDB shell
* `build/release/extension/splink_udfs/splink_udfs.duckdb_extension` — loadable binary

For a shell with `splink_udfs` linked in, add
`EXT_FLAGS='-DSTATICALLY_LINK_EXTENSIONS="core_functions parquet json icu splink_udfs"'`
to `GEN=ninja make release`, then run:

```bash
./build/release/duckdb
```

### Preparing the DuckDB 2.0 community build

The CI workflow targets `v2.0.1` across the full matrix and also checks DuckDB
`main`. This port does not publish a release or change a Community Extensions
ref. Before releasing, verify the matrix and the
[corresponding-source download arrangements](THIRD_PARTY_NOTICES.md#binary-downloads).

## License

The native `splink_udfs` extension combined with igraph is licensed under
[GPL-3.0-or-later](LICENSE). Existing MIT and Apache-2.0 grants and notices are
retained, as is igraph's GPL-2.0-or-later license. WASM does not include igraph. See
[third-party notices](THIRD_PARTY_NOTICES.md). The separate Splink Python
package remains MIT-licensed.
