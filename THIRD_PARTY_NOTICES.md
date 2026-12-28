# Licensing and corresponding source

The native extension combined with igraph is GPL-3.0-or-later. This uses
igraph's GPL-2.0-or-later grant under GPLv3, which is compatible with the
Apache-2.0 code. Existing grants on individual files are preserved. See
[GPL text](LICENSE), [original MIT grant](LICENSE_MIT), [Apache-2.0 text](LICENSE_APACHE)
and [NOTICE](NOTICE). WASM does not include igraph and does not inherit GPL
obligations from igraph; the licenses of the code actually included still apply.

The Leiden kernel, RAII helpers and memory limits were ported from
`splink_graph_udfs` revision `de1c72416f8ad4334daffac1521690e3306f3297`.

The principal third-party components are:

- [igraph](third_party_licenses/igraph-COPYING), by the igraph development team
  and contributors. Its source release contains notices for bundled code,
  including [PCG](third_party_licenses/pcg-LICENSE.txt) and
  [Qhull](third_party_licenses/qhull-COPYING.txt).
- [DuckDB](third_party_licenses/duckdb-LICENSE), including
  [utf8proc and its Unicode data](third_party_licenses/utf8proc-LICENSE).
- [RapidFuzz C++](LICENSE_RAPIDFUZZ).
- Double Metaphone, translated from Apache Commons Codec; see [NOTICE](NOTICE).

Dependency versions are pinned in the build configuration and submodule
references. Review license compatibility when dependencies materially change.

## Binary downloads

When offering a GPL-covered binary for download, provide equivalent access
to its exact Corresponding Source at no extra charge. Under
[GPLv3 section 6(d)](https://www.gnu.org/licenses/gpl-3.0.html#section6), the
source may be hosted elsewhere if clear directions are next to the binary
and the distributor keeps it available. This also applies to CI artifacts
if they are made available to others, not just to tagged releases.

The source must match the binary and include the code and inputs needed to
build, install, run and modify it, including the relevant dependency source,
patches, build scripts and configuration. Preserve copyright and license
notices and provide the applicable license texts. System libraries and
unmodified general-purpose tools are excluded under GPLv3 section 1.

Use one versioned source archive per release if it covers every binary in
that release. Generate and attach it through the release job when publishing
is enabled. Before sharing binaries, confirm permission to distribute the
ported kernel and verify that recipients can obtain the complete matching
source from the actual download channel.
