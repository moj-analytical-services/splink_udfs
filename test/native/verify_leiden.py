"""Compare complete outputs against splink_graph, including a timed spill run."""

import argparse
import json
from pathlib import Path
import tempfile
from threading import Event, Thread
from time import perf_counter

import duckdb
import psutil


def sql_path(path):
    return "'" + str(path.resolve()).replace("'", "''") + "'"


def solve(db, input_sql):
    db.execute(
        f"""CREATE OR REPLACE TABLE solved AS
        SELECT component_id, m.node_id, m.cluster_id
        FROM (
            SELECT component_id, unnest(leiden_cpm_list(list(
                struct_pack(src := src, dst := dst, weight := weight)
            ), 0.5, -42)) m
            FROM ({input_sql}) GROUP BY component_id
        )"""
    )


def sample_spill(temp_directory, done, peaks):
    process = psutil.Process()
    while not done.is_set():
        size = 0
        for path in temp_directory.glob("*"):
            try:
                size += path.stat().st_size
            except FileNotFoundError:
                continue
        peaks["sampled_spill_bytes"] = max(peaks["sampled_spill_bytes"], size)
        peaks["sampled_rss_bytes"] = max(peaks["sampled_rss_bytes"], process.memory_info().rss)
        done.wait(0.01)


def connect(path, extension):
    db = duckdb.connect(str(path), config={"allow_unsigned_extensions": "true", "threads": 4})
    assert db.execute("PRAGMA version").fetchone()[0] == "v2.0.1"
    db.execute(f"LOAD {sql_path(extension)}")
    db.execute("SET preserve_insertion_order=false; SET perfect_ht_threshold=0")
    return db


def compare(db, expected_rows):
    for left, right in [("solved", "reference.solved"), ("reference.solved", "solved")]:
        assert (
            db.execute(
                f"""SELECT count(*) FROM
            (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})"""
            ).fetchone()
            == (0,)
        )
    assert db.execute("SELECT count(*), count(DISTINCT (component_id, node_id)) FROM solved").fetchone() == (
        expected_rows,
        expected_rows,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("integrated", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("--memory-mb", type=int, default=64)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="splink-leiden-") as scratch:
        root = Path(scratch)
        source, reference, profile = (root / name for name in ("edges.parquet", "ref.db", "profile.json"))
        # 1,200 disjoint ring lattices; retain weighted weak edges and signed
        # identifiers. Interleave groups so GROUP BY cannot finish them in scan order.
        fixture = """SELECT g AS component_id, g*10000 + i - 6000000 AS src,
            g*10000 + (i+d)%200 - 6000000 AS dst,
            CASE WHEN d <= 3 THEN 1.0 ELSE (hash(g,i,d)%50)/100.0 END::DOUBLE AS weight
            FROM range(1200) groups(g), range(200) vertices(i), range(1,11) neighbors(d)"""
        with connect(reference, args.reference) as db:
            db.execute(
                f"COPY ({fixture} ORDER BY hash(component_id, src, dst)) TO {sql_path(source)} " "(ROW_GROUP_SIZE 8192)"
            )
            scan = f"SELECT * FROM read_parquet({sql_path(source)})"
            solve(db, scan)
        temp_directory = root / "spill"
        with connect(root / "integrated.db", args.integrated) as db:
            db.execute(f"ATTACH {sql_path(reference)} AS reference (READ_ONLY)")
            db.execute("SET memory_limit='512MB'")
            inputs = [
                scan,
                f"SELECT component_id, dst src, src dst, weight FROM ({scan})",
                f"{scan} ORDER BY hash(dst, src, component_id, 42)",
            ]
            for threads in (1, 2, 4):
                db.execute(f"SET threads={threads}")
                for input_sql in inputs:
                    solve(db, input_sql)
                    compare(db, 240000)
                    concurrency = db.execute("SELECT leiden_take_peak_concurrent_calls()").fetchone()[0]
                    if threads == 1:
                        assert concurrency == 1, concurrency
                print(f"threads={threads}: 240000 rows per input order/orientation, zero differences", flush=True)

        # A fresh connection/query with a bounded memory budget; validate after
        # sampling ends, so the verifier's own join does not count as solve spill.
        with connect(root / "spill.db", args.integrated) as db:
            db.execute(f"ATTACH {sql_path(reference)} AS reference (READ_ONLY)")
            db.execute(f"SET temp_directory={sql_path(temp_directory)}")
            db.execute(f"SET memory_limit='{args.memory_mb}MB'")
            db.execute(f"SET enable_profiling='json'; SET profiling_output={sql_path(profile)}")
            done = Event()
            peaks = {"sampled_spill_bytes": 0, "sampled_rss_bytes": 0}
            sampler = Thread(target=sample_spill, args=(temp_directory, done, peaks))
            sampler.start()
            start = perf_counter()
            try:
                solve(db, scan)
            finally:
                elapsed = perf_counter() - start
                done.set()
                sampler.join()
            db.execute("PRAGMA disable_profiling")
            metrics = json.loads(profile.read_text())["system"]
            assert peaks["sampled_spill_bytes"] > 0 and metrics["peak_temp_dir_size"] > 0, (peaks, metrics)
            concurrency = db.execute("SELECT leiden_take_peak_concurrent_calls()").fetchone()[0]
            assert concurrency > 1, concurrency
            db.execute("SET memory_limit='512MB'")
            compare(db, 240000)
            print(
                json.dumps(
                    dict(
                        memory_setting_mb=args.memory_mb,
                        input_edges=2400000,
                        memberships=240000,
                        differences=0,
                        threads=4,
                        seconds=elapsed,
                        peak_overlapping_calls=concurrency,
                        profile_peak_spill_bytes=metrics["peak_temp_dir_size"],
                        **peaks,
                    )
                )
            )


if __name__ == "__main__":
    main()
