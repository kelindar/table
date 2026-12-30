"""Single-threaded subset of ClickHouse/ClickBench's sqlite/queries.sql."""
import argparse
import json
import math
import sqlite3
import subprocess
from statistics import median
from time import perf_counter_ns

import duckdb

# Zero-based upstream query numbers. Break ties before LIMIT on every engine.
QUERIES = {
    0: "SELECT COUNT(*) FROM hits",
    1: "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
    2: "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
    3: "SELECT AVG(UserID) FROM hits",
    4: "SELECT COUNT(DISTINCT UserID) FROM hits",
    5: "SELECT COUNT(DISTINCT SearchPhrase) FROM hits",
    6: "SELECT MIN(EventDate), MAX(EventDate) FROM hits",
    7: "SELECT AdvEngineID, COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0 "
       "GROUP BY AdvEngineID ORDER BY c DESC, AdvEngineID",
    8: "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits "
       "GROUP BY RegionID ORDER BY u DESC, RegionID LIMIT 10",
    9: "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), "
       "COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID ORDER BY c DESC, RegionID LIMIT 10",
    12: "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' "
        "GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 10",
    14: "SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' "
        "GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC, SearchEngineID, SearchPhrase LIMIT 10",
    19: "SELECT UserID FROM hits WHERE UserID = 435090932899640449",
}


EXTRA = {
    13: "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' "
        "GROUP BY SearchPhrase ORDER BY u DESC, SearchPhrase LIMIT 10",
    15: "SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC, UserID LIMIT 10",
    16: "SELECT UserID, SearchPhrase, COUNT(*) AS c FROM hits GROUP BY UserID, SearchPhrase "
        "ORDER BY c DESC, UserID, SearchPhrase LIMIT 10",
    25: "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
    29: "SELECT SUM(ResolutionWidth), " + ", ".join(f"SUM(ResolutionWidth + {i})" for i in range(1, 90)) + " FROM hits",
}


def execute(db, query):
    if isinstance(db, subprocess.Popen):
        db.stdin.write(json.dumps(query).encode() + b"\n")
        db.stdin.flush()
        return json.loads(db.stdout.readline())
    start = perf_counter_ns()
    rows = db.execute(query).fetchall()
    return rows, perf_counter_ns() - start


def verify(number, engine, rows, expected):
    if len(rows) != len(expected):
        raise ValueError(f"Q{number} {engine} returned {len(rows)} rows, expected {len(expected)}")
    for row, ref in zip(rows, expected):
        for a, b in zip(row, ref, strict=True):
            if type(a) is type(b) and a == b:
                continue
            if isinstance(b, float) and math.isclose(a, b, rel_tol=1e-10, abs_tol=1e-12):
                continue
            raise ValueError(f"Q{number} {engine} returned {row!r}, expected {ref!r}")


def load(args):
    print(f"Loading {args.rows:,} rows from {args.files}", flush=True)
    duck = duckdb.connect(config={"threads": 1, "preserve_insertion_order": True})
    lite = sqlite3.connect(":memory:")
    schema = dict.fromkeys("AdvEngineID ResolutionWidth UserID RegionID SearchEngineID".split(), "INTEGER")
    schema.update(SearchPhrase="TEXT", EventDate="TEXT")
    columns = ", ".join(f"{k} {v}" for k, v in schema.items())
    lite.execute(f"CREATE TABLE hits ({columns})")
    duck.execute(f"CREATE TABLE hits ({columns.replace('INTEGER', 'BIGINT')})")
    # The compatible shards store UTF-8 bytes and days since the Unix epoch.
    # Casting BLOB to VARCHAR would turn non-ASCII bytes into escape sequences.
    source = duck.read_parquet(args.files)
    fields = dict(zip(source.columns, map(str, source.types)))
    select = dict(zip(schema, schema))
    if fields["SearchPhrase"] == "BLOB":
        select["SearchPhrase"] = "decode(SearchPhrase)"
    if fields["EventDate"] in ("USMALLINT", "SMALLINT", "INTEGER", "BIGINT"):
        select["EventDate"] = "DATE '1970-01-01' + EventDate::INTEGER"
    duck.execute(f"INSERT INTO hits SELECT {', '.join(select.values())} FROM source LIMIT ?", [args.rows])
    if duck.execute("SELECT COUNT(*) FROM hits").fetchone()[0] != args.rows:
        raise ValueError("Too few rows. Supply another shard or lower --rows.")
    cursor = duck.execute("SELECT * FROM hits")
    while batch := cursor.fetchmany(8192):
        lite.executemany("INSERT INTO hits VALUES (?,?,?,?,?,?,?)", batch)
    lite.commit()
    return duck, lite, schema


def run(args, table, duck, lite, schema):
    table.stdin.write(json.dumps(dict(schema=schema, rows=args.rows)).encode() + b"\n")
    cursor = duck.execute("SELECT to_json(hits) FROM hits")
    while batch := cursor.fetchmany(8192):
        table.stdin.writelines(line.encode() + b"\n" for line, in batch)
    engines = {"Table": table, "SQLite": lite, "DuckDB": duck}
    print(f"{args.rows:,} rows, first run and median of {args.runs} warm runs in ms, SQLite {sqlite3.sqlite_version}, DuckDB {duckdb.__version__}")
    labels = "".join(f"{name + suffix:>12}" for suffix in (" 1st", " warm") for name in engines)
    print(f"query{labels}    Table B/op    allocs/op", flush=True)
    for number, query in sorted(QUERIES.items()):
        first = {name: execute(engine, query) for name, engine in engines.items()}
        expected = first["DuckDB"][0]
        for name, result in first.items():
            verify(number, name, result[0], expected)
        times = [result[1] for result in first.values()]
        memory = []
        for name, engine in engines.items():
            samples = []
            for _ in range(args.runs):
                rows, elapsed, *stats = execute(engine, query)
                if stats:
                    memory.append(stats)
                verify(number, name, rows, expected)
                samples.append(elapsed)
            times.append(median(samples))
        timings = "".join(f"{ns/1e6:12.3f}" for ns in times)
        size, allocs = map(median, zip(*memory))
        print(f"Q{number:<4}{timings}{size:14,.0f}{allocs:13,.0f}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="go run . clickbench")
    parser.add_argument("worker", help=argparse.SUPPRESS)
    parser.add_argument("files", nargs="+")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--extended", action="store_true", help="include five additional ClickBench queries")
    args = parser.parse_args()
    if args.extended:
        QUERIES.update(EXTRA)
    if min(args.rows, args.runs) < 1:
        parser.error("--rows and --runs must be positive")
    duck, lite, schema = load(args)
    with subprocess.Popen([args.worker, "clickbench-worker"], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
        run(args, process, duck, lite, schema)
        print("Closing Table and writing the final checkpoint...", flush=True)
    if process.returncode:
        raise SystemExit(process.returncode)
