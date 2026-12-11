#!/usr/bin/env python3
"""Check named Hudi writes against fresh Spark Hive Sync fixtures in S3."""

import argparse
import csv
import io
import subprocess


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", required=True)
    parser.add_argument("--hms-extension", required=True)
    parser.add_argument("--hudi-extension", required=True)
    parser.add_argument("--httpfs-extension", default="httpfs")
    parser.add_argument("--hms-uri", default="thrift://localhost:9083")
    parser.add_argument("--s3-endpoint", default="localhost:9000")
    parser.add_argument("--bucket", default="test-bucket")
    parser.add_argument("--key-id", default="minioadmin")
    parser.add_argument("--secret", default="minioadmin")
    args = parser.parse_args()

    root = f"s3://{args.bucket}/sample_db.db/"
    setup = f"""
.output /dev/null
LOAD {literal(args.httpfs_extension)};
LOAD {literal(args.hudi_extension)};
LOAD {literal(args.hms_extension)};
CREATE TEMPORARY SECRET hudi_test (
    TYPE s3, PROVIDER config, KEY_ID {literal(args.key_id)}, SECRET {literal(args.secret)},
    ENDPOINT {literal(args.s3_endpoint)}, REGION 'us-east-1', URL_STYLE 'path', USE_SSL false,
    SCOPE {literal(root)}
);
ATTACH {literal(args.hms_uri)} AS hms (TYPE hive_metastore);
ATTACH {literal(args.hms_uri)} AS hms_ro (TYPE hive_metastore, READ_ONLY);
.output stdout
"""

    def sql(query, error=None):
        result = subprocess.run(
            [args.duckdb, "-unsigned", "-batch", "-bail", "-csv", "-noheader"],
            input=setup + query, text=True, capture_output=True,
        )
        stderr = result.stderr.replace(args.secret, "[redacted]") if args.secret else result.stderr
        if error is not None:
            assert result.returncode and error.lower() in stderr.lower(), (error, stderr)
            return
        if result.returncode:
            raise RuntimeError(stderr)
        return [tuple(row) for row in csv.reader(io.StringIO(result.stdout))]

    def timeline(path):
        return f"SELECT timestamp, action FROM hudi_commits({literal(path)}) ORDER BY timestamp;"

    original = [("1", "updated"), ("3", "inserted")]
    for name, home, action in (
        ("events_cow", "events_cow", "commit"),
        ("events_mor_rt", "events_mor", "deltacommit"),
    ):
        table = f"hms.sample_db.{name}"
        path = root + home
        rows = f"SELECT id, label FROM {table} ORDER BY id;"
        assert sql(rows) == original
        before = sql(timeline(path))
        assert before
        sql(f"INSERT INTO {table} (id, label, ts) SELECT 10, 'empty', 4 WHERE false;")
        assert sql(timeline(path)) == before
        sql(
            f"INSERT INTO hms_ro.sample_db.{name} (id, label, ts) VALUES (10, 'readonly', 4);",
            "read-only",
        )
        sql(
            f"INSERT INTO {table} (id, label, ts, _hoodie_record_key) VALUES (10, 'bad', 4, 'fake');",
            "Hudi metadata columns cannot be supplied",
        )
        sql(
            f"INSERT INTO {table} (id, label, ts) SELECT range + 20, 'oversized', 4 FROM range(100001);",
            "limited to 100000 rows per commit",
        )
        assert sql(timeline(path)) == before
        assert sql(f"INSERT INTO {table} (label, ts, id) VALUES ('appended', 4, 10); {rows}") == [
            *original, ("10", "appended"),
        ]
        assert sql(f"SELECT id, label FROM read_hudi({literal(path)}) ORDER BY id;") == [
            *original, ("10", "appended"),
        ]
        after = sql(timeline(path))
        new_commits = set(after) - set(before)
        assert set(before) <= set(after) and len(new_commits) == 1, (before, after)
        assert next(iter(new_commits))[1] == action, new_commits
        print(f"{name}: HMS INSERT, direct snapshot and one {action} verified")

    mor = root + "events_mor"
    before = sql(timeline(mor))
    assert sql("SELECT label FROM hms.sample_db.events_mor_ro WHERE id = 1;") == [("original",)]
    sql(
        "INSERT INTO hms.sample_db.events_mor_ro (id, label, ts) VALUES (11, 'readonly', 5);",
        "read-optimized Hudi aliases are read-only",
    )
    assert sql(timeline(mor)) == before
    print("events_mor_ro: read-optimized snapshot and append rejection verified")


if __name__ == "__main__":
    main()
