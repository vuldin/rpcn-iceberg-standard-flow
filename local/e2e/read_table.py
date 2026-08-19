#!/usr/bin/env python3
"""Read an Iceberg table from the local harness and report LIVE row counts.

Why this exists: the snapshot summary's `total-records` counts rows in data
files BEFORE merge-on-read deletes are applied, and intra-batch collapsing makes
it vary run to run. It is not the live row count. Reading the table through a
client that applies delete files is the only honest way to compare append,
upsert, and the bad-key defect.

It doubles as a data point on a question every adopter has to answer: whether
their own query engine applies equality deletes. This one does not.

Usage:
    read_table.py <namespace> <table> [--expect-live N]
"""
import argparse
import sys

from pyiceberg.catalog.rest import RestCatalog


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("namespace")
    ap.add_argument("table")
    ap.add_argument("--catalog", default="http://127.0.0.1:8181")
    ap.add_argument("--s3", default="http://127.0.0.1:9000")
    ap.add_argument("--expect-live", type=int, default=None)
    args = ap.parse_args()

    catalog = RestCatalog(
        "harness",
        **{
            "uri": args.catalog,
            "warehouse": "s3://warehouse/",
            "s3.endpoint": args.s3,
            "s3.access-key-id": "minioadmin",
            "s3.secret-access-key": "minioadmin",
            "s3.path-style-access": "true",
        },
    )

    tbl = catalog.load_table(f"{args.namespace}.{args.table}")
    snap = tbl.current_snapshot()

    # pyiceberg's Summary is not a plain mapping: the counters live in
    # additional_properties, with `operation` held separately.
    summary = {}
    if snap is not None:
        summary = dict(getattr(snap.summary, "additional_properties", {}) or {})

    data_records = summary.get("total-records", "?")
    eq_deletes = summary.get("total-equality-deletes", "0")
    print(f"  metadata : total-records={data_records} equality-deletes={eq_deletes}")

    try:
        arrow = tbl.scan().to_arrow()
    except Exception as exc:  # noqa: BLE001
        # A reader that cannot apply equality deletes lands here. That is itself
        # the finding, so report it clearly rather than failing silently.
        print(f"  READER   : cannot read this table: {type(exc).__name__}: {exc}")
        print("  meaning  : this client does not apply the delete files on this "
              "table. Any engine with the same gap will over-report rows.")
        return 3

    live = arrow.num_rows
    print(f"  live rows: {live}")

    if live and "entityid" in arrow.column_names:
        cols = ["entityid", "publishedwhen"]
        have = [c for c in cols if c in arrow.column_names]
        rows = arrow.select(have).to_pylist()
        for r in sorted(rows, key=lambda x: str(x.get("entityid"))):
            ts = str(r.get("publishedwhen", ""))
            print(f"             {r.get('entityid')}  {ts}")

    if args.expect_live is not None and live != args.expect_live:
        print(f"  FAIL     : expected {args.expect_live} live rows, got {live}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
