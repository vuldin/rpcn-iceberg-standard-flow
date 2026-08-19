# Local end-to-end harness

Exercises the Iceberg sink against real infrastructure: a real broker, a real
Schema Registry with real wire-format records, a real Iceberg REST catalog, real
object storage, and a real query engine to read the results back. No cloud
account required.

```
docker compose up -d          # redpanda + minio + iceberg-rest + trino
./run.sh                      # append mode, real Iceberg writes
./run.sh capture              # no license needed
./run.sh upsert               # keyed variant, correct identifier_fields
./run.sh upsert-b1            # same, small batches: probes an intermittent race
./run.sh cow                  # keyed upsert via merge_strategy: copy-on-write
./run.sh badkey               # reproduces the identifier_fields defect
docker compose down -v        # tear down, including volumes
```

## What it stands up

| service | stands in for | port |
|---|---|---|
| `redpanda` | the streaming cluster + Schema Registry | 9092, 8081 |
| `minio` | the data lake object store | 9000 (console 9001) |
| `iceberg-rest` | a managed catalog such as AWS Glue | 8181 |
| `trino` | the query engine, e.g. Athena | 8080 |

Trino earns its place. `pyiceberg` **refuses** to read a table carrying equality
deletes (`PyIceberg does not yet support equality deletes`,
[apache/iceberg#6568](https://github.com/apache/iceberg/issues/6568)), and the
snapshot summary's `total-records` counts rows in data files *before*
merge-on-read deletes are applied, so it is not a live row count and varies
between runs. Trino applies the deletes, so it is the only honest source of "how
many rows would a reader actually see".

## The seed

`seed.yaml` produces 7 records through `schema_registry_encode`, so the sink's
`schema_registry_decode` sees the real Schema Registry wire format rather than
plain JSON:

| # | entity | event | note |
|---|---|---|---|
| 1-3 | E1, E2, E3 | CREATE | full payload |
| 4-5 | E1, E2 | UPDATE | distinguishes append from upsert |
| 6 | E3 | DELETE | no `data` field at all |
| 7 | E4 | DOMAIN_EVENT | must land in the DLQ, never in the table |

`schema/cdc-envelope.json` is Draft-07 with strict types, a top-level `oneOf`
across four message types, and header properties named `$schema` / `$id`. Those
details are deliberate: they make the harness exercise the payload-less DELETE
arm, the keyword-named-property registration issue, and a non-nullable `subEvent`
that must be absent rather than null.

`schema/make-registrable.py` derives a variant that older brokers will accept, by
removing only the `$schema` / `$id` property *declarations*. See the Schema
Registry section of the top-level README.

## Results

Verified on Redpanda Connect 4.102.0 and 4.105.0,
`apache/iceberg-rest-fixture:1.9.0`, `trinodb/trino:476`, broker v25.2.5.
`merge_strategy` requires 4.105.0+, so the `cow` mode needs that version.

| mode | live rows (Trino) | meaning |
|---|---|---|
| `iceberg` (append) | **6**, two per entity | correct, stable across runs |
| `cow` | **2**: `E1:UPDATE E2:UPDATE` | correct 4/4, and keeps `day()` partitioning |
| `upsert` (merge-on-read) | **2** expected | only 2 of 5 runs fully correct |
| `upsert-b1` | **2 or 3** | same race, small batches |
| `badkey` | **5**, duplicates for E1 and E2 | the defect, reproduced |

In every mode: the table is auto-created with the requested partition spec, the
DLQ receives exactly the DOMAIN_EVENT with its reason attached,
`data.attributes` is flattened away, `description` / `owner` are dropped, and
`publishedwhen` lands as `timestamptz` rather than a string or an epoch number.

### The identifier_fields defect, reproduced

Same 7 events, only `identifier_fields` and the partition spec differ:

```
correct  ident=[entityid]                partition=(bucket(25,entityid))
         -> 2 rows: E1:UPDATE, E2:UPDATE

badkey   ident=[entityid,publishedwhen]  partition=(day(publishedwhen),bucket(25,entityid))
         -> 5 rows: E1:CREATE, E1:UPDATE, E2:CREATE, E2:UPDATE, E3:CREATE
```

The badkey table keeps both the CREATE and the UPDATE for every entity, and its
DELETE removes nothing, while writing *more* equality deletes (6 vs 3) for zero
effect. This is no longer inference: the surviving rows are listed above.

### Intermittent wrong results under merge-on-read keyed upsert

With correct `identifier_fields` and `merge_strategy: merge-on-read` (the
default), a mutation intermittently fails to replace or remove its target row,
leaving stale data permanently. Still reproduces on **Connect 4.105.0**.

Five consecutive `upsert` runs on 4.105.0, where the correct result is exactly
`E1:UPDATE E2:UPDATE`:

```
run 1: 3 rows   E1:UPDATE E2:UPDATE E3:CREATE   <- DELETE did not remove E3
run 2: 2 rows   E1:CREATE E2:UPDATE             <- UPDATE did not replace E1
run 3: 2 rows   E1:UPDATE E2:UPDATE             correct
run 4: 3 rows   E1:UPDATE E2:UPDATE E3:CREATE   <- DELETE did not remove E3
run 5: 2 rows   E1:UPDATE E2:UPDATE             correct
```

So only 2 of 5 runs were fully correct, and it affects **UPDATEs as well as
DELETEs**. An earlier round of testing suggested only DELETEs were affected; run 2
above disproves that.

Scope of what was checked:

- Single ordered stream, no broker, CREATE then UPDATE for one key: **5/5
  correct**. The Iceberg output's upsert logic is sound in isolation, so the
  trigger involves the consume path.
- `upsert` (batching `count: 100`): 2 of 5 runs fully correct on 4.105.0.
- `upsert-b1` (batching `count: 1`): same behavior, so not batch-size dependent.
- `cow` (`merge_strategy: copy-on-write`, 4.105.0+): 4/4 correct. The
  copy-on-write path does not write delete files at all, which is the most likely
  reason it is unaffected.
- `unordered_processing.enabled` already defaults to `false`, so the obvious
  ordering knob does not explain it, and `max_in_flight: 1` is set as the docs
  require for keyed writes.

Not root-caused. It may still be a harness subtlety, but it reproduces here.
Two consequences:

1. Treat **merge-on-read** keyed upsert as unproven until this is understood.
2. `max_in_flight: 1` alone does not appear sufficient for per-key correctness.
3. Both alternatives were correct in every run: append-plus-view, which never
   mutates, and `copy-on-write`, which mutates without delete files.

Note that 4.105.0 did fix a related 4.99.0 regression, where a commit that landed
but was reported failed had its parquet files deleted and produced duplicate rows
on redelivery. That is a different symptom from the one above, and the one above
survives the fix.

An earlier reading attributed this to a same-commit sequence-number rule (an
equality delete only applying to data files with a lower sequence number). That
explanation does not hold: single-commit runs are usually correct, and the failure
appears with multiple commits too.

## License

Only the `iceberg` output is license-gated; it refuses to initialise without an
enterprise license that includes the Redpanda Connect product. `run.sh` picks up
`./redpanda.license` next to the script, then `../../redpanda.license`, then
`REDPANDA_LICENSE_FILEPATH`. The file is never printed and is excluded by
`.gitignore`. Use `./run.sh capture` to exercise everything except the Iceberg
write with no license at all.

## Notes

- `run.sh` uses a fresh consumer group per run and `start_offset: earliest`, but
  does **not** drop the Iceberg table. Purge the table between runs when
  comparing row counts, or results accumulate:
  `curl -X DELETE "http://127.0.0.1:8181/v1/namespaces/inventory/tables/<t>?purgeRequested=true"`
- Schema Registry needs a soft delete before a permanent one. Going straight to
  `permanent=true` leaves the subject in place and the next register returns 409.
- `read_table.py` is a `pyiceberg` reader, kept because its failure on equality
  deletes is itself a useful data point about reader support.
