# Iceberg sink for a CDC envelope, with Redpanda Connect

A repeatable pattern for sinking many change-event topics into Apache Iceberg
tables with [Redpanda Connect](https://docs.redpanda.com/connect/about/), where
adding a new topic means writing one small config file and editing only its
input and output sections.

It assumes most organizations use an org-wide CDC standard that has a
typed header plus a polymorphic payload, with the message type identified by
a field like `header.operation.event` (CREATE / UPDATE /
DELETE / DOMAIN_EVENT). Because that envelope is identical across topics, the
mapping can be written once and shared, and the per-topic work collapses to
naming a topic and a table.

Everything here lints clean and is exercised end to end by the harness in
[`local/e2e/`](local/e2e/) against a real Iceberg REST catalog, with results read
back through Trino. Verified on Redpanda Connect **4.102.0 and 4.105.0**. Where
a behaviour is version-specific it is called out inline.

## Layout

```
shared/envelope.yaml                    written once, owned by the platform team
pipelines/items.yaml                    per topic, self-hosted (uses -r)
pipelines/items-cloud-single-file.yaml  per topic, for a managed Cloud pipeline
env/dev.env.example                     set once per environment
local/smoke-test.yaml                   validate the mapping: no cluster, no license
local/e2e/                              full end-to-end harness
```

Per topic a developer edits four things: the input topic, the consumer group,
and `namespace` / `table` in the output. The mapping is never touched.

```bash
rpk connect lint -r ./shared/envelope.yaml ./pipelines/items.yaml
rpk connect run  -r ./shared/envelope.yaml -e ./env/dev.env ./pipelines/items.yaml
```

## Two config shapes, same pipeline

`-r` (resources), `-e` (env-file) and `-t` (templates) are `rpk connect run`
flags. But a managed Redpanda Cloud pipeline takes a single pasted config and has
no CLI so those flags do not exist. So there are two variations of the pipeli8ne, and both are verified
against the harness and producing identical rows:

| file | target | envelope |
|---|---|---|
| `pipelines/items.yaml` | self-hosted | pulled in with `-r` |
| `pipelines/items-cloud-single-file.yaml` | managed Cloud pipeline | inlined between BEGIN/END markers |

The single-file shape uses `${secrets.NAME}` from the Cloud Secrets Store, whose
IDs must match `^[A-Z][A-Z0-9_]*$`.

For real standardization, have the CI splice `shared/envelope.yaml` into the
single-file shape and deploy the rendered result through the Cloud API or the
Terraform provider, so the envelope keeps one source of truth instead of a copy
per pipeline.

> One linter quirk: do not write a `${...}` interpolation inside a YAML comment.
> The linter scans raw file text before parsing and reports the placeholder as an
> unset variable.

## What removes the per-topic work

**One mapping instead of one per event type.** A first pass at this typically
grows a CREATE branch, an UPDATE branch and a DELETE branch whose bodies are
identical apart from the row operation they set. They collapse into a single
mapping plus one metadata field.

**Structural projection instead of a field list.** Enumerating every column by
hand is the part that does not scale across many topics with varied payloads.
Instead:

```coffee
let src   = this.data.or({})
let base  = $src.without("attributes", "description", "owner")
let attrs = $src.attributes.or({})
root.data = if $event == "DELETE" { null } else { $attrs.merge($base) }
```

That flattens `data.attributes` up into `data` while keeping `data.id`, with no
field list to maintain. A producer adding an attribute yields a new column for
free. The same three lines work for every topic because the envelope is
org-wide.

`.or({})` above is important. See [DELETE messages with no payload](#delete-messages-with-no-payload).

**Connect creates the table.** With `schema_evolution.enabled: true` and a
`partition_spec`, the Iceberg output creates the table on first write with the
partitioning you want, so a new topic needs no hand-written DDL. The partition
spec applies at creation only and is ignored if the table already exists.

Shared logic lives in `processor_resources` pulled in with `-r`, not in a Connect
template. Templates would also work and can parameterize the output block, but
they are flagged experimental, and per-environment resource selection is the
documented pattern for this. Revisit templates if you later want the
output block parameterized too.

## Correctness traps


### Under merge-on-read, event-time partitioning and entity-level upsert conflict

This applies to `merge_strategy: merge-on-read`, which is the default. Iceberg
equality deletes are partition-scoped, so that path requires every partition
source column to also appear in `identifier_fields`. `copy-on-write` removes
the restriction entirely; see [Merge strategy](#merge-strategy-pick-copy-on-write-for-keyed-data).

That means partitioning by `day(publishedwhen)` forces the event timestamp into
the row identity. An UPDATE arriving with a new timestamp then matches no
existing row: the upsert deletes nothing and appends. You get duplicate rows per
entity, the table behaves append-only, and it still pays the full merge-on-read
cost. No error is raised. This was reproduced in the harness. Same seven events, only these two settings differ:

```
correct   ident=[entityid]                partition=(bucket(25,entityid))
          -> 2 rows: E1:UPDATE, E2:UPDATE

bad key   ident=[entityid,publishedwhen]  partition=(day(publishedwhen),bucket(25,entityid))
          -> 5 rows: E1:CREATE, E1:UPDATE, E2:CREATE, E2:UPDATE, E3:CREATE
```

The bad-key table keeps both the CREATE and the UPDATE for every entity, its
DELETE removes nothing, and it writes more equality deletes than the correct
config (6 vs 3) for zero effect. Run it with `cd local/e2e && ./run.sh badkey`.

Pick one of three designs. On Connect 4.105.0+ the first two are both good;
merge-on-read keyed upsert is the one to avoid.

**Append plus a latest-row view (what `pipelines/items.yaml` does).** Keep `day(publishedwhen), bucket(25, entityid)` partitioning, write
every event as a row, and resolve current state in a view. You keep full history,
commits coalesce so `max_in_flight: 16` and output batching are available, and
you never write an equality delete.

```sql
CREATE OR REPLACE VIEW inventory.item_price_current_view AS
SELECT * FROM (
  SELECT *, row_number() OVER (
    PARTITION BY entityid ORDER BY publishedwhen DESC
  ) AS rn
  FROM inventory.item_price_events_v1
)
WHERE rn = 1 AND header.operation.event <> 'DELETE';
```

**Keyed upsert with `copy-on-write` (Connect 4.105.0+, recommended for keyed
data).** `identifier_fields` is the entity key only, and you **keep** the time
partitioning:

```yaml
row_operation: '${! match @cdc_event { "DELETE" => "delete", _ => "upsert" } }'
identifier_fields: [ entityid ]
merge_strategy: copy-on-write
schema_evolution:
  enabled: true
  partition_spec: "(day(publishedwhen), bucket(25, entityid))"
batching:
  count: 10000
  period: 10s
max_in_flight: 1
```

`copy-on-write` rewrites whole data files instead of writing delete files, so the
table only ever contains plain data files. There are three consequences to this, and all are measured in the
harness (`./run.sh cow`, 4/4 runs correct):

1. The partition restriction disappears. The run above keeps
  `day(publishedwhen)` and an entity-only key, which merge-on-read rejects.
2. Zero equality-delete files, so any engine can read it. `pyiceberg` reads this
  table and refuses the merge-on-read equivalent.
3. The irreversible v1-to-v2 upgrade is never forced.

The trade-off is write amplification: every mutating batch rewrites each data file
containing a touched key. It is a batch / moderate-throughput mode, not a
high-rate streaming one. Sort the table by the identifier key and use large
batches so each rewrite touches as few files as possible.

**Keyed upsert with `merge-on-read` (the default, and the one to avoid for now).**
Entity-only key, and you must drop the time partition to
`(bucket(25, entityid))`. Two problems beyond the partitioning constraint.
Read-side support is uneven: `pyiceberg` refuses such tables outright
([apache/iceberg#6568](https://github.com/apache/iceberg/issues/6568)), and per
the field docs, engine-backed catalogs such as Snowflake and the Databricks Unity
Catalog cannot read equality deletes either. And the harness sees intermittent
wrong results on this path, described in
[`local/e2e/README.md`](local/e2e/README.md) and still reproducing on 4.105.0.

Note the `match` form above, because the published example does not work.

**The `row_operation` example in the Connect docs is broken.** It appears as:

```
row_operation: ${! this.op == "d" ? "delete" : "upsert" }
```

That fails for two reasons. Bloblang has no ternary operator, so even correctly
quoted the mapping does not parse:

```
required: expected end of expression, got: ? "de
```

and exactly as published, unquoted, it is not valid YAML either, because of the
colon inside the value:

```
yaml: mapping values are not allowed in this context
```

The example originates in the field spec in the public Connect repo, at
[`internal/impl/iceberg/config.go`](https://github.com/redpanda-data/connect/blob/main/internal/impl/iceberg/config.go)
(the `row_operation` field's third `Example(...)`), which is what generates the
published docs page. Reproduced on 4.102.0 and 4.105.0, and tracked as
[redpanda-data/connect#4711](https://github.com/redpanda-data/connect/issues/4711).

The field's other two examples, `insert` and `${! metadata("op") }`, are both
fine, as is the `row_operation` line in the docs' change-data-capture example.
Until the example is corrected, use one of these, quoted:

```yaml
row_operation: '${! match @cdc_event { "DELETE" => "delete", _ => "upsert" } }'
row_operation: '${! if @cdc_event == "DELETE" { "delete" } else { "upsert" } }'
```

### Merge strategy: pick copy-on-write for keyed data

`merge_strategy` arrived in Connect **4.105.0** and is the single most important
choice for a keyed sink:

| | `merge-on-read` (default) | `copy-on-write` |
|---|---|---|
| on-disk | v2 equality-delete files | plain data files only |
| readers | catalog-native / Flink-world engines only | every engine that reads Iceberg |
| partition columns must be in the key | **yes** | no |
| forces v1 to v2 upgrade | yes, irreversibly | never |
| write cost | cheap, streaming-friendly | rewrites touched files |
| harness result | intermittently wrong (see below) | 4/4 correct |

If you are on a Connect older than 4.105.0, `merge_strategy` does not exist and
merge-on-read is your only keyed option, which is a good reason to prefer the
append-plus-view design until you can upgrade.

### Mapping CREATE to insert while UPDATE upserts the same key

This duplicates rows. For keyed data, create and update must both map to
`upsert`; never mix `insert` with `upsert` on the same key.

### A switch with no catch-all passes messages through unmapped

Verified on Connect 4.102.0: when every case of a `switch` fails, the message is
forwarded untouched. An unrecognized event type then reaches the output in
raw wire shape, with no top-level identity columns and the payload still nested.
With `schema_evolution.enabled: true` that silently pollutes the table schema.

`shared/envelope.yaml` ends with a `check: "true"` branch that tags
`@dlq_reason`, and the output routes those to a DLQ topic.
`local/smoke-test.yaml` demonstrates it. Schema-registry decode failures are
routed the same way rather than dropped.

### DELETE messages with no payload

A DELETE often carries no payload at all. In the reference envelope,
`DeleteMessage` sets `additionalProperties: false` with `header` as its only
property, so a legal DELETE has no `data` field.

Bloblang `let` bindings evaluate eagerly, so reading `this.data` before the
DELETE branch fails on those messages:

```
failed assignment (line 6): expected object value, got null from field `this.data`
```

Every DELETE would then error into the DLQ instead of becoming a tombstone row.
This is the reason for `this.data.or({})`. The harness seeds payload-less DELETEs so this stays
fixed.

Another related behavior is the envelope strips `$schema` and `$id` from the header. They are
envelope routing metadata, not table columns, and leaving them in creates two
junk columns via schema evolution.

## Schema Registry and keyword-named properties

If your envelope declares header properties literally named `$schema`, `$id` or
`$ref`, you need **Redpanda 26.1.12+ or 25.3.16+**.

Older builds mis-scoped JSON Schema keywords: a property *named* `$schema`, `$id`
or `$ref` inside a `properties` map was treated as the keyword. Measured against
two brokers with the same schemas:

| case | v25.2.5 | v26.1.16 |
|---|---|---|
| draft-07 property named `$schema` | 500 | **OK** |
| draft-07 property named `$id` | 422 | **OK** |
| draft-07 property named `$ref` | 500 | **OK** |
| draft-04 property named `id` | 422 | **OK** |
| control, property named `schemaUri` | OK | OK |
| the reference envelope schema | **500** | **OK** |

The `$id` case names the cause: `'/$id: Expected string, found object'`. The
`$schema` case is the same bug unhandled, hence an opaque 500.

Fixed by [redpanda-data/redpanda#30865](https://github.com/redpanda-data/redpanda/pull/30865)
("json: make the schema walk keyword-aware"), merged 2026-06-25, which classifies
keywords by where subschemas actually appear so keys under `properties` and
`$defs` are treated as names. First releases containing it: **v26.1.12** and
**v25.3.16**.

The 25.2.x line never received the backport, so there is
no patch release on it. It is recommended to do a version upgrade.

If you are on an affected version and cannot upgrade yet, the workaround is to stop
declaring `$schema` / `$id` in `properties` and drop them
from `required`. As long as the containing definition does not set
`additionalProperties: false`, records still carrying those fields validate as
additional properties. `local/e2e/schema/make-registrable.py` performs
that transform.

## Cross-account AWS access


> Redpanda Cloud pipelines cannot assume roles through the default credential
> chain (IAM Roles for Service Accounts), and you cannot grant Redpanda-managed
> IAM roles permission to assume your roles.

So from a managed Cloud pipeline, reaching a data lake in another account
means static long-lived IAM keys for an identity you own, held in the Cloud
Secrets Store.

There is also an asymmetry inside the Iceberg output:

| leg | `credentials.role` |
|---|---|
| `catalog.auth.aws_sigv4.credentials` | supported |
| `storage.aws_s3.credentials` | **not supported** (`field role not recognised`) |

The catalog leg can assume a role; the S3 storage leg accepts only
`id` / `secret` / `token`, or ambient credentials. So even where assume-role
works, the S3 leg needs static keys or an ambient identity with direct bucket
access.

The cleaner option is running Connect self-hosted in an account that already
has data lake access. Self-hosted Connect supports IRSA and the default
credential chain, so the S3 leg needs no keys anywhere and cross-account
collapses into same-account IAM. The Redpanda Operator's `Pipeline` CRD
(`spec.serviceAccountName`) is built for this, though it is beta and needs an
enterprise license that includes Connect.

## Licensing

The `iceberg` output is enterprise-licensed and refuses to initialise without a
license that includes the Redpanda Connect product. Connect looks for one in this
order:

1. `--redpanda-license <string>`, or the `REDPANDA_LICENSE` env var
2. the file at `REDPANDA_LICENSE_FILEPATH`
3. `/etc/redpanda/redpanda.license`

Everything except the Iceberg write can be validated with no license at all:

```bash
cd local && rpk connect run -r ../shared/envelope.yaml ./smoke-test.yaml
```

`rpk generate license` self-serves a 30-day trial, but only one trial is
permitted per email and business domain, so it fails if a colleague has
already used it.

## Sizing

Enabling Iceberg raises broker CPU, and if table lag exceeds the configured
target Redpanda applies backpressure to producers, trading ingress throughput to
keep tables current. Keep column counts low and message sizes large, and avoid
high-cardinality partition keys without a transform.

## Verification status

Verified on the harness in `local/e2e/`: Redpanda plus Schema Registry, MinIO, an
Iceberg REST catalog, and Trino. Confirmed by reading tables back through Trino:

- Append mode writes 6 live rows for the 7-event seed, stable across runs.
- The table is auto-created with the requested partition spec.
- `publishedwhen` lands as `timestamptz`, so `ts_parse` survives to the table.
- `data.attributes` is flattened away, `description` / `owner` dropped, `data.id`
  preserved, and the `header` struct created without `$schema` / `$id`.
- The DLQ receives exactly the unsupported event, with its reason attached.
- The polymorphic `oneOf` works, including a payload-less DELETE arm.
- Records flow through real `schema_registry_encode` / `schema_registry_decode`,
  so the wire format is exercised rather than plain JSON.
- The single-file Cloud shape produces identical rows to the `-r` shape.

**Not covered:** AWS specifically. Glue as the catalog (the harness uses the REST
fixture), real S3 with cross-account IAM, and Athena as the reader. The catalog
and storage interfaces are the same, but the IAM and Athena behaviors are exactly
what the open questions above concern.
