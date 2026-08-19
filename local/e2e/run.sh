#!/usr/bin/env bash
# End-to-end harness for the Iceberg sink flow.
#
#   ./run.sh              full path, real Iceberg writes (needs a license)
#   ./run.sh capture      no license needed, rows to captured-rows.jsonl
#   ./run.sh upsert       keyed variant, correct identifier_fields
#   ./run.sh cow           keyed upsert via merge_strategy: copy-on-write
#   ./run.sh badkey        reproduces the identifier_fields defect
#
# Comparing upsert against badkey on the same seed is the point of the harness:
#   upsert -> 2 live records   (updates replace, delete removes)
#   badkey  -> 5 live records   (updates append, delete does nothing)
#
# Point at a license with REDPANDA_LICENSE_FILEPATH, or drop one at
# ./redpanda.license next to this script. The file is never printed, and
# .gitignore excludes it so it cannot be committed by accident.
set -euo pipefail

cd "$(dirname "$0")"
MODE="${1:-iceberg}"

# The harness talks only to MinIO and a local catalog, but the AWS SDK still
# walks its default credential chain. An ambient AWS_PROFILE (especially an SSO
# profile with an expired session) makes the catalog client fail with
# "failed to refresh cached credentials". Pin static local credentials and drop
# any inherited profile so the harness is independent of the host's AWS setup.
unset AWS_PROFILE AWS_SESSION_TOKEN AWS_DEFAULT_PROFILE
export AWS_ACCESS_KEY_ID="${S3_KEY_ID:-minioadmin}"
export AWS_SECRET_ACCESS_KEY="${S3_SECRET:-minioadmin}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_DEFAULT_REGION="$AWS_REGION"
export AWS_EC2_METADATA_DISABLED=true

RP_BROKERS="${RP_BROKERS:-127.0.0.1:9092}"
SR_URL="${SR_URL:-http://127.0.0.1:8081}"
CATALOG="${ICEBERG_CATALOG_URL:-http://127.0.0.1:8181}"
SRC_TOPIC="${SRC_TOPIC:-acme.items.v1}"
DLQ_TOPIC="${DLQ_TOPIC:-acme.items.v1.dlq}"
export RP_BROKERS SR_URL SRC_TOPIC DLQ_TOPIC

# Default license location: alongside this script, then the repo root.
if [[ -z "${REDPANDA_LICENSE_FILEPATH:-}" ]]; then
  for cand in ./redpanda.license ../../redpanda.license; do
    [[ -f "$cand" ]] && { export REDPANDA_LICENSE_FILEPATH="$(cd "$(dirname "$cand")" && pwd)/redpanda.license"; break; }
  done
fi

say() { printf '\n\033[1m== %s\033[0m\n' "$1"; }
rpkq() { rpk "$@" -X brokers="$RP_BROKERS"; }

case "$MODE" in
  iceberg) OUT_RES=output-iceberg.yaml        ; GROUP=sink-append-$$ ;;
  upsert)  OUT_RES=output-iceberg-upsert.yaml ; GROUP=sink-upsert-$$ ;;
  badkey)   OUT_RES=output-iceberg-badkey.yaml  ; GROUP=sink-badkey-$$  ;;
  cow)      OUT_RES=output-iceberg-cow.yaml     ; GROUP=sink-cow-$$     ;;
  upsert-b1) OUT_RES=output-iceberg-upsert-b1.yaml ; GROUP=sink-b1-$$ ;;
  capture) OUT_RES=output-capture.yaml        ; GROUP=sink-capture-$$ ;;
  *) echo "unknown mode: $MODE (want iceberg|upsert|upsert-b1|cow|badkey|capture)" >&2; exit 2 ;;
esac
export CONSUMER_GROUP="$GROUP"

say "0. preflight"
for svc in "$RP_BROKERS kafka" "$SR_URL/subjects schema-registry" "$CATALOG/v1/config catalog"; do
  set -- $svc
  if [[ "$2" == "kafka" ]]; then
    rpkq cluster info >/dev/null 2>&1 && echo "  ok   kafka $RP_BROKERS" || { echo "  FAIL kafka unreachable. docker compose up -d" >&2; exit 1; }
  else
    curl -sf "$1" >/dev/null 2>&1 && echo "  ok   $2" || { echo "  FAIL $2 unreachable ($1)" >&2; exit 1; }
  fi
done
if [[ "$MODE" != "capture" ]]; then
  [[ -f "${REDPANDA_LICENSE_FILEPATH:-/nonexistent}" ]] \
    && echo "  ok   license file present (contents not shown)" \
    || { echo "  FAIL no license. Use './run.sh capture', or set REDPANDA_LICENSE_FILEPATH" >&2; exit 1; }
fi

say "1. reset topics and subject"
rpkq topic delete "$SRC_TOPIC" "$DLQ_TOPIC" >/dev/null 2>&1 || true
# Schema Registry needs a soft delete before a permanent one; going straight to
# permanent=true leaves the subject in place and the next register 409s.
curl -s -X DELETE "$SR_URL/subjects/${SRC_TOPIC}-value" >/dev/null 2>&1 || true
curl -s -X DELETE "$SR_URL/subjects/${SRC_TOPIC}-value?permanent=true" >/dev/null 2>&1 || true
rpkq topic create "$SRC_TOPIC" -p 3 >/dev/null
rpkq topic create "$DLQ_TOPIC" -p 1 >/dev/null
echo "  created $SRC_TOPIC (3 partitions) and $DLQ_TOPIC"

say "2. register Draft-07 JSON schema"
# Try the schema as authored. If the broker rejects it because it mis-scopes
# header properties named $schema / $id as keywords (fixed in 26.1.12+ /
# 25.3.16+), derive a registrable variant and use that instead. This keeps the
# harness working on any broker version, and prints which path it took.
python3 - "$SR_URL" "$SRC_TOPIC" "${SCHEMA_FILE:-schema/cdc-envelope.json}" <<'PY'
import json, subprocess, sys, urllib.request, urllib.error
sr, topic, schema_file = sys.argv[1], sys.argv[2], sys.argv[3]

def register(path):
    body = json.dumps({"schemaType": "JSON", "schema": open(path).read()}).encode()
    req = urllib.request.Request(
        f"{sr}/subjects/{topic}-value/versions", data=body,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    return json.load(urllib.request.urlopen(req))["id"]

try:
    print("  registered schema id", register(schema_file), "(as authored)")
except urllib.error.HTTPError as e:
    if e.code not in (422, 500):
        raise
    print(f"  broker rejected the schema as authored (HTTP {e.code});")
    print("  deriving a registrable variant, see schema/make-registrable.py")
    variant = "schema/cdc-envelope-registrable.json"
    subprocess.run([sys.executable, "schema/make-registrable.py", schema_file, variant], check=True)
    print("  registered schema id", register(variant), "(keyword-named properties removed)")
PY

say "3. seed source topic (Schema-Registry-encoded)"
rpk connect run seed.yaml 2>&1 | grep -Ei "error|fail" && echo "  (see errors above)" || true
echo "  produced: $(rpkq topic describe "$SRC_TOPIC" -p 2>/dev/null | awk 'NR>1{s+=$NF} END{print s+0}') records across $( rpkq topic describe "$SRC_TOPIC" -p 2>/dev/null | awk 'NR>1' | grep -c . ) partitions"

say "4. run the sink under test  [mode=$MODE, output=$OUT_RES]"
[[ "$MODE" == "capture" ]] && rm -f captured-rows.jsonl
set +e
timeout 75 rpk connect run \
  -r ../../shared/envelope.yaml \
  -r "$OUT_RES" \
  sink.yaml 2>&1 | grep -Ei "licen|error|fail|iceberg output ready" | head -12
set -e

say "5. verify"
MODE="$MODE" ./verify.sh
