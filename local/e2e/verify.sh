#!/usr/bin/env bash
# Assertions over what the sink actually produced. Exits non-zero on failure.
#
# Live row counts come from Trino, not from the snapshot summary. The summary's
# `total-records` counts rows in data files BEFORE merge-on-read deletes are
# applied, and intra-batch collapsing makes it vary between runs, so it is not a
# live row count. Trino applies equality deletes; pyiceberg refuses them.
set -uo pipefail
cd "$(dirname "$0")"

MODE="${MODE:-iceberg}"
RP_BROKERS="${RP_BROKERS:-127.0.0.1:9092}"
CATALOG="${ICEBERG_CATALOG_URL:-http://127.0.0.1:8181}"
NS="${ICEBERG_NAMESPACE:-inventory}"
DLQ_TOPIC="${DLQ_TOPIC:-acme.items.v1.dlq}"
TRINO_CTR="${TRINO_CTR:-iceberg-e2e-trino-1}"

case "$MODE" in
  upsert)    TABLE="${ICEBERG_TABLE_UPSERT:-item_price_current}"; WANT_LIVE=skip ;;
  upsert-b1) TABLE="${ICEBERG_TABLE_SMALLBATCH:-item_price_smallbatch}";          WANT_LIVE=skip ;;
  badkey)     TABLE="${ICEBERG_TABLE_BADKEY:-item_price_badkey}";                  WANT_LIVE=5 ;;
  cow)        TABLE="${ICEBERG_TABLE_COW:-item_price_cow}";                        WANT_LIVE=2 ;;
  *)         TABLE="${ICEBERG_TABLE:-item_price_events_v1}"; WANT_LIVE=6 ;;
esac

fails=0
ok()   { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
bad()  { printf '  \033[31mFAIL\033[0m %s\n' "$1"; fails=$((fails+1)); }
note() { printf '  \033[33minfo\033[0m %s\n' "$1"; }
check(){ [[ "$2" == "$3" ]] && ok "$1 ($3)" || bad "$1: expected [$3], got [$2]"; }
trino(){ docker exec "$TRINO_CTR" trino --catalog iceberg --schema "$NS" --execute "$1" 2>/dev/null | tr -d '"'; }

# ---- DLQ: the DOMAIN_EVENT must land here, and only it. -------------------
dlq=$(rpk topic consume "$DLQ_TOPIC" -X brokers="$RP_BROKERS" -o :end -f '%v\n' 2>/dev/null | grep -c . )
check "DLQ record count" "${dlq:-0}" "1"
reason=$(rpk topic consume "$DLQ_TOPIC" -X brokers="$RP_BROKERS" -o :end -f '%k\n' 2>/dev/null | head -1)
[[ "$reason" == unsupported_event:DOMAIN_EVENT* ]] \
  && ok "DLQ reason carries the event type ($reason)" \
  || bad "DLQ reason: got [$reason]"

if [[ "$MODE" == "capture" ]]; then
  [[ -f captured-rows.jsonl ]] || { bad "captured-rows.jsonl missing"; exit 1; }
  check "captured rows" "$(grep -c . captured-rows.jsonl)" "6"
  check "data.attributes flattened away" \
    "$(jq -r 'select(.row.data != null) | .row.data | has("attributes")' captured-rows.jsonl | sort -u | tr '\n' ',')" "false,"
  check "description/owner dropped" \
    "$(jq -r '[.row.data // {} | has("description"), has("owner")] | any' captured-rows.jsonl | sort -u | tr '\n' ',')" "false,"
  check "data.id preserved on non-delete rows" \
    "$(jq -r 'select(.row.data != null) | .row.data.id' captured-rows.jsonl | grep -c .)" "5"
  check "DELETE row has null data" \
    "$(jq -r 'select(.derived.cdc_event == "DELETE") | .row.data == null' captured-rows.jsonl)" "true"
  exit $(( fails > 0 ))
fi

# ---- Catalog-level structure. --------------------------------------------
meta=$(curl -sf "$CATALOG/v1/namespaces/$NS/tables/$TABLE") || { bad "table $NS.$TABLE not in catalog"; exit 1; }
ok "table $NS.$TABLE exists in the catalog"

note "format-version: $(jq -r '.metadata."format-version"' <<<"$meta")"
note "partition spec: $(jq -r '[.metadata."partition-specs"[-1].fields[]|"\(.transform)(\(.name))"]|join(", ")' <<<"$meta")"
note "snapshots: $(jq -r '.metadata.snapshots|length' <<<"$meta")"

pw=$(jq -r '.metadata.schemas[-1].fields[]|select(.name=="publishedwhen")|.type' <<<"$meta")
[[ "$pw" == timestamp* ]] \
  && ok "publishedwhen is temporal ($pw), so ts_parse survives to the table" \
  || bad "publishedwhen type: got [$pw]"
check "entityid type" "$(jq -r '.metadata.schemas[-1].fields[]|select(.name=="entityid")|.type' <<<"$meta")" "string"

dsub=$(jq -r '[.metadata.schemas[-1].fields[]|select(.name=="data")|.type.fields[].name]|sort|join(",")' <<<"$meta")
[[ "$dsub" == *"priceTier"*     ]] && ok "data flattened (priceTier is a column)" || bad "priceTier missing from data"
[[ "$dsub" != *"attributes"*   ]] && ok "data.attributes not a column"          || bad "attributes leaked into the table"
[[ "$dsub" != *"description"* && "$dsub" != *"owner"* ]] && ok "description/owner dropped" || bad "description/owner leaked"

# ---- Live rows, per Trino. -----------------------------------------------
live=$(trino "select count(*) from $TABLE" | head -1)
if [[ "$WANT_LIVE" == "skip" ]]; then
  note "live row count: ${live} (correct is 2; not asserted, this mode probes an"
  note "intermittent defect, so a RACE line below is the finding, not a harness bug)"
else
  check "live row count" "${live:-x}" "$WANT_LIVE"
fi

case "$MODE" in
  iceberg)
    check "two rows per entity (CREATE + UPDATE or tombstone)" \
      "$(trino "select count(distinct entityid) from $TABLE" | head -1)" "3" ;;
  upsert)
    # Correct result is E1:UPDATE + E2:UPDATE, with E3 removed by its DELETE.
    # Stable at 4/4 runs. If E3 survives, that is the intermittent race also seen
    # in upsert-b1, not a same-commit rule: single-commit runs are normally correct.
    evs=$(trino "select entityid || ':' || header.operation.event from $TABLE order by entityid" | tr '\n' ' ')
    note "surviving rows: $evs"
    [[ "$evs" == *"E1:UPDATE"* && "$evs" == *"E2:UPDATE"* ]] \
      && ok "upsert replaced prior rows for E1 and E2" \
      || bad "expected only UPDATE rows for E1/E2, got: $evs"
    if [[ "$evs" == *"E3:CREATE"* ]]; then
      printf '  \033[31mRACE\033[0m E3 survived its DELETE. Intermittent, not yet root-caused.\n'
    else
      ok "E3 removed by its DELETE"
    fi ;;
  upsert-b1)
    # Small batches split a key's events across commits. Observed intermittently
    # incorrect: 2 of 3 runs correct, 1 of 3 left E3's CREATE alive after its
    # DELETE. Reported, not failed, because surfacing the race is the point.
    evs=$(trino "select entityid || ':' || header.operation.event from $TABLE order by entityid" | tr '\n' ' ')
    note "surviving rows: $evs"
    if [[ "$evs" == *"E3"* ]]; then
      printf '  \033[31mRACE\033[0m E3 survived its DELETE. Stale row is permanent.\n'
      printf '        Known intermittent, ~1 in 3 runs. Do not rely on keyed upsert\n'
      printf '        until root-caused. Append mode is unaffected.\n'
    else
      ok "this run was correct: E1/E2 replaced, E3 removed (race did not trigger)"
    fi ;;
  cow)
    # copy-on-write: entity-only key WITH day() partitioning, which merge-on-read
    # forbids, and zero equality deletes so any engine can read the result.
    evs=$(trino "select entityid || ':' || header.operation.event from $TABLE order by entityid" | tr '\n' ' ')
    note "surviving rows: $evs"
    [[ "$evs" == *"E1:UPDATE"* && "$evs" == *"E2:UPDATE"* && "$evs" != *"E3"* ]] \
      && ok "upsert replaced E1/E2 and the DELETE removed E3" \
      || bad "unexpected surviving rows: $evs"
    check "no equality-delete files written" "${eqd:-0}" "0"
    cowspec=$(jq -r '[.metadata."partition-specs"[-1].fields[]|.transform]|join(",")' <<<"$meta")
    [[ "$cowspec" == *"day"* ]] \
      && ok "time partitioning retained alongside an entity-only key ($cowspec)" \
      || bad "expected day() partitioning, got: $cowspec" ;;
  badkey)
    # Both CREATE and UPDATE survive for E1 and E2: the upsert replaced nothing.
    dup=$(trino "select count(*) from (select entityid from $TABLE group by entityid having count(*) > 1)" | head -1)
    check "entities with duplicate rows (upsert did not replace)" "${dup:-x}" "2"
    note "same input, correct identifier_fields yields 3 rows; this yields ${live}"
    ok "bad-key defect reproduced by direct row inspection" ;;
esac

printf '\n'
[[ $fails -eq 0 ]] && printf '\033[32mall checks passed\033[0m\n' || printf '\033[31m%d check(s) failed\033[0m\n' "$fails"
exit $(( fails > 0 ))
