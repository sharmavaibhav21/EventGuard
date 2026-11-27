#!/usr/bin/env bash
# End-to-end checks against the running stack. Exit code 0 only if every check passes.
source "$(dirname "$0")/lib.sh"
FAILED=0

info "1. containers"
for s in kafka postgres producer stream-job batch-scheduler superset; do
  state="$("${DC[@]}" ps --format '{{.State}}' "$s" 2>/dev/null || true)"
  [[ "$state" == "running" ]] && ok "$s running" || bad "$s is '$state'"
done

info "2. kafka topics"
desc="$("${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic eventguard-events)"
grep -q "PartitionCount: 3" <<<"$desc" && ok "eventguard-events has 3 partitions" || bad "partition count: $desc"
grep -q "retention.ms=604800000" <<<"$desc" && ok "retention.ms=604800000 (7 days)" || bad "retention not 7 days"
"${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list | grep -x eventguard-dlq >/dev/null \
  && ok "dead-letter topic eventguard-dlq exists" || bad "eventguard-dlq missing"

info "3. ingest rate (Kafka end offsets over 20 s)"
offsets() { "${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
            --topic eventguard-events | awk -F: '{s+=$3} END {print s+0}'; }
o1=$(offsets); sleep 20; o2=$(offsets)
rate=$(( (o2 - o1) / 20 ))
(( rate >= 45 )) && ok "~${rate} events/s into Kafka (target 50)" || bad "only ${rate} events/s into Kafka"

info "4. S3 raw archive layout"
s3out="$("${DC[@]}" exec -T producer python - <<'PY'
import os, re, boto3
s3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT_URL") or None, region_name=os.environ["AWS_REGION"])
pre = os.environ["S3_PREFIX"].strip("/") + "/"
keys, token = [], None
while True:
    kw = dict(Bucket=os.environ["S3_BUCKET"], Prefix=pre, MaxKeys=1000)
    if token: kw["ContinuationToken"] = token
    r = s3.list_objects_v2(**kw)
    keys += [(o["Key"], o["Size"]) for o in r.get("Contents", [])]
    if not r.get("IsTruncated"): break
    token = r["NextContinuationToken"]
pat = re.compile(re.escape(pre) + r"dt=\d{4}-\d{2}-\d{2}/hr=\d{2}/part-[\w.-]+\.jsonl$")
bad = [k for k, _ in keys if not pat.match(k)]
avg = sum(s for _, s in keys) / len(keys) if keys else 0
print(f"{len(keys)} {len(bad)} {int(avg)} {keys[-1][0] if keys else '-'}")
PY
)"
read -r n_obj n_bad avg_size last_key <<<"$s3out"
(( n_obj > 0 )) && ok "$n_obj objects in S3, e.g. $last_key" || bad "no objects in S3 yet (files flush every S3_FLUSH_SECONDS)"
(( n_bad == 0 )) && ok "all keys follow dt=YYYY-MM-DD/hr=HH/part-*.jsonl" || bad "$n_bad keys break the layout"
(( avg_size > 10000 )) && ok "average object ${avg_size} bytes (batched, not one file per event)" || bad "objects tiny: ${avg_size} bytes"

info "5. speed layer"
n=$(psql_q "SELECT count(*) FROM speed_aggregates WHERE updated_at > now() - interval '2 minutes'")
(( n > 0 )) && ok "$n speed windows updated in the last 2 minutes" || bad "speed layer not writing"

info "6. serving view correctness"
d=$(psql_q "SELECT count(*) - count(DISTINCT (window_start, venue_id, zone_id, source_type)) FROM v_aggregates_merged")
[[ "$d" == "0" ]] && ok "every window appears once in v_aggregates_merged" || bad "$d windows appear twice"
b=$(psql_q "SELECT coalesce(boundary::text,'') FROM merge_boundary")
if [[ -n "$b" ]]; then
  wrong=$(psql_q "SELECT count(*) FROM v_aggregates_merged m, merge_boundary b
                  WHERE (m.layer='batch' AND m.window_end > b.boundary)
                     OR (m.layer='speed' AND m.window_start < b.boundary AND m.window_end > b.coverage_start)")
  [[ "$wrong" == "0" ]] && ok "batch rows only up to boundary $b, speed only after" || bad "$wrong rows on the wrong side"
else
  info "no batch run yet: everything served from speed (expected before the first batch)"
fi

info "7. data quality"
r=$(psql_q "SELECT count(*) FROM rejected_events")
(( r > 0 )) && ok "$r rejected events recorded with reason codes" || bad "no rejected events (INVALID_RATE=0?)"
q=$(psql_q "SELECT count(*) FROM quality_metrics WHERE job='speed'")
(( q > 0 )) && ok "$q speed quality metric rows" || bad "no speed quality metrics"

info "8. security of the BI role"
if "${DC[@]}" exec -T -e PGPASSWORD="$(env_get BI_READER_PASSWORD)" postgres \
     psql -h localhost -U bi_reader -d "$(env_get POSTGRES_DB)" -c "SELECT 1 FROM speed_aggregates LIMIT 1" >/dev/null 2>&1; then
  bad "bi_reader can read base tables"
else
  ok "bi_reader cannot read base tables"
fi
"${DC[@]}" exec -T -e PGPASSWORD="$(env_get BI_READER_PASSWORD)" postgres \
  psql -h localhost -U bi_reader -d "$(env_get POSTGRES_DB)" -c "SELECT count(*) FROM v_aggregates_merged" >/dev/null 2>&1 \
  && ok "bi_reader can read the merged view" || bad "bi_reader cannot read v_aggregates_merged"

info "9. superset"
"${DC[@]}" exec -T superset curl -fsS http://localhost:8088/health >/dev/null && ok "superset healthy" || bad "superset not healthy"
"${DC[@]}" logs --no-log-prefix superset 2>/dev/null | grep '"dashboard ready"' >/dev/null \
  && ok "dashboard bootstrapped" || bad "dashboard bootstrap message not found in superset logs"

echo
(( FAILED == 0 )) && echo "SMOKE TEST PASSED" || { echo "SMOKE TEST FAILED"; exit 1; }
