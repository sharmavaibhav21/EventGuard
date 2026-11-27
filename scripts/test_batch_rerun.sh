#!/usr/bin/env bash
# Batch idempotency on the live stack: run the batch job twice over the same range and
# compare a checksum of batch_aggregates for that range.
#   scripts/test_batch_rerun.sh                         # last 30 complete minutes (5-min aligned)
#   scripts/test_batch_rerun.sh 2026-11-27T10:00:00Z 2026-11-27T11:00:00Z
source "$(dirname "$0")/lib.sh"
FAILED=0
if [[ $# -eq 2 ]]; then START="$1"; END="$2"; else
  now=$(date -u +%s); end=$(( (now - 360) / 300 * 300 ))
  START=$(date -u -d "@$((end - 1800))" +%Y-%m-%dT%H:%M:00Z); END=$(date -u -d "@$end" +%Y-%m-%dT%H:%M:00Z)
fi
SUM="SELECT count(*) || ' rows, ' || coalesce(sum(event_count),0) || ' events, md5=' ||
            coalesce(md5(string_agg(t::text, '|' ORDER BY window_start, zone_id, source_type)), '-')
     FROM batch_aggregates t WHERE window_start >= '$START' AND window_start < '$END'"

run() { "${DC[@]}" exec -T batch-scheduler python -m scheduler.scheduler --once --start "$START" --end "$END" \
        2>&1 | grep -E '"batch_done"|"batch_failed"|batch_end' | tail -2; }

info "range [$START, $END)"
info "run 1"; run; h1=$(psql_q "$SUM"); echo "$h1"
info "run 2"; run; h2=$(psql_q "$SUM"); echo "$h2"
[[ "$h1" == "$h2" && "$h1" != 0* ]] && ok "identical batch_aggregates after rerun" || bad "results differ or empty"
psql_q "SELECT run_id, status, rows_in, rows_duplicate, rows_out FROM processing_runs
        WHERE job='batch_job' ORDER BY started_at DESC LIMIT 2"
(( FAILED == 0 ))
