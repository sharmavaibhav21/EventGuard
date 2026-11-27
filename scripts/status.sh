#!/usr/bin/env bash
# One-screen health view: containers, Kafka topics and lag, throughput, merge boundary, quality.
source "$(dirname "$0")/lib.sh"

info "containers"
"${DC[@]}" ps --format 'table {{.Service}}\t{{.State}}\t{{.Status}}'

info "kafka topics"
"${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe \
  --topic eventguard-events 2>/dev/null | head -1
"${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --describe \
  --entity-type topics --entity-name eventguard-events 2>/dev/null | grep -o 'retention.ms=[0-9]*' | head -1
echo -n "end offsets (events per partition): "
"${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
  --topic eventguard-events 2>/dev/null | tr '\n' ' '; echo

info "producer (last metrics line)"
"${DC[@]}" logs --no-log-prefix --tail 200 producer 2>/dev/null | grep producer_metrics | tail -1 || true

info "stream job (last progress: rows/s, kafka lag, watermark)"
"${DC[@]}" logs --no-log-prefix --tail 400 stream-job 2>/dev/null | grep stream_progress | tail -1 || true

info "pipeline status"
psql_q "SELECT 'boundary='||coalesce(merge_boundary::text,'none')||'  age_min='||coalesce(boundary_age_minutes::text,'-')||
        '  last_batch='||coalesce(last_batch_status,'none')||'  stream='||coalesce(stream_status,'none')||
        '  stream_heartbeat='||coalesce(stream_heartbeat::text,'-') FROM v_pipeline_status"
psql_q "SELECT 'speed rows='||(SELECT count(*) FROM speed_aggregates)||'  batch rows='||(SELECT count(*) FROM batch_aggregates)||
        '  merged rows='||(SELECT count(*) FROM v_aggregates_merged)||'  live alerts='||(SELECT count(*) FROM v_live_alerts)"

info "data quality"
psql_q "SELECT job, metric_name, metric_value FROM v_quality_summary
        WHERE metric_name IN ('generated','valid','invalid','injected_duplicate','injected_late','kafka_spooled',
                              's3_upload_failures','duplicates','late_beyond_watermark','received')
        ORDER BY job, metric_name"

info "disk"
df -h / | tail -1
"${DC[@]}" exec -T kafka du -sh /var/lib/kafka/data 2>/dev/null | sed 's/^/kafka data: /' || true
