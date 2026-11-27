#!/usr/bin/env bash
# Demo helper: run a short extra producer burst with heavy duplicates / late events
# (in addition to the normal producer). Same contract, same Kafka + S3 dual write.
#   scripts/inject_events.sh duplicates   # 60 s, 30% duplicates
#   scripts/inject_events.sh late         # 60 s, 30% events older than the watermark
#   scripts/inject_events.sh invalid      # 60 s, 30% invalid records -> dead-letter
source "$(dirname "$0")/lib.sh"
dup=0; late=0; inv=0
case "${1:-}" in
  duplicates) dup=0.3 ;; late) late=0.3 ;; invalid) inv=0.3 ;;
  *) echo "usage: $0 duplicates|late|invalid" >&2; exit 2 ;;
esac
"${DC[@]}" run --rm --no-deps \
  -e PRODUCER_ID="inject-$1" -e SPOOL_DIR="/data/spool/inject-$1" -e EVENTS_PER_SECOND=20 \
  -e DURATION_SECONDS="${DURATION:-60}" -e DUPLICATE_RATE=$dup -e LATE_EVENT_RATE=$late \
  -e OUT_OF_ORDER_RATE=0 -e INVALID_RATE=$inv -e S3_FLUSH_SECONDS=10 \
  producer 2>&1 | grep -E 'producer_closed' | tail -1
