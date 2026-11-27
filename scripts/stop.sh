#!/usr/bin/env bash
# Stop EventGuard. Data (Kafka, Postgres, checkpoints, spool) is kept.
#   scripts/stop.sh            stop containers
#   scripts/stop.sh --wipe     also delete ALL volumes, checkpoints and spool (fresh start)
source "$(dirname "$0")/lib.sh"
"${DC[@]}" --profile local-s3 --profile cv --profile test down --remove-orphans
if [[ "${1:-}" == "--wipe" ]]; then
  read -r -p "Delete Kafka, Postgres, local-S3 volumes, checkpoints and spool? [y/N] " a
  [[ "$a" == "y" ]] || exit 0
  "${DC[@]}" --profile local-s3 --profile cv down -v
  find data/checkpoints data/spool -mindepth 1 ! -name .gitkeep -exec rm -rf {} +
  echo "Wiped. (S3 bucket contents are NOT deleted.)"
fi
