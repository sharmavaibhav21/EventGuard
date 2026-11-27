#!/usr/bin/env bash
# Build and start EventGuard. On first run it creates .env with random secrets and stops
# so you can set S3_BUCKET (and AWS credentials if not using the instance profile).
source "$(dirname "$0")/lib.sh"

if [[ ! -f .env ]]; then
  cp .env.example .env
  for k in POSTGRES_PASSWORD SUPERSET_DB_PASSWORD BI_READER_PASSWORD SUPERSET_SECRET_KEY \
           SUPERSET_ADMIN_PASSWORD LOCAL_S3_SECRET_KEY; do
    sed -i "s|^$k=.*|$k=$(openssl rand -hex 20)|" .env
  done
  chmod 600 .env
  echo "Created .env with random secrets (chmod 600)."
  echo "Edit S3_BUCKET (and AWS keys if needed) in .env, then run scripts/start.sh again."
  exit 0
fi
if grep -qE '^(S3_BUCKET=.*CHANGE-ME|[A-Z_]*PASSWORD=CHANGE-ME|SUPERSET_SECRET_KEY=CHANGE-ME)' .env; then
  echo "Placeholders left in .env (CHANGE-ME). Fix them first." >&2; exit 1
fi

mkdir -p data/checkpoints data/spool
"${DC[@]}" build
"${DC[@]}" up -d
echo
"${DC[@]}" ps
echo
echo "Superset: http://<host>:$(env_get SUPERSET_HOST_PORT || echo 8088)/superset/dashboard/eventguard/  (user: $(env_get SUPERSET_ADMIN_USER))"
echo "Admin password is SUPERSET_ADMIN_PASSWORD in .env. First start takes ~2 minutes."
