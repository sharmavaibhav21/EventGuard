#!/bin/bash
# Prepare Superset's metadata DB, create the admin user, start the web server,
# then create/refresh the EventGuard dashboard through the REST API.
set -euo pipefail

superset db upgrade
superset fab create-admin --username "$SUPERSET_ADMIN_USER" --firstname EventGuard --lastname Admin \
    --email admin@eventguard.invalid --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init

gunicorn --bind 0.0.0.0:8088 --workers 2 --worker-class gthread --threads 4 --timeout 120 \
    --access-logfile - "superset.app:create_app()" &
SERVER_PID=$!

python /app/eventguard/bootstrap_dashboard.py || echo '{"msg": "dashboard bootstrap failed, see error above"}'
wait "$SERVER_PID"
