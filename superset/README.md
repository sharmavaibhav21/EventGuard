# Superset (BI layer)

- Image: `apache/superset:4.0.2` plus `psycopg2-binary`. Settings live in `superset_config.py`; every secret comes from `.env`.
- Superset keeps its own metadata in the Postgres database `superset` (role `superset`).
- The EventGuard data connection uses the role **`bi_reader`**, which is read-only and can `SELECT` only the `v_*` views.
- `entrypoint.sh` upgrades the metadata DB, creates the admin user (`SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD`),
  starts gunicorn, then runs `bootstrap_dashboard.py`. That script rebuilds the **EventGuard** dashboard
  (slug `eventguard`, 10 charts prefixed `EG ·`, refresh every 10 s) through the REST API. Edit that file, not the UI, to change the dashboard.
- `scripts/export_dashboard.sh` exports the dashboard, charts and datasets to `superset/export/eventguard_dashboard.zip`
  (Superset's import/export format). Import it with *Dashboards → Import* or `superset import-dashboards -p <zip>`.

Dashboard URL: `http://<host>:8088/superset/dashboard/eventguard/`
