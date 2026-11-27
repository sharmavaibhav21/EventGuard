"""Superset settings for EventGuard. Secrets come from the environment (.env), never Git."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]  # Superset's own metadata DB (Postgres)

ROW_LIMIT = 10000
SUPERSET_WEBSERVER_TIMEOUT = 60
WTF_CSRF_ENABLED = True
SESSION_COOKIE_SAMESITE = "Lax"
SESSION_COOKIE_HTTPONLY = True
PREVENT_UNSAFE_DB_CONNECTIONS = True
# Dashboards may auto-refresh as often as every 10 seconds.
SUPERSET_DASHBOARD_PERIODICAL_REFRESH_LIMIT = 0
