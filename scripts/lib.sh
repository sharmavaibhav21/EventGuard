#!/usr/bin/env bash
# Shared helpers for EventGuard scripts. Source it; don't run it.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DC=(docker compose)

# read one value from .env without executing the file
env_get() { grep -E "^$1=" .env 2>/dev/null | tail -1 | cut -d= -f2- ; }

psql_q() {  # run SQL as the owner role inside the postgres container
  "${DC[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -U "$(env_get POSTGRES_USER)" \
    -d "$(env_get POSTGRES_DB)" -At -F ' | ' -c "$1"
}

ok()   { printf '\033[32mPASS\033[0m %s\n' "$*"; }
bad()  { printf '\033[31mFAIL\033[0m %s\n' "$*"; FAILED=1; }
info() { printf -- '---- %s\n' "$*"; }
