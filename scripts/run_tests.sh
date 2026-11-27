#!/usr/bin/env bash
# Run the full pytest suite inside the Spark image against the Compose Postgres
# (each test uses its own throw-away schema). Extra args go to pytest.
source "$(dirname "$0")/lib.sh"
"${DC[@]}" build stream-job        # the Spark image the tests run in
"${DC[@]}" up -d postgres
"${DC[@]}" --profile test run --rm tests pytest "$@"
