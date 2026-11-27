"""Batch scheduler: runs jobs/batch_job.py every BATCH_INTERVAL_SECONDS (default hourly).

A plain loop in its own container instead of Airflow: one job, one schedule, nothing else
to operate. Runs are serial (never two at once from here) and batch writes also take a
Postgres advisory lock, so a manual run at the same time is safe.

  python -m scheduler.scheduler                      # loop forever (container default)
  python -m scheduler.scheduler --once               # one run now (on demand)
  python -m scheduler.scheduler --once --start 2026-11-27T10:00:00Z --end 2026-11-27T11:00:00Z
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import subprocess
import sys
import time

from producer import jsonlog

log = logging.getLogger("eventguard.scheduler")

INTERVAL = int(os.environ.get("BATCH_INTERVAL_SECONDS", "3600"))
FIRST_DELAY = int(os.environ.get("BATCH_FIRST_DELAY_SECONDS", "120"))
RETRY_DELAY = int(os.environ.get("BATCH_RETRY_SECONDS", "60"))
DRIVER_MEMORY = os.environ.get("BATCH_DRIVER_MEMORY", "1536m")
JOB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "jobs", "batch_job.py")

_stop = False


def run_batch(extra_args=()) -> int:
    cmd = ["spark-submit", "--master", "local[2]", "--driver-memory", DRIVER_MEMORY,
           "--conf", "spark.ui.port=4040", JOB, *extra_args]
    t0 = time.monotonic()
    log.info({"msg": "batch_start", "cmd": " ".join(cmd)})
    code = subprocess.call(cmd)
    log.info({"msg": "batch_end", "exit_code": code, "duration_s": round(time.monotonic() - t0, 1)})
    return code


def _sleep(seconds: float) -> None:
    end = time.monotonic() + seconds
    while not _stop and time.monotonic() < end:
        time.sleep(min(1.0, end - time.monotonic()))


def main(argv=None) -> int:
    jsonlog.setup()
    ap = argparse.ArgumentParser(description="EventGuard batch scheduler")
    ap.add_argument("--once", action="store_true", help="run the batch job once and exit")
    ap.add_argument("--start")
    ap.add_argument("--end")
    args = ap.parse_args(argv)

    if args.once:
        extra = ["--start", args.start, "--end", args.end] if args.start else []
        return run_batch(extra)

    def stop(*_):
        global _stop
        _stop = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info({"msg": "scheduler_start", "interval_s": INTERVAL, "first_delay_s": FIRST_DELAY})
    _sleep(FIRST_DELAY)
    while not _stop:
        started = time.monotonic()
        code = run_batch()  # a failed run is recorded in processing_runs; the boundary does not move
        wait = INTERVAL if code == 0 else min(RETRY_DELAY, INTERVAL)  # retry failures soon
        _sleep(max(0.0, wait - (time.monotonic() - started)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
