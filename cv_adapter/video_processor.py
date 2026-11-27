"""Main Stage occupancy ESTIMATES from video (optional source).

  --mock            no video, no OpenCV: a smooth simulated crowd curve (default in Compose)
  --video FILE      prerecorded clip, OpenCV + pretrained YOLO (ultralytics), person class
                    only, counted inside a fixed region of interest (ROI). Needs:
                    pip install -r cv_adapter/requirements-yolo.txt

Every SAMPLE_SECONDS one occupancy_sample event is sent for zone STAGE_MAIN.
A detection count is a per-frame estimate of visible people in the ROI. It is NOT a
unique-person count, there is no tracking or identification, and it is not a certified
safety measure.
"""
from __future__ import annotations

import argparse
import logging
import math
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

from cv_adapter.event_sender import build_sender
from producer import jsonlog
from producer.config import ProducerConfig

log = logging.getLogger("eventguard.cv_adapter")
_stop = False


def mock_counts(rng: random.Random, sample_seconds: float, capacity: int = 1000):
    """Crowd builds to ~95% of the stage area, wobbles, then drains (40-minute cycle)."""
    t = 0.0
    while True:
        cycle = (t / 60.0) % 40.0
        level = 0.95 * math.sin(math.pi * cycle / 40.0) ** 0.6
        yield max(0, int(capacity * level + rng.gauss(0, 15)))
        t += sample_seconds


def yolo_counts(video: str, roi: tuple[float, float, float, float], sample_seconds: float, model_name: str):
    """Yields (frame_time_offset_s, people_in_roi) every sample_seconds of video time."""
    import cv2  # optional dependencies, only for real video
    from ultralytics import YOLO

    model = YOLO(model_name)
    cap = cv2.VideoCapture(video)
    if not cap.isOpened():
        raise SystemExit(f"cannot open video {video}")
    fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
    step = max(1, int(round(fps * sample_seconds)))
    frame_no = 0
    while True:
        ok, frame = cap.read()
        if not ok:
            break
        if frame_no % step == 0:
            h, w = frame.shape[:2]
            x1, y1, x2, y2 = int(roi[0] * w), int(roi[1] * h), int(roi[2] * w), int(roi[3] * h)
            result = model.predict(frame, classes=[0], conf=0.35, verbose=False)[0]  # class 0 = person
            n = 0
            for box in result.boxes.xyxy.tolist():
                cx, cy = (box[0] + box[2]) / 2, (box[1] + box[3]) / 2
                n += x1 <= cx <= x2 and y1 <= cy <= y2
            yield frame_no / fps, n
        frame_no += 1
    cap.release()


def main(argv=None) -> int:
    jsonlog.setup()
    ap = argparse.ArgumentParser(description="EventGuard Main Stage CV adapter")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--mock", action="store_true")
    mode.add_argument("--video")
    ap.add_argument("--roi", default=os.environ.get("CV_ROI", "0.1,0.3,0.9,1.0"),
                    help="x1,y1,x2,y2 as fractions of the frame")
    ap.add_argument("--sample-seconds", type=float, default=float(os.environ.get("CV_SAMPLE_SECONDS", "5")))
    ap.add_argument("--model", default=os.environ.get("CV_MODEL", "yolov8n.pt"))
    ap.add_argument("--duration", type=float, default=0, help="seconds to run in mock mode (0 = forever)")
    args = ap.parse_args(argv)

    cfg = ProducerConfig()
    cfg.producer_id = os.environ.get("PRODUCER_ID", "cv-adapter-01")
    if not cfg.s3_bucket:
        raise SystemExit("S3_BUCKET is required")
    sender = build_sender(cfg)
    metrics_sink = None
    if cfg.pg_dsn:
        from producer.producer import pg_metrics_sink
        metrics_sink = pg_metrics_sink(cfg.pg_dsn, job="cv_adapter")
    started = datetime.now(timezone.utc)
    run_id = f"{cfg.producer_id}@{started.isoformat(timespec='seconds')}"

    def stop(*_):
        global _stop
        _stop = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info({"msg": "cv_start", "mode": "mock" if args.mock else "yolo", "sample_seconds": args.sample_seconds,
              "note": "occupancy values are ESTIMATES, not unique-person counts"})
    t0 = time.monotonic()
    last_report = t0
    try:
        if args.mock:
            for count in mock_counts(random.Random(), args.sample_seconds):
                if _stop or (args.duration and time.monotonic() - t0 >= args.duration):
                    break
                sender.send(count)
                end = time.monotonic() + args.sample_seconds
                while not _stop and time.monotonic() < end:
                    sender.writer.tick()
                    time.sleep(0.2)
                if metrics_sink and time.monotonic() - last_report >= 30:
                    metrics_sink(run_id, started, datetime.now(timezone.utc), dict(sender.metrics), 0)
                    last_report = time.monotonic()
        else:
            roi = tuple(float(x) for x in args.roi.split(","))
            for offset, count in yolo_counts(args.video, roi, args.sample_seconds, args.model):
                if _stop:
                    break
                # replay the clip as if it were happening now: event time = start + video time
                sender.send(count, observed_at=started + timedelta(seconds=offset))
                sender.writer.tick()
                time.sleep(max(0.0, (t0 + offset) - time.monotonic()))
    finally:
        sender.writer.close()
        if metrics_sink:
            metrics_sink(run_id, started, datetime.now(timezone.utc), dict(sender.metrics), 0)
        log.info({"msg": "cv_stop", **dict(sender.metrics)})
    return 0


if __name__ == "__main__":
    sys.exit(main())
