# EventGuard: Runbook

Every command runs from the repository root on the EC2 host, unless it says "laptop".

## 1. Start / stop

| Task | Command |
|---|---|
| First start (creates `.env` with random secrets, then asks you to set `S3_BUCKET`) | `scripts/start.sh` |
| Start / rebuild | `scripts/start.sh` (runs `docker compose build` then `up -d`) |
| Stop, keep all data | `scripts/stop.sh` |
| Stop and wipe Kafka, Postgres, local-S3, checkpoints and spool (asks to confirm; S3 is untouched) | `scripts/stop.sh --wipe` |
| Restart one service | `docker compose restart stream-job` |
| Follow logs (one JSON line per log event) | `docker compose logs -f producer stream-job batch-scheduler` |

The first start takes about 2 minutes, mostly Superset initialising its metadata database. The first batch run happens `BATCH_FIRST_DELAY_SECONDS` (default 120 s) after `batch-scheduler` starts.

## 2. Health checks

```bash
scripts/status.sh        # containers, topic config, Kafka offsets, producer rate, stream lag, boundary, quality
scripts/smoke_test.sh    # 9 groups of pass/fail checks; exit code 0 only if all pass
docker compose ps        # health state of every container
```

Where to look:
- **Producer throughput:** the `producer_metrics` log line every 10 s (`measured_eps`, `kafka_delivered`, `s3_files_uploaded`, `kafka_spooled`, `s3_upload_failures`).
- **Stream lag, throughput and watermark:** the `stream_progress` log line every 30 s (`kafka_lag_max`, `input_rows_per_sec`, `watermark`, `late_rows_dropped`), also stored in `processing_runs.details`.
- **Batch:** the `batch_done` log line, or `SELECT * FROM processing_runs WHERE job='batch_job' ORDER BY started_at DESC LIMIT 5;`.

## 3. SSH tunnels (from your laptop)

Only Superset (8088) and SSH (22) are open in the security group, both limited to your IP `/32`. To reach everything else:

```bash
ssh -i labsuser.pem -N \
  -L 8088:localhost:8088 \
  -L 5432:localhost:5432 \
  -L 4040:localhost:4040 -L 4041:localhost:4041 \
  -L 29092:localhost:29092 \
  ubuntu@<EC2_PUBLIC_IP>
```

Then open `http://localhost:8088/superset/dashboard/eventguard/` (Superset), connect `psql -h localhost -U eventguard eventguard` (Postgres), and use `http://localhost:4040` for the stream Spark UI or `4041` for the batch Spark UI (only while a run is active). Kafka is at `localhost:29092`; the broker advertises `localhost:29092`, so clients work through the tunnel.

Learner Lab changes the public IP every time the lab restarts. Update your SSH command, and update the security-group rule if your own IP changed.

## 4. Trigger a batch run manually

```bash
docker compose exec batch-scheduler python -m scheduler.scheduler --once            # the scheduled range rule, now
docker compose exec batch-scheduler python -m scheduler.scheduler --once \
     --start 2026-11-27T10:00:00Z --end 2026-11-27T11:00:00Z                         # an explicit range (minute-aligned)
scripts/test_batch_rerun.sh                                                         # run twice, compare md5
```

## 5. Inject duplicates, late events and invalid events

A short extra producer burst runs alongside the normal producer (60 s at 20 events/s):

```bash
scripts/inject_events.sh duplicates   # 30% re-sent events (same event_id): counts must NOT inflate
scripts/inject_events.sh late         # 30% events 2.5-10 min old: speed drops them, batch counts them
scripts/inject_events.sh invalid      # 30% broken records -> eventguard-dlq -> rejected_events
```

Permanent rates for the main producer are set in `.env` (`DUPLICATE_RATE`, `LATE_EVENT_RATE`, `OUT_OF_ORDER_RATE`, `INVALID_RATE`, `EVENTS_PER_SECOND`), then applied with `docker compose up -d producer`.

What to check afterwards:

```sql
SELECT job, metric_name, metric_value FROM v_quality_summary ORDER BY 1, 2;
SELECT stage, reason_code, rejected FROM v_rejected_by_reason;
SELECT * FROM v_batch_speed_correction WHERE event_count_correction <> 0 ORDER BY window_start DESC LIMIT 10;
```

## 6. Restart recovery (checkpoint)

```bash
docker compose kill stream-job        # hard kill, no graceful shutdown
sleep 60                              # producer keeps writing to Kafka in the meantime
docker compose up -d stream-job       # resumes from data/checkpoints/{speed,quality}
docker compose logs -f stream-job     # first batches catch up (input rows > 0, kafka lag falls)
```

Expected: no gap in `speed_aggregates` for the minute of the outage, because the backlog is read from Kafka, and no inflated counts, because replays upsert. Windows older than the watermark at restart time get filled by the next batch run.

## 7. Move the merge boundary

The boundary moves only through a successful batch run. To move it on demand:

```bash
docker compose exec batch-scheduler python -m scheduler.scheduler --once
docker compose exec postgres psql -U eventguard -d eventguard -c "SELECT * FROM v_pipeline_status;"
```

To start serving from scratch (everything from speed until the next batch run):

```bash
docker compose exec postgres psql -U eventguard -d eventguard -c "DELETE FROM merge_boundary;"
```

## 8. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `producer` logs `s3 upload failed ... ExpiredToken` / `AccessDenied` | Learner Lab session keys expired, or the instance profile is missing | Paste fresh keys into `.env`, then `docker compose up -d producer cv-adapter batch-scheduler`. Spooled files upload by themselves |
| Batch `FAILED` with `NoAuthWithAWSException` | Same as above, for Spark S3A | Same as above |
| Containers can't use the instance profile | IMDSv2 hop limit 1 blocks containers | `aws ec2 modify-instance-metadata-options --instance-id <id> --http-put-response-hop-limit 2`, or use keys in `.env` |
| `kafka` unhealthy at start | Slow first start / disk full | `docker compose logs kafka`; `df -h`; it retries 18 times (3 min) |
| `stream-job` restarting in a loop | Postgres down, or an incompatible checkpoint after a code change to the query | Check `docker compose logs stream-job`. After changing the aggregation itself, stop the job, move `data/checkpoints/` aside, and start again (Kafka replays from earliest; upserts make that safe) |
| Dashboard empty | No data in the last 2 hours, or Superset still starting | `scripts/status.sh`; wait for `dashboard ready` in `docker compose logs superset` |
| `dashboard bootstrap failed` in the Superset log | API change or the database was not ready | `docker compose restart superset` (the bootstrap is idempotent) |
| `v_batch_speed_correction` large and negative | Events in Kafka missing from S3 (S3 outage not yet recovered) | Check the `s3_upload_failures` metric and `data/spool/*/s3/ready`; fix credentials |
| Disk filling | Kafka retention at a high rate | `scripts/status.sh` shows Kafka size; see the capacity plan in ARCHITECTURE_DESIGN §8 |
| `Placeholders left in .env` | `CHANGE-ME` values left | Edit `.env` |

## 9. Fresh EC2 reproduction

1. Learner Lab → Start Lab → AWS console. Launch an EC2 instance: **Ubuntu Server 24.04 LTS**, **t3.xlarge**, **40 GB gp3**, key pair `vockey`, IAM instance profile **LabInstanceProfile** (Advanced details; also set *Metadata response hop limit* = 2). Security group: inbound **22 from My IP** and **8088 from My IP** only.
2. Create the bucket (globally unique): `aws s3 mb s3://eventguard-raw-<yourname>-<random> --region us-east-1` (CloudShell or your laptop).
3. `ssh -i labsuser.pem ubuntu@<ip>`, then `git clone <your repo> EventGuard && cd EventGuard`.
4. `bash scripts/bootstrap_ec2.sh`, then log out and back in.
5. `scripts/start.sh` (creates `.env`). Set `S3_BUCKET` in `.env`, and leave the AWS keys empty when using LabInstanceProfile. Run `scripts/start.sh` again.
6. Wait about 3 minutes, then run `scripts/smoke_test.sh`. The first batch runs after 2 minutes; set `BATCH_INTERVAL_SECONDS=300`, `BATCH_ALIGN_MINUTES=5`, `BATCH_SAFETY_LAG_SECONDS=120`, `BATCH_LOOKBACK_MINUTES=30` for demos.
7. Open the tunnel (section 3), then the dashboard.

## 10. Save Learner Lab credits

- `scripts/stop.sh`, then **stop** the EC2 instance (not terminate) whenever you are not working. Learner Lab stops it anyway when the session ends.
- After grading: `scripts/stop.sh --wipe`, `aws s3 rm s3://<bucket> --recursive && aws s3 rb s3://<bucket>`, then terminate the instance and delete the volume.
- At 50 events/s the raw archive grows by about 1.6 GB per day, so delete old `dt=` prefixes if needed (`aws s3 rm s3://<bucket>/raw/events/dt=2026-11-20 --recursive`). Batch can only recompute what is still there.
