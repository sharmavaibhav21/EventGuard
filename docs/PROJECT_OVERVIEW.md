# EventGuard: Project Overview

## Elevator pitch
EventGuard is a data platform for a large venue such as a stadium, concert or festival. It turns a constant stream of sensor readings from gates, food courts, car parks and a stage camera into two things: a live picture for the operations team, updated every few seconds, and exact, corrected history for analysts. It is a student data-engineering project, and **all of its data is simulated**.

## The problem
On event day, the people running a venue need answers quickly: is Gate A getting a rush, is the food-court queue getting too long, is the north car park almost full? They need those answers within seconds, so they can open another gate or redirect cars.

Afterwards, analysts and safety officers need numbers they can trust: how many people actually came in between 18:00 and 19:00, and when did the queues peak? Live numbers are fast but can miss readings that arrive late, for example from a sensor that lost its connection for a few minutes. Historical numbers can be exact, but only after the fact.

## Who uses it
- **Operations manager:** watches the live dashboard and reacts to alerts.
- **Safety officer:** watches occupancy against capacity, and the alerts at 90% (stage, venue) and 95% (parking).
- **Analyst:** uses the corrected history for reports and planning.

## The data sources (all simulated)
| Source | What it sends |
|---|---|
| Entry gates (A, B) | How many people passed each turnstile, in or out. Arrivals rise before the show starts and exits rise after it ends. |
| Food courts (1, 2) | Orders, plus regular samples of queue length and estimated wait time. Queues peak at the intermission. |
| Car parks (North 2,000 spaces, South 1,500) | Cars in and out, plus regular counts of cars parked. A full car park cannot take more cars. |
| Main Stage camera (optional) | An *estimate* of how many people are visible in the stage area, from video. By default this runs in a simulated "mock" mode; a real pretrained YOLO person detector can be switched on. It never identifies or tracks anyone. |

Every reading follows one agreed format (the *data contract*). Readings that break the contract, such as negative counts, unknown zones or broken timestamps, are not thrown away. They are stored with a reason so they can be counted and investigated.

## What the dashboard shows
- **Live occupancy by zone:** people in the venue (from gate counts), the stage estimate, and cars per car park.
- **Entries vs exits per minute** at the gates.
- **Food-court queue length and wait time** over time.
- **Parking utilisation** as a percentage of capacity.
- **Active alerts** from the last 15 minutes (stage or venue above 90%, parking above 95%, wait above 10 minutes).
- **Batch vs speed correction:** how much the exact history changed the live numbers.
- **Pipeline status and data quality:** last batch run, how fresh the data is, and counts of duplicates, late and rejected readings.

The dashboard refreshes every 10 seconds and says on screen that the data is simulated.

## Example scenarios
- **Gate rush:** ten minutes before the show, gate entries spike. The occupancy line climbs, and once it passes 90% of the venue's capacity an `OCCUPANCY_HIGH` alert appears.
- **Food-court queue:** at the intermission, queue length and wait time rise. When the average wait passes 600 s, a `QUEUE_WAIT_HIGH` alert appears for that food court.
- **Parking full:** during arrival the north car park fills. At 95% a `PARKING_NEAR_FULL` alert shows, and at 100% the simulator stops letting cars in.
- **Late sensor data:** a sensor reconnects and sends readings that are 5 minutes old. The live layer has already closed those minutes, so it shows slightly too few. The next batch run counts them, and the dashboard switches to the corrected numbers.

## Why the Lambda architecture
Each reading is sent two ways at once:
1. Into a **stream** (Apache Kafka), processed continuously by the **speed layer**, which gives answers within seconds.
2. Into a permanent **archive** (Amazon S3), processed every hour by the **batch layer**, which recalculates exact results, including late readings.

A single database view combines the two. Exact batch results are used up to a recorded point in time (the *merge boundary*), and live results fill in everything after it. No minute is counted twice and none is left out. This gives operations speed and gives analysts accuracy.

## Scope and non-goals
In scope: ingestion with a strict contract; duplicate, late and invalid data handling; dual writing to Kafka and S3; stream and batch processing with Apache Spark; a PostgreSQL serving layer; an Apache Superset dashboard; tests; one-command deployment on a single AWS EC2 machine.

Not in scope:
- Real sensors or real people's data.
- Identifying, tracking or uniquely counting people. Camera values are estimates.
- Certified safety or evacuation advice. Thresholds are illustrative.
- High availability or multi-server clusters.
- Training custom computer-vision models.
- A custom-built website (Superset is the user interface).

## Success criteria
- At least 50 readings per second by default, and configurable.
- Every valid reading reaches both Kafka and S3. Nothing is lost silently when one of them is down.
- S3 is organised by date and hour, in reasonably sized files.
- Live results within seconds, using 1-minute windows, a documented 2-minute lateness allowance, duplicate removal and restart recovery.
- The batch layer can run twice over the same hour with identical results.
- The merged view never double-counts or skips a minute (automated tests).
- A dashboard with at least 5 charts and auto-refresh, reading only the merged views.
- A demo of duplicates, late data, restart recovery, batch correction and the merge boundary in under 15 minutes.
- Reproducible from a fresh EC2 instance by following the README.
