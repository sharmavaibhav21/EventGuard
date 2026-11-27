# Main Stage CV adapter (optional source)

Produces `occupancy_sample` events for zone `STAGE_MAIN` (`source_type = cv_camera`). It uses the
same contract, the same validator and the same `DualWriter` as the producer, so its events reach
Kafka **and** S3 and flow through both layers.

**These values are estimates.** Each one is the number of people a pretrained detector sees
inside a fixed region of interest (ROI) in one frame. It is not a unique-person count. Nobody
is tracked or identified, and the number is not a certified safety measure. The mock mode is
simulated data.

## Modes
| Mode | Command | Needs |
|---|---|---|
| Mock (default in Compose, profile `cv`) | `python -m cv_adapter.video_processor --mock` | nothing extra |
| Real video | `python -m cv_adapter.video_processor --video clip.mp4 --roi 0.1,0.3,0.9,1.0 --sample-seconds 5` | `pip install -r cv_adapter/requirements-yolo.txt` (OpenCV + ultralytics; the `yolov8n.pt` weights download on first use) |

Real-video mode samples one frame every `--sample-seconds` of video time, keeps only the `person`
class (confidence ≥ 0.35), and counts the boxes whose centre falls inside the ROI. Video time is
mapped onto the current time, so the clip "replays live".

## Running it on a laptop with an NVIDIA GPU (not on EC2)
Inference is better done locally, where the GPU is; EC2 then only receives compact events.
1. Install PyTorch with CUDA for your driver, then `pip install -r cv_adapter/requirements-yolo.txt -r producer/requirements.txt`.
2. Open an SSH tunnel to the broker: `ssh -i labsuser.pem -N -L 29092:localhost:29092 ubuntu@<EC2_IP>`.
   Kafka's external listener is bound to the instance's 127.0.0.1 and advertises `localhost:29092`,
   so it is never exposed to the internet.
3. Set the environment: `KAFKA_BOOTSTRAP=localhost:29092`, `S3_BUCKET`, `AWS_REGION` and the Learner Lab
   `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`, plus `SPOOL_DIR=./data/spool/cv`.
4. Run: `PYTHONPATH=. python -m cv_adapter.video_processor --video stage.mp4`.

Keep the mock service stopped while a real adapter runs (`docker compose stop cv-adapter`), so the
stage zone has only one source.
