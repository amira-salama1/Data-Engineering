# Movement Archetypes from NFL Combine Tracking

NFL Big Data Bowl 2027 project: batch + simulated real-time pipeline on an open-source Docker Compose stack.

## Stack (all versions pinned)

| Layer | Component |
| --- | --- |
| Object storage | SeaweedFS 4.48 (S3 API) |
| Batch, streaming, ML | Apache Spark 3.5.9 + Delta Lake 3.3.3 |
| Event replay | Apache Kafka 4.3.1 (KRaft) |
| Development | JupyterLab 4.6.4, pytest |
| Dashboard | Streamlit 1.50.0 |

## Quick start

1. Install and start Docker Desktop and give it about 16 GB of memory. On the WSL2 backend, set `memory=16GB` under `[wsl2]` in `%USERPROFILE%\.wslconfig`, then run `wsl --shutdown` and restart Docker Desktop. For a smaller machine, lower the `SPARK_WORKER_*` values in `.env`.
2. `cp .env.example .env` and set the secrets.
3. Put the Kaggle CSVs in `data/raw/`.
4. Start the stack for the current phase:

```bash
docker compose --profile core up -d --build                     # phase 1-2: storage + Spark + Jupyter
docker compose --profile core --profile stream up -d            # phase 3: + Kafka replay and streaming
docker compose --profile core --profile app up -d               # phase 4: + Streamlit
```

5. Check the lake works: `docker compose exec jupyter python3 -m pytest tests -q`

## Batch pipeline

One command runs the whole batch path under a single run id (all tables share it):

```bash
docker compose exec jupyter spark-submit /workspace/src/pipeline/run_pipeline.py                  # bronze -> silver -> validate
docker compose exec jupyter spark-submit /workspace/src/pipeline/run_pipeline.py silver validate   # selected stages
```

| Stage | Input | Output (`s3a://lake/...`) |
| --- | --- | --- |
| bronze | `data/raw/*.csv`, explicit schemas | `bronze/<table>` (7 Delta tables, raw values + `_run_id`, `_ingested_at`) |
| silver | bronze | `silver/<table>` (6 tables: typed, cleaned, flagged; `game_tracking` stays bronze-only) |
| validate | bronze + silver | `quality/validation` (reconciliation, keys, nulls, ranges, join rates, independent checks) |

Each overwrite keeps the previous version's files for Delta time travel. Clear old copies with the optional `vacuum` stage (`run_pipeline.py vacuum`, keeps 7 days of history) or once with `spark-submit /workspace/src/pipeline/maintenance.py 0` (keeps only the latest version).

Every run is logged in `quality/`: `ingestion_log` and `silver_log` (rows, seconds, checksum per table), `cleaning_log` (each silver rule and the rows it affects), `validation`, `profile`.

## Streaming: simulated real-time replay (M4)

**Simulated real-time:** the recorded 2023–2025 Combine tracking is replayed at its original 10 Hz pace; it is not a live NFL feed. Every message carries `"simulated": true`.

| Component | Code | Input | Output |
| --- | --- | --- | --- |
| Topics | `src/streaming/topics.py` | – | Kafka `combine_frames`, `combine_attempts`, `combine_alerts`, `combine_metrics` (3 partitions each) |
| Replay producer | `src/streaming/replay_producer.py`, `schedule.py` | `silver/combine_tracking` (PLAYER frames) | `combine_frames`, key `event_id\|nfl_id`; 40 attempts at a time on one 100 ms clock, every frame due at a tick sent together |
| Stream job | `src/streaming/stream_job.py`, `features.py` (Spark Structured Streaming) | `combine_frames` | live and final attempt features, rolling windows, latency, alerts → Kafka result topics, archived to Delta `stream/*` every 10 s |
| Monitor (optional) | `src/streaming/monitor.py` | `combine_attempts`, `combine_metrics`, `combine_alerts` | live terminal view: per-attempt features, rolling windows, latency, grouped alerts; `--frames` / `--frames-only` add the raw `combine_frames` events |

Start the components in this order (the stream job must be listening before the replay starts):

```bash
docker compose --profile core --profile stream up -d --build                       # 1. stack + Kafka
docker rm -f stream-job; docker rm -f $(docker ps -q --filter name=monitor-run)       # 2a. remove the last run's stream job and any leftover monitors
docker compose --profile stream run --rm replay-producer python3 -m streaming.topics --reset   # 2b. empty topics
docker compose --profile stream run -d --service-ports --name stream-job stream-job    # 3. stream job (Spark UI: http://localhost:4042)
docker compose --profile stream run --rm monitor                                    # 4. optional, second terminal
docker compose --profile stream run --rm monitor python3 -m streaming.monitor --frames-only   # 4b. optional: the raw input events, one attempt at a time
docker compose --profile stream run --rm replay-producer                            # 5. full replay (~21 min)
docker logs -f stream-job                                                           # stream job log; it stops 20 s after the end-of-replay heartbeat
```

Smoke test: `... run --rm replay-producer python3 -m streaming.replay_producer --limit-attempts 100`. Labelled fault test (duplicate, out-of-order, late and missing frames): add `--inject-faults 1`. Log every event sent to a file: `... run --rm -v ./output/m4/logs:/logs replay-producer python3 -m streaming.replay_producer --events-log /logs/full_events_sent.jsonl.gz` (in Git Bash prefix `MSYS_NO_PATHCONV=1`). Restart a stream run from its checkpoint: `... run -d --name stream-job stream-job /opt/spark/bin/spark-submit --conf spark.cores.max=6 /workspace/src/streaming/stream_job.py --run-id <run id>`.

Delta outputs (`s3a://lake/stream/`, one `run_id` per stream run): `attempt_updates` (live and final rows), `attempt_final` (one row per attempt), `rolling_metrics`, `latency`, `alerts`, `batch_log`. Checkpoints and state: Docker volume `stream-checkpoints`. Settings: `src/pipeline/config.py` (stream section).

## SQL endpoint (optional)

A Spark Thrift Server exposes the lake tables by name (`bronze.*`, `silver.*`, `gold.*`, `quality.*`) over JDBC. The catalog is rebuilt at every start from the Delta folders; no data is copied.

```bash
docker compose --profile core --profile sql up -d
docker compose exec spark-sql /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -n bdb-sql -p
```

Login: `THRIFT_USER` / `THRIFT_PASSWORD` from `.env`. The port is bound to this PC only (`127.0.0.1:10000`); DBeaver works with the "Apache Spark" / Hive JDBC driver on the same URL.

| Service | URL |
| --- | --- |
| JupyterLab | http://localhost:8888 (token in `.env`) |
| Spark master UI | http://localhost:8080 |
| Spark worker UI (executor logs) | http://localhost:8081 |
| Spark job UI (jobs, stages, SQL) | http://localhost:4040 (while a notebook or job has a Spark session open) |
| Spark History Server (UI of every finished run) | http://localhost:18080 |
| SQL endpoint (profile `sql`) | `jdbc:hive2://localhost:10000`; its Spark UI at http://localhost:4041 |
| SeaweedFS master UI | http://localhost:9333 |
| SeaweedFS admin UI (login, file browser) | http://localhost:23646 (user `viewer` read-only or `admin`; passwords in `.env`) |
| S3 endpoint | http://localhost:8333 |
| Streamlit | http://localhost:8501 |

Blue links inside the Spark UIs (worker, logs, Application Detail UI) point to internal Docker addresses and won't open; use the localhost URLs above. Only the first Spark session gets port 4040; a second one runs on 4041, which is not published.

Stop with `docker compose --profile core down`. Add `-v` to also delete the lake and Kafka volumes.

## Layout

- `docker/` - image definitions (`spark/`, `app/`) and optional extra root CAs (`certs/`)
- `src/` - pipeline code (`pipeline/` batch, `streaming/` replay and stream job)
- `app/` - Streamlit dashboard
- `tests/` - pytest tests (data quality, parity, unit, smoke)
- `notebooks/` - exploration
- `data/raw/` - Kaggle CSVs (git-ignored); the Delta lake lives in the `lake-data` Docker volume

## TLS-inspecting antivirus

If builds fail with `certificate verify failed` / `unable to get local issuer certificate`, an antivirus (e.g. Norton Web/Mail Shield) is re-signing HTTPS. Export its root certificate as PEM into `docker/certs/<name>.crt` and rebuild. The folder is git-ignored and empty by default.
