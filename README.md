![StreamPulse cover](streampulse-cover.png)

# StreamPulse 2.0 — Durable real-time telemetry analytics

**Data engineering · Event streaming · Kafka · Event-time windows · FastAPI · Observability**

StreamPulse ingests request telemetry into a durable SQLite WAL event log, applies incremental event-time windows with transactional checkpoints, and streams analytics to a live dashboard using Server-Sent Events (SSE). The optional Kafka integration persists each event or a quarantined-message record before acknowledging the broker offset. All included data is synthetic.

[Project overview (PDF)](StreamPulse_Project_Overview.pdf) · [Architecture](ARCHITECTURE.md) · [Demo](DEMO.md) · [Validation](VALIDATION.md) · [Interview guide](INTERVIEW_GUIDE.md)

## Features

- **Durable ingestion:** strict versioned schema, event-ID deduplication, conflicting-ID rejection, atomic batches and UTC-normalized timestamps.
- **Real-time projection:** embedded worker by default, standalone worker option, 1-minute service windows, 2-minute event-time watermark; late events correct historical windows.
- **Reliability:** aggregate and checkpoint commit in one transaction; atomic full replay preserves source events; concurrent writers serialize in SQLite.
- **Analytics:** event counts, 5xx/4xx, average latency, approximate histogram p95 upper bound, projection backlog, late-event and duplicate counts; threshold-based historical error alerts.
- **Kafka:** optional producer/consumer, synchronous offset commit after durable persistence, malformed/duplicate-conflict quarantine metadata, last durable and acknowledged offsets per partition.
- **Operations:** live SSE dashboard, controlled synthetic simulation, event log, CSV export, local benchmark, Docker configuration, tests and CI.

## Quick start — Windows (Python 3.12)

Extract the ZIP, double-click `Start_StreamPulse.bat` or run:

```powershell
py -3.12 start.py
```

Open **http://127.0.0.1:8004**. The launcher creates a virtual environment and installs dependencies. The embedded projection worker runs automatically. No broker or API key is required for the local REST demo.

Manual setup:

```bash
git clone https://github.com/Rahul-1305/StreamPulse.git
cd StreamPulse
python -m venv .venv
# Activate .venv for your shell.
python -m pip install -r requirements.txt
python -m uvicorn app:app --host 127.0.0.1 --port 8004
```

## Demo

1. Generate 200 synthetic events with seed 42. The embedded worker projects them and the SSE dashboard updates.
2. Repeat the same seed, count and scenario. Total durable/projected counts should not increase; duplicates suppressed increases.
3. Select **Checkout incident** with a different seed; observe elevated service-level 5xx windows. Click **Start live simulation** for up to 20 bounded bursts of 40 events each.
4. Inspect late-event counts and the watermark. Minute windows use **event time**, not arrival time, and the chart is relative to latest projected event.
5. Click **Replay all**; generation increases without losing events. Counts, histogram and alert results remain equivalent after replay. Read the recent event log and export service CSV.

## Optional Kafka integration

Install the optional dependency separately:

```bash
python -m pip install -r requirements-kafka.txt
```

Use an existing authorized local Kafka broker, or try the supplied single-broker development configuration:

```bash
docker compose -f compose.kafka.yaml up -d
```

In a second terminal, run the consumer while StreamPulse is running. Both processes must have the same working directory or absolute `STREAM_DB`.

```bash
python kafka_bridge.py --broker localhost:9092 --topic telemetry
```

Produce synthetic events:

```bash
python producer.py --broker localhost:9092 --topic telemetry --count 200 --scenario incident
```

The producer uses service keys, broker idempotence configuration and delivery callbacks. Without `--broker`, it emits NDJSON only. The consumer stores valid events or quarantine metadata in SQLite before the synchronous broker commit. On crash/redelivery, event-ID deduplication and quarantine's source-coordinate key avoid duplicate effects. The UI displays **observed durable/acknowledged message offsets** (not Kafka consumer lag). Invalid payload bytes are not retained; only hashes, sizes, source coordinates and reason codes.

Real broker integration, optional dependency installation, and Docker runtime were not available in development. The commit-after-persist and failure paths were tested with test doubles. The supplied Kafka container configuration is an unverified local development convenience, **not production infrastructure**. No distributed exactly-once guarantee is claimed.

## Architecture

```text
 REST batches     Kafka producer / consumer (optional)
      |                    |
      +------ durable append-only SQLite log
                           |
                    Projection worker
                 (event time + checkpoint)
                           |
     Minute/service windows + histogram + alerts
                           |
                 REST metrics / live SSE / CSV
```

| Endpoint | Purpose |
|---|---|
| POST /api/events | Validated batch ingestion (max 500 events) |
| POST /api/demo | Generate deterministic synthetic events |
| POST /api/process | Manually process up to 5,000 pending events |
| POST /api/replay | Atomic replay of local event log (up to 200,000 events) |
| GET /api/metrics | Aggregate service and window metrics |
| GET /api/live | SSE metric snapshots |
| GET /api/events | Recent durable records |
| GET /api/quarantine | Kafka quarantine metadata |
| GET /api/export.csv | CSV service summary |
| GET /api/schema | Versioned event schema |

The JSON schema and examples are included as `event-schema.json`, `sample-batch.json` and `sample-events.ndjson`. The default DB is `local_data/streampulse.sqlite3`. Override `STREAM_DB` to choose another file. Set `STREAM_AUTO_PROJECT=0` before launching to use manual or standalone worker (`python worker.py`).

## Tests and benchmark

```bash
python -m unittest discover -v
python smoke.py
python benchmark.py --count 10000 --report benchmark-report.json
node --check dashboard.js
```

**49/49 tests passed.** The real HTTP smoke tested ingestion, auto worker, SSE, duplicate redelivery, replay and CSV.
A single local synthetic benchmark processed 10,000 events, suppressed 10,000 identical redeliveries, corrected 750 late events, left zero pending events and reproduced equivalent metrics after replay. See [benchmark-report.json](benchmark-report.json) for actual local timings and [VALIDATION.md](VALIDATION.md) for limitations. This benchmark excludes Kafka and network latency and does not establish production throughput.

## Docker and operating boundaries

```bash
docker compose up --build
```

Default Compose binds to localhost port 8004 and persists data in a named volume. Optionally configure a shared ASCII bearer token (16+ characters) via `STREAM_TOKEN`; enter it in the dashboard. No authentication in default local demo mode; no production identity, distributed storage, broker security or alert delivery. Data accumulates locally: replay is capped at 200,000 events and the application has no retention job. Do not ingest real customer data or connect unapproved brokers.

No software license has been selected.
