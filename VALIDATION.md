# Validation report

Local testing used Python 3.12, FastAPI, SQLite WAL, Node JavaScript syntax check and mock Kafka clients. All project data is synthetic.

| Check | Result | Scope |
|---|---|---|
| Automated unittest suite | 49/49 passed | Schema, concurrent ingestion/projectors, rollback, checkpoint, replay, p95 histogram, late event boundary, alerts, mock Kafka producer/consumer, API, auth, CSV and SSE |
| Live HTTP smoke | PASS | Real Uvicorn server, dashboard HTML, REST batch, duplicates, embedded worker, real SSE, replay and CSV |
| 10,000-event benchmark | PASS | 10,000 ingested/projected, 10,000 duplicate attempts suppressed, 750 late events corrected, zero pending, replay-equivalent metrics |
| JavaScript syntax | PASS | Node parse; not browser visual E2E |
| Kafka adapter contract | PASS | Test doubles only, including failure-before-commit and quarantine |
| Real Kafka broker/optional client dependency | Not run | Supplied integration and local broker configuration, actual broker behavior unverified |
| Docker runtime/browser visual E2E | Not run | Configuration/ UI provided, verify locally |
| GitHub Actions | Workflow supplied | See live Actions tab |

The included `benchmark-report.json` records one local run, with 96,694.2 ingest events/s and 53,780.8 projection events/s, excluding network and Kafka. Rates depend on local ephemeral storage, hardware, data distribution and batch size; they are not production SLAs or distributed throughput. Regenerate with `python benchmark.py --count 10000`.
