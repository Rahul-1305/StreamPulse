# Architecture and data contracts

| Component | Responsibility |
|---|---|
| schema.py / event-schema.json | Strict version-1 event contract; UTC-aware times, status/latency bounds |
| generator.py / producer.py | Reproducible synthetic telemetry, optional real Kafka delivery |
| kafka_bridge.py | Validate, persist/quarantine, then synchronous broker commit |
| store.py | Durable event log, checkpoint, grouped histograms, replay, offsets and quarantine metadata |
| app.py / worker.py | HTTP ingestion, embedded/standalone worker, real SSE and CSV |
| dashboard.* | Live stream console and controlled synthetic input |
| benchmark.py | Isolated local performance and replay invariant check |

## Data flow

1. Validate every event in a bounded REST batch, normalize timestamps to UTC microseconds and preserve event ID, service, status, latency, schema version and ingestion time.
2. Acquire SQLite write transaction; insert new event IDs, count exact duplicate redeliveries, reject conflicting payload reuse by rolling back the entire batch.
3. Worker reads events in sequence after last durable checkpoint. Group by UTC minute and service. Compute counts, status classes, latency sum and fixed histogram counts.
4. Maintain max event time and watermark = max seen event time minus two minutes; an event strictly older than the prior watermark is marked late. Late events still update historical windows. Determinism follows arrival sequence.
5. Write all impacted windows and checkpoint within one transaction. Concurrent workers serialize. Readers use a read transaction for a consistent snapshot. Full replay deletes only derived windows, resets checkpoint and processes durable source log within one locked transaction (bounded to 200,000 events).
6. API serves metrics, SSE frames and exports. UI plots recent zero-filled event-time windows, relative to latest event time. Service totals are all projected history. The threshold alerts are historical window results, not actual pages.

## Latency metric
Histogram upper bounds: 25, 50, 100, 200, 400, 800, 1600, 3200, 6400, 120000 ms. The p95 upper bound is the first bucket whose cumulative event count reaches ceil(0.95 × N). The estimate is conservative and can be coarse, especially for the final bucket. Average latency is total latency / count.

## Kafka contract

Consumer auto commit is disabled. A valid event and local durable offset are persisted in one transaction. An invalid/conflicting event is quarantined by topic/partition/message offset with hash, size and reason; the untrusted payload is not stored. Commit message offset synchronously only after successful durable transaction; record acknowledged message offset afterward. A failure before broker acknowledgement can redeliver; valid event IDs and quarantine coordinates deduplicate effects. A crash after broker commit but before local acknowledged-marker update can leave this marker stale. Offsets displayed are message offsets rather than committed next offsets or actual broker lag. Assumes one broker namespace per DB; topic recreation/reused IDs may require fresh state. No distributed exactly-once claim.

## Trade-offs
SQLite WAL and FULL synchronous settings simplify single-node durability; actual durability depends on filesystem/storage. Replay blocks writers while rebuilding, readers see old or new committed projection. Python/SQLite is not the same as Kafka Streams/Flink distributed processing, no retention policy or schema registry service. Future work: real broker CI, proper broker TLS/auth, retention, partitioned processing, warehouse sink, consumer lag from broker watermarks, Prometheus and OpenTelemetry integration.
