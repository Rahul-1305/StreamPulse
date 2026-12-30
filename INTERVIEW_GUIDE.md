# Interview preparation

**30-second explanation:** StreamPulse is a durable real-time telemetry analytics platform. It ingests versioned events into an append-only SQLite WAL log, uses a worker to update event-time windows and checkpoint atomically, exposes live SSE metrics, and supports full replay. An optional Kafka producer/consumer persists valid or quarantined messages before committing offsets.

| Question | Explain |
|---|---|
| What is event time vs processing time? | Event time is when a request occurred, processing time is when the system receives/processes it. Windows use event time. |
| How do you handle duplicate events? | Unique event ID and canonical UTC timestamp + payload comparison; identical retries are suppressed; a conflict rolls back the whole batch. |
| How does your checkpoint work? | Worker reads seq > checkpoint and commits aggregate windows plus last processed seq in a single transaction. |
| What happens if a worker crashes? | Rollback leaves checkpoint and windows consistent. Retry reads the same unprocessed events. |
| What is the watermark? | Maximum projected event time minus two minutes; older arrivals count as late but update the historical bucket rather than being dropped. |
| Why commit Kafka offset after persistence? | A crash before broker commit may redeliver, which idempotency handles; committing before persistence risks losing events. |
| Is it exactly-once? | No distributed guarantee. Local event-ID dedup and transactional projection protect local effects; Kafka actual integration is unverified. |
| What is p95? | First latency histogram boundary at or above the 95th percentile count; approximate upper bound, not exact percentile. |
| What does replay prove? | Rebuilding derived state from the immutable event sequence yields equivalent aggregates without deleting events. |
| Is benchmark production throughput? | No. It measures local synthetic batched SQLite ingest/projection only, excluding network and broker. |

**Resume draft after running and understanding:** Built a real-time telemetry analytics pipeline using durable event ingestion, idempotent processing, atomic checkpoints, event-time windows, SSE monitoring and optional Kafka offset/quarantine integration; validated with 49 automated tests and a 10,000-event local replay benchmark.
