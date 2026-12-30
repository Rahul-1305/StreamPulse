# Recruiter demo

**0–15s:** explain problem: teams need real-time telemetry that does not double-count retried messages.  
**15–35s:** generate a synthetic batch and show embedded worker/SSE dashboard updates. Repeat identical seed and count; duplicates increase but total stays fixed.  
**35–55s:** generate checkout incident, start bounded live simulation, inspect 5xx rates and histogram upper p95. Explain event-time watermark and late corrections.  
**55–75s:** replay data atomically and confirm metrics remain consistent; inspect event log and CSV.  
**75–90s:** show benchmark and tests. Describe Kafka optional path, commit-after-persist and quarantine; explicitly state real broker not verified.

## Extra demonstration

- Set `STREAM_AUTO_PROJECT=0`, generate a batch, and observe nonzero backlog. Process manually or run `python worker.py`.
- Ingest a custom event, then the same ID with changed status to receive HTTP 409. A batch containing a conflict rolls back.
- Use an older event time than the watermark. Its historical minute and late count update after projection.
- Run `python benchmark.py --count 10000` in an isolated temporary database.
- Optional authorized broker: install Kafka requirements, run the consumer and producer documented in README. Inspect durable/acknowledged offsets. Do not claim broker throughput from SQLite benchmark.
