# Security and boundaries

StreamPulse is a local single-workspace simulation, not a production observability or broker service. Default local mode is unauthenticated; bind only localhost. Optional shared ASCII bearer token (16+ characters) via STREAM_TOKEN has no per-user identity. No credentials are committed. Browser token is stored only in current input, not persisted in localStorage.

Controls: strict event schema and size/batch bounds, SQL parameters, unique event IDs, transaction and checkpoint integrity, no raw quarantined message retention, bounded replay, sensitive values excluded from logs by default, text-only UI rendering, CSP, spreadsheet formula prefix protection. Kafka consumer persists before acknowledging messages. All supplied telemetry is synthetic.

Limitations: no TLS, RBAC, broker authentication setup, network exposure, multi-tenant isolation, production rate limiting, event retention, or external alert notification. A privileged local operator can alter the SQLite file. Optional local Kafka configuration is plaintext and intended for loopback development only; do not connect to production or untrusted brokers. Use authorized data, do not put API keys, user identifiers or actual sensitive telemetry in public issues.
