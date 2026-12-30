# Contributing

Use Python 3.12 in a virtual environment. Run `python -m unittest discover -v`, `python smoke.py`, `python benchmark.py --count 10000` and `node --check dashboard.js`. Add tests for changes to event identity, checkpoint or broker commit logic; preserve rollback and replay invariants. Add new fields only through a versioned schema. Never commit local databases, .env or private production data. Document measured versus unverified broker behavior.
