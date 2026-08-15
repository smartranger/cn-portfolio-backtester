# AGENTS.md

## Cursor Cloud specific instructions

This is a single-service Python app: a Streamlit UI (`app.py`) for backtesting a
Chinese "permanent portfolio", backed by a pure-Python backtest engine (`src/backtest`),
SQLite storage (`src/storage`), and AkShare for market-data fetching (`src/data`).

### Environment
- Python deps are installed into a virtualenv at `.venv` (created by the startup update
  script). Use `.venv/bin/python` and `.venv/bin/streamlit`, or `source .venv/bin/activate`.
- Standard run/install commands are in `README.md`. The only difference here is using the
  `.venv` interpreter instead of a global `pip`/`streamlit`.

### Run the app
- `.venv/bin/streamlit run app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true`
- On first backtest, a SQLite DB is auto-created at `data/portfolio.db` (gitignored).

### Non-obvious notes
- Clicking "运行回测" (Run Backtest) fetches live data from AkShare (eastmoney/sina
  endpoints), which requires outbound network access. This works in the cloud VM. A large
  default date range (start defaults to 2018) means the fetch can take a while; use a
  shorter recent range for a quick end-to-end check.
- The backtest engine, metrics, and SQLite store are fully offline/deterministic and can be
  exercised without network by feeding a synthetic `date/code/price` DataFrame into
  `PermanentPortfolioBacktester.run(...)`.
- There is no automated test suite and no lint config committed in this repo. "Testing"
  means running the app and/or driving the engine directly.
