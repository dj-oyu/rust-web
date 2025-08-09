Rust async web app scaffold (Axum + SQLx).

Quick start
- Set `DATABASE_URL` (optional): defaults to `sqlite://data/app.db`.
- Run: `cargo run` (fetches crates on first build).
- Endpoints:
  - `GET /` -> plain text health.
  - `GET /health` -> `{ status, db }` JSON.

Environment
- `DATABASE_URL=sqlite://data/app.db` (SQLite file in `./data`).

Notes
- SQLx runs migrations from `./migrations` automatically at startup.
- Graceful shutdown: CTRL+C or SIGTERM.

Next steps (suggested)
- Add monitor CRUD APIs and background checker.
- Stream updates via WebSocket or SSE.
- Add tests with an in-memory SQLite DB.

