# Postgres Verification

Use these commands when running via Docker Compose:


Safety split:
- Runtime DB name: `expense_tracker`
- Pytest DB name: `expense_tracker_test` (never run cleanup against runtime DB)

Pytest note:
- `TEST_DATABASE_URL` must be set to the dedicated `expense_tracker_test` database. The test harness fails fast for the runtime database or any other database name.

Run focused tests with a separate temporary PostgreSQL container. The test project provides its own test credentials and does not mount the live volume.
```bash
docker compose -p expense-tracker-check -f docker-compose.check.yml up --build --exit-code-from checks
```

One-time SQLite -> Postgres migration:
```bash
docker compose -f docker-compose.yml -f docker-compose.migration.yml run --rm web env SQLITE_PATH=/app/instance/expense_tracker.sqlite python scripts/sqlite_to_postgres.py
```

The migration override mounts only `instance/expense_tracker.sqlite` at the expected container path, read-only. Normal images continue to exclude `instance/`.

```bash
docker compose exec web python -c "from expense_tracker import create_app; create_app()"
docker compose exec db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt"
docker compose exec db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT * FROM schema_version ORDER BY version;"
docker compose exec web curl -s http://localhost:5000/health/db
```

Expected:
- `\dt` includes app tables like `users`, `expenses`, `categories`, `schema_version`.
- `schema_version` has rows up to the latest migration.
- `/health/db` returns `{ "ok": true, ... }`.


The test database lives only in the isolated project. Its data is discarded when the test database container stops.
