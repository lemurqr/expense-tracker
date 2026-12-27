"""Exercise the deployed permission split only in disposable Compose PostgreSQL."""

import os
import secrets
from urllib.parse import urlsplit

import psycopg
import pytest

from expense_tracker import create_app
from expense_tracker.db_migrations import validate_runtime_role
from scripts.provision_database import provision


@pytest.fixture
def restricted(postgres_test_database, monkeypatch):
    # Provisioning creates a cluster role. Never do this on a developer's shared cluster.
    owner = urlsplit(postgres_test_database)
    if (os.environ.get("DISPOSABLE_ROLE_TEST") != "1" or owner.hostname != "test-db"
            or owner.username != "test_user" or owner.path != "/expense_tracker_test"):
        pytest.skip("Requires the isolated Compose check project.")
    password = secrets.token_hex(32)
    provision(postgres_test_database, password)
    runtime = f"postgresql://expense_app:{password}@test-db:5432/expense_tracker_test"
    monkeypatch.setenv("DATABASE_URL", runtime)
    return runtime


def test_restricted_web_startup_login_expense_and_password(restricted):
    app = create_app({"SECRET_KEY": secrets.token_hex(32)})
    assert not app.config.get("DB_INIT_ERROR")
    assert app.config["DB_DATABASE_NAME"] == "expense_tracker_test"
    client = app.test_client()
    assert client.get("/health/db").json["ok"]
    password = "disposable test password"
    result = app.test_cli_runner().invoke(args=["create-user", "test-account"], input=(password + "\n") * 2)
    assert result.exit_code == 0, result.exception
    assert client.post("/login", data={"username": "test-account", "password": password}).status_code == 302
    assert client.post("/expenses/new", data={
        "date": "2026-01-01", "amount": "-12.50", "vendor": "Test shop", "paid_by": "DK"
    }).status_code == 302
    assert b"Test shop" in client.get("/dashboard?month=2026-01").data
    assert client.post("/account/password", data={
        "current_password": password, "new_password": "another test password",
        "confirm_password": "another test password",
    }).status_code == 302


def test_permissions_and_repeat_setup(restricted, postgres_test_database):
    provision(postgres_test_database, urlsplit(restricted).password)
    with psycopg.connect(restricted) as db:
        assert db.info.dbname == "expense_tracker_test"
        assert db.execute("SELECT current_user").fetchone()[0] == "expense_app"
        for table, privilege in [("schema_version", "UPDATE"), ("users", "DELETE"),
                                 ("expenses", "TRUNCATE"), ("users", "TRIGGER")]:
            assert not db.execute("SELECT has_table_privilege(%s, %s)", (table, privilege)).fetchone()[0]
        assert not db.execute("SELECT has_column_privilege('users', 'username', 'UPDATE')").fetchone()[0]
        assert not db.execute("SELECT has_schema_privilege('public', 'CREATE')").fetchone()[0]
        assert db.execute("SELECT has_column_privilege('users', 'password_hash', 'UPDATE')").fetchone()[0]
    # Regression check for startup of the previous, owner-based release.
    legacy_ddl = "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
    with psycopg.connect(restricted) as db:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute(legacy_ddl)
        db.rollback()
    with psycopg.connect(postgres_test_database) as owner:
        owner.execute(legacy_ddl)
        with pytest.raises(RuntimeError, match="restricted"):
            validate_runtime_role(owner)
