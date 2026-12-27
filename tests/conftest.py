import os
import sys
from urllib.parse import urlparse

import pytest
from flask import Flask
from flask.testing import FlaskClient

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from expense_tracker.db import connect_db, parse_database_config
from expense_tracker.db_migrations import apply_migrations


def create_test_user(app, username, password):
    assert app.testing and app.config["DB_DATABASE_NAME"] == TEST_DB_NAME
    result = app.test_cli_runner().invoke(
        args=["create-user", username], input=f"{password}\n{password}\n"
    )
    assert result.exit_code == 0, (result.output, result.exception)
    return result


class FormClient(FlaskClient):
    """Send the session token supplied by the login page and authenticated forms."""

    def post(self, *args, **kwargs):
        with self.session_transaction() as session:
            token = session.get("_csrf")
        if not token:
            self.get("/login")
            with self.session_transaction() as session:
                token = session.get("_csrf", "")
        headers = dict(kwargs.pop("headers", {}) or {})
        headers.setdefault("X-CSRF-Token", token)
        return super().post(*args, headers=headers, **kwargs)


@pytest.fixture(autouse=True)
def browser_form_client(monkeypatch):
    monkeypatch.setattr(Flask, "test_client_class", FormClient)


POSTGRES_CLEANUP_TABLES = [
    "auth_limits",
    "auth_sessions",
    "audit_logs",
    "import_staging",
    "settlement_payments",
    "monthly_budgets",
    "expense_splits",
    "expenses",
    "category_rules",
    "subcategories",
    "categories",
    "household_members",
    "household_invites",
    "households",
    "users",
]

LIVE_DB_NAME = "expense_tracker"
TEST_DB_NAME = "expense_tracker_test"


def _postgres_db_name(database_url):
    parsed = urlparse((database_url or "").strip())
    return parsed.path.lstrip("/")


def _postgres_url_with_db_name(database_url, db_name):
    parsed = urlparse((database_url or "").strip())
    return parsed._replace(path=f"/{db_name}").geturl()


def assert_test_database_name(db_name, source_name):
    if not db_name:
        raise RuntimeError(
            f"Unsafe test database configuration: {source_name} is missing a database name."
        )
    if db_name == LIVE_DB_NAME:
        raise RuntimeError(
            f"Unsafe test database configuration: {source_name} points to live database '{LIVE_DB_NAME}'. "
            f"Use '{TEST_DB_NAME}' instead."
        )
    if db_name != TEST_DB_NAME:
        raise RuntimeError(
            f"Unsafe test database configuration: {source_name} must point to '{TEST_DB_NAME}'."
        )


def assert_not_live_database(database_url, env_var_name):
    assert_test_database_name(_postgres_db_name(database_url), env_var_name)


def get_test_postgres_url():
    url = os.environ.get("TEST_DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError("Unsafe test database configuration: TEST_DATABASE_URL must be set for tests.")
    if not url.startswith(("postgres://", "postgresql://")):
        raise RuntimeError("Unsafe test database configuration: TEST_DATABASE_URL must use postgres:// or postgresql://.")
    assert_test_database_name(_postgres_db_name(url), "TEST_DATABASE_URL")
    assert_not_live_database(url, "TEST_DATABASE_URL")
    if _postgres_db_name(url) != TEST_DB_NAME:
        raise RuntimeError(
            f"Unsafe test database configuration: TEST_DATABASE_URL must point to '{TEST_DB_NAME}'."
        )
    return url


def pytest_sessionstart(session):
    get_test_postgres_url()


def reset_postgres_tables(db, database_name):
    assert_test_database_name(database_name, "TEST_DATABASE_URL")
    for table in POSTGRES_CLEANUP_TABLES:
        db.execute(f"DELETE FROM {table}")
    db.commit()


@pytest.fixture(scope="session")
def postgres_test_database_url():
    return get_test_postgres_url()


@pytest.fixture()
def postgres_test_database(postgres_test_database_url):
    config = parse_database_config(prefer_test_database_url=True)
    assert_test_database_name(config.get("database_name"), "TEST_DATABASE_URL")
    apply_migrations(config)
    with connect_db(config) as db:
        reset_postgres_tables(db, config.get("database_name"))
    yield postgres_test_database_url
