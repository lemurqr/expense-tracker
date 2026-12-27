"""Account security checks using only the isolated PostgreSQL test service."""

import pytest
from werkzeug.security import generate_password_hash

from expense_tracker import auth, create_app
from tests.conftest import create_test_user


PASSWORD = "a unique test passphrase"
NEW = "a distinct new passphrase"
CHANGE = "/account/password"


@pytest.fixture
def app(postgres_test_database):
    app = create_app({"TESTING": True, "SECRET_KEY": "test"})
    create_test_user(app, "alex", PASSWORD)
    return app


def login(client, password=PASSWORD, username="alex", **kwargs):
    return client.post("/login", data={"username": username, "password": password}, **kwargs)


def change(client, current=PASSWORD, new=NEW, confirm=NEW, **kwargs):
    return client.post(CHANGE, data={
        "current_password": current, "new_password": new, "confirm_password": confirm,
    }, **kwargs)


def signed_in(app):
    client = app.test_client()
    assert login(client).status_code == 302
    assert client.get(CHANGE).status_code == 200
    return client


def test_legacy_password_works_but_old_cookie_requires_login(app):
    with app.app_context():
        db = app.get_db()
        db.execute("UPDATE users SET password_hash = ?", (generate_password_hash("short"),))
        db.commit()
        uid = db.execute("SELECT id FROM users").fetchone()["id"]
    client = app.test_client()
    with client.session_transaction() as cookie:
        cookie["user_id"] = uid
    assert client.get(CHANGE).status_code == 302
    assert login(client, "short").status_code == 302
    assert client.get(CHANGE).status_code == 200


def test_account_limit_shared_across_clients_and_expires(app, monkeypatch):
    stamp = 1_800_000_000
    monkeypatch.setattr(auth, "now", lambda: stamp)
    client = app.test_client()
    for _ in range(5):
        assert b"Incorrect username or password." in login(client, "bad").data
    other = create_app({"TESTING": True, "SECRET_KEY": "test"}).test_client()
    blocked = login(other, environ_overrides={"REMOTE_ADDR": "192.0.2.10"})
    assert blocked.status_code == 429 and blocked.headers["Retry-After"] == "900"
    stamp += 899
    assert login(other).headers["Retry-After"] == "1"
    stamp += 1
    assert login(other).status_code == 302


def test_source_limit_ignores_forwarded_headers(app, monkeypatch):
    monkeypatch.setattr(auth, "SOURCE_LIMIT", 2)
    client = app.test_client()
    assert b"Incorrect username or password." in login(client, "bad", "missing").data
    assert login(client, "bad", "another").status_code == 200
    assert login(client, headers={"X-Forwarded-For": "192.0.2.1"}).status_code == 429
    assert login(client, environ_overrides={"REMOTE_ADDR": "192.0.2.2"}).status_code == 302


def test_success_clears_account_failures_and_password_checks_share_limit(app, monkeypatch):
    monkeypatch.setattr(auth, "ACCOUNT_LIMIT", 2)
    client = app.test_client()
    assert login(client, "bad").status_code == 200
    assert login(client).status_code == 302
    for _ in range(2):
        assert b"Current password is incorrect" in change(client, current="bad").data
    assert change(client).status_code == 429
    assert login(app.test_client()).status_code == 429


def test_logout_revokes_only_this_session_and_does_not_store_raw_token(app):
    first, other = signed_in(app), signed_in(app)
    cookie = first.get_cookie("session")
    assert cookie.http_only and cookie.same_site == "Lax"
    with first.session_transaction() as state:
        token = state["sid"]
    with app.app_context():
        rows = app.get_db().execute("SELECT token_hash FROM auth_sessions").fetchall()
        assert len(rows) == 2 and all(r["token_hash"] != token for r in rows)
    assert first.post("/logout").status_code == 302
    first.set_cookie("session", cookie.value)
    assert first.get(CHANGE).status_code == 302
    assert other.get(CHANGE).status_code == 200


@pytest.mark.parametrize("active", [False, True])
def test_idle_and_absolute_expiry(app, monkeypatch, active):
    start = stamp = 1_800_000_000
    monkeypatch.setattr(auth, "now", lambda: stamp)
    client = signed_in(app)
    if active:
        for minutes in range(15, 720, 15):
            stamp = start + minutes * 60
            assert client.get(CHANGE).status_code == 200
        stamp = start + 12 * 3600
    else:
        stamp += 30 * 60
    assert client.get(CHANGE).status_code == 302
    with client.session_transaction() as state:
        assert "user_id" not in state and "sid" not in state


def test_password_change_needs_csrf_current_password_and_confirmation(app):
    client = signed_in(app)
    assert change(client, headers={"X-CSRF-Token": "wrong"}).status_code == 400
    assert b"Current password is incorrect" in change(client, current="wrong").data
    assert b"do not match" in change(client, confirm="typo").data
    assert b"15 to 128" in change(client, new="short", confirm="short").data
    assert b"different password" in change(client, new=PASSWORD, confirm=PASSWORD).data
    assert login(app.test_client()).status_code == 302


def test_change_revokes_all_sessions_and_rejects_previous_password(app):
    first, second = signed_in(app), signed_in(app)
    create_test_user(app, "other", PASSWORD)
    other = app.test_client()
    assert login(other, username="other").status_code == 302
    assert change(first).status_code == 302
    assert first.get(CHANGE).status_code == 302
    assert second.get(CHANGE).status_code == 302
    assert other.get(CHANGE).status_code == 200
    assert b"Incorrect username or password" in login(first).data
    assert login(first, NEW).status_code == 302


def test_local_reset_respects_policy_and_invalidates_sessions(app):
    client = signed_in(app)
    cli = app.test_cli_runner()
    for command in ("reset-password", "create-user"):
        name = "alex" if command == "reset-password" else "new"
        invalid = cli.invoke(args=[command, name], input="short\nshort\n")
        assert invalid.exit_code != 0 and "15 to 128" in invalid.output
    assert client.get(CHANGE).status_code == 200
    result = cli.invoke(args=["reset-password", "alex"], input=f"{NEW}\n{NEW}\n")
    assert result.exit_code == 0 and NEW not in result.output
    assert client.get(CHANGE).status_code == 302
    assert login(client, NEW).status_code == 302
