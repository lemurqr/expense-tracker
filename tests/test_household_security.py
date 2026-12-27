import re
from datetime import datetime, timedelta, timezone

import pytest

from expense_tracker import create_app
from tests.conftest import create_test_user


@pytest.fixture
def app(postgres_test_database):
    return create_app({"TESTING": True, "SECRET_KEY": "test"})


def account(app, username):
    create_test_user(app, username, "household test passphrase")
    client = app.test_client()
    assert client.post("/login", data={"username": username, "password": "household test passphrase"}).status_code == 302
    return client


def invite(owner, username="guest"):
    response = owner.post("/household", data={"invite_username": username, "confirm_share": "1"})
    assert response.cache_control.no_store
    return re.search(rb'id="invite-code">([0-9a-f]{32})<', response.data).group(1).decode()


def join(client, code):
    return client.post("/household/join", data={"code": code, "confirm_join": "1"}, follow_redirects=True).data


def membership(db, name):
    row = db.execute(
        """SELECT user_id, household_id, role FROM household_members
           JOIN users ON users.id = user_id WHERE username = ?""", (name,)
    ).fetchone()
    return tuple(row)


def test_registration_is_closed_even_with_session_token(app):
    client = app.test_client()
    assert b"/register" not in client.get("/login").data
    assert client.get("/register").status_code == 404
    assert client.post("/register", data={"username": "guest", "password": "secret"}).status_code == 404
    with app.app_context():
        assert app.get_db().execute("SELECT 1 FROM users").fetchone() is None
    account(app, "guest")
    duplicate = app.test_cli_runner().invoke(args=["create-user", "guest"], input="different passphrase\ndifferent passphrase\n")
    assert duplicate.exit_code != 0 and "already exists" in duplicate.output


def test_private_account_bound_single_use_code(app):
    owner, guest, other = (account(app, name) for name in ("owner", "guest", "other"))
    for form in ({"invite_username": "guest"}, {"confirm_share": "1"},
                 {"invite_username": "unknown", "confirm_share": "1"}):
        assert owner.post("/household", data=form).status_code == 302
    with app.app_context():
        assert app.get_db().execute("SELECT 1 FROM household_invites").fetchone() is None
    code = invite(owner)
    assert code.encode() not in owner.get("/household").data
    with owner.session_transaction() as session:
        assert code not in str(dict(session))
    with app.app_context():
        db = app.get_db()
        row = db.execute("SELECT code, token, expires_at FROM household_invites").fetchone()
        assert row["token"].startswith("v2:") and code not in (row["code"], row["token"])
        remaining = datetime.fromisoformat(row["expires_at"]) - datetime.now(timezone.utc)
        assert timedelta(hours=23) < remaining <= timedelta(hours=24)
        before = membership(db, "other")
    assert b"invalid" in join(other, code)
    assert b"Confirm that" in guest.post("/household/join", data={"code": code}, follow_redirects=True).data
    assert b"Joined household successfully" in join(guest, code)
    assert b"already used" in join(guest, code)
    invite(owner, "other")
    page = guest.get("/household").data
    assert b"Pending invitations" not in page and b"other" not in page
    with app.app_context():
        db = app.get_db()
        assert membership(db, "other") == before
        assert membership(db, "guest")[1:] == (membership(db, "owner")[1], "member")
        assert db.execute("SELECT status FROM household_invites ORDER BY id").fetchone()["status"] == "accepted"


def test_expiry_revocation_and_old_codes(app):
    owner, guest = account(app, "owner"), account(app, "guest")
    expired = invite(owner)
    with app.app_context():
        db = app.get_db()
        original = membership(db, "guest")
        uid, hid, _ = membership(db, "owner")
        db.execute("UPDATE household_invites SET expires_at = '2000-01-01T00:00:00+00:00'")
        db.execute(
            "INSERT INTO household_invites (household_id, created_by_user_id, code, token) VALUES (?, ?, ?, ?)",
            (hid, uid, "ABCD1234", "ABCD1234"),
        )
        db.commit()
    assert b"invalid" in join(guest, expired)
    assert b"invalid" in join(guest, "ABCD1234")
    revoked = invite(owner)
    invite_id = re.search(rb'name="revoke" value="(\d+)"', owner.get("/household").data).group(1).decode()
    guest.post("/household", data={"revoke": invite_id})
    assert b"Revoke" in owner.get("/household").data
    owner.post("/household", data={"revoke": invite_id})
    assert b"invalid" in join(guest, revoked)
    with app.app_context():
        assert membership(app.get_db(), "guest") == original


def test_join_preserves_both_personal_and_shared_history(app):
    owner, guest = account(app, "owner"), account(app, "guest")
    code = invite(owner)
    with app.app_context():
        db = app.get_db()
        original = membership(db, "guest")
        for personal in (0, 1):
            db.execute(
                """INSERT INTO expenses (user_id, household_id, date, amount, is_personal)
                   VALUES (?, ?, '2026-01-01', -20, ?)""",
                (*original[:2], personal),
            )
        db.commit()
    assert b"unchanged" in join(guest, code)
    with app.app_context():
        db = app.get_db()
        assert membership(db, "guest") == original
        rows = db.execute("SELECT household_id, is_personal FROM expenses ORDER BY id").fetchall()
        assert [tuple(row) for row in rows] == [(original[1], 0), (original[1], 1)]
        assert db.execute("SELECT status FROM household_invites").fetchone()["status"] == "pending"


@pytest.mark.parametrize("record", ["budget", "settlement", "preview"])
def test_other_financial_records_also_prevent_join(app, record):
    owner, guest = account(app, "owner"), account(app, "guest")
    code = invite(owner)
    with app.app_context():
        db = app.get_db()
        original = membership(db, "guest")
        uid, hid, _ = original
        if record == "budget":
            db.execute(
                """INSERT INTO monthly_budgets
                   (household_id, month, view_mode, scope_mode, category_id, budget_type, budget_amount)
                   SELECT ?, '2026-01', 'monthly', 'shared', id, 'fixed', 100
                   FROM categories WHERE user_id = ? LIMIT 1""", (hid, uid)
            )
        elif record == "settlement":
            db.execute(
                """INSERT INTO settlement_payments (household_id, date, from_person, to_person, amount, created_at)
                   VALUES (?, '2026-01-01', 'DK', 'YZ', 50, '2026-01-01')""", (hid,)
            )
        else:
            db.execute(
                """INSERT INTO import_staging (import_id, household_id, user_id, created_at, row_json)
                   VALUES ('preview', ?, ?, '2026-01-01', '{}')""", (hid, uid)
            )
        db.commit()
    assert b"unchanged" in join(guest, code)
    with app.app_context():
        db = app.get_db()
        assert membership(db, "guest") == original
        assert db.execute("SELECT status FROM household_invites").fetchone()["status"] == "pending"


def test_owner_cannot_abandon_members_and_departing_invites_are_revoked(app):
    owner, guest, other = (account(app, name) for name in ("owner", "guest", "other"))
    old_code = invite(guest, "other")
    assert b"Joined household successfully" in join(guest, invite(owner))
    assert b"invalid" in join(other, old_code)
    assert b"unchanged" in join(owner, invite(other, "owner"))
    with app.app_context():
        db = app.get_db()
        assert membership(db, "owner")[1:] == (membership(db, "guest")[1], "owner")
