import re
import json
from datetime import datetime

import pytest

from expense_tracker import create_app
from tests.conftest import create_test_user, LIVE_DB_NAME


@pytest.fixture()
def app(postgres_test_database, monkeypatch):
    monkeypatch.setenv("TEST_DATABASE_URL", postgres_test_database)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    app = create_app({"TESTING": True, "SECRET_KEY": "test", "DATABASE": "/tmp/ignored.sqlite"})
    with app.app_context():
        app.init_db()
        db = app.get_db()
        current_database = db.execute("SELECT current_database() AS name").fetchone()["name"]
        assert current_database != LIVE_DB_NAME, "Tests must never use live database expense_tracker"
    yield app


@pytest.fixture()
def client(app):
    return app.test_client()


def register(client, username="pguser", password="fixture passphrase 2026"):
    return create_test_user(client.application, username, password)


def login(client, username="pguser", password="fixture passphrase 2026"):
    return client.post("/login", data={"username": username, "password": password}, follow_redirects=True)


def _ensure_household_for_user(db, user_id):
    membership = db.execute(
        "SELECT household_id FROM household_members WHERE user_id = ? ORDER BY id ASC LIMIT 1",
        (user_id,),
    ).fetchone()
    if membership is not None:
        return membership["household_id"]

    db.execute("INSERT INTO households (name) VALUES (?)", (f"{user_id}-household",))
    household_id = db.last_insert_id()
    db.insert_ignore(
        "household_members",
        ["household_id", "user_id", "role"],
        [household_id, user_id, "owner"],
        ["household_id", "user_id"],
    )
    db.commit()
    return household_id


def test_postgres_runtime_paths(client):
    register_response = register(client)
    assert register_response.exit_code == 0

    login_response = login(client)
    assert login_response.status_code == 200

    health = client.get("/health/db")
    assert health.status_code == 200
    payload = health.get_json()
    assert payload["backend"] == "postgres"
    assert payload["ok"] is True

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pguser",)).fetchone()
        household_id = _ensure_household_for_user(db, user["id"])
        category_count = db.execute("SELECT COUNT(*) AS count FROM categories WHERE user_id = ?", (user["id"],)).fetchone()["count"]
        assert category_count > 0

        import_id = "pg-preview"
        db.execute("DELETE FROM import_staging WHERE import_id = ?", (import_id,))
        row_payload = {
            "user_id": user["id"],
            "row_index": 0,
            "date": "2026-03-01",
            "amount": -12.34,
            "description": "PG Merchant",
            "normalized_description": "pg merchant",
            "vendor": "PG Merchant",
            "category": "Groceries",
            "confidence": 90,
            "confidence_label": "High",
            "suggested_source": "rule",
            "vendor_key": "pg merchant",
            "vendor_rule_key": "pg merchant",
            "description_rule_key": "pg merchant",
        }
        db.execute(
            """
            INSERT INTO import_staging (import_id, household_id, user_id, created_at, row_json, status)
            VALUES (?, ?, ?, ?, ?, 'preview')
            """,
            (import_id, household_id, user["id"], datetime.utcnow().isoformat(), json.dumps(row_payload)),
        )
        db.commit()

    confirm = client.post("/import/csv", data={"action": "confirm", "import_id": "pg-preview"}, follow_redirects=True)
    assert confirm.status_code == 200
    assert b"Imported 1 transaction(s)." in confirm.data

    dashboard = client.get("/dashboard")
    assert dashboard.status_code == 200
    assert b"Net settlement (this period)" in dashboard.data

    with client.application.app_context():
        db = client.application.get_db()
        expense = db.execute("SELECT id FROM expenses ORDER BY id DESC LIMIT 1").fetchone()

    bulk_delete = client.post(
        "/expenses/bulk",
        data={"action": "delete", "selected_ids": [str(expense["id"])]},
        follow_redirects=True,
    )
    assert bulk_delete.status_code == 200


def test_dashboard_loads_with_postgres_rounding(client):
    register_response = register(client, username="pgdash", password="fixture passphrase 2026")
    assert register_response.exit_code == 0

    login_response = login(client, username="pgdash", password="fixture passphrase 2026")
    assert login_response.status_code == 200

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgdash",)).fetchone()
        category = db.execute(
            "SELECT id FROM categories WHERE user_id = ? ORDER BY id ASC LIMIT 1", (user["id"],)
        ).fetchone()
        household = _ensure_household_for_user(db, user["id"])

        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-03-01", -10.125, category["id"], "Coffee", user["id"], household, "DK"),
        )
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-03-02", -20.235, category["id"], "Lunch", user["id"], household, "YZ"),
        )
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-03-03", -30.345, category["id"], "Groceries", user["id"], household, "DK"),
        )
        db.commit()

    dashboard = client.get("/dashboard")
    assert dashboard.status_code == 200


def test_postgres_shared_settlement_nets_positive_reimbursement(client):
    register_response = register(client, username="pgrefund", password="fixture passphrase 2026")
    assert register_response.exit_code == 0

    login_response = login(client, username="pgrefund", password="fixture passphrase 2026")
    assert login_response.status_code == 200

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgrefund",)).fetchone()
        household = _ensure_household_for_user(db, user["id"])
        groceries = db.execute("SELECT id FROM categories WHERE user_id = ? AND name = ?", (user["id"], "Groceries")).fetchone()
        gifts = db.execute("SELECT id FROM categories WHERE user_id = ? AND name = ?", (user["id"], "Gifts & Presents")).fetchone()

        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by, is_transfer, is_personal)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0)
            """,
            ("2026-03-01", -100, groceries["id"], "Shared groceries", user["id"], household, "DK"),
        )
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by, is_transfer, is_personal)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0)
            """,
            ("2026-03-02", 40, gifts["id"], "Shared reimbursement", user["id"], household, "YZ"),
        )
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by, is_transfer, is_personal)
            VALUES (?, ?, ?, ?, ?, ?, ?, 1, 0)
            """,
            ("2026-03-03", 40, gifts["id"], "Transfer reimbursement", user["id"], household, "YZ"),
        )
        db.commit()

    dashboard = client.get("/dashboard?month=2026-03")
    assert dashboard.status_code == 200
    text = dashboard.get_data(as_text=True)

    assert "Total shared expenses (DK+YZ)</td><td>$60.00" in text
    assert "Each share (50/50)</td><td>$30.00" in text
    assert "YZ→DK $70.00" in text


def test_postgres_household_membership_and_roles(client):
    register(client, username="dk_owner", password="fixture passphrase 2026")
    login(client, username="dk_owner", password="fixture passphrase 2026")

    with client.application.app_context():
        db = client.application.get_db()
        owner = db.execute("SELECT id FROM users WHERE username = ?", ("dk_owner",)).fetchone()
        _ensure_household_for_user(db, owner["id"])
        owner_membership = db.execute(
            "SELECT household_id, role FROM household_members WHERE user_id = ?",
            (owner["id"],),
        ).fetchone()
        assert owner_membership["role"] == "owner"

    self_invite = client.post("/household", data={"confirm_share": "1", "invite_username": "dk_owner"}, follow_redirects=True)
    assert b"cannot invite yourself" in self_invite.data.lower()

    with client.application.app_context():
        db = client.application.get_db()
        owner = db.execute("SELECT id FROM users WHERE username = ?", ("dk_owner",)).fetchone()
        owner_membership = db.execute(
            "SELECT role FROM household_members WHERE user_id = ?",
            (owner["id"],),
        ).fetchone()
        assert owner_membership["role"] == "owner"

    client.post("/logout", follow_redirects=True)
    register(client, username="yz_member", password="fixture passphrase 2026")
    login(client, username="yz_member", password="fixture passphrase 2026")
    client.post("/logout", follow_redirects=True)

    login(client, username="dk_owner", password="fixture passphrase 2026")
    invite_response = client.post("/household", data={"confirm_share": "1", "invite_username": "yz_member"}, follow_redirects=True)
    assert b"Invite created" in invite_response.data

    code = re.search(rb'id="invite-code">([a-f0-9]+)<', invite_response.data).group(1).decode()

    client.post("/logout", follow_redirects=True)
    login(client, username="yz_member", password="fixture passphrase 2026")
    join_response = client.post("/household/join", data={"code": code, "confirm_join": "1"}, follow_redirects=True)
    assert b"Joined household successfully" in join_response.data

    with client.application.app_context():
        db = client.application.get_db()
        owner = db.execute("SELECT id FROM users WHERE username = ?", ("dk_owner",)).fetchone()
        member = db.execute("SELECT id FROM users WHERE username = ?", ("yz_member",)).fetchone()
        owner_membership = db.execute(
            "SELECT household_id, role FROM household_members WHERE user_id = ?",
            (owner["id"],),
        ).fetchone()
        member_membership = db.execute(
            "SELECT household_id, role FROM household_members WHERE user_id = ?",
            (member["id"],),
        ).fetchone()
        assert member_membership["household_id"] == owner_membership["household_id"]
        assert member_membership["role"] == "member"

    client.post("/logout", follow_redirects=True)
    login(client, username="dk_owner", password="fixture passphrase 2026")
    duplicate_member_invite = client.post("/household", data={"confirm_share": "1", "invite_username": "yz_member"}, follow_redirects=True)
    assert b"already in your household" in duplicate_member_invite.data.lower()
    client.post("/logout", follow_redirects=True)
    login(client, username="yz_member", password="fixture passphrase 2026")

    member_invite = client.post("/household", data={"confirm_share": "1", "invite_username": "someone"}, follow_redirects=True)
    assert b"Only household owners can manage invitations" in member_invite.data

    second_join = client.post("/household/join", data={"code": code, "confirm_join": "1"}, follow_redirects=True)
    assert b"already used" in second_join.data.lower()

    with client.application.app_context():
        db = client.application.get_db()
        owner = db.execute("SELECT id FROM users WHERE username = ?", ("dk_owner",)).fetchone()
        owner_role = db.execute("SELECT role FROM household_members WHERE user_id = ?", (owner["id"],)).fetchone()["role"]
        assert owner_role == "owner"

    client.post("/logout", follow_redirects=True)
    login(client, username="dk_owner", password="fixture passphrase 2026")
    register(client, username="fresh_user")
    owner_invite = client.post("/household", data={"confirm_share": "1", "invite_username": "fresh_user"}, follow_redirects=True)
    assert b"Invite created" in owner_invite.data


def test_postgres_manual_expense_creation(client):
    register_response = register(client, username="pgmanual", password="fixture passphrase 2026")
    assert register_response.exit_code == 0

    login_response = login(client, username="pgmanual", password="fixture passphrase 2026")
    assert login_response.status_code == 200

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgmanual",)).fetchone()
        category = db.execute(
            "SELECT id FROM categories WHERE user_id = ? ORDER BY id ASC LIMIT 1",
            (user["id"],),
        ).fetchone()

    response = client.post(
        "/expenses/new",
        data={
            "date": "2026-04-01",
            "amount": "19.99",
            "category_id": str(category["id"]),
            "description": "Postgres manual entry",
            "paid_by": "DK",
        },
        follow_redirects=False,
    )
    assert response.status_code in {302, 200}

    with client.application.app_context():
        db = client.application.get_db()
        row = db.execute(
            "SELECT id, amount, description FROM expenses WHERE user_id = ? AND description = ?",
            (user["id"], "Postgres manual entry"),
        ).fetchone()
        assert row is not None
        assert row["amount"] == pytest.approx(19.99)


def test_postgres_expense_forms_render_for_new_and_edit(client):
    register(client, username="pgforms", password="fixture passphrase 2026")
    login(client, username="pgforms", password="fixture passphrase 2026")

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgforms",)).fetchone()
        household_id = _ensure_household_for_user(db, user["id"])
        category = db.execute(
            "SELECT id FROM categories WHERE user_id = ? ORDER BY id ASC LIMIT 1",
            (user["id"],),
        ).fetchone()
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, vendor, user_id, household_id, paid_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-04-04", -12.34, category["id"], "Render edit form", "Store", user["id"], household_id, "DK"),
        )
        expense_id = db.last_insert_id()
        db.commit()

    add_form = client.get("/expenses/new")
    assert add_form.status_code == 200

    edit_form = client.get(f"/expenses/{expense_id}/edit")
    assert edit_form.status_code == 200


def test_postgres_expense_forms_validation_rerender_is_safe(client):
    register(client, username="pgvalidationforms", password="fixture passphrase 2026")
    login(client, username="pgvalidationforms", password="fixture passphrase 2026")

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgvalidationforms",)).fetchone()
        household_id = _ensure_household_for_user(db, user["id"])
        category = db.execute(
            "SELECT id FROM categories WHERE user_id = ? ORDER BY id ASC LIMIT 1",
            (user["id"],),
        ).fetchone()
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, vendor, user_id, household_id, paid_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-04-06", -21.0, category["id"], "Validation edit form", "Store", user["id"], household_id, "DK"),
        )
        expense_id = db.last_insert_id()
        updated_at = db.execute("SELECT updated_at FROM expenses WHERE id = ?", (expense_id,)).fetchone()["updated_at"]
        db.commit()

    add_invalid = client.post(
        "/expenses/new",
        data={
            "date": "2026-04-06",
            "amount": "10",
            "category_id": str(category["id"]),
            "description": "Missing vendor add",
            "vendor": "",
        },
        follow_redirects=True,
    )
    assert add_invalid.status_code == 200

    edit_invalid = client.post(
        f"/expenses/{expense_id}/edit",
        data={
            "date": "2026-04-06",
            "amount": "-21.00",
            "category_id": str(category["id"]),
            "description": "Validation edit form",
            "vendor": "",
            "updated_at": updated_at,
        },
        follow_redirects=True,
    )
    assert edit_invalid.status_code == 200


def test_postgres_edit_expense_form_renders_when_split_rows_exist(client):
    register(client, username="pgsplitforms", password="fixture passphrase 2026")
    login(client, username="pgsplitforms", password="fixture passphrase 2026")

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgsplitforms",)).fetchone()
        household_id = _ensure_household_for_user(db, user["id"])
        categories = db.execute("SELECT id FROM categories WHERE user_id = ? ORDER BY id ASC", (user["id"],)).fetchall()
        primary = categories[0]
        secondary = categories[1] if len(categories) > 1 else categories[0]
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, vendor, user_id, household_id, paid_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-04-05", -50.0, primary["id"], "Split render form", "Market", user["id"], household_id, "DK"),
        )
        expense_id = db.last_insert_id()
        db.execute(
            """
            INSERT INTO expense_splits (expense_id, category_id, subcategory_id, amount, note, position)
            VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)
            """,
            (
                expense_id,
                primary["id"],
                None,
                -20.0,
                "Part one",
                0,
                expense_id,
                secondary["id"],
                None,
                -30.0,
                "Part two",
                1,
            ),
        )
        db.commit()

    edit_form = client.get(f"/expenses/{expense_id}/edit")
    assert edit_form.status_code == 200

def test_postgres_dashboard_transaction_filters(client):
    register(client, username="pgfilters", password="fixture passphrase 2026")
    login(client, username="pgfilters", password="fixture passphrase 2026")

    with client.application.app_context():
        db = client.application.get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", ("pgfilters",)).fetchone()
        household = _ensure_household_for_user(db, user["id"])
        categories = db.execute("SELECT id, name FROM categories WHERE user_id = ? ORDER BY id", (user["id"],)).fetchall()
        groceries = next(row for row in categories if row["name"] == "Groceries")
        restaurants = next(row for row in categories if row["name"] == "Restaurants")

        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by, category_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-05-01", -25.0, groceries["id"], "Paid by DK", user["id"], household, "DK", "rule"),
        )
        db.execute(
            """
            INSERT INTO expenses (date, amount, category_id, description, user_id, household_id, paid_by, category_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("2026-05-02", -31.0, restaurants["id"], "Paid by YZ", user["id"], household, "YZ", "rule"),
        )
        db.commit()

    resp_paid_by = client.get("/dashboard?month=2026-05&tx_paid_by=DK")
    assert resp_paid_by.status_code == 200
    assert b"Paid by DK" in resp_paid_by.data
    assert b"Paid by YZ" not in resp_paid_by.data

    resp_category = client.get(f"/dashboard?month=2026-05&tx_category_id={groceries['id']}")
    assert resp_category.status_code == 200
    assert b"Paid by DK" in resp_category.data
    assert b"Paid by YZ" not in resp_category.data

    resp_with_filters = client.get("/dashboard?month=2026-05&tx_source=rule&tx_transfer_mode=exclude")
    assert resp_with_filters.status_code == 200
