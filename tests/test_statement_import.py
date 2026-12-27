import io
import re
from datetime import date, timedelta
from unittest.mock import patch

import pytest
from flask import g, render_template
from flask.testing import FlaskClient
from openpyxl import Workbook
from werkzeug.datastructures import FileStorage
from tests.conftest import create_test_user

from expense_tracker import amex_statement_rows, create_app, detect_header_and_mapping, infer_category, parse_csv_transactions, spreadsheet_text
from expense_tracker.spreadsheets import MAX_ROWS, UploadError, read_transactions


def workbook_file(count=1):
    workbook = Workbook()
    workbook.active.title = "Notes"
    workbook.active.sheet_state = "hidden"
    sheet = workbook.create_sheet("Transactions")
    sheet.append(["Statement activity"])
    sheet.append(["Date", "Description", "Debit", "Credit"])
    for index in range(count):
        sheet.append([date(2026, 3, 1) + timedelta(days=index), "IGA Montreal", 12.35, None])
    sheet.append([date(2026, 4, 8), "Store refund", None, 4.50])
    stream = io.BytesIO()
    workbook.save(stream)
    stream.seek(0)
    return FileStorage(stream=stream, filename="statement.xlsx")


def test_workbook_dates_signed_amounts_and_worksheet():
    rows, name = read_transactions(workbook_file())
    assert name == "Transactions"
    header, mapping, index = detect_header_and_mapping(rows)
    assert header and index == 1
    parsed, counts = parse_csv_transactions(rows[index+1:], mapping, 1)
    assert [(r["date"], r["amount"]) for r in parsed] == [("2026-03-01", -12.35), ("2026-04-08", 4.50)]
    assert counts["skipped_rows"] == 0
    with pytest.raises(UploadError, match="visible worksheet"):
        read_transactions(workbook_file(), "Notes")


def test_csv_french_decimals_and_classification():
    content = "Date;Description;Débit;Crédit\n2026-03-01;IGA;12,34;\n2026-03-02;Return;;8,25\n"
    rows, _ = read_transactions(FileStorage(io.BytesIO(content.encode("cp1252")), filename="bank.csv"))
    _, mapping, _ = detect_header_and_mapping(rows)
    parsed, _ = parse_csv_transactions(rows[1:], mapping, 1)
    assert [row["amount"] for row in parsed] == [-12.34, 8.25]
    assert infer_category("IGA #103", "") == "Groceries"
    assert infer_category("Las Vegas hotel", "") != "Gas & Fuel"


def test_amex_payment_in_description_is_recovered_only_with_payment_label():
    headers = ["Date", "Date Processed", "Description", "Amount", "Merchant Address"]
    records = [
        ["2026-03-01", "2026-03-01", "-$123.45", "", "PAYMENT RECEIVED - THANK YOU"],
        ["2026-03-02", "2026-03-02", "-$35.12", "", "Store address"],
    ]
    _, mapping, _ = detect_header_and_mapping([headers, *records])
    rows = list(amex_statement_rows(records, headers, mapping))
    parsed, counts = parse_csv_transactions(rows, mapping, 1, bank_type="amex")
    assert [(row["amount"], row["category"]) for row in parsed] == [(123.45, "Credit Card Payments")]
    assert counts["skipped_missing_amount"] == 1
    skipped, counts = parse_csv_transactions(rows, mapping, 1, bank_type="amex", skip_payments=True)
    assert not skipped and counts["skipped_payment_rows"] == 1


def test_invalid_workbook_and_row_limits():
    with pytest.raises(UploadError, match="Could not read"):
        read_transactions(FileStorage(io.BytesIO(b"not a workbook"), filename="statement.xlsx"))
    with pytest.raises(UploadError, match="5,000 rows"):
        read_transactions(FileStorage(io.BytesIO(b"1,2,3\n" * (MAX_ROWS + 1)), filename="large.csv"))


def test_export_preserves_numbers_and_quotes_formula_text():
    assert spreadsheet_text(-12.35) == -12.35
    assert spreadsheet_text("Grocery") == "Grocery"
    assert spreadsheet_text("=1+1") == "'=1+1"


def test_missing_secret_fails_before_database_access(monkeypatch):
    monkeypatch.delenv("SECRET_KEY", raising=False)
    with pytest.raises(RuntimeError, match="SECRET_KEY"):
        create_app()


def test_rendered_upload_and_form_protection_without_database():
    # Anonymous GET and logout do not use the database. Mock startup checks only.
    with patch("expense_tracker.apply_migrations"), patch("expense_tracker.connect_db"):
        app = create_app({"TESTING": True, "SECRET_KEY": "test"})
    browser = FlaskClient(app, app.response_class)
    login = browser.get("/login")
    token = re.search(rb'name="_csrf" value="([^"]+)"', login.data).group(1).decode()
    assert browser.post("/logout").status_code == 400
    assert browser.post("/logout", data={"_csrf": token}).status_code == 302
    with app.test_request_context("/import/csv"):
        g.user = {"id": 1}
        page = render_template("import_csv.html", mapping={}, columns=[], preview_rows=[], categories=[])
    assert 'accept=".csv,.xls,.xlsx"' in page
    assert 'name="_csrf"' in page
    assert 'name="map_date"' not in page


def test_web_forms_require_their_own_session_token(postgres_test_database):
    app = create_app({"TESTING": True, "SECRET_KEY": "test"})
    browser = FlaskClient(app, app.response_class)
    other = FlaskClient(app, app.response_class)
    login = browser.get("/login")
    token = re.search(rb'name="_csrf" value="([^"]+)"', login.data).group(1).decode()
    credentials = {"username": "security-check", "password": "statement test passphrase"}
    create_test_user(app, **credentials)
    assert browser.post("/login", data=credentials).status_code == 400
    assert other.post("/login", data={**credentials, "_csrf": token}).status_code == 400
    assert browser.post("/login", data={**credentials, "_csrf": token}).status_code == 302
    assert browser.get("/dev/reset-db").status_code == 404
    assert browser.get("/init-db").status_code == 404
    assert browser.get("/logout").status_code == 405


def test_preview_confirm_preserves_hidden_rows_and_categories(postgres_test_database):
    app = create_app({"TESTING": True, "SECRET_KEY": "test"})
    client = app.test_client()
    credentials = {"username": "import-check", "password": "statement test passphrase"}
    create_test_user(app, **credentials)
    client.post("/login", data=credentials)
    file = workbook_file(26)
    preview = client.post("/import/csv", data={
        "csv_file": (file.stream, file.filename), "import_default_paid_by": "YZ",
        "mapping_signature": "previous-layout", "map_date": "3", "map_amount": "0",
    })
    assert preview.status_code == 200
    assert b"Showing 25 of 27" in preview.data
    assert b"$321.10" in preview.data and b"$4.50" in preview.data
    displayed = re.findall(rb'name="displayed_row_ids" value="(\d+)"', preview.data)
    assert len(displayed) == 25
    import_id = re.search(rb'data-import-id="([^"]+)"', preview.data).group(1).decode()
    with app.app_context():
        assert app.get_db().execute("SELECT count(*) AS n FROM expenses").fetchone()["n"] == 0
    data = {"action": "confirm", "import_id": import_id, "selected_row_ids_submitted": "1",
            "displayed_row_ids": [v.decode() for v in displayed],
            "selected_row_ids": [v.decode() for v in displayed[1:]], "import_default_paid_by": "YZ"}
    client.post("/import/csv", data=data)
    client.post("/import/csv", data=data)
    with app.app_context():
        db = app.get_db()
        assert db.execute("SELECT count(*) AS n FROM expenses").fetchone()["n"] == 26
        row = db.execute("SELECT c.name, e.paid_by, e.category_source FROM expenses e JOIN categories c "
                         "ON c.id = e.category_id WHERE e.description = 'IGA Montreal' LIMIT 1").fetchone()
        assert (row["name"], row["paid_by"], row["category_source"]) == ("Groceries", "YZ", "keyword_vendor")


@pytest.mark.parametrize("description,statement_category,manual,expected,source", [
    ("Unlisted merchant", "", "", "Groceries", "keyword_vendor"),
    ("Apple Store", "", "", "Groceries", "keyword_vendor"),
    ("Unlisted merchant", "", "Restaurants", "Restaurants", "import_override"),
    ("Unlisted merchant", "Parking", "", "Parking", "csv_mapped"),
])
def test_edited_vendor_refreshes_preview_and_import(
    postgres_test_database, description, statement_category, manual, expected, source
):
    app = create_app({"TESTING": True, "SECRET_KEY": "test"})
    client = app.test_client()
    credentials = {"username": "vendor-edit", "password": "statement test passphrase"}
    create_test_user(app, **credentials)
    client.post("/login", data=credentials)
    content = f"Date,Description,Amount,Category\n2026-03-02,{description},-12.35,{statement_category}\n"
    preview = client.post("/import/csv", data={
        "csv_file": (io.BytesIO(content.encode()), "statement.csv"), "import_default_paid_by": "DK",
    })
    import_id = re.search(rb'data-import-id="([^"]+)"', preview.data).group(1).decode()
    row_id = re.search(rb'name="displayed_row_ids" value="(\d+)"', preview.data).group(1).decode()
    ids = {"import_id": import_id, "row_id": row_id}
    if manual:
        assert client.post("/import/preview/row_update", json={**ids, "override_category": manual}).status_code == 200
    edit = client.post("/import/preview/row_update", json={**ids, "vendor": " IGA "})
    assert edit.status_code == 200
    row = edit.get_json()["row"]
    assert row["vendor_key"] == row["vendor_rule_key"] == "iga"
    assert row["category"] == expected
    if not statement_category:
        assert row["auto_category"] == "Groceries"
        assert row["suggested_source"] == "keyword_vendor"
        assert row["confidence"] == 75

    # The browser saves the vendor separately. Confirmation only sends category overrides.
    client.post("/import/csv", data={
        "action": "confirm", "import_id": import_id, "selected_row_ids_submitted": "1",
        "displayed_row_ids": [row_id], "selected_row_ids": [row_id], "import_default_paid_by": "DK",
        f"override_category_{row['row_index']}": manual,
    })
    with app.app_context():
        saved = app.get_db().execute(
            "SELECT e.vendor, c.name, e.category_source FROM expenses e "
            "LEFT JOIN categories c ON e.category_id = c.id WHERE e.description = ?", (description,)
        ).fetchone()
        assert saved is not None
        assert (saved["vendor"], saved["name"], saved["category_source"]) == ("IGA", expected, source)


def test_budget_confirmation_requires_a_validated_preview(postgres_test_database):
    app = create_app({"TESTING": True, "SECRET_KEY": "test"})
    client = app.test_client()
    credentials = {"username": "budget-check", "password": "statement test passphrase"}
    create_test_user(app, **credentials)
    client.post("/login", data=credentials)
    result = client.post("/budget/import", data={"action": "import", "preview_payload": "[]"})
    assert b"Please preview again" in result.data
    with app.app_context():
        assert app.get_db().execute("SELECT count(*) AS n FROM monthly_budgets").fetchone()["n"] == 0
