"""Exercise a real pre-upgrade dump on two disposable, network-isolated containers."""

from pathlib import Path
import secrets
import tempfile

from scripts.backup_postgres import cipher, docker, encrypted_dump, temporary_database, verify
from scripts.prepare_update import check_restored_app, isolated_python


SEED = """
import sys
from expense_tracker.db import connect_db, parse_database_config
from expense_tracker import db_migrations
import os

password = sys.stdin.readline().strip()
os.environ["TEST_DATABASE_URL"] = f"postgresql://restore_check:{password}@127.0.0.1:5432/expense_tracker_test"
config = parse_database_config(prefer_test_database_url=True)
db_migrations.MIGRATIONS = db_migrations.MIGRATIONS[:16]
with connect_db(config) as db:
    # Build a schema-16 fixture without checking the newer schema-17 requirements.
    db_migrations._ensure_schema_version_table(db)
    for version, migrate in db_migrations.MIGRATIONS:
        migrate(db)
        db.execute("INSERT INTO schema_version VALUES (?, '2026-01-01')", (version,))
        db.commit()
    db.execute("INSERT INTO users (username, password_hash) VALUES ('synthetic', 'disabled')")
    db.execute("INSERT INTO expenses (user_id, date, amount, vendor) SELECT id, '2026-01-01', -10, 'Synthetic' FROM users")
    db.commit()
"""


def main():
    def image(name):
        return docker("image", "inspect", "--format", "{{.Id}}", "expense-tracker-check-" + name + ":latest")

    web, db = image("checks"), image("test-db")
    with tempfile.TemporaryDirectory() as tmp, temporary_database(db, None) as (source, connection, password):
        isolated_python(source, web, SEED, secrets_input=password + "\n")
        dump = docker("exec", source, "pg_dump", *connection, "--format=custom",
                      "--exclude-table-data=public.auth_sessions", "--exclude-table-data=public.auth_limits",
                      binary=True)
        phrase, salt = secrets.token_hex(32), secrets.token_bytes(16)
        path = Path(tmp) / "expense_tracker.dump.enc"
        path.write_bytes(encrypted_dump(dump, salt, cipher(phrase, salt)))

        def check(target):
            check_restored_app(target, web)
            result = docker("exec", target, "psql", *connection, "-XAtw", "-c",
                            "SELECT count(*) FROM expenses WHERE vendor='Synthetic' AND amount=-10")
            if result != "1":
                raise RuntimeError("Synthetic expense changed during upgrade.")

        verify(path, db, source, passphrase=phrase, after_restore=check)
    print("Encrypted restore, schema 16 to 17 upgrade and restricted startup passed.")


if __name__ == "__main__":
    main()
