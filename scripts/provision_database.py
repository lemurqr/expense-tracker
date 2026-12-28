"""One-shot schema setup, run separately from the web service in the reviewed image."""

import re

import psycopg
from psycopg import sql

from expense_tracker.db import CompatConnection
from expense_tracker.db_migrations import apply_migrations, validate_runtime_role


ROLE = "expense_app"
MARKER = "Expense Tracker restricted runtime v1"
TABLES = (
    "categories", "subcategories", "category_rules", "monthly_budgets", "expenses",
    "expense_splits", "settlement_payments", "import_staging", "audit_logs",
    "households", "household_members", "household_invites", "users",
)


def provision(owner_url, password):
    if not re.fullmatch(r"[0-9a-f]{64}", password):
        raise ValueError("Expected a generated runtime password.")
    with psycopg.connect(owner_url) as conn:
        if conn.info.dbname not in ("expense_tracker", "expense_tracker_test"):
            raise RuntimeError("Unexpected database.")
        conn.execute("SET search_path TO public")
        existing = conn.execute(
            """SELECT shobj_description(oid, 'pg_authid'), rolsuper OR rolcreatedb OR
                      rolcreaterole OR rolreplication OR rolbypassrls OR
                      EXISTS (SELECT 1 FROM pg_auth_members WHERE member = r.oid OR roleid = r.oid)
               FROM pg_roles r WHERE rolname = 'expense_app'"""
        ).fetchone()
        if existing and existing != (MARKER, False):
            raise RuntimeError("Unexpected existing database role. Setup stopped.")
        apply_migrations(CompatConnection(conn, "postgres"))
        if not existing:
            conn.execute("CREATE ROLE expense_app NOLOGIN")
            conn.execute(sql.SQL("COMMENT ON ROLE expense_app IS {}").format(sql.Literal(MARKER)))
        verifier = conn.pgconn.encrypt_password(password.encode(), ROLE.encode(), b"scram-sha-256")
        conn.execute(sql.SQL(
            "ALTER ROLE expense_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
            "NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD {}"
        ).format(sql.Literal(verifier.decode())))
        conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO expense_app").format(
            sql.Identifier(conn.info.dbname)))
        conn.execute("GRANT USAGE ON SCHEMA public TO expense_app")
        conn.execute("GRANT SELECT ON schema_version TO expense_app")
        conn.execute("GRANT SELECT, INSERT, UPDATE (password_hash) ON users TO expense_app")
        # Invitation acceptance locks both households with SELECT ... FOR UPDATE.
        # PostgreSQL requires UPDATE on at least one column for that row lock.
        conn.execute("GRANT SELECT, INSERT, UPDATE (name) ON households TO expense_app")
        conn.execute("GRANT SELECT, INSERT, UPDATE ON household_members, household_invites TO expense_app")
        conn.execute("GRANT SELECT, INSERT, DELETE ON audit_logs TO expense_app")
        conn.execute("""GRANT SELECT, INSERT, UPDATE, DELETE ON categories, subcategories,
                     category_rules, monthly_budgets, expenses, expense_splits, settlement_payments,
                     import_staging, auth_limits, auth_sessions TO expense_app""")
        for table in TABLES:
            seq = conn.execute(
                "SELECT relname FROM pg_class WHERE oid = pg_get_serial_sequence(%s, 'id')::regclass",
                ("public." + table,),
            ).fetchone()
            if seq:
                conn.execute(sql.SQL("GRANT USAGE ON SEQUENCE {} TO expense_app").format(
                    sql.Identifier("public", seq[0])))
        # Validate effective privileges, including grants inherited from PUBLIC.
        conn.execute("SET LOCAL SESSION AUTHORIZATION expense_app")
        validate_runtime_role(CompatConnection(conn, "postgres"))


if __name__ == "__main__":
    # Interactive bootstrap for a new local Compose installation only.
    import getpass
    import os
    import warnings
    from urllib.parse import urlsplit

    url = urlsplit(os.environ.get("DATABASE_URL", ""))
    if (url.hostname, url.port, url.username, url.path) != ("db", 5432, ROLE, "/expense_tracker"):
        raise SystemExit("Configure APP_DATABASE_URL for the local Compose database first.")
    warnings.simplefilter("error", getpass.GetPassWarning)
    owner = getpass.getpass("Local PostgreSQL owner password: ")
    if not owner or owner == url.password:
        raise SystemExit("Use separate owner and runtime passwords.")
    dsn = psycopg.conninfo.make_conninfo(host="db", dbname="expense_tracker", user="expense", password=owner)
    try:
        provision(dsn, url.password or "")
    except Exception:
        raise SystemExit("Database setup failed. Check the local settings and role permissions.") from None
    print("Restricted database login ready.")
