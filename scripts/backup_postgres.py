"""Save a local pg_dump and prove it restores in an isolated PostgreSQL 16 container."""

import hashlib
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
TEST_DB = "expense_tracker_test"


def docker(*args, stdin=None, stdout=subprocess.PIPE, timeout=600, input_bytes=None):
    result = subprocess.run(
        ["docker", *args], cwd=ROOT, check=True, timeout=timeout,
        stdin=stdin, input=input_bytes, stdout=stdout, stderr=subprocess.PIPE,
    )
    return result.stdout.decode("utf-8").strip() if result.stdout is not None else ""


def verify(archive, image, source, *, after_restore=None):
    # Use the exact installed server version. No Compose network, ports or live mounts.
    target = docker(
        "run", "--detach", "--rm", "--pull=never", "--network=none", "--log-driver=none",
        "--tmpfs", "/var/lib/postgresql/data:rw,nosuid,nodev,size=1g",
        "-e", f"POSTGRES_DB={TEST_DB}", "-e", "POSTGRES_USER=restore_check",
        "-e", "POSTGRES_PASSWORD=" + secrets.token_hex(24), image,
    )
    if not re.fullmatch(r"[0-9a-f]{64}", target) or target == source:
        raise RuntimeError("Could not confirm a separate restore container.")
    try:
        connection = ("-U", "restore_check", "-d", TEST_DB)
        for _ in range(60):
            try:
                # The temporary init server listens on a Unix socket only.
                docker("exec", target, "pg_isready", "-h", "127.0.0.1", *connection, timeout=8)
                break
            except subprocess.CalledProcessError as error:
                if error.returncode not in (1, 2):
                    raise
                time.sleep(1)
        else:
            raise RuntimeError("Temporary PostgreSQL server did not become ready.")
        with archive.open("rb") as stream:
            docker("exec", "-i", target, "pg_restore", *connection, "--single-transaction",
                   "--no-owner", "--no-privileges", "--exit-on-error", stdin=stream)
        result = docker(
            "exec", target, "psql", *connection, "-XAt", "-v", "ON_ERROR_STOP=1", "-c",
            "SELECT current_database(), (SELECT count(*) FROM public.users), "
            "(SELECT count(*) FROM public.expenses), (SELECT count(*) FROM public.categories), "
            "(SELECT count(*) FROM public.monthly_budgets)",
        )
        if not re.fullmatch(r"expense_tracker_test(\|[0-9]+){4}", result):
            raise RuntimeError("Could not verify the restored expense tables.")
        _, users, expenses, categories, budgets = result.split("|")
        if users == "0" or expenses == "0":
            raise RuntimeError("Expected existing users and expenses. Check the source before updating.")
        print(f"Restored {users} users, {expenses} expenses, {categories} categories, {budgets} budgets.")
        if after_restore is not None:
            after_restore(target)
    finally:
        # Only the fresh container returned above is stopped. Docker removes it automatically.
        docker("stop", "--time", "20", target, timeout=40)


def backup(*, expected_source=None, verify_image=None, after_restore=None):
    source = docker("compose", "-f", "docker-compose.yml", "ps", "--no-trunc", "-q", "db")
    if not re.fullmatch(r"[0-9a-f]{64}", source):
        raise RuntimeError("Expected one running expense-tracker database container.")
    if expected_source is not None and source != expected_source:
        raise RuntimeError("Database container changed before backup.")
    image = docker("container", "inspect", "--format", "{{.Image}}", source)
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
        raise RuntimeError("Could not identify the PostgreSQL image.")
    parent = Path.home() / "ExpenseTrackerBackups"
    if parent.resolve().is_relative_to(ROOT):
        raise RuntimeError("Backup location must be outside the repository.")
    parent.mkdir(mode=0o700, exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix=time.strftime("%Y%m%d-%H%M%S-"), dir=parent))
    partial = directory / "expense_tracker.partial"
    archive = directory / "expense_tracker.dump"
    print(f"Local backup folder: {directory}", flush=True)
    with partial.open("xb") as output:
        docker("exec", source, "pg_dump", "-w", "-U", "expense", "-d", "expense_tracker",
               "--exclude-table-data=public.auth_sessions", "--exclude-table-data=public.auth_limits",
               "--format=custom", "--lock-wait-timeout=10s", stdout=output)
        output.flush()
        os.fsync(output.fileno())
    with partial.open("rb") as stream:
        if stream.read(5) != b"PGDMP":
            raise RuntimeError("The output is not a PostgreSQL custom-format backup.")
        stream.seek(0)
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    partial.rename(archive)
    print("Dump saved. Checking a restore in a temporary database...", flush=True)
    verify(archive, verify_image or image, source, after_restore=after_restore)
    archive.with_suffix(".sha256").write_text(f"{digest}  {archive.name}\n", encoding="ascii")
    print(f"BACKUP VERIFIED: {archive}")


if __name__ == "__main__":
    try:
        backup()
    except subprocess.CalledProcessError as error:
        # Never print the command, environment, SQL data or a generated password.
        detail = error.stderr.decode("utf-8", errors="replace").lower()
        if "permission denied" in detail or "access is denied" in detail:
            print("Docker access denied. Check Docker Desktop access in your normal terminal.")
        else:
            print(f"Docker operation {error.cmd[1]} failed (exit {error.returncode}).")
        sys.exit("Backup verification incomplete. Do not update yet.")
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as error:
        if not isinstance(error, subprocess.TimeoutExpired):
            print(error)
        sys.exit("Backup verification incomplete. Do not update yet.")
