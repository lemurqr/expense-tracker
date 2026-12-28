"""Save a local pg_dump and prove it restores in an isolated PostgreSQL 16 container."""

from contextlib import contextmanager
import base64
import getpass
import hashlib
import warnings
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


MAGIC = b"EXPENSE-BACKUP-1\n"


def backup_passphrase(*, confirm):
    # Refuse the getpass fallback that would echo the passphrase.
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            value = getpass.getpass("Backup passphrase: ")
            if confirm and (len(value) < 15 or not value.strip() or
                            value != getpass.getpass("Confirm backup passphrase: ")):
                raise RuntimeError("Enter a matching backup passphrase of at least 15 characters.")
        except (getpass.GetPassWarning, EOFError) as exc:
            raise RuntimeError("Use an interactive terminal with hidden input.") from exc
    return value


def cipher(passphrase, salt):
    try:
        from cryptography.fernet import Fernet
        from cryptography.hazmat.primitives.kdf.argon2 import Argon2id
    except ImportError:
        raise RuntimeError("Install the backup tools with python -m pip install -r requirements-backup.txt") from None
    key = Argon2id(salt=salt, length=32, iterations=3, lanes=4, memory_cost=65536)
    return Fernet(base64.urlsafe_b64encode(key.derive(passphrase.encode("utf-8"))))


def archive_bytes(archive, passphrase=None):
    data = archive.read_bytes()
    if archive.suffix == ".enc":
        if not data.startswith(MAGIC) or len(data) <= len(MAGIC) + 16:
            raise RuntimeError("Invalid encrypted backup.")
        secret = passphrase if passphrase is not None else backup_passphrase(confirm=False)
        salt = data[len(MAGIC):len(MAGIC) + 16]
        box = cipher(secret, salt)
        from cryptography.fernet import InvalidToken
        try:
            data = box.decrypt(data[len(MAGIC) + 16:])
        except InvalidToken:
            raise RuntimeError("Incorrect backup passphrase or damaged archive.") from None
    if not data.startswith(b"PGDMP"):
        raise RuntimeError("The output is not a PostgreSQL custom-format backup.")
    return data


def docker(*args, stdin=None, stdout=subprocess.PIPE, timeout=600, input_bytes=None, binary=False):
    result = subprocess.run(
        ["docker", *args], cwd=ROOT, check=True, timeout=timeout,
        stdin=stdin, input=input_bytes, stdout=stdout, stderr=subprocess.PIPE,
    )
    if binary:
        return result.stdout
    return result.stdout.decode("utf-8").strip() if result.stdout is not None else ""


@contextmanager
def temporary_database(image, source):
    # Use the exact installed server version. No Compose network, ports or live mounts.
    password = secrets.token_hex(24)
    target = docker(
        "run", "--detach", "--rm", "--pull=never", "--network=none", "--log-driver=none",
        "--tmpfs", "/var/lib/postgresql/data:rw,nosuid,nodev,size=1g",
        "-e", f"POSTGRES_DB={TEST_DB}", "-e", "POSTGRES_USER=restore_check",
        "-e", "POSTGRES_PASSWORD=" + password, image,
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
        yield target, connection, password
    finally:
        # Only the fresh container returned above is stopped. Docker removes it automatically.
        docker("stop", "--time", "20", target, timeout=40)


def verify(archive, image, source, *, after_restore=None, passphrase=None):
    dump = archive_bytes(archive, passphrase)
    with temporary_database(image, source) as (target, connection, _):
        docker("exec", "-i", target, "pg_restore", *connection, "--single-transaction",
               "--no-owner", "--no-privileges", "--exit-on-error", input_bytes=dump)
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


def encrypted_dump(dump, salt, box):
    if not dump.startswith(b"PGDMP"):
        raise RuntimeError("Invalid PostgreSQL backup output.")
    return MAGIC + salt + box.encrypt(dump)


def backup(*, expected_source=None, verify_image=None, after_restore=None, passphrase=None):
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
    if parent.is_symlink() or getattr(parent, "is_junction", lambda: False)():
        raise RuntimeError("Backup root must be a regular directory.")
    if passphrase is None:
        passphrase = backup_passphrase(confirm=True)
    salt = secrets.token_bytes(16)
    box = cipher(passphrase, salt)
    parent.mkdir(mode=0o700, exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix=time.strftime("%Y%m%d-%H%M%S-"), dir=parent))
    partial = directory / "expense_tracker.partial"
    archive = directory / "expense_tracker.dump.enc"
    print(f"Local backup folder: {directory}", flush=True)
    dump = docker("exec", source, "pg_dump", "-w", "-U", "expense", "-d", "expense_tracker",
                  "--exclude-table-data=public.auth_sessions", "--exclude-table-data=public.auth_limits",
                  "--format=custom", "--lock-wait-timeout=10s", binary=True)
    encrypted = encrypted_dump(dump, salt, box)
    del dump
    with partial.open("xb") as output:
        output.write(encrypted)
        output.flush()
        os.fsync(output.fileno())
    digest = hashlib.sha256(encrypted).hexdigest()
    del encrypted
    partial.rename(archive)
    print("Encrypted dump saved. Checking a restore in a temporary database...", flush=True)
    verify(archive, verify_image or image, source, after_restore=after_restore, passphrase=passphrase)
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
