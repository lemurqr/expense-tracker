"""Read Compose metadata and rehearse a password change on a temporary restore only."""

import argparse
import json
import re
import secrets
import subprocess

from scripts.backup_postgres import TEST_DB, docker, verify
from scripts.verify_update import checked_archive, checked_image


def current_images():
    # Never inspect the live containers' environment or connect to their database.
    result = {}
    for service in ("db", "web"):
        cid = docker("compose", "-f", "docker-compose.yml", "ps", "--no-trunc", "-q", service)
        if not re.fullmatch(r"[a-f0-9]{64}", cid):
            raise RuntimeError(f"Expected one running {service} container.")
        image = docker("container", "inspect", "--format", "{{.Image}}", cid)
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", image):
            raise RuntimeError(f"Cannot identify current {service} image.")
        if service == "db":
            mounts = json.loads(docker("container", "inspect", "--format", "{{json .Mounts}}", cid))
            data = [m for m in mounts if m["Destination"] == "/var/lib/postgresql/data"]
            if (len(data) != 1 or data[0]["Type"] != "volume"
                    or data[0].get("Name") != "expense-tracker_pgdata"):
                raise RuntimeError("Unexpected PostgreSQL data volume. Stop before switching images.")
        result[service] = (cid, image)
    return result


# The short-lived setup process receives both credentials over stdin. The
# normal web image receives only the restricted URL, never the owner secret.
SETUP = """
import sys
from scripts.provision_database import provision
owner, database = sys.argv[1:]
password = sys.stdin.readline().strip()
runtime = sys.stdin.readline().strip()
provision(f"postgresql://{owner}:{password}@127.0.0.1:5432/{database}", runtime)
"""

WEB_CHECK = """
import os, secrets, sys
runtime = sys.stdin.readline().strip()
os.environ["SECRET_KEY"] = secrets.token_hex(32)
os.environ["DATABASE_URL"] = f"postgresql://expense_app:{runtime}@127.0.0.1:5432/expense_tracker_test"
from wsgi import app
if app.config['DB_DATABASE_NAME'] != 'expense_tracker_test' or app.config.get('DB_INIT_ERROR'):
    sys.exit(10)
client = app.test_client()
health = client.get('/health/db').get_json(silent=True) or {}
if not health.get('ok') or health.get('backend') != 'postgres' or health.get('schema_version') != 17:
    sys.exit(11)
login = client.get('/login')
if login.status_code != 200 or b'csrf' not in login.data:
    sys.exit(12)
"""


def isolated_python(target, web, code, *args, secrets_input):
    if not re.fullmatch(r"[a-f0-9]{64}", target) or not re.fullmatch(r"sha256:[a-f0-9]{64}", web):
        raise ValueError("Invalid container or image ID.")
    docker("run", "--rm", "-i", "--pull=never", "--log-driver=none", "--network=container:" + target,
           "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
           "--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=64m,mode=1777",
           "--entrypoint", "python", web, "-c", code, *args,
           input_bytes=secrets_input.encode(), timeout=90)


def check_restored_app(target, web):
    if not re.fullmatch(r"[a-f0-9]{64}", target):
        raise ValueError("Invalid temporary container ID.")
    psql = ("psql", "-XAtw", "-U", "restore_check", "-d", TEST_DB, "-v", "ON_ERROR_STOP=1")
    versions = docker("exec", target, *psql, "-c", "SELECT version FROM schema_version ORDER BY version")
    before_auth = [str(n) for n in range(1, 17)]
    if versions.splitlines() not in (before_auth, before_auth + ["17"]):
        raise RuntimeError("Unexpected backup schema. Expected migrations 1 through 16 or 17.")
    password = secrets.token_hex(32)
    print("Checking password rotation on the temporary restore...", flush=True)
    docker("exec", "-i", target, *psql, "-c", r"\password restore_check",
           input_bytes=f"{password}\n{password}\n".encode(), timeout=30)
    runtime = secrets.token_hex(32)
    print("Checking schema setup and restricted web login on the temporary restore...", flush=True)
    isolated_python(target, web, SETUP, "restore_check", TEST_DB, secrets_input=f"{password}\n{runtime}\n")
    isolated_python(target, web, WEB_CHECK, secrets_input=runtime + "\n")


def prepare(folder, web_id, db_id):
    archive = checked_archive(folder)
    web = checked_image("checks", web_id)
    db = checked_image("test-db", db_id)
    current = current_images()
    for service, (_, image) in current.items():
        print(f"Current {service} image: {image[7:19]}")
    print("Existing data volume confirmed. Starting an isolated rehearsal...", flush=True)
    verify(archive, db, source=current["db"][0],
           after_restore=lambda target: check_restored_app(target, web))
    print("REHEARSAL PASSED. Running services, passwords and configuration are unchanged.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backup_folder")
    parser.add_argument("web_id")
    parser.add_argument("db_id")
    args = parser.parse_args()
    try:
        prepare(args.backup_folder, args.web_id, args.db_id)
    except subprocess.CalledProcessError as error:
        reason = {10: "application startup", 11: "database health", 12: "login page"}.get(
            error.returncode, f"Docker {error.cmd[1]} (exit {error.returncode})")
        raise SystemExit(f"Rehearsal incomplete at {reason}. No deployment performed.") from None
    except subprocess.TimeoutExpired:
        raise SystemExit("Rehearsal timed out. No deployment performed.") from None
    except (RuntimeError, OSError, ValueError) as error:
        raise SystemExit(f"Rehearsal incomplete. {error}") from None
