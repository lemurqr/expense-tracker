"""Switch the local expense tracker to two reviewed images with a verified backup."""

import argparse
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.parse import urlsplit

from network_access import HOST_KEY, LOGIN_KEY, access_settings
from scripts.check_tailscale import check_serve
from scripts.backup_postgres import ROOT, backup, backup_passphrase, docker
from scripts.prepare_update import SETUP, check_restored_app, current_images, isolated_python
from scripts.verify_update import checked_image


ENV = ROOT / ".env"
COMPOSE = ("compose", "-f", "docker-compose.yml")
VOLUME = "expense-tracker_pgdata"


def credentials(original, password):
    """Edit only the expected simple local settings. Never copy a live password into tests."""
    lines = original.decode("utf-8-sig").splitlines(keepends=True)
    values = {}
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        key, sep, value = line.rstrip("\r\n").partition("=")
        if not sep or key in values or not re.fullmatch("[A-Z_][A-Z_0-9]*", key):
            raise RuntimeError("Unexpected or duplicate environment setting.")
        values[key] = value
    old = values.get("POSTGRES_PASSWORD", "")
    legacy = values.get("DATABASE_URL") == f"postgresql://expense:{old}@db:5432/expense_tracker"
    app_url = values.get("APP_DATABASE_URL", "")
    if (not re.fullmatch(r"[A-Za-z0-9_+-]+", old)
            or values.get("POSTGRES_USER") != "expense"
            or values.get("POSTGRES_DB") != "expense_tracker"
            or (legacy and "APP_DATABASE_URL" in values)
            or (not legacy and ("DATABASE_URL" in values or not re.fullmatch(
                r"postgresql://expense_app:[a-f0-9]{64}@db:5432/expense_tracker", app_url)))
            or (app_url and urlsplit(app_url).password in (old, password))
            or len(values.get("SECRET_KEY", "").strip()) < 32):
        raise RuntimeError("Local credentials differ from the expected expense tracker configuration.")
    if any(key in os.environ for key in set(values) | {"APP_DATABASE_URL", "DATABASE_URL", HOST_KEY, LOGIN_KEY}):
        raise RuntimeError("Shell variables override local settings. Use a fresh PowerShell session.")
    access_settings(values)
    replacements = {"POSTGRES_PASSWORD": password}
    if legacy:
        # Keep the independent app credential stable on later upgrades so a
        # pre-activation failure can safely restart the original web container.
        replacements["DATABASE_URL"] = f"postgresql://expense_app:{secrets.token_hex(32)}@db:5432/expense_tracker"
    test = urlsplit(values.get("TEST_DATABASE_URL", ""))
    if test.password == old or test.username == "expense":
        replacements["TEST_DATABASE_URL"] = ""
    for i, line in enumerate(lines):
        key = line.partition("=")[0]
        if key in replacements:
            ending = line[len(line.rstrip("\r\n")):]
            name = "APP_DATABASE_URL" if key == "DATABASE_URL" else key
            lines[i] = f"{name}={replacements[key]}{ending}" if replacements[key] else ""
    bom = b"\xef\xbb\xbf" if original.startswith(b"\xef\xbb\xbf") else b""
    return old, bom + "".join(lines).encode("utf-8")


def write_env(expected, replacement):
    with tempfile.NamedTemporaryFile(dir=ENV.parent, prefix=".env.rotate-", delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(replacement)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            if ENV.is_symlink() or ENV.read_bytes() != expected:
                raise RuntimeError("Local settings changed during the update.")
            os.replace(temp, ENV)
        finally:
            stream.close()
            temp.unlink(missing_ok=True)


def runtime_url(settings):
    return next((line.split("=", 1)[1] for line in settings.decode("utf-8-sig").splitlines()
                 if line.startswith("APP_DATABASE_URL=")), "")


def network_settings(settings):
    lines = settings.decode("utf-8-sig").splitlines()
    return access_settings(dict(line.split("=", 1) for line in lines
                                if line.startswith((HOST_KEY + "=", LOGIN_KEY + "="))))


def check_network(db, web, settings):
    ports = web.get("ports") or []
    if (db.get("ports") or db.get("network_mode") or web.get("network_mode")
            or len(ports) != 1 or ports[0].get("host_ip") != "127.0.0.1"
            or str(ports[0].get("published")) != "8000" or ports[0].get("target") != 8000
            or ports[0].get("protocol", "tcp") != "tcp"):
        raise RuntimeError("Expected a private database and only 127.0.0.1:8000 for the web service.")
    if network_settings(settings) != access_settings(web["environment"]):
        raise RuntimeError("Compose changed the configured Tailscale access settings.")


def check_config(password, settings):
    config = json.loads(docker(*COMPOSE, "config", "--format", "json"))
    db, web = (config["services"][service] for service in ("db", "web"))
    check_network(db, web, settings)
    if (config["name"] != "expense-tracker" or config["volumes"]["pgdata"]["name"] != VOLUME
            or not any(m.get("source") == "pgdata" and m["target"] == "/var/lib/postgresql/data"
                       and m["type"] == "volume" for m in db["volumes"])
            or db["environment"]["POSTGRES_PASSWORD"] != password
            or web["environment"].get("DATABASE_URL", "") != runtime_url(settings)
            or web["environment"].get("EXPENSE_REQUIRE_POSTGRES") != "1"
            or any(key in web["environment"] for key in ("POSTGRES_PASSWORD", "TEST_DATABASE_URL"))
            or any(password in str(value) for value in web["environment"].values())
            or set(docker(*COMPOSE, "config", "--images").splitlines()) !=
            {"expense-tracker-web", "expense-tracker-db"}):
        raise RuntimeError("Compose settings do not match this deployment.")


def set_password(cid, password):
    docker("exec", "-i", cid, "psql", "-XAtw", "-U", "expense", "-d", "expense_tracker",
           "-v", "ON_ERROR_STOP=1", "-c", r"\password expense",
           input_bytes=f"{password}\n{password}\n".encode(), timeout=30)


# Only the previous image of an owner-based installation can use this override.
# No credential is placed in arguments or persisted in the Compose file.
LEGACY_COMPOSE = b"""services:
  web:
    environment:
      DATABASE_URL: ${DATABASE_URL:?Missing previous database connection}
"""


def legacy_settings(updated, password):
    url = runtime_url(updated)
    line = ("APP_DATABASE_URL=" + url).encode()
    if not url or updated.count(line) != 1:
        raise RuntimeError("Cannot safely reconstruct legacy connection settings.")
    return updated.replace(line, f"DATABASE_URL=postgresql://expense:{password}@db:5432/expense_tracker".encode())


def activate(images, *, legacy=False):
    for service, image in images.items():
        tag = f"expense-tracker-{service}:latest"
        docker("image", "tag", image, tag)
        if docker("image", "inspect", "--format", "{{.Id}}", tag) != image:
            raise RuntimeError("Docker tag does not match the selected image.")
    files = (*COMPOSE, "-f", "-") if legacy else COMPOSE
    docker(*files, "up", "-d", "--no-build", "--pull", "never", "--wait", "--wait-timeout", "120",
           input_bytes=LEGACY_COMPOSE if legacy else None, timeout=180)
    running = current_images()
    if {s: item[1] for s, item in running.items()} != images:
        raise RuntimeError("Unexpected image after switch.")
    # Read the existing operational readiness endpoint inside the web container.
    probe = ("import json,sys,urllib.request; "
             "h=json.load(urllib.request.urlopen('http://127.0.0.1:8000/health/db',timeout=4)); "
             "sys.exit(0 if h.get('ok') and h.get('backend')=='postgres' else 1)")
    for _ in range(20):
        try:
            docker("exec", running["web"][0], "python", "-c", probe, timeout=10)
            return
        except subprocess.CalledProcessError:
            time.sleep(1)
    raise RuntimeError("The web service did not report PostgreSQL ready.")


def deploy(current, images, original, old, updated, password):
    previous = {service: item[1] for service, item in current.items()}
    db, web = current["db"][0], current["web"][0]
    if current_images() != current or ENV.read_bytes() != original:
        raise RuntimeError("Running services or local settings changed. No deployment started.")
    passphrase = backup_passphrase(confirm=True)
    for service, image in previous.items():
        docker("image", "tag", image, f"expense-tracker-{service}:rollback-{image[7:19]}")
    print("Pausing web access for the final backup and isolated restore...", flush=True)
    try:
        docker("stop", "--time", "30", web, timeout=60)
        backup(expected_source=db, verify_image=images["db"], passphrase=passphrase,
               after_restore=lambda target: check_restored_app(target, images["web"]))
        print("Updating the local connection settings and database password...", flush=True)
        write_env(original, updated)
        try:
            check_config(password, updated)
        except (Exception, KeyboardInterrupt):
            write_env(updated, original)
            raise
        try:
            set_password(db, password)
            runtime = urlsplit(runtime_url(updated)).password
            if not runtime or runtime == password:
                raise RuntimeError("Missing independent application password.")
            isolated_python(db, images["web"], SETUP, "expense", "expense_tracker",
                            secrets_input=f"{password}\n{runtime}\n")
        except (Exception, KeyboardInterrupt):
            # A lost response may mean the role has already changed.
            set_password(db, old)
            write_env(updated, original)
            raise
    except (Exception, KeyboardInterrupt):
        if ENV.read_bytes() == original:
            docker("start", web)
            print("Switch cancelled. Original web container restarted.")
        else:
            print("STOP. Password synchronization is uncertain. Keep the backup and settings intact.")
        raise

    print("Starting the reviewed images with the existing database volume...", flush=True)
    try:
        activate(images)
    except (Exception, KeyboardInterrupt):
        print("Startup failed. Attempting to restart the previous images with the new password.", flush=True)
        try:
            legacy = not runtime_url(original)
            if legacy:
                # Old releases issue CREATE TABLE IF NOT EXISTS on every startup.
                # Revert only their connection format, keeping the rotated password.
                print("Restoring the previous web image's original owner access.", flush=True)
                write_env(updated, legacy_settings(updated, password))
            activate(previous, legacy=legacy)
        except (Exception, KeyboardInterrupt):
            print("ROLLBACK INCOMPLETE. Keep the backup, settings and volume intact.")
            raise
        print("ROLLBACK COMPLETE. Previous images are running with the new database password.")
        raise
    print("UPDATE COMPLETE. PostgreSQL ready, image IDs and data volume confirmed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("web_id")
    parser.add_argument("db_id")
    parser.add_argument("--from-images", nargs=2, required=True, metavar=("OLD_WEB", "OLD_DB"))
    args = parser.parse_args()
    original = ENV.read_bytes()
    password = secrets.token_hex(32)
    old, updated = credentials(original, password)
    check_config(old, original)
    host, _ = network_settings(original)
    if host:
        _, ready = check_serve(host)
        print("Private Serve route confirmed." if ready else "Enable private Serve after the switch.")
    else:
        print("Local-only access. Tailscale web requests will be rejected.")
    current = current_images()
    images = {"web": checked_image("checks", args.web_id), "db": checked_image("test-db", args.db_id)}
    for service, expected in zip(("web", "db"), args.from_images):
        before = current[service][1][7:]
        if not re.fullmatch("[0-9a-f]{12,64}", expected) or not before.startswith(expected):
            raise RuntimeError(f"Running {service} image changed since rehearsal.")
        print(f"{service}: {before[:12]} -> {images[service][7:19]}")
    print("This will pause the app, verify a fresh backup, rotate the live database password,")
    print("update .env, apply pending migrations and give the web app a restricted login.")
    if not runtime_url(original):
        print("If startup fails, rollback restores owner access only for the previous web image.")
    print("Save the new backup passphrase in your password manager. It cannot be recovered.")
    if input("Type UPDATE to proceed, or press Enter to cancel: ") != "UPDATE":
        print("Cancelled. Nothing changed.")
        return
    deploy(current, images, original, old, updated, password)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"Update incomplete. Docker {error.cmd[1]} failed (exit {error.returncode}).") from None
    except RuntimeError as error:
        raise SystemExit(f"Update incomplete. {error}") from None
    except (Exception, KeyboardInterrupt) as error:
        # Never echo subprocess arguments, credential values or server output.
        raise SystemExit(f"Update incomplete ({type(error).__name__}).") from None
