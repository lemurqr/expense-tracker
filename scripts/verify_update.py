"""Rehearse a verified backup on the scanned local image, without live access."""

import argparse
import hashlib
from pathlib import Path
import re
import subprocess

from scripts.backup_postgres import docker, verify


def checked_image(service, expected):
    if not re.fullmatch(r"[a-f0-9]{12,64}", expected):
        raise ValueError("Use an image ID from the local Docker Images list.")
    image = docker("image", "inspect", "--format", "{{.Id}}",
                   f"expense-tracker-check-{service}:latest")
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", image) or not image.startswith("sha256:" + expected):
        raise ValueError(f"The {service} image changed. Review the new scan before continuing.")
    return image


def checked_archive(folder):
    if not re.fullmatch(r"[0-9]{8}-[0-9]{6}-[a-z0-9_-]+", folder):
        raise ValueError("Provide just the dated backup folder name.")
    base = Path.home() / "ExpenseTrackerBackups"
    directory = base / folder
    archive = directory / "expense_tracker.dump.enc"
    legacy = directory / "expense_tracker.dump"
    if not archive.exists() and not archive.is_symlink() and not archive.with_suffix(".sha256").exists():
        archive = legacy
    elif legacy.exists():
        raise ValueError("Ambiguous backup folder. Keep encrypted and legacy dumps separate.")
    checksum = archive.with_suffix(".sha256")
    for path in (base, directory, archive, checksum):
        if (path.is_symlink() or getattr(path, "is_junction", lambda: False)()
                or not path.resolve().is_relative_to(base.resolve())):
            raise ValueError("Backup must be inside ExpenseTrackerBackups.")
    with archive.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if checksum.read_text(encoding="ascii").strip() != f"{digest}  {archive.name}":
        raise ValueError("Backup checksum mismatch. Keep the original backup and investigate.")
    return archive


def rehearse(folder, web_id, db_id):
    archive = checked_archive(folder)
    web = checked_image("checks", web_id)
    db = checked_image("test-db", db_id)
    isolated = ("run", "--rm", "--network=none", "--read-only", "--pull=never",
                "--cap-drop=ALL", "--security-opt=no-new-privileges", "--entrypoint")
    version = docker(*isolated, "/usr/local/bin/gosu", db, "--version")
    print("Database helper:", version)
    if not version.startswith("1.20 (go1.27.5 "):
        raise ValueError("Unexpected gosu build. Review the database image.")
    for name, image in (("Web", web), ("Database", db)):
        module = docker(*isolated, "/usr/bin/find", image, "/usr", "-path", "*/CPAN/Meta/YAML.pm")
        print(f"{name} CPAN::Meta::YAML under /usr:", "present" if module else "not found")
    print("Checksum and image IDs match. Restoring into isolated expense_tracker_test...", flush=True)
    # No source container exists in this mode. Only the new restore container is used.
    verify(archive, db, source=None)
    print("RESTORE CHECK PASSED. Compare the counts with the original backup.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backup_folder")
    parser.add_argument("web_id")
    parser.add_argument("db_id")
    args = parser.parse_args()
    try:
        rehearse(args.backup_folder, args.web_id, args.db_id)
    except subprocess.CalledProcessError as error:
        # Never echo Docker arguments, generated passwords or pg_restore output.
        raise SystemExit(f"Docker {error.cmd[1]} failed (exit {error.returncode}). Check incomplete.") from None
    except subprocess.TimeoutExpired:
        raise SystemExit("Docker timed out. Check incomplete.") from None
    except (ValueError, RuntimeError, OSError) as error:
        raise SystemExit(f"Check incomplete. {error}") from None
