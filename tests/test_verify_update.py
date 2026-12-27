"""Offline checks for the release rehearsal. All Docker calls are mocked."""

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import verify_update as update


class UpdateChecks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name)
        self.folder = "20261212-215022-example"
        self.archive = home / "ExpenseTrackerBackups" / self.folder / "expense_tracker.dump"
        self.archive.parent.mkdir(parents=True)
        self.archive.write_bytes(b"PGDMP-example")
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.archive.with_suffix(".sha256").write_text(f"{digest}  expense_tracker.dump\n")
        self.web, self.db = "a" * 64, "b" * 64
        self.args = self.folder, self.web[:12], self.db[:12]
        self.version = "1.20 (go1.27.5 on linux/amd64; gc)"
        self.enterContext(patch.object(Path, "home", return_value=home))
        self.enterContext(patch("builtins.print"))
        self.verify = self.enterContext(patch.object(update, "verify"))
        self.docker = self.enterContext(patch.object(update, "docker", side_effect=self.simulate))

    def simulate(self, *cmd):
        if cmd[0] == "image":
            return "sha256:" + {
                "expense-tracker-check-checks:latest": self.web,
                "expense-tracker-check-test-db:latest": self.db,
            }[cmd[-1]]
        self.assertEqual(cmd[0], "run")
        for option in ("--network=none", "--read-only", "--pull=never", "--rm"):
            self.assertIn(option, cmd)
        self.assertIn(cmd[cmd.index("--entrypoint") + 2], ("sha256:" + self.web, "sha256:" + self.db))
        return self.version if cmd[-1] == "--version" else ""

    def test_uses_pinned_database_and_no_live_source(self):
        update.rehearse(*self.args)
        self.verify.assert_called_once_with(self.archive, "sha256:" + self.db, source=None)

    def test_tampered_backup_blocks_docker(self):
        self.archive.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "checksum"):
            update.rehearse(*self.args)
        self.docker.assert_not_called()

    def test_encrypted_archive_selected_and_ambiguous_legacy_blocked(self):
        encrypted = self.archive.with_suffix(".dump.enc")
        encrypted.write_bytes(b"ciphertext")
        digest = hashlib.sha256(encrypted.read_bytes()).hexdigest()
        encrypted.with_suffix(".sha256").write_text(f"{digest}  {encrypted.name}\n")
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            update.checked_archive(self.folder)
        self.archive.unlink()
        self.assertEqual(update.checked_archive(self.folder), encrypted)

    def test_changed_image_blocks_restore(self):
        self.db = "c" * 64
        with self.assertRaisesRegex(ValueError, "image changed"):
            update.rehearse(*self.args)
        self.verify.assert_not_called()

    def test_unexpected_helper_blocks_restore(self):
        self.version = "1.20 (go1.24.6 on linux/amd64; gc)"
        with self.assertRaisesRegex(ValueError, "gosu"):
            update.rehearse(*self.args)
        self.verify.assert_not_called()
