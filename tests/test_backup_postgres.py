"""No Docker access. Simulate the Docker CLI and keep every file in a temporary directory."""

from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import backup_postgres as backup


SOURCE, TARGET, IMAGE = "a" * 64, "b" * 64, "sha256:" + "c" * 64
DUMP = b"PGDMP\x00\x80\xff\r\n"


class BackupChecks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.calls = []
        self.addCleanup(patch.stopall)
        patch.object(Path, "home", return_value=self.home).start()
        patch.object(backup, "ROOT", self.home / "repo").start()
        patch.object(backup.subprocess, "run", side_effect=self.simulate).start()
        patch("builtins.print").start()
        self.target = TARGET
        self.counts = b"expense_tracker_test|2|110|32|0"
        self.dump = DUMP
        self.secret = "test only backup passphrase"
        patch.object(backup, "backup_passphrase", return_value=self.secret).start()

    def simulate(self, cmd, **options):
        self.calls.append(cmd)
        output = b""
        if cmd[1] == "compose":
            output = SOURCE.encode()
        elif cmd[1] == "container":
            output = IMAGE.encode()
        elif cmd[1] == "run":
            self.assertIn("--network=none", cmd)
            self.assertIn("--tmpfs", cmd)
            self.assertIn("POSTGRES_DB=expense_tracker_test", cmd)
            self.assertEqual(cmd[-1], IMAGE)
            output = self.target.encode()
        elif cmd[1:3] == ["exec", SOURCE]:
            self.assertEqual(cmd[3], "pg_dump")
            self.assertIn("--exclude-table-data=public.auth_sessions", cmd)
            self.assertIn("--exclude-table-data=public.auth_limits", cmd)
            output = self.dump
        elif cmd[1] == "exec":
            self.assertIn(TARGET, cmd)
            self.assertIn("expense_tracker_test", cmd)
            if "pg_restore" in cmd:
                self.assertEqual(options["input"], DUMP)
                self.assertIn("--exit-on-error", cmd)
            if "psql" in cmd:
                output = self.counts
        elif cmd[1] == "stop":
            self.assertEqual(cmd[-1], TARGET)
        else:
            self.fail("Unexpected Docker operation")
        return subprocess.CompletedProcess(cmd, 0, output, b"")

    def test_restores_exact_bytes_and_keeps_distinct_backups(self):
        backup.backup()
        backup.backup()
        self.assertEqual(len(list(self.home.rglob("*.sha256"))), 2)
        archives = list(self.home.rglob("*.dump.enc"))
        self.assertEqual(len(archives), 2)
        self.assertFalse(list(self.home.rglob("*.dump")))
        self.assertNotEqual(archives[0].read_bytes(), archives[1].read_bytes())
        for path in archives:
            self.assertNotIn(DUMP, path.read_bytes())
            self.assertEqual(backup.archive_bytes(path, self.secret), DUMP)
        self.assertNotIn(self.secret, repr(self.calls))

    def test_wrong_secret_or_corruption_stops_before_docker(self):
        backup.backup()
        archive = next(self.home.rglob("*.dump.enc"))
        self.calls.clear()
        with self.assertRaisesRegex(RuntimeError, "passphrase"):
            backup.verify(archive, IMAGE, SOURCE, passphrase="wrong")
        data = bytearray(archive.read_bytes())
        data[len(data) // 2] ^= 1
        archive.write_bytes(data)
        with self.assertRaisesRegex(RuntimeError, "damaged"):
            backup.verify(archive, IMAGE, SOURCE, passphrase=self.secret)
        self.assertFalse(self.calls)

    def test_container_change_blocks_dump(self):
        with self.assertRaisesRegex(RuntimeError, "changed"):
            backup.backup(expected_source=TARGET)
        self.assertEqual(len(self.calls), 1)
        self.assertFalse(list(self.home.iterdir()))

    def test_backup_runs_rehearsal_on_temporary_target(self):
        seen = []
        backup.backup(expected_source=SOURCE, verify_image=IMAGE, after_restore=seen.append)
        self.assertEqual(seen, [TARGET])
        self.assertEqual(len(list(self.home.rglob("*.sha256"))), 1)

    def test_refuses_source_as_target_before_restore_or_stop(self):
        self.target = SOURCE
        with self.assertRaises(RuntimeError):
            backup.backup()
        self.assertEqual(self.calls[-1][1], "run")

    def test_failed_rehearsal_stops_only_the_restore_container(self):
        archive = self.home / "sample.dump"
        archive.write_bytes(DUMP)

        def fail_check(target):
            self.assertEqual(target, TARGET)
            self.assertIn("psql", self.calls[-1])
            raise RuntimeError("web check failed")

        with self.assertRaisesRegex(RuntimeError, "web check failed"):
            backup.verify(archive, IMAGE, SOURCE, after_restore=fail_check)
        self.assertEqual(self.calls[-1], ["docker", "stop", "--time", "20", TARGET])

    def test_truncated_output_is_not_marked_complete(self):
        self.dump = b""
        with self.assertRaises(RuntimeError):
            backup.backup()
        self.assertFalse(list(self.home.rglob("*.dump*")))

    def test_empty_restore_stops_only_temporary_container_and_keeps_dump(self):
        self.counts = b"expense_tracker_test|0|0|0|0"
        with self.assertRaises(RuntimeError):
            backup.backup()
        self.assertEqual(self.calls[-1][1], "stop")
        self.assertTrue(list(self.home.rglob("*.dump.enc")))
        self.assertFalse(list(self.home.rglob("*.sha256")))
