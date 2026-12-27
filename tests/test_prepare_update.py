"""Exercise the update rehearsal without launching Docker or making connections."""

import json
import subprocess
import unittest
from unittest.mock import patch

from scripts import backup_postgres as backup, prepare_update as prep


class PrepareChecks(unittest.TestCase):
    def setUp(self):
        self.live = "a" * 64
        self.target = "b" * 64
        self.web = "sha256:" + "c" * 64
        self.enterContext(patch("builtins.print"))
        self.docker = self.enterContext(patch.object(prep, "docker"))
        self.versions = "\n".join(map(str, range(1, 17)))

    def test_change_only_in_restore_and_send_password_over_stdin(self):
        self.docker.side_effect = [self.versions, "", "", ""]
        prep.check_restored_app(self.target, self.web)
        schema, change, setup, web = self.docker.call_args_list
        for call in (schema, change):
            self.assertIn(self.target, call.args)
            self.assertIn(backup.TEST_DB, call.args)
            self.assertNotIn(self.live, call.args)
        self.assertIn(r"\password restore_check", change.args)
        secret = web.kwargs["input_bytes"]
        self.assertEqual(len(secret.strip()), 64)
        owner, runtime = setup.kwargs["input_bytes"].splitlines()
        self.assertEqual(change.kwargs["input_bytes"], (owner + b"\n") * 2)
        self.assertEqual(secret, runtime + b"\n")
        self.assertNotEqual(owner, runtime)
        self.assertNotIn(owner.decode(), repr(setup.args + web.args))
        self.assertNotIn(owner, secret)
        self.assertIn(backup.TEST_DB, setup.args)
        self.assertIn("--network=container:" + self.target, setup.args)
        compile(prep.SETUP, "<schema setup>", "exec")
        self.assertNotIn(secret.decode().strip(), repr(change.args + web.args))
        self.assertIn("--network=container:" + self.target, web.args)
        self.assertIn("--read-only", web.args)
        self.assertIn(self.web, web.args)
        self.assertNotIn("--volume", web.args)
        compile(prep.WEB_CHECK, "<isolated web check>", "exec")

    def test_already_upgraded_schema_is_accepted_but_newer_versions_stop(self):
        self.docker.side_effect = [self.versions + "\n17", "", "", "", self.versions + "\n17\n18"]
        prep.check_restored_app(self.target, self.web)
        with self.assertRaisesRegex(RuntimeError, "schema"):
            prep.check_restored_app(self.target, self.web)
        self.assertEqual(self.docker.call_count, 5)

    def test_schema_mismatch_stops_before_password_change(self):
        self.docker.return_value = self.versions.split("\n", 1)[1]
        with self.assertRaisesRegex(RuntimeError, "schema"):
            prep.check_restored_app(self.target, self.web)
        self.assertEqual(self.docker.call_count, 1)

    def test_unexpected_volume_blocks_restore(self):
        mounts = [{"Name": "another_project", "Type": "volume", "Destination": "/var/lib/postgresql/data"}]
        self.docker.side_effect = [self.live, self.web, json.dumps(mounts)]
        with self.assertRaisesRegex(RuntimeError, "volume"):
            prep.current_images()
        self.assertEqual([c.args[0] for c in self.docker.call_args_list], ["compose", "container", "container"])

    def test_failed_rotation_never_launches_app(self):
        self.docker.side_effect = [self.versions, subprocess.CalledProcessError(1, ["docker", "exec"])]
        with self.assertRaises(subprocess.CalledProcessError):
            prep.check_restored_app(self.target, self.web)
        self.assertEqual(self.docker.call_count, 2)
