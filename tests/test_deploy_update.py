"""Offline deployment tests. Simulated Docker, synthetic settings and no database."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import deploy_update as update


OLD, NEW = "fake_old", "e" * 64
ORIGINAL = (
    f"# local\r\nPOSTGRES_USER=expense\r\nPOSTGRES_DB=expense_tracker\r\n"
    f"POSTGRES_PASSWORD={OLD}\r\nDATABASE_URL=postgresql://expense:{OLD}@db:5432/expense_tracker\r\n"
    f"TEST_DATABASE_URL=postgresql://expense:{OLD}@db:5432/expense_tracker_test\r\n"
    f"SECRET_KEY={'z'*32}\r\n"
).encode()
CURRENT = {"db": ("a" * 64, "sha256:" + "b" * 64), "web": ("c" * 64, "sha256:" + "d" * 64)}
IMAGES = {"web": "sha256:" + "1" * 64, "db": "sha256:" + "2" * 64}


class Deployment(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.env = Path(directory) / ".env"
        self.env.write_bytes(ORIGINAL)
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.enterContext(patch.object(update, "ENV", self.env))
        self.output = self.enterContext(patch("builtins.print"))
        self.current = self.enterContext(patch.object(update, "current_images", return_value=CURRENT))
        self.backup = self.enterContext(patch.object(update, "backup"))
        self.config = self.enterContext(patch.object(update, "check_config"))
        self.docker = self.enterContext(patch.object(update, "docker"))
        self.tags = {}
        self.docker.side_effect = self.simulate
        self.fail_rotation = self.fail_start = False
        self.overrides = []
        self.passphrase = self.enterContext(patch.object(update, "backup_passphrase", return_value="test secret"))
        self.setup_db = self.enterContext(patch.object(update, "isolated_python"))
        self.updated = update.credentials(ORIGINAL, NEW)[1]

    def simulate(self, *args, **kwargs):
        self.assertNotIn(OLD, repr(args))
        self.assertNotIn(NEW, repr(args))
        if args[:2] == ("image", "tag"):
            self.tags[args[-1]] = args[-2]
        elif args[:2] == ("image", "inspect"):
            return self.tags[args[-1]]
        elif args[:3] == ("exec", "-i", CURRENT["db"][0]):
            self.backup.assert_called_once()
            self.assertEqual(self.env.read_bytes(), self.updated)
            self.assertEqual(args[-1], r"\password expense")
            if self.fail_rotation:
                self.fail_rotation = False
                raise subprocess.CalledProcessError(1, args)
        elif args[0] == "compose":
            self.overrides.append(kwargs.get("input_bytes"))
            if kwargs.get("input_bytes"):
                self.assertEqual(args[3:5], ("-f", "-"))
                self.assertEqual(self.tags["expense-tracker-web:latest"], CURRENT["web"][1])
                self.assertNotIn(NEW.encode(), kwargs["input_bytes"])
            self.assertIn("--no-build", args)
            self.assertEqual(args[args.index("--pull") + 1], "never")
            if self.fail_start:
                self.fail_start = False
                raise subprocess.CalledProcessError(1, args)
            self.current.return_value = {
                key: (item[0], self.tags[f"expense-tracker-{key}:latest"]) for key, item in CURRENT.items()
            }
        elif args[0] == "exec":
            self.assertIn("/health/db", args[-1])
        else:
            self.assertIn(args[0], ("stop", "start"))
            self.assertEqual(args[-1], CURRENT["web"][0])

    def run_update(self):
        update.deploy(CURRENT, IMAGES, ORIGINAL, OLD, self.updated, NEW)

    def test_success_keeps_previous_images_and_changes_only_db_settings(self):
        self.run_update()
        self.assertNotIn(OLD.encode(), self.env.read_bytes())
        self.assertNotIn(b"TEST_DATABASE_URL", self.updated)
        self.assertIn(b"# local\r\n", self.updated)
        self.assertEqual(self.updated.count(NEW.encode()), 1)
        self.assertNotIn(b"\nDATABASE_URL=", self.updated)
        runtime = update.urlsplit(update.runtime_url(self.updated))
        self.assertEqual(runtime.username, "expense_app")
        self.assertNotIn(runtime.password, (OLD, NEW))
        self.assertEqual(self.setup_db.call_args.kwargs["secrets_input"], f"{NEW}\n{runtime.password}\n")
        self.assertNotIn(runtime.password, repr(self.setup_db.call_args.args))
        self.assertEqual(self.backup.call_args.kwargs["passphrase"], "test secret")
        self.assertEqual(list(self.env.parent.iterdir()), [self.env])
        for name, (_, image) in CURRENT.items():
            self.assertEqual(self.tags[f"expense-tracker-{name}:rollback-{image[7:19]}"], image)
            self.assertEqual(self.tags[f"expense-tracker-{name}:latest"], IMAGES[name])
        self.assertEqual(self.backup.call_args.kwargs["verify_image"], IMAGES["db"])
        self.assertEqual(self.backup.call_args.kwargs["expected_source"], CURRENT["db"][0])
        self.assertNotIn(NEW, repr(self.output.call_args_list))

    def test_backup_failure_restarts_web_without_rotation(self):
        self.backup.side_effect = RuntimeError("failed restore")
        with self.assertRaises(RuntimeError):
            self.run_update()
        self.assertEqual(self.env.read_bytes(), ORIGINAL)
        self.assertFalse(any(c.args[0] == "exec" for c in self.docker.call_args_list))
        self.docker.assert_called_with("start", CURRENT["web"][0])

    def test_invalid_compose_reverts_env_before_restart(self):
        self.config.side_effect = RuntimeError("config rejected")
        with self.assertRaises(RuntimeError):
            self.run_update()
        self.assertEqual(self.env.read_bytes(), ORIGINAL)
        self.docker.assert_called_with("start", CURRENT["web"][0])

    def test_rotation_failure_resynchronizes_original_settings(self):
        self.fail_rotation = True
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_update()
        inputs = [c.kwargs["input_bytes"] for c in self.docker.call_args_list if "input_bytes" in c.kwargs]
        self.assertEqual(inputs, [f"{p}\n{p}\n".encode() for p in (NEW, OLD)])
        self.assertEqual(self.env.read_bytes(), ORIGINAL)
        self.docker.assert_called_with("start", CURRENT["web"][0])

    def test_failed_launch_restores_previous_images_with_new_password(self):
        self.fail_start = True
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_update()
        self.assertEqual(self.current.return_value, CURRENT)
        self.assertEqual(self.overrides, [None, update.LEGACY_COMPOSE])
        restored = self.env.read_bytes()
        self.assertEqual(update.runtime_url(restored), "")
        self.assertIn(f"DATABASE_URL=postgresql://expense:{NEW}@db:5432/expense_tracker".encode(), restored)
        self.assertNotIn(b"TEST_DATABASE_URL", restored)
        self.assertEqual(update.credentials(restored, "f" * 64)[0], NEW)
        self.assertIn("ROLLBACK COMPLETE", repr(self.output.call_args_list))

    def test_restricted_rollback_never_gets_owner_override(self):
        original = self.updated
        self.env.write_bytes(original)
        old, self.updated = update.credentials(original, "f" * 64)
        self.fail_start = True
        with self.assertRaises(subprocess.CalledProcessError):
            update.deploy(CURRENT, IMAGES, original, old, self.updated, "f" * 64)
        self.assertEqual(self.overrides, [None, None])
        self.assertEqual(update.runtime_url(self.env.read_bytes()), update.runtime_url(original))

    def test_subsequent_upgrade_keeps_separate_login(self):
        old, updated = update.credentials(self.updated, "f" * 64)
        self.assertEqual(old, NEW)
        self.assertEqual(update.runtime_url(updated), update.runtime_url(self.updated))

    def test_provision_failure_restores_previous_settings_and_web(self):
        self.setup_db.side_effect = RuntimeError("setup failed")
        with self.assertRaisesRegex(RuntimeError, "setup failed"):
            self.run_update()
        self.assertEqual(self.env.read_bytes(), ORIGINAL)
        self.docker.assert_called_with("start", CURRENT["web"][0])

    def test_intervening_edit_blocks_update(self):
        self.env.write_bytes(ORIGINAL + b"# changed")
        with self.assertRaises(RuntimeError):
            self.run_update()
        self.docker.assert_not_called()

    def test_shell_override_blocks_update(self):
        os.environ["POSTGRES_PASSWORD"] = "override"
        with self.assertRaises(RuntimeError):
            update.credentials(ORIGINAL, NEW)

    def test_cancel_or_different_old_id_prevents_changes(self):
        args = ["deploy", "1"*12, "2"*12, "--from-images", "d"*12, "b"*12]
        with patch.object(update, "checked_image", side_effect=list(IMAGES.values()) * 2), \
                patch("sys.argv", args), patch("builtins.input", return_value=""):
            update.main()
            args[-1] = "0"*12
            with self.assertRaisesRegex(RuntimeError, "changed"):
                update.main()
        self.docker.assert_not_called()
        self.backup.assert_not_called()
        self.assertEqual(self.env.read_bytes(), ORIGINAL)
