import importlib.util
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

APP_PATH = Path(__file__).resolve().parents[1] / "demo" / "app.py"
SPEC = importlib.util.spec_from_file_location("fleetpulse_demo_app", APP_PATH)
demo_app = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(demo_app)


class HangingProcess:
    pid = 424242

    def __init__(self):
        self.terminated = False
        self.killed = False
        self.waits = []

    def poll(self):
        return None

    def terminate(self):
        self.terminated = True

    def kill(self):
        self.killed = True

    def wait(self, timeout=None):
        self.waits.append(timeout)
        if len(self.waits) == 1:
            raise subprocess.TimeoutExpired("runner", timeout)
        return 0


class DemoAppTests(unittest.TestCase):
    def test_server_close_stops_running_process(self):
        with tempfile.TemporaryDirectory() as folder:
            app = demo_app.App(0, Path(folder))
            process = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                start_new_session=os.name != "nt",
            )
            app.run = SimpleNamespace(process=process)
            try:
                app.server_close()
                self.assertIsNotNone(process.poll())
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()

    def test_server_close_escalates_to_kill_after_timeout(self):
        process = HangingProcess()
        with tempfile.TemporaryDirectory() as folder:
            app = demo_app.App(0, Path(folder))
            app.run = SimpleNamespace(process=process)
            with mock.patch.object(demo_app.os, "name", "nt"):
                app.server_close()
        self.assertTrue(process.terminated)
        self.assertTrue(process.killed)
        self.assertEqual(process.waits, [3, None])

    def test_open_option_uses_webbrowser(self):
        with tempfile.TemporaryDirectory() as folder:
            argv = ["app.py", "--open", "--output", folder]
            with mock.patch("webbrowser.open") as open_browser, \
                    mock.patch.object(demo_app.App, "serve_forever"), \
                    mock.patch.object(demo_app.subprocess, "run") as subprocess_run, \
                    mock.patch.object(sys, "argv", argv), \
                    mock.patch("sys.stdout", new_callable=io.StringIO):
                demo_app.main()
        self.assertEqual(open_browser.call_count, 1)
        self.assertRegex(open_browser.call_args.args[0], r"^http://127\.0\.0\.1:\d+$")
        subprocess_run.assert_not_called()

    def test_default_output_dir_is_platform_aware(self):
        with tempfile.TemporaryDirectory() as folder:
            home = Path(folder) / "home"
            local = Path(folder) / "local"
            state = Path(folder) / "state"
            self.assertEqual(
                demo_app.default_output_dir("win32", home, {"LOCALAPPDATA": str(local)}),
                local / "FleetPulse" / "live",
            )
            self.assertEqual(
                demo_app.default_output_dir("win32", home, {}),
                home / "AppData" / "Local" / "FleetPulse" / "live",
            )
            self.assertEqual(
                demo_app.default_output_dir("darwin", home, {}),
                home / "Library" / "Application Support" / "FleetPulse" / "live",
            )
            self.assertEqual(
                demo_app.default_output_dir("linux", home, {"XDG_DATA_HOME": str(state)}),
                state / "FleetPulse" / "live",
            )
            self.assertEqual(
                demo_app.default_output_dir("linux", home, {}),
                home / ".local" / "share" / "FleetPulse" / "live",
            )


if __name__ == "__main__":
    unittest.main()
