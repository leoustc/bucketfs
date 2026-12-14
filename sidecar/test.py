#!/usr/bin/env python3
import configparser
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import tempfile
import time
import unittest

import yaml

HERE = Path(__file__).resolve().parent
MARKER = ".bucketfs-committed"
FAKE_CLI = '''#!/usr/bin/env python3
import os
from pathlib import Path
import stat
import sys
import time

state = Path(os.environ["TEST_STATE"])
runtime = Path(os.environ["BUCKETFS_RUN_DIR"])
workdir = Path(os.environ["BUCKETFS_CACHE_DIR"]) / ".fixture-data/runs/attempt-1"

def record(event):
    with (state / "calls").open("a") as calls:
        calls.write(event + "\\n")

def gate(name):
    while (state / name).exists():
        time.sleep(0.01)

if Path(sys.argv[0]).name == "chown":
    assert sys.argv[1:] == ["-R", "--", "+2345:+6789", str(workdir)]
    assert (workdir / "input.txt").is_file()
    assert not (runtime / "ready").exists()
    record("chown")
    gate("hold-chown")
else:
    command, flag, config_path = sys.argv[1:]
    assert flag == "-f" and Path(config_path) == runtime / "bucketfs.conf"
    assert stat.S_IMODE(Path(config_path).stat().st_mode) == 0o600
    assert "AWS_SECRET_ACCESS_KEY" not in os.environ
    if command == "start":
        if os.environ["BUCKETFS_SIDECAR_ATTACH"] == "1":
            record("attach")
            gate("hold-attach")
            assert workdir.is_dir()
            sys.exit(0)
        record("start")
        gate("hold-start")
        status = int(os.environ.get("START_STATUS", "0"))
        if status == 0:
            workdir.mkdir(parents=True, exist_ok=True)
            (workdir / "input.txt").write_text("seeded input\\n")
        sys.exit(status)
    assert command == "commit"
    assert not (runtime / "ready").exists()
    assert (workdir / ".bucketfs-committed").read_bytes() == b"bucketfs sync complete\\n"
    record("commit")
    gate("hold-commit")
    sys.exit(int(os.environ.get("COMMIT_STATUS", "0")))
'''


class WrapperTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.state = Path(temp.name)
        bin_dir = self.state / "bin"
        bin_dir.mkdir()
        fake = bin_dir / "bucketfs"
        fake.write_text(FAKE_CLI)
        fake.chmod(0o755)
        (bin_dir / "chown").symlink_to(fake)
        curl = bin_dir / "curl"
        curl.write_text('#!/bin/sh\ncat "$TEST_STATE/pod.json"\n')
        curl.chmod(0o755)
        auth = self.state / "kube-auth"
        auth.mkdir()
        (auth / "token").write_text("fixture token")
        self.cache = self.state / "cache"
        self.cache.mkdir(mode=0o777)
        self.runtime = self.state / "run"
        self.ready = self.runtime / "ready"
        self.workdir = self.cache / ".fixture-data/runs/attempt-1"
        self.marker = self.workdir / MARKER
        self.control = self.cache / "bucketfs-sidecar-control"
        self.set_deleting(True)
        self.env = {
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "TEST_STATE": str(self.state),
            "BUCKETFS_CACHE_DIR": str(self.cache),
            "BUCKETFS_RUN_DIR": str(self.runtime),
            "BUCKETFS_KUBE_AUTH_DIR": str(auth),
            "POD_UID": "fixture-uid",
            "POD_NAME": "fixture-pod",
            "POD_NAMESPACE": "fixture-ns",
            "BUCKETFS_BUCKET": "fixture-data",
            "BUCKETFS_ENDPOINT": "https://objects.example.test:9443/gateway",
            "BUCKETFS_REGION": "fixture-region-1",
            "BUCKETFS_PATH_STYLE": "false",
            "BUCKETFS_WORKDIR_PREFIX": "runs/attempt-1",
            "BUCKETFS_WORKDIR_UID": "2345",
            "BUCKETFS_WORKDIR_GID": "6789",
            "AWS_ACCESS_KEY_ID": "fixture-access",
            "AWS_SECRET_ACCESS_KEY": "fixture/+key=",
        }

    def set_deleting(self, deleting, uid="fixture-uid"):
        metadata = {"uid": uid}
        if deleting:
            metadata.update(deletionTimestamp="2026-01-01T00:00:00Z", deletionGracePeriodSeconds=300)
        (self.state / "pod.json").write_text(json.dumps({"metadata": metadata}))

    def run_wrapper(self, **overrides):
        process = subprocess.Popen(
            ["/bin/sh", str(HERE / "entrypoint.sh")],
            env=self.env | overrides, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, start_new_session=True,
        )

        def cleanup():
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=5)

        self.addCleanup(cleanup)
        return process

    def calls(self):
        file = self.state / "calls"
        return file.read_text().splitlines() if file.exists() else []

    def wait_for(self, predicate, process):
        deadline = time.monotonic() + 5
        while not predicate():
            if process.poll() is not None:
                self.fail(f"wrapper exited early: {process.communicate()[0]}")
            if time.monotonic() >= deadline:
                self.fail(f"timed out waiting for wrapper, calls={self.calls()}")
            time.sleep(0.01)

    def check_exit(self, process, expected, message):
        output, _ = process.communicate(timeout=5)
        self.assertEqual(process.returncode, expected, output)
        self.assertIn(message, output)
        self.assertNotIn(self.env["AWS_SECRET_ACCESS_KEY"], output)

    def test_startup_gate_and_exactly_one_term_commit(self):
        start_gate = self.state / "hold-start"
        chown_gate = self.state / "hold-chown"
        commit_gate = self.state / "hold-commit"
        for gate in (start_gate, chown_gate, commit_gate):
            gate.touch()
        process = self.run_wrapper()
        self.wait_for(lambda: self.calls() == ["start"], process)
        self.assertFalse(self.ready.exists())
        config = configparser.ConfigParser()
        config.read(self.runtime / "bucketfs.conf")
        settings = config["workdir"]
        self.assertEqual(settings["bucket"], "fixture-data")
        self.assertEqual(settings["endpoint"], "https://objects.example.test:9443/gateway")
        self.assertEqual(settings["region"], "fixture-region-1")
        self.assertEqual(settings["s3PathStyleAccess"], "false")
        self.assertEqual(settings["workdir"], "/fixture-data/runs/attempt-1")
        self.assertEqual(settings["lastuploadfile"], MARKER)
        self.assertEqual(settings["aws_secret_access_key"], "fixture/+key=")
        self.assertEqual(stat.S_IMODE(self.cache.stat().st_mode), 0o700)
        start_gate.unlink()
        self.wait_for(lambda: self.calls() == ["start", "chown"], process)
        self.assertFalse(self.ready.exists())
        chown_gate.unlink()
        self.wait_for(self.ready.exists, process)
        self.assertFalse(self.marker.exists())
        process.send_signal(signal.SIGTERM)
        self.wait_for(lambda: self.calls() == ["start", "chown", "commit"], process)
        process.send_signal(signal.SIGTERM)
        process.send_signal(signal.SIGINT)
        commit_gate.unlink()
        self.check_exit(process, 0, "commit succeeded")
        self.assertEqual(self.calls(), ["start", "chown", "commit"])

    def test_start_failure_never_commits(self):
        process = self.run_wrapper(START_STATUS="23")
        self.check_exit(process, 23, "start failed (status 23)")
        self.assertEqual(self.calls(), ["start"])
        self.assertFalse(self.ready.exists())
        self.assertFalse(self.marker.exists())

    def test_term_during_start_never_commits(self):
        gate = self.state / "hold-start"
        gate.touch()
        process = self.run_wrapper()
        self.wait_for(lambda: self.calls() == ["start"], process)
        process.send_signal(signal.SIGTERM)
        gate.unlink()
        self.check_exit(process, 1, "stopped before startup completed")
        self.assertEqual(self.calls(), ["start"])
        self.assertFalse(self.ready.exists())
        self.assertFalse(self.marker.exists())

    def test_sidecar_restart_reattaches_without_overwriting(self):
        first = self.run_wrapper()
        self.wait_for(self.ready.exists, first)
        (self.workdir / "output.txt").write_text("keep this\n")
        (self.workdir / "input.txt").write_text("edited\n")
        # Simulate container teardown, which also kills the idle child.
        os.killpg(first.pid, signal.SIGKILL)
        first.wait(timeout=5)
        gate = self.state / "hold-attach"
        gate.touch()
        restarted = self.run_wrapper()
        self.wait_for(lambda: self.calls() == ["start", "chown", "attach"], restarted)
        self.assertFalse(self.ready.exists())
        gate.unlink()
        self.wait_for(self.ready.exists, restarted)
        self.assertEqual((self.workdir / "output.txt").read_bytes(), b"keep this\n")
        self.assertEqual((self.workdir / "input.txt").read_bytes(), b"edited\n")
        self.assertFalse(self.marker.exists())
        self.assertNotIn("fixture/+key=", (self.control / "initialized").read_text())

    def test_uninitialized_start_can_retry(self):
        failed = self.run_wrapper(START_STATUS="23")
        self.check_exit(failed, 23, "start failed")
        self.assertFalse((self.control / "initialized").exists())
        retried = self.run_wrapper()
        self.wait_for(self.ready.exists, retried)
        self.assertEqual(self.calls(), ["start", "start", "chown"])

    def test_crash_before_ownership_handoff_can_retry_initialization(self):
        gate = self.state / "hold-chown"
        gate.touch()
        first = self.run_wrapper()
        self.wait_for(lambda: self.calls() == ["start", "chown"], first)
        self.assertFalse(self.ready.exists())
        os.killpg(first.pid, signal.SIGKILL)
        first.wait(timeout=5)
        self.assertFalse((self.control / "initialized").exists())
        gate.unlink()
        retry = self.run_wrapper()
        self.wait_for(self.ready.exists, retry)
        self.assertEqual(self.calls(), ["start", "chown", "start", "chown"])

    def test_identity_mismatch_fails_closed(self):
        first = self.run_wrapper()
        self.wait_for(self.ready.exists, first)
        os.killpg(first.pid, signal.SIGKILL)
        first.wait(timeout=5)
        for overrides in ({"POD_UID": "different-uid"}, {"BUCKETFS_REGION": "different-region"}):
            with self.subTest(overrides=overrides):
                restarted = self.run_wrapper(**overrides)
                self.check_exit(restarted, 1, "initialized workdir identity mismatch")
        self.workdir.rename(self.workdir.with_name("previous"))
        self.workdir.mkdir()
        self.check_exit(self.run_wrapper(), 1, "initialized workdir identity mismatch")
        self.assertEqual(self.calls(), ["start", "chown"])
        self.assertFalse(self.ready.exists())

    def test_term_without_pod_deletion_never_commits(self):
        self.set_deleting(False)
        process = self.run_wrapper()
        self.wait_for(self.ready.exists, process)
        process.send_signal(signal.SIGTERM)
        self.check_exit(process, 0, "Pod deletion not verified")
        self.assertEqual(self.calls(), ["start", "chown"])
        self.assertFalse(self.marker.exists())

    def test_workdir_writer_blocks_commit_even_on_pod_deletion(self):
        process = self.run_wrapper()
        self.wait_for(self.ready.exists, process)
        with (self.control / "writers/lock").open("rb") as writer:
            fcntl.flock(writer, fcntl.LOCK_SH)
            process.send_signal(signal.SIGTERM)
            self.check_exit(process, 1, "active writer; skipping commit")
        self.assertEqual(self.calls(), ["start", "chown"])
        self.assertFalse(self.marker.exists())

    def test_commit_failure_keeps_exit_status(self):
        process = self.run_wrapper(COMMIT_STATUS="42")
        self.wait_for(self.ready.exists, process)
        process.send_signal(signal.SIGTERM)
        self.check_exit(process, 42, "commit failed (status 42)")
        self.assertEqual(self.calls(), ["start", "chown", "commit"])
        self.assertTrue((self.control / "writers/sealed").exists())
        retry = self.run_wrapper()
        self.wait_for(self.ready.exists, retry)
        retry.send_signal(signal.SIGTERM)
        self.check_exit(retry, 0, "commit succeeded")
        self.assertEqual(self.calls(), ["start", "chown", "commit", "attach", "commit"])

    def test_prefetched_marker_prevents_readiness(self):
        self.workdir.mkdir(parents=True)
        self.marker.write_text("old attempt\n")
        process = self.run_wrapper()
        self.check_exit(process, 1, "completion marker already exists")
        self.assertEqual(self.calls(), ["start"])
        self.assertFalse(self.ready.exists())
        self.assertEqual(self.marker.read_bytes(), b"old attempt\n")

    def test_config_injection_is_rejected(self):
        for field, value, message in (
            ("AWS_SECRET_ACCESS_KEY", "invalid\n[section]", "invalid S3 credentials"),
            ("BUCKETFS_ENDPOINT", "https://objects.example.test\n[section]", "invalid BUCKETFS_ENDPOINT"),
            ("BUCKETFS_WORKDIR_PREFIX", "runs/../other", "invalid BUCKETFS_WORKDIR_PREFIX"),
        ):
            with self.subTest(field=field):
                process = self.run_wrapper(**{field: value})
                self.check_exit(process, 1, message)
        self.assertEqual(self.calls(), [])
        self.assertFalse((self.runtime / "bucketfs.conf").exists())


class BuildTests(unittest.TestCase):
    def test_release_image_requires_matching_new_tag(self):
        workflow = yaml.safe_load((HERE.parent / ".github/workflows/sidecar.yml").read_text())
        jobs = workflow["jobs"]
        publish = jobs["publish"]
        guard = publish["if"]
        self.assertIn("github.ref_type == 'tag'", guard)
        self.assertIn("github.event_name == 'push'", guard)
        self.assertEqual(publish["permissions"]["packages"], "write")
        self.assertNotIn("packages", workflow["permissions"])
        build = jobs["build"]["steps"]
        self.assertIn('[[ "$GITHUB_REF_NAME" == "$version" ]]',
                      next(step["run"] for step in build if step.get("id") == "version"))
        self.assertEqual([step["if"] for step in build if "if" in step], [guard, guard])
        steps = publish["steps"]
        check = next(step["run"] for step in steps if step.get("name") == "Require unpublished version")
        self.assertIn('push_tag "$VERSION"', steps[-1]["run"])
        self.assertIn("push_tag latest", steps[-1]["run"])
        self.assertIn("docker load", steps[-1]["run"])
        # Run just the registry guard with a shell stub. No daemon or network.
        mock = """
        curl() {
            cat >/dev/null
            case "$*" in
                *scope=*) printf '{"token":"fixture"}' ;;
                *) printf '%s\\n%s' "$BODY" "$STATUS" ;;
            esac
        }
        """
        absent = '{"errors":[{"code":"MANIFEST_UNKNOWN"}]}'
        for code, body, allowed in ((404, absent, True), (200, "{}", False),
                                    (404, "{}", False), (404, "", False), (401, absent, False), (500, "", False)):
            result = subprocess.run(["bash", "-eo", "pipefail", "-c", mock + check],
                                    env=dict(os.environ, BODY=body, STATUS=str(code),
                                             IMAGE=workflow["env"]["IMAGE"], GHCR_TOKEN="fixture",
                                             GITHUB_ACTOR="fixture", VERSION="0.0.1"),
                                    capture_output=True, timeout=4)
            self.assertEqual(result.returncode == 0, allowed, result.stderr)

    def test_context_allowlist(self):
        self.assertEqual((HERE / "Dockerfile.dockerignore").read_text().splitlines(), [
            "**", "!VERSION", "!src/", "src/**", "!src/Makefile", "!src/bucketfs.c",
            "!sidecar/", "sidecar/**", "!sidecar/entrypoint.sh", "!sidecar/namespace.sh",
        ])


if __name__ == "__main__":
    unittest.main(verbosity=2)
