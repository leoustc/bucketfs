"""Non-privileged lifecycle regression tests with loopback S3 endpoints."""

import concurrent.futures
import contextlib
import hashlib
import http.server
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape


REAL_BINARY = Path(sys.argv.pop(1)).resolve()
TEST_BINARY = Path(sys.argv.pop(1)).resolve()


class FakeS3(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), S3Handler)
        self.objects = {}
        self.operations = []
        self.failed_puts = set()
        self.failed_gets = set()
        self.invalid_pagination = False
        self.put_started = threading.Event()
        self.put_continue = threading.Event()
        self.put_continue.set()

    @property
    def endpoint(self):
        return f"http://127.0.0.1:{self.server_port}"


class S3Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, status, body=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(body)

    def do_HEAD(self):
        key = urlsplit(self.path).path
        body = self.server.objects.get(key)
        self.respond(404 if body is None else 200, body or b"")

    def do_GET(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        self.server.operations.append(("GET", self.path))
        if "list-type" in query:
            if self.server.invalid_pagination:
                self.respond(200, b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>")
                return
            prefix = url.path + "/" + query.get("prefix", [""])[0]
            items = "".join(
                f"<Contents><Key>{escape(key[len(url.path) + 1:])}</Key></Contents>"
                for key in sorted(self.server.objects)
                if key.startswith(prefix)
            )
            self.respond(200, (
                "<ListBucketResult><IsTruncated>false</IsTruncated>"
                f"{items}</ListBucketResult>"
            ).encode())
        elif url.path in self.server.failed_gets:
            self.respond(503, b"transient error")
        else:
            body = self.server.objects.get(url.path)
            self.respond(404 if body is None else 200, body or b"")

    def do_PUT(self):
        key = urlsplit(self.path).path
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.operations.append(("PUT", key))
        self.server.put_started.set()
        self.server.put_continue.wait(timeout=8)
        if key in self.server.failed_puts:
            self.respond(500)
        else:
            self.server.objects[key] = body
            self.respond(200)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="bucketfs-test-")
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.cache = self.base / "cache"
        self.config = self.base / "bucketfs.conf"
        self.events = self.base / "events"
        self.mounts = self.base / "mounts"
        self.mounts.mkdir()
        self.control_dir = Path(f"/tmp/bucketfs-{os.geteuid()}")
        self.logs = set()
        self.env = dict(os.environ, BFS_TEST_MOUNTS=str(self.mounts),
                        BFS_TEST_DEFAULT_CONFIG=str(self.config),
                        BFS_TEST_EVENTS=str(self.events), NO_PROXY="127.0.0.1")
        self.addCleanup(self.clean_runtime)

    def clean_runtime(self):
        for socket_path, log_path in self.logs:
            if socket_path.is_socket():
                for pid, action, _ in reversed(self.read_events()):
                    if action == "fuse-mounted":
                        with contextlib.suppress(ProcessLookupError):
                            os.kill(int(pid), signal.SIGTERM)
                        break
                self.wait_for(lambda: not socket_path.exists())
            log_path.unlink(missing_ok=True)

    def endpoint(self):
        server = FakeS3()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close():
            server.put_continue.set()
            server.shutdown()
            server.server_close()
            thread.join()
        self.addCleanup(close)
        return server

    def bucket(self, name):
        return f"{self.base.name}-{name}"

    def write_config(self, *settings, path=None):
        path = path or self.config
        sections = []
        for bucket, server, writable in settings:
            sections.append(
                f"[{bucket}]\nbucket = {bucket}\nendpoint = {server.endpoint}\n"
                f"region = us-east-1\ncachepath = {self.cache}\n"
                "aws_access_key_id = fake-only\naws_secret_access_key = fake-only\n"
                "download_retries = 1\n"
                + (f"workdir = /{bucket}/job/\nlastuploadfile = status/done\n" if writable else "")
            )
        path.write_text("\n".join(sections))
        path.chmod(0o600)
        digest = hashlib.sha256(str(path.resolve()).encode()).hexdigest()
        self.logs.add((self.control_dir / f"{digest}.sock", self.control_dir / f"{digest}.log"))
        return path

    def run_cli(self, *args, env=None, binary=TEST_BINARY):
        return subprocess.run(
            [str(binary), *map(str, args)], env=env or self.env,
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=12,
        )

    def start(self, path=None, env=None):
        return self.run_cli("start", "-f", path or self.config, env=env)

    def commit(self, path=None):
        return self.run_cli("commit", "-f", path or self.config)

    def read_events(self):
        if not self.events.exists():
            return []
        return [line.split(maxsplit=2) for line in self.events.read_text().splitlines()]

    def wait_for(self, condition):
        end = time.monotonic() + 5
        while time.monotonic() < end:
            if condition():
                return
            time.sleep(0.01)
        self.fail("condition was not reached")

    def workdir(self, bucket):
        return self.cache / f".{bucket}" / "job"

    def write_outputs(self, bucket):
        root = self.workdir(bucket)
        (root / "data").write_bytes(b"new data")
        (root / "status").mkdir()
        (root / "status" / "done").write_bytes(b"current marker")

    def test_cli(self):
        for option in ("--kill", "-foreground", "-g", "-c"):
            with self.subTest(option=option):
                self.assertNotEqual(
                    self.run_cli("start", "-f", self.config, option, binary=REAL_BINARY).returncode, 0
                )
        for argv in (("stop", "-f", self.config), ("commit", "-f"), ("start", "--help")):
            self.assertNotEqual(self.run_cli(*argv, binary=REAL_BINARY).returncode, 0)
        help_output = self.run_cli("--help", binary=REAL_BINARY)
        self.assertEqual(help_output.returncode, 0)
        self.assertEqual(help_output.stdout.splitlines()[1:], [
            "  bucketfs start [-f <config>]", "  bucketfs commit [-f <config>]",
            "Default configuration: /etc/bucketfs/config",
        ])
        version = Path(__file__).resolve().parents[1].joinpath("VERSION").read_text().strip()
        self.assertEqual(self.run_cli("--version", binary=REAL_BINARY).stdout.strip(), version)

    def test_default_configuration_and_override_share_the_runtime(self):
        for command in ("start", "commit"):
            result = self.run_cli(command)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("cannot use the requested configuration", result.stderr)
        self.assertEqual(self.read_events(), [])

        s3 = self.endpoint()
        bucket = self.bucket("default")
        self.write_config((bucket, s3, True))
        for implicit_start in (True, False):
            with self.subTest(implicit_start=implicit_start):
                started = self.run_cli("start") if implicit_start else self.start()
                self.assertEqual(started.returncode, 0, started.stderr)
                self.write_outputs(bucket)
                committed = self.commit() if implicit_start else self.run_cli("commit")
                self.assertEqual(committed.returncode, 0, committed.stderr)
        marker = f"/{bucket}/job/status/done"
        self.assertEqual(s3.operations.count(("PUT", marker)), 2)

    def test_commit_without_daemon(self):
        s3 = self.endpoint()
        self.write_config((self.bucket("absent"), s3, True))
        result = self.run_cli("commit", "-f", self.config, binary=REAL_BINARY)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("no active daemon", result.stderr)
        self.assertEqual(s3.operations, [])

    def test_prefetch_failure_and_fresh_retry(self):
        s3 = self.endpoint()
        bucket = self.bucket("prefetch")
        key = f"/{bucket}/job/input"
        s3.objects[key] = b"input"
        s3.failed_gets.add(key)
        self.write_config((bucket, s3, True))
        self.assertNotEqual(self.start().returncode, 0)
        self.assertEqual(self.read_events(), [])
        self.assertFalse((self.workdir(bucket) / "input").exists())
        s3.failed_gets.clear()
        self.assertEqual(self.start().returncode, 0)
        self.assertEqual((self.workdir(bucket) / "input").read_bytes(), b"input")
        self.assertEqual(self.commit().returncode, 0)

    def test_invalid_section_prevents_partial_start(self):
        s3 = self.endpoint()
        self.write_config((self.bucket("valid"), s3, True))
        with self.config.open("a") as file:
            file.write("\n[incomplete]\n")
        self.assertNotEqual(self.start().returncode, 0)
        self.assertEqual(self.read_events(), [])
        self.assertEqual(s3.operations, [])

    def test_missing_continuation_token_prevents_readiness(self):
        s3 = self.endpoint()
        s3.invalid_pagination = True
        self.write_config((self.bucket("pagination"), s3, True))
        self.assertNotEqual(self.start().returncode, 0)
        self.assertEqual(self.read_events(), [])
        self.assertEqual(len(s3.operations), 1)

    def test_partial_start_rolls_back(self):
        s3 = self.endpoint()
        first, second = self.bucket("first"), self.bucket("second")
        self.write_config((first, s3, True), (second, s3, True))
        for env, actions in (
            (dict(self.env, BFS_TEST_FAIL_FUSE=f"/{second}"),
             ["fuse-mounted", "bind-mounted", "fuse-failed", "bind-unmounted", "fuse-unmounted"]),
            (dict(self.env, BFS_TEST_FAIL_BIND=f"/{second}/job"),
             ["fuse-mounted", "bind-mounted", "fuse-mounted", "bind-failed",
              "bind-unmounted", "fuse-unmounted", "fuse-unmounted"]),
        ):
            with self.subTest(actions=actions):
                self.events.unlink(missing_ok=True)
                self.assertNotEqual(self.start(env=env).returncode, 0)
                self.assertEqual([action for _, action, _ in self.read_events()], actions)
                self.assertNotEqual(self.commit().returncode, 0)
        self.assertFalse(any(method == "PUT" for method, _ in s3.operations))

    def test_runtime_owner_and_commit_status(self):
        data_s3, read_s3 = self.endpoint(), self.endpoint()
        writable, readonly = self.bucket("writable"), self.bucket("readonly")
        old_marker = f"/{writable}/job/status/done"
        data_s3.objects[old_marker] = b"stale remote marker"
        self.write_config((writable, data_s3, True), (readonly, read_s3, False))
        result = self.start()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("2 buckets", result.stdout)
        self.assertFalse((self.workdir(writable) / "status" / "done").exists())
        self.assertNotIn(("GET", old_marker), data_s3.operations)
        self.write_outputs(writable)
        self.assertNotEqual(self.start().returncode, 0)
        contender = self.write_config((writable, read_s3, True), path=self.base / "other.conf")
        self.assertNotEqual(self.start(contender).returncode, 0)
        self.assertNotEqual(self.commit(contender).returncode, 0)
        self.assertEqual((self.workdir(writable) / "data").read_bytes(), b"new data")

        before = self.config.read_text()
        self.config.write_text(before.replace("us-east-1", "other-region"))
        self.assertNotEqual(self.commit().returncode, 0)
        self.config.write_text(before)
        alias = self.base / "alias.conf"
        alias.symlink_to(self.config)
        data_s3.put_continue.clear()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self.commit, alias)
            try:
                self.assertTrue(data_s3.put_started.wait(timeout=5))
                self.assertFalse(pending.done())
                self.assertNotEqual(self.commit().returncode, 0)
                self.assertEqual([action for _, action, _ in self.read_events()][-3:],
                                 ["bind-unmounted", "fuse-unmounted", "fuse-unmounted"])
            finally:
                data_s3.put_continue.set()
            result = pending.result(timeout=8)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([path for method, path in data_s3.operations if method == "PUT"],
                         [f"/{writable}/job/data", old_marker])
        self.assertEqual(data_s3.objects[old_marker], b"current marker")
        self.assertEqual(read_s3.operations, [])

    def test_old_remote_marker_is_not_repushed_without_application_marker(self):
        s3 = self.endpoint()
        bucket = self.bucket("old-marker")
        marker = f"/{bucket}/job/status/done"
        s3.objects[marker] = b"old result"
        self.write_config((bucket, s3, True))
        self.assertEqual(self.start().returncode, 0)
        self.assertFalse((self.workdir(bucket) / "status" / "done").exists())
        (self.workdir(bucket) / "data").write_bytes(b"current output")
        self.assertEqual(self.commit().returncode, 0)
        self.assertNotIn(("PUT", marker), s3.operations)
        self.assertEqual(s3.objects[marker], b"old result")

    def test_upload_failure_suppresses_only_its_marker(self):
        failing_s3, good_s3 = self.endpoint(), self.endpoint()
        failing, good = self.bucket("failing"), self.bucket("good")
        self.write_config((failing, failing_s3, True), (good, good_s3, True))
        failing_s3.failed_puts.add(f"/{failing}/job/data")
        self.assertEqual(self.start().returncode, 0)
        self.write_outputs(failing)
        self.write_outputs(good)
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertNotIn(("PUT", f"/{failing}/job/status/done"), failing_s3.operations)
        self.assertEqual(good_s3.objects[f"/{good}/job/status/done"], b"current marker")
        self.assertNotEqual(self.commit().returncode, 0)

    def test_busy_bind_suppresses_all_uploads(self):
        s3 = self.endpoint()
        bucket = self.bucket("busy")
        self.write_config((bucket, s3, True))
        self.assertEqual(self.start(env=dict(self.env, BFS_TEST_BUSY_BIND="1")).returncode, 0)
        self.write_outputs(bucket)
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertFalse(any(method == "PUT" for method, _ in s3.operations))
        self.assertFalse(self.workdir(bucket).exists())
        retired, = self.cache.glob(f".{bucket}.detached-*")
        self.assertEqual((retired / "job" / "data").read_bytes(), b"new data")
        self.assertEqual([action for _, action, _ in self.read_events()][-3:],
                         ["bind-busy", "bind-detached", "fuse-unmounted"])

    def test_signal_during_upload_suppresses_marker(self):
        s3 = self.endpoint()
        bucket = self.bucket("interrupted")
        self.write_config((bucket, s3, True))
        self.assertEqual(self.start().returncode, 0)
        self.write_outputs(bucket)
        daemon_pid = int(self.read_events()[0][0])
        s3.put_continue.clear()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self.commit)
            try:
                self.assertTrue(s3.put_started.wait(timeout=5))
                os.kill(daemon_pid, signal.SIGTERM)
                self.assertNotEqual(pending.result(timeout=5).returncode, 0)
            finally:
                s3.put_continue.set()
        self.assertNotIn(("PUT", f"/{bucket}/job/status/done"), s3.operations)

    def test_signal_tears_down_without_uploads(self):
        s3 = self.endpoint()
        bucket = self.bucket("signal")
        self.write_config((bucket, s3, True))
        self.assertEqual(self.start().returncode, 0)
        self.write_outputs(bucket)
        daemon_pid = int(self.read_events()[0][0])
        os.kill(daemon_pid, signal.SIGTERM)
        self.wait_for(lambda: all(not path.exists() for path, _ in self.logs))
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertFalse(any(method == "PUT" for method, _ in s3.operations))
        self.assertEqual([action for _, action, _ in self.read_events()][-2:],
                         ["bind-unmounted", "fuse-unmounted"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
