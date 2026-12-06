"""Non-privileged lifecycle regression tests with loopback S3 endpoints."""

import concurrent.futures
import contextlib
import hashlib
import hmac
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
from urllib.parse import parse_qs, parse_qsl, quote, unquote, urlsplit
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape


REAL_BINARY = Path(sys.argv.pop(1)).resolve()
TEST_BINARY = Path(sys.argv.pop(1)).resolve()


class FakeS3(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), S3Handler)
        self.objects = {}
        self.operations = []
        self.observe_request = None
        self.failed_puts = set()
        self.failed_gets = set()
        self.invalid_pagination = False
        self.endpoint_path = ""
        self.validate_signatures = False
        self.signed_targets = []
        self.bad_signatures = []
        self.uploads = {}
        self.multipart = []
        self.parts_to_fail = {}
        self.initiate_mode = None
        self.complete_mode = None
        self.put_started = threading.Event()
        self.put_continue = threading.Event()
        self.put_continue.set()

    @property
    def endpoint(self):
        return f"http://127.0.0.1:{self.server_port}{self.endpoint_path}"


class S3Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, status, body=b"", headers=()):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(body)

    def record(self, method, key):
        self.server.operations.append((method, key))
        if self.server.observe_request is not None:
            self.server.observe_request(method, key)

    def target(self):
        url = urlsplit(self.path)
        key = unquote(url.path)
        if not self.server.validate_signatures:
            return key, parse_qs(url.query, keep_blank_values=True)

        def sign(secret, value):
            return hmac.digest(secret, value.encode(), "sha256")

        date = self.headers.get("x-amz-date", "")
        scope = f"{date[:8]}/us-east-1/s3/aws4_request"
        fields = sorted((quote(k, safe=""), quote(v, safe=""))
                        for k, v in parse_qsl(url.query, keep_blank_values=True))
        query = "&".join(f"{k}={v}" for k, v in fields)
        canonical_path = quote(key, safe="/")
        canonical = (f"{self.command}\n{canonical_path}\n{query}\n"
                     f"host:{self.headers.get('Host')}\nx-amz-content-sha256:UNSIGNED-PAYLOAD\n"
                     f"x-amz-date:{date}\n\nhost;x-amz-content-sha256;x-amz-date\nUNSIGNED-PAYLOAD")
        signing_key = sign(sign(sign(sign(b"AWS4fake-only", date[:8]), "us-east-1"), "s3"), "aws4_request")
        signed = f"AWS4-HMAC-SHA256\n{date}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
        expected = (f"AWS4-HMAC-SHA256 Credential=fake-only/{scope}, "
                    f"SignedHeaders=host;x-amz-content-sha256;x-amz-date, "
                    f"Signature={sign(signing_key, signed).hex()}")
        if (self.headers.get("Authorization") != expected or
                url.path != canonical_path or
                url.query != ("uploads" if query == "uploads=" else query)):
            self.server.bad_signatures.append(self.path)
            self.respond(403)
            return None
        self.server.signed_targets.append(self.path)
        return key, parse_qs(url.query, keep_blank_values=True)

    def do_HEAD(self):
        target = self.target()
        if target is None:
            return
        key, _ = target
        body = self.server.objects.get(key)
        self.respond(404 if body is None else 200, body or b"")

    def do_GET(self):
        target = self.target()
        if target is None:
            return
        key, query = target
        self.record("GET", self.path)
        if "list-type" in query:
            if self.server.invalid_pagination:
                self.respond(200, b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>")
                return
            prefix = key + "/" + query.get("prefix", [""])[0]
            # Exercise both an encoded S3 listing and the legacy raw XML fixture.
            encoded = self.server.validate_signatures and query.get("encoding-type") == ["url"]
            items = []
            for object_key in sorted(self.server.objects):
                if object_key.startswith(prefix):
                    name = object_key[len(key) + 1:]
                    escaped = quote(name, safe="") if encoded else escape(name)
                    items.append(f"<Contents><Key>{escaped}</Key></Contents>")
            encoding = "<EncodingType>url</EncodingType>" if encoded else ""
            self.respond(200, (
                "<ListBucketResult><IsTruncated>false</IsTruncated>"
                f"{encoding}{''.join(items)}</ListBucketResult>"
            ).encode())
        elif key in self.server.failed_gets:
            self.respond(503, b"transient error")
        else:
            body = self.server.objects.get(key)
            self.respond(404 if body is None else 200, body or b"")

    def request_body(self):
        return self.rfile.read(int(self.headers["Content-Length"]))

    def do_PUT(self):
        target = self.target()
        if target is None:
            return
        key, query = target
        body = self.request_body()
        self.record("PUT", key)
        number = int(query["partNumber"][0]) if "partNumber" in query else None
        if number is not None:
            self.server.multipart.append(("part", key, number, body))
        self.server.put_started.set()
        self.server.put_continue.wait(timeout=8)
        if number is not None:
            upload_id, = query["uploadId"]
            parts = self.server.uploads.get((key, upload_id))
            remaining = self.server.parts_to_fail.get(number, 0)
            if parts is None:
                self.respond(404)
            elif remaining > 0:
                self.server.parts_to_fail[number] -= 1
                self.respond(503)
            else:
                etag = f'"part-{number}&<>"'
                parts[number] = body, etag
                self.respond(200, headers=(("eTaG", f"  {etag} "),))
        elif key in self.server.failed_puts:
            self.respond(500)
        else:
            self.server.objects[key] = body
            self.respond(200)

    def do_POST(self):
        target = self.target()
        if target is None:
            return
        key, query = target
        body = self.request_body()
        if query == {"uploads": [""]}:
            self.server.multipart.append(("create", key))
            upload_id = "ID+ /?=&%<ø"
            self.server.uploads[(key, upload_id)] = {}
            if self.server.initiate_mode == "disconnect":
                self.close_connection = True
                return
            self.respond(200, (
                '<s:InitiateMultipartUploadResult xmlns:s="http://s3.amazonaws.com/doc/2006-03-01/">'
                f"<s:UploadId>{escape(upload_id)}</s:UploadId></s:InitiateMultipartUploadResult>"
            ).encode())
            return

        upload_id, = query["uploadId"]
        self.server.multipart.append(("complete", key))
        if self.server.complete_mode == "disconnect":
            self.close_connection = True
            return
        if self.server.complete_mode == "error":
            self.respond(200, b' \n<?xml version="1.0"?><Error><Code>InvalidPart</Code></Error>')
            return
        parts = self.server.uploads.get((key, upload_id))
        try:
            root = ET.fromstring(body)
            manifest = [(int(part.findtext("PartNumber")), part.findtext("ETag")) for part in root]
            expected = [(n, parts[n][1]) for n in sorted(parts)]
            if (manifest != expected or root.tag != "CompleteMultipartUpload" or
                    self.headers.get("Content-Type") != "application/xml"):
                self.respond(400)
                return
        except (ET.ParseError, TypeError, ValueError):
            self.respond(400)
            return
        self.server.objects[key] = b"".join(parts[n][0] for n, _ in manifest)
        del self.server.uploads[(key, upload_id)]
        self.respond(200, b' \n<?xml version="1.0"?>'
                          b'<CompleteMultipartUploadResult><ETag>"complete"</ETag></CompleteMultipartUploadResult>')

    def do_DELETE(self):
        target = self.target()
        if target is None:
            return
        key, query = target
        self.server.operations.append(("DELETE", key))
        if set(query) != {"uploadId"} or len(query["uploadId"]) != 1:
            self.respond(400)
            return
        self.server.multipart.append(("abort", key))
        self.server.uploads.pop((key, query["uploadId"][0]), None)
        self.respond(204)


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

    def write_config(self, *settings, path=None, retries=1, marker="status/done"):
        path = path or self.config
        sections = []
        for bucket, server, writable in settings:
            sections.append(
                f"[{bucket}]\nbucket = {bucket}\nendpoint = {server.endpoint}\n"
                f"region = us-east-1\ncachepath = {self.cache}\n"
                "aws_access_key_id = fake-only\naws_secret_access_key = fake-only\n"
                f"download_retries = {retries}\n"
                + (f"workdir = /{bucket}/job/\nlastuploadfile = {marker}\n" if writable else "")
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
        (root / "status").mkdir(exist_ok=True)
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
             ["fuse-mounted", "fuse-ready", "fuse-failed", "fuse-worker-joined", "fuse-unmounted"]),
            (dict(self.env, BFS_TEST_FAIL_INIT=f"/{second}"),
             ["fuse-mounted", "fuse-ready", "fuse-mounted", "fuse-init-failed",
              "fuse-worker-joined", "fuse-worker-joined", "fuse-unmounted", "fuse-unmounted"]),
            (dict(self.env, BFS_TEST_FAIL_BIND=f"/{second}/job"),
             ["fuse-mounted", "fuse-ready", "fuse-mounted", "fuse-ready", "bind-mounted", "bind-failed",
              "bind-unmounted", "fuse-worker-joined", "fuse-worker-joined", "fuse-unmounted", "fuse-unmounted"]),
        ):
            with self.subTest(actions=actions):
                self.events.unlink(missing_ok=True)
                self.assertNotEqual(self.start(env=env).returncode, 0)
                self.assertEqual([action for _, action, _ in self.read_events()], actions)
                self.assertNotEqual(self.commit().returncode, 0)
        self.assertFalse(any(method == "PUT" for method, _ in s3.operations))

    def test_all_buckets_cross_phase_barriers_before_publication(self):
        first_s3, second_s3, read_s3 = self.endpoint(), self.endpoint(), self.endpoint()
        first, second, readonly = (self.bucket(suffix) for suffix in ("first", "second", "readonly"))
        self.write_config((first, first_s3, True), (second, second_s3, True), (readonly, read_s3, False))
        requests = []

        def observe(method, key):
            requests.append((method, key, phase_events()))

        def phase_events():
            return [(action, path) for _, action, path in self.read_events()]

        for bucket, server, data in ((first, first_s3, b"alpha"), (second, second_s3, b"beta")):
            server.objects[f"/{bucket}/job/input"] = data
            server.objects[f"/{bucket}/outside"] = b"must stay lazy"
            server.observe_request = observe
        read_s3.objects[f"/{readonly}/outside"] = b"must stay lazy"
        read_s3.observe_request = observe

        started = self.start()
        self.assertEqual(started.returncode, 0, started.stderr)
        startup = [event for bucket in (first, second, readonly)
                   for event in (("fuse-mounted", f"/{bucket}"), ("fuse-ready", f"/{bucket}"))]
        startup.extend(("bind-mounted", f"/{bucket}/job") for bucket in (first, second))
        self.assertEqual(phase_events(), startup)
        self.assertEqual([key for _, key, _ in requests if key.endswith("/input")],
                         [f"/{first}/job/input", f"/{second}/job/input"])
        self.assertTrue(all(method == "GET" and not events for method, _, events in requests))
        self.assertFalse(any(key.endswith("/outside") for _, key, _ in requests))
        self.assertEqual(read_s3.operations, [])
        for bucket, data in ((first, b"alpha"), (second, b"beta")):
            self.assertEqual((self.workdir(bucket) / "input").read_bytes(), data)
            self.write_outputs(bucket)

        committed = self.commit()
        self.assertEqual(committed.returncode, 0, committed.stderr)
        teardown = [("bind-unmounted", f"/{bucket}/job") for bucket in (second, first)]
        teardown.extend([("fuse-worker-joined", "-")] * 3)
        teardown.extend(("fuse-unmounted", f"/{bucket}") for bucket in (readonly, second, first))
        self.assertEqual(phase_events(), startup + teardown)
        uploads = [(key, events) for method, key, events in requests if method == "PUT"]
        self.assertEqual([key for key, _ in uploads],
                         [f"/{bucket}/job/{file}" for bucket in (first, second) for file in ("data", "status/done")])
        self.assertTrue(all(events == startup + teardown for _, events in uploads))

    def test_late_prefetch_failure_blocks_mounts_and_publication(self):
        s3 = self.endpoint()
        first, second = self.bucket("first-ready"), self.bucket("last-broken")
        self.write_config((first, s3, True), (second, s3, True))
        for bucket in (first, second):
            s3.objects[f"/{bucket}/job/input"] = b"seed"
        s3.failed_gets.add(f"/{second}/job/input")
        self.assertNotEqual(self.start().returncode, 0)
        self.assertEqual((self.workdir(first) / "input").read_bytes(), b"seed")
        self.assertEqual(self.read_events(), [])
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertFalse(any(method == "PUT" for method, _ in s3.operations))

    def test_remaining_fuse_mount_blocks_all_publication(self):
        s3 = self.endpoint()
        writable, readonly = self.bucket("writer"), self.bucket("stuck-reader")
        self.write_config((writable, s3, True), (readonly, s3, False))
        self.assertEqual(self.start(env={**self.env, "BFS_TEST_STUCK_FUSE": f"/{readonly}"}).returncode, 0)
        self.write_outputs(writable)
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertIn(("fuse-unmount-stuck", f"/{readonly}"),
                      [(action, path) for _, action, path in self.read_events()])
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
        self.assertEqual((self.workdir(writable) / "status" / "done").read_bytes(), b"stale remote marker")
        self.assertIn(("GET", old_marker), data_s3.operations)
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
                self.assertEqual([action for _, action, _ in self.read_events()][-5:],
                                 ["bind-unmounted", "fuse-worker-joined", "fuse-worker-joined",
                                  "fuse-unmounted", "fuse-unmounted"])
            finally:
                data_s3.put_continue.set()
            result = pending.result(timeout=8)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([path for method, path in data_s3.operations if method == "PUT"],
                         [f"/{writable}/job/data", old_marker])
        self.assertEqual(data_s3.objects[old_marker], b"current marker")
        self.assertEqual(read_s3.operations, [])

    def test_inherited_marker_is_uploaded_unchanged_and_last_at_exact_path(self):
        s3 = self.endpoint()
        bucket = self.bucket("inherited-marker")
        prefix = f"/{bucket}/job/"
        marker = prefix + "status/done"
        s3.objects[marker] = b"inherited marker"
        self.write_config((bucket, s3, True))
        self.assertEqual(self.start().returncode, 0)
        root = self.workdir(bucket)
        self.assertEqual((root / "status/done").read_bytes(), b"inherited marker")
        self.assertIn(("GET", marker), s3.operations)
        (root / "done").write_bytes(b"ordinary root file")
        (root / "other/status").mkdir(parents=True)
        (root / "other/status/done").write_bytes(b"ordinary nested file")
        self.assertEqual(self.commit().returncode, 0)
        puts = [key for method, key in s3.operations if method == "PUT"]
        self.assertEqual(len(puts), 3)
        self.assertEqual(set(puts[:-1]), {prefix + "done", prefix + "other/status/done"})
        self.assertEqual(puts[-1], marker)
        self.assertEqual(s3.objects[marker], b"inherited marker")

    def test_removed_inherited_marker_is_not_uploaded_or_deleted(self):
        s3 = self.endpoint()
        bucket = self.bucket("old-marker")
        marker = f"/{bucket}/job/status/done"
        s3.objects[marker] = b"old result"
        self.write_config((bucket, s3, True))
        self.assertEqual(self.start().returncode, 0)
        (self.workdir(bucket) / "status/done").unlink()
        (self.workdir(bucket) / "data").write_bytes(b"current output")
        self.assertEqual(self.commit().returncode, 0)
        self.assertNotIn(("PUT", marker), s3.operations)
        self.assertNotIn(("DELETE", marker), s3.operations)
        self.assertEqual(s3.objects[marker], b"old result")

    def test_empty_marker_setting_uses_ordinary_incremental_comparison(self):
        s3 = self.endpoint()
        bucket = self.bucket("disabled-marker")
        prefix = f"/{bucket}/job/"
        s3.objects[prefix + ".exitcode"] = b"unchanged contents"
        self.write_config((bucket, s3, True), marker="")
        self.assertEqual(self.start().returncode, 0)
        root = self.workdir(bucket)
        self.assertEqual((root / ".exitcode").read_bytes(), b"unchanged contents")
        (root / "data").write_bytes(b"current output")
        self.assertEqual(self.commit().returncode, 0)
        self.assertEqual([key for method, key in s3.operations if method == "PUT"], [prefix + "data"])

    def test_upload_failure_suppresses_only_its_marker(self):
        failing_s3, good_s3 = self.endpoint(), self.endpoint()
        failing, good = self.bucket("failing"), self.bucket("good")
        marker = f"/{failing}/job/status/done"
        failing_s3.objects[marker] = b"inherited marker"
        failing_s3.objects[f"/{failing}/job/data"] = b"old contents"
        self.write_config((failing, failing_s3, True), (good, good_s3, True))
        failing_s3.failed_puts.add(f"/{failing}/job/data")
        self.assertEqual(self.start().returncode, 0)
        (self.workdir(failing) / "data").write_bytes(b"new contents")
        self.assertEqual((self.workdir(failing) / "status/done").read_bytes(), b"inherited marker")
        self.write_outputs(good)
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertIn(("PUT", f"/{failing}/job/data"), failing_s3.operations)
        self.assertNotIn(("PUT", marker), failing_s3.operations)
        self.assertEqual(failing_s3.objects[marker], b"inherited marker")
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
        self.assertEqual([action for _, action, _ in self.read_events()][-4:],
                         ["bind-busy", "bind-detached", "fuse-worker-joined", "fuse-unmounted"])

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
        self.assertEqual([action for _, action, _ in self.read_events()][-3:],
                         ["bind-unmounted", "fuse-worker-joined", "fuse-unmounted"])

    def multipart_workdir(self, name, *, retries=1, marker="status/done", endpoint_path="",
                          start=True):
        s3 = self.endpoint()
        s3.validate_signatures = True
        s3.endpoint_path = endpoint_path
        bucket = self.bucket(name)
        self.write_config((bucket, s3, True), retries=retries, marker=marker)
        root = self.workdir(bucket)
        if start:
            result = self.start()
            self.assertEqual(result.returncode, 0, result.stderr)
            (root / "status").mkdir()
            (root / marker).write_bytes(b"published")
        return s3, bucket, root

    def test_multipart_size_boundaries(self):
        s3, bucket, root = self.multipart_workdir("sizes")
        files = {"empty": b"", "small": b"s" * 63, "threshold": b"t" * 64, "tail": bytes(range(129))}
        prefix = f"/{bucket}/job/"
        for name, body in files.items():
            (root / name).write_bytes(body)
        result = self.commit()
        self.assertEqual(result.returncode, 0, result.stderr)
        for name, body in files.items():
            self.assertEqual(s3.objects[prefix + name], body)
        self.assertEqual([op[1] for op in s3.multipart if op[0] == "create"].count(prefix + "threshold"), 1)
        self.assertEqual({op[1] for op in s3.multipart if op[0] == "create"}, {
            prefix + "threshold", prefix + "tail",
        })
        self.assertEqual([len(op[3]) for op in s3.multipart if op[0] == "part" and op[1] == prefix + "tail"],
                         [64, 64, 1])
        self.assertEqual(s3.operations[-1], ("PUT", prefix + "status/done"))
        self.assertEqual(s3.bad_signatures, [])
        self.assertEqual(s3.uploads, {})

    def test_commit_syncs_new_and_content_changed_files_only(self):
        s3, bucket, root = self.multipart_workdir("incremental", start=False)
        prefix = f"/{bucket}/job/"
        original = {
            "unchanged-large": bytes(range(129)),
            "unchanged-empty": b"",
            "same-size-large": b"a" * 129,
            "different-size": b"old",
            "rename-source": b"renamed bytes",
            "deleted": b"keep remotely",
        }
        s3.objects.update({prefix + name: data for name, data in original.items()})
        result = self.start()
        self.assertEqual(result.returncode, 0, result.stderr)
        for name, data in original.items():
            self.assertEqual((root / name).read_bytes(), data)

        same_size = root / "same-size-large"
        before = same_size.stat()
        same_size.write_bytes(b"b" * 129)
        os.utime(same_size, ns=(before.st_atime_ns, before.st_mtime_ns))
        (root / "different-size").write_bytes(b"longer contents")
        (root / "new").write_bytes(b"new contents")
        (root / "rename-source").rename(root / "rename-destination")
        (root / "deleted").unlink()
        (root / "status").mkdir()
        (root / "status" / "done").write_bytes(b"published")

        result = self.commit()
        self.assertEqual(result.returncode, 0, result.stderr)
        expected_uploads = {
            "same-size-large": b"b" * 129,
            "different-size": b"longer contents",
            "new": b"new contents",
            "rename-destination": b"renamed bytes",
            "status/done": b"published",
        }
        puts = [key for method, key in s3.operations if method == "PUT"]
        self.assertEqual(set(puts), {prefix + name for name in expected_uploads})
        self.assertEqual(puts[-1], prefix + "status/done")
        self.assertEqual([op[1] for op in s3.multipart if op[0] == "create"],
                         [prefix + "same-size-large"])
        self.assertEqual([len(op[3]) for op in s3.multipart if op[0] == "part"], [64, 64, 1])
        self.assertFalse(any(method == "DELETE" for method, _ in s3.operations))
        for name, data in (original | expected_uploads).items():
            self.assertEqual(s3.objects[prefix + name], data)
        self.assertEqual(s3.bad_signatures, [])

    def test_sidecar_attach_preserves_workdir_and_uploads_without_baseline(self):
        s3, bucket, root = self.multipart_workdir("attach", start=False)
        prefix = f"/{bucket}/job/"
        s3.objects[prefix + "edited"] = b"before"
        s3.objects[prefix + "unchanged"] = b"unchanged"
        self.assertEqual(self.start().returncode, 0)
        pid = next(int(pid) for pid, event, _ in self.read_events() if event == "bind-mounted")
        os.kill(pid, signal.SIGTERM)
        self.wait_for(lambda: all(not path.is_socket() for path, _ in self.logs))
        (root / "edited").write_bytes(b"after!")
        (root / "new").write_bytes(b"inserted")
        (root / "status").mkdir()
        (root / "status/done").write_bytes(b"published")
        s3.operations.clear()
        self.events.unlink()

        attach = self.env | {"BUCKETFS_SIDECAR_ATTACH": "1"}
        s3.failed_puts.add(prefix + "edited")
        started = self.start(env=attach)
        failed = self.commit()
        self.assertEqual(started.returncode, 0, started.stderr)
        self.assertNotEqual(failed.returncode, 0)
        self.assertNotIn(("PUT", prefix + "status/done"), s3.operations)

        s3.operations.clear()
        s3.failed_puts.clear()
        started = self.start(env=attach)
        committed = self.commit()
        self.assertEqual(started.returncode, 0, started.stderr)
        self.assertEqual(committed.returncode, 0, committed.stderr)
        self.assertEqual(self.read_events(), [])
        self.assertTrue(all(method == "PUT" for method, _ in s3.operations))
        self.assertEqual({key for _, key in s3.operations}, {
            prefix + name for name in ("edited", "unchanged", "new", "status/done")
        })
        self.assertEqual(s3.operations[-1], ("PUT", prefix + "status/done"))
        self.assertEqual(s3.objects[prefix + "edited"], b"after!")
        self.assertEqual(s3.objects[prefix + "new"], b"inserted")

    def test_sidecar_attach_requires_existing_workdir(self):
        s3 = self.endpoint()
        bucket = self.bucket("missing-attach")
        self.write_config((bucket, s3, True))
        result = self.start(env=self.env | {"BUCKETFS_SIDECAR_ATTACH": "1"})
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.workdir(bucket).exists())
        self.assertEqual(s3.operations, [])

    def test_multipart_signing_escaped_names_and_endpoint_prefix(self):
        marker = "status/done copy"
        alias = "status/done%20copy"
        endpoint = "/gateway%20prefix/"
        s3, bucket, root = self.multipart_workdir("encoding", marker=marker,
                                                  endpoint_path=endpoint, start=False)
        prefix = f"/gateway prefix/{bucket}/job/"
        old_marker = prefix + marker
        s3.objects[old_marker] = b"old marker"
        name = "input ?#%+ &<é>"
        s3.objects[prefix + name] = b"prefetched"
        result = self.start()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((root / name).read_bytes(), b"prefetched")
        self.assertEqual((root / marker).read_bytes(), b"old marker")

        (root / alias).write_bytes(bytes(range(65)))
        (root / marker).write_bytes(b"new marker")
        result = self.commit()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(s3.objects[old_marker], b"new marker")
        self.assertEqual(s3.objects[prefix + alias], bytes(range(65)))
        self.assertEqual(s3.objects[prefix + name], b"prefetched")
        self.assertNotIn(("PUT", prefix + name), s3.operations)
        self.assertEqual(s3.operations[-1], ("PUT", old_marker))
        target = quote(prefix + alias, safe="/")
        upload_id = quote("ID+ /?=&%<ø", safe="")
        self.assertIn(f"{target}?uploads", s3.signed_targets)
        self.assertIn(f"{target}?partNumber=2&uploadId={upload_id}", s3.signed_targets)
        self.assertIn(f"{target}?uploadId={upload_id}", s3.signed_targets)
        self.assertEqual(s3.bad_signatures, [])
        self.assertEqual(s3.uploads, {})

    def test_multipart_retries_identical_part(self):
        s3, bucket, root = self.multipart_workdir("retry", retries=2)
        s3.parts_to_fail[2] = 1
        contents = bytes(range(129))
        (root / "data").write_bytes(contents)
        result = self.commit()
        self.assertEqual(result.returncode, 0, result.stderr)
        key = f"/{bucket}/job/data"
        attempts = [op[2:] for op in s3.multipart if op[0] == "part"]
        self.assertEqual(attempts, [(1, contents[:64]), (2, contents[64:128]),
                                    (2, contents[64:128]), (3, contents[128:])])
        self.assertEqual(s3.objects[key], contents)
        self.assertEqual([op[0] for op in s3.multipart].count("create"), 1)
        self.assertEqual(s3.multipart[-1], ("complete", key))

    def test_multipart_failed_part_aborts_and_preserves_existing_object(self):
        s3, bucket, root = self.multipart_workdir("failed-part", retries=2)
        key = f"/{bucket}/job/data"
        s3.objects[key] = b"previous object"
        s3.parts_to_fail[2] = 2
        (root / "data").write_bytes(b"d" * 129)
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertEqual([op[0] for op in s3.multipart], ["create", "part", "part", "part", "abort"])
        self.assertEqual(s3.objects[key], b"previous object")
        self.assertNotIn(f"/{bucket}/job/status/done", s3.objects)
        self.assertEqual(s3.uploads, {})

    def test_multipart_embedded_completion_error_aborts(self):
        s3, bucket, root = self.multipart_workdir("embedded-error")
        s3.complete_mode = "error"
        (root / "data").write_bytes(b"d" * 65)
        self.assertNotEqual(self.commit().returncode, 0)
        self.assertEqual([op[0] for op in s3.multipart], ["create", "part", "part", "complete", "abort"])
        self.assertEqual(s3.objects, {})
        self.assertEqual(s3.uploads, {})

    def test_multipart_ambiguous_requests_are_not_repeated(self):
        for operation in ("initiate", "complete"):
            with self.subTest(operation=operation):
                s3, _, root = self.multipart_workdir(f"lost-{operation}", retries=3)
                setattr(s3, f"{operation}_mode", "disconnect")
                (root / "data").write_bytes(b"d" * 65)
                self.assertNotEqual(self.commit().returncode, 0)
                self.assertEqual([op[0] for op in s3.multipart],
                                 ["create"] if operation == "initiate" else ["create", "part", "part", "complete"])
                self.assertEqual(s3.objects, {})
                self.assertTrue(s3.uploads)
                digest = hashlib.sha256(str(self.config.resolve()).encode()).hexdigest()
                log = self.control_dir / f"{digest}.log"
                self.assertIn("outcome unknown", log.read_text())

    def test_multipart_cancellation_aborts(self):
        s3, bucket, root = self.multipart_workdir("cancel")
        key = f"/{bucket}/job/data"
        (root / "data").write_bytes(b"d" * 65)
        daemon_pid = int(self.read_events()[0][0])
        s3.put_continue.clear()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self.commit)
            try:
                self.assertTrue(s3.put_started.wait(timeout=5))
                os.kill(daemon_pid, signal.SIGTERM)
                self.assertNotEqual(pending.result(timeout=6).returncode, 0)
            finally:
                s3.put_continue.set()
        self.assertEqual(s3.multipart[-1], ("abort", key))
        self.assertEqual(s3.uploads, {})
        self.assertEqual(s3.objects, {})

if __name__ == "__main__":
    unittest.main(verbosity=2)
