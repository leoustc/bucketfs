"""Exercise the candidate wrapper and the mount verifier with synthetic inputs."""
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest

import yaml


HERE = Path(__file__).resolve().parent
UID = "11111111-2222-3333-4444-555555555555"
MOUNTS = """2299 2289 0:66 / /bucketfs ro master:1163 - tmpfs tmpfs rw
2300 2299 0:91 / /bucketfs/a ro master:1755 - fuse.bucketfs bucketfs ro,default_permissions,allow_other
2301 2300 259:2 /disk/cache/.a/work /bucketfs/a/work rw master:1801 - ext4 /dev/test rw
2303 2299 0:91 /work /bucketfs/.bucketfs+/a ro master:1755 - fuse.bucketfs bucketfs ro,default_permissions,allow_other
2304 2303 259:2 /disk/cache/.a/work /bucketfs/.bucketfs+/a rw master:1801 - ext4 /dev/test rw
2302 2299 0:92 / /bucketfs/b ro master:1780 - fuse.bucketfs bucketfs ro,default_permissions,allow_other
"""
MANIFEST = f"""{UID}
root /bucketfs 0:66 / 1163
fuse /bucketfs/a 0:91 / 1755
native /bucketfs/a/work 259:2 /disk/cache/.a/work 1801
peer /bucketfs/.bucketfs+/a 0:91 /work 1755
cover /bucketfs/.bucketfs+/a 259:2 /disk/cache/.a/work 1801
fuse /bucketfs/b 0:92 / 1780
"""


def pod_status():
    return {
        "metadata": {
            "uid": UID,
            "ownerReferences": [{"controller": True, "kind": "Job", "apiVersion": "batch/v1"}],
        },
        "spec": list(yaml.safe_load_all((HERE / "example/full-namespace-job.yaml").read_text()))[-1]["spec"]["template"]["spec"],
        "status": {"containerStatuses": [{"name": "app", "state": {"terminated": {"exitCode": 0}}}]},
    }


def deleting_gated_pod():
    pod = pod_status()
    pod["metadata"].pop("ownerReferences")
    pod["metadata"].update(deletionTimestamp="2026-01-01T00:00:00Z", deletionGracePeriodSeconds=20)
    pod["status"]["containerStatuses"][0]["state"] = {"running": {}}
    return pod


class NamespaceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="bucketfs-namespace-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.gate = self.root / "gate"
        self.gate.mkdir()
        self.info = self.root / "mountinfo"
        self.info.write_text(MOUNTS)
        runtime = self.root / "runtime"
        auth = self.root / "auth"
        auth.mkdir()
        (auth / "token").write_text("synthetic-token")
        (auth / "ca.crt").touch()
        config = self.root / "config"
        config.write_text("[synthetic]\n")
        self.script = self.root / "namespace.sh"
        source = (HERE / "namespace.sh").read_text()
        source = source.replace("gate=/run/bucketfs-gate\n", f"gate={self.gate}\n", 1)
        for original, fixture in {
            "/run/bucketfs-namespace": runtime,
            "/proc/self/mountinfo": self.info,
            "/etc/bucketfs-secret/config": config,
            "/var/run/secrets/bucketfs": auth,
        }.items():
            source = source.replace(original, str(fixture))
        self.script.write_text(source)
        self.env = {
            **os.environ,
            "POD_UID": UID,
            "POD_NAME": "synthetic",
            "POD_NAMESPACE": "synthetic",
            "PATH": f"{self.root}:{os.environ['PATH']}",
        }
        self.status_file = self.root / "pod-status"
        self.status_file.write_text(json.dumps(pod_status()))
        self.write_command("curl", f'cat "{self.status_file}"\n')
        self.write_command("chown", "exit 0\n")  # Test UID may be unprivileged.
        self.command = ["/bin/sh", str(self.script)]

    def write_command(self, name, body):
        path = self.root / name
        path.write_text("#!/bin/sh\nset -eu\n" + body)
        path.chmod(0o700)

    def prepare_view(self):
        (self.gate / "mounts").write_text(MANIFEST)
        (self.gate / "ready").write_text(UID + "\n")
        for name in ("writers", "enter", "leave"):
            (self.gate / name).touch()
        (self.gate / "ack").mkdir()
        self.spawn("observe")

    def check_status(self, pod, expected):
        result = subprocess.run(
            [*self.command, "check-finalization"], input=json.dumps(pod),
            env=self.env, text=True, capture_output=True, timeout=5,
        )
        self.assertEqual(result.returncode == 0, expected, result.stderr)

    def spawn(self, *args):
        process = subprocess.Popen(
            [*self.command, *args], env=self.env,
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        self.addCleanup(self.finish_process, process)
        return process

    def finish_process(self, process):
        if process.poll() is None:
            process.terminate()
        try:
            process.communicate(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()

    def await_file(self, path):
        for _ in range(150):
            if path.exists():
                return
            time.sleep(0.02)
        self.fail(f"{path.name} did not appear")

    def test_job_completion_current_status_only(self):
        pod = pod_status()
        self.check_status(pod, True)
        pod["spec"]["restartPolicy"] = "OnFailure"
        self.check_status(pod, True)
        for state in ({"running": {}}, {"waiting": {}}, {"terminated": {"exitCode": 137}}):
            with self.subTest(state=state):
                pod["status"]["containerStatuses"][0].update(
                    state=state, lastState={"terminated": {"exitCode": 0}},
                )
                self.check_status(pod, False)

    def test_exact_pod_and_all_writers_required(self):
        pod = pod_status()
        pod["metadata"]["uid"] = "different"
        self.check_status(pod, False)
        pod = pod_status()
        pod["spec"]["containers"].append({"name": "other-writer"})
        self.check_status(pod, False)

    def test_graceful_pod_deletion_only(self):
        pod = pod_status()
        pod["metadata"].pop("ownerReferences")
        pod["spec"]["restartPolicy"] = "Always"
        self.check_status(pod, False)
        pod["metadata"].update(deletionTimestamp="2026-01-01T00:00:00Z", deletionGracePeriodSeconds=0)
        self.check_status(pod, False)
        pod["metadata"]["deletionGracePeriodSeconds"] = 20
        self.check_status(pod, True)
        pod["status"]["containerStatuses"][0]["state"] = {"waiting": {}}
        self.check_status(pod, False)

    def test_graceful_deletion_accepts_only_gated_workloads_with_stale_status(self):
        pod = deleting_gated_pod()
        self.check_status(pod, True)
        pod["status"]["containerStatuses"][0]["started"] = False
        self.check_status(pod, False)
        pod = deleting_gated_pod()
        pod["spec"]["containers"].append({"name": "ungated"})
        self.check_status(pod, False)
        pod = deleting_gated_pod()
        gate = next(m for m in pod["spec"]["containers"][0]["volumeMounts"] if m["name"] == "gate")
        gate["subPath"] = "other"
        self.check_status(pod, False)

    def test_incomplete_or_untrusted_status_never_authorizes(self):
        for factory in (pod_status, deleting_gated_pod):
            pod = factory()
            pod.pop("status")
            self.check_status(pod, False)
            pod = factory()
            pod["status"]["containerStatuses"][0]["state"] = {"waiting": {}}
            self.check_status(pod, False)
            pod = factory()
            pod["spec"]["ephemeralContainers"] = [{"name": "extra"}]
            self.check_status(pod, False)
            pod = factory()
            pod["spec"]["containers"][0]["command"] = ["ungated"]
            self.check_status(pod, False)

    def test_launcher_checks_full_propagated_view(self):
        self.prepare_view()
        result = subprocess.run(
            [*self.command, "launch", "printf", "app-ran\n"],
            stdout=subprocess.PIPE, env=self.env, text=True, timeout=8,
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("app-ran", result.stdout)
        for invalid in (
            MOUNTS.replace("master:1801", "master:1755"),
            MOUNTS.replace("/bucketfs/a/work rw", "/bucketfs/a/work ro"),
            MOUNTS.replace("2301 2300", "2301 2299"),
            MOUNTS.replace("2304 2303", "2304 2299"),
            MOUNTS.replace("ro,default_permissions,allow_other", "ro,default_permissions"),
            MOUNTS + "2303 2299 0:2 / /bucketfs/foreign ro - tmpfs tmpfs ro\n",
        ):
            # Each lost view requires a fresh Pod gate.
            (self.gate / "ack/active").unlink(missing_ok=True)
            (self.gate / "ready").touch()
            self.info.write_text(invalid)
            result = subprocess.run(
                [*self.command, "launch", "printf", "app-ran\n"],
                capture_output=True, env=self.env, text=True, timeout=8,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("app-ran", result.stdout)

    def test_heartbeat_loss_stops_cooperative_workload(self):
        self.prepare_view()
        started = self.root / "workload-started"
        process = self.spawn("launch", "sh", "-c", f'touch "{started}"; exec sleep 60')
        self.await_file(started)
        (self.gate / "ready").unlink()
        output, _ = process.communicate(timeout=8)
        self.assertNotEqual(process.returncode, 0, output)
        self.assertIn("lost mount generation", output)

    def test_observer_waits_for_complete_propagated_cleanup(self):
        self.prepare_view()
        ack = self.gate / "ack"
        self.await_file(ack / "seen")
        (self.gate / "check").write_text(f"{UID} phase1\nroot /bucketfs 0:66 / 1163\n")
        self.info.write_text("\n".join(MOUNTS.splitlines()[:2]) + "\n")
        self.assertFalse((ack / "checked").exists())
        # Make sure the observer has sampled the partial teardown.
        time.sleep(1.1)
        self.assertFalse((ack / "checked").exists())
        self.info.write_text(MOUNTS.splitlines()[0] + "\n")
        self.await_file(ack / "checked")
        self.assertEqual((ack / "checked").read_text(), "phase1\n")

    def test_partial_recovery_observer_requires_exact_live_view(self):
        ack = self.gate / "ack"
        ack.mkdir()
        (self.gate / "check").write_text(f"{UID} partial\n" + "\n".join(MANIFEST.splitlines()[1:3]) + "\n")
        self.info.write_text("\n".join(MOUNTS.splitlines()[:2]) + "\n")
        process = self.spawn("observe")
        self.await_file(ack / "checked")
        self.assertEqual((ack / "checked").read_text(), "partial\n")
        self.assertFalse((ack / "seen").exists())
        process.terminate()

    def test_daemon_loss_and_restart_only_invoke_cleanup(self):
        calls = self.root / "calls"
        self.write_command("bucketfs", f'''
printf '%s %s\\n' "$BUCKETFS_SHARED_NAMESPACE" "$#" >> "{calls}"
if [ "$BUCKETFS_SHARED_NAMESPACE" = cleanup ]; then
    test ! -e "{self.gate}/ready"
    exit 0
fi
touch "{self.gate}/started/plan" "{self.gate}/ready"
kill -KILL "$$"
''')
        for _ in range(2):
            process = self.spawn("serve")
            output, _ = process.communicate(timeout=5)
            self.assertNotEqual(process.returncode, 0, output)
            self.assertFalse((self.gate / "ready").exists())
        self.assertEqual(calls.read_text().splitlines(), ["1 3", "cleanup 0", "cleanup 0"])

    def prepare_daemon(self, commit_status=0):
        commits = self.root / "commits"
        self.write_command("bucketfs", f'''
if [ "$1" = commit ]; then
    printf 'commit\n' >> "{commits}"
    exit {commit_status}
fi
trap 'exit 1' TERM INT
printf '%s\n' "$POD_UID" > "{self.gate}/ready"
while [ ! -e "{commits}" ]; do sleep .05; done
''')
        return commits

    def run_app(self):
        (self.gate / "mounts").write_text(MANIFEST)
        self.spawn("observe")
        result = subprocess.run([*self.command, "launch", "true"], env=self.env, timeout=8)
        self.assertEqual(result.returncode, 0)

    def test_deletion_before_entry_or_missing_receipt(self):
        self.status_file.write_text(json.dumps(deleting_gated_pod()))
        commits = self.prepare_daemon()
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        process.terminate()
        process.communicate(timeout=8)
        self.assertNotEqual(process.returncode, 0)
        self.assertFalse(commits.exists())

    def test_app_only_view_loss_vetoes_stale_status_after_restart(self):
        self.status_file.write_text(json.dumps(deleting_gated_pod()))
        commits = self.prepare_daemon()
        driver = self.spawn("serve")
        self.await_file(self.gate / "ready")
        self.run_app()
        # A second launch must invalidate the previous successful return.
        private = self.root / "app-view"
        private.write_text(MOUNTS)
        launcher = self.root / "app.sh"
        launcher.write_text(self.script.read_text().replace(str(self.info), str(private)))
        started = self.root / "running"
        app = subprocess.Popen(["sh", str(launcher), "launch", "sh", "-c",
                                f'touch "{started}"; exec sleep 60'], env=self.env)
        self.addCleanup(self.finish_process, app)
        self.await_file(started)
        private.write_text("")
        self.assertNotEqual(app.wait(timeout=8), 0)
        self.assertFalse((self.gate / "ack/completed").exists())
        (self.gate / "ready").touch()
        driver.terminate()
        driver.communicate(timeout=8)
        self.assertNotEqual(driver.returncode, 0)
        self.assertFalse(commits.exists())

    def test_wrapper_seals_and_reports_commit(self):
        commits = self.prepare_daemon()
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        self.run_app()
        process.terminate()
        output, _ = process.communicate(timeout=8)
        self.assertEqual(process.returncode, 0, output)
        self.assertEqual(commits.read_text(), "commit\n")
        self.assertEqual((self.gate / "sealed").read_text(), UID + "\n")

    def test_wrapper_refuses_active_writer(self):
        commits = self.prepare_daemon()
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        self.run_app()
        with (self.gate / "writers").open() as gate:
            fcntl.flock(gate, fcntl.LOCK_SH)
            process.terminate()
            output, _ = process.communicate(timeout=8)
        self.assertNotEqual(process.returncode, 0, output)
        self.assertFalse(commits.exists())
        self.assertFalse((self.gate / "sealed").exists())

    def test_graceful_deletion_with_stale_status_still_requires_exclusive_gate(self):
        self.status_file.write_text(json.dumps(deleting_gated_pod()))
        commits = self.prepare_daemon()
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        self.run_app()
        with (self.gate / "writers").open() as gate:
            fcntl.flock(gate, fcntl.LOCK_SH)
            process.terminate()
            output, _ = process.communicate(timeout=8)
        self.assertNotEqual(process.returncode, 0, output)
        self.assertFalse(commits.exists())

    def test_graceful_deletion_with_stale_status_commits_after_gate_release(self):
        self.status_file.write_text(json.dumps(deleting_gated_pod()))
        commits = self.prepare_daemon()
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        (self.gate / "mounts").write_text(MANIFEST)
        self.spawn("observe")
        started = self.root / "running"
        app = self.spawn("launch", "sh", "-c", f'touch "{started}"; exec sleep 60')
        self.await_file(started)
        app.terminate()
        app.communicate(timeout=8)
        self.assertEqual((self.gate / "ack/completed").read_text(), UID + "\n")
        process.terminate()
        output, _ = process.communicate(timeout=8)
        self.assertEqual(process.returncode, 0, output)
        self.assertEqual(commits.read_text(), "commit\n")

    def test_failed_pod_api_never_commits(self):
        commits = self.prepare_daemon()
        # Even a fully formed response must not authorize commit if curl failed.
        self.write_command("curl", f'cat "{self.status_file}"; exit 18\n')
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        self.run_app()
        process.terminate()
        output, _ = process.communicate(timeout=21)
        self.assertNotEqual(process.returncode, 0, output)
        self.assertIn("finalization or writer quiescence not verified", output)
        self.assertFalse(commits.exists())

    def test_wrapper_reports_failed_commit_and_refuses_remount(self):
        commits = self.prepare_daemon(commit_status=42)
        process = self.spawn("serve")
        self.await_file(self.gate / "ready")
        self.run_app()
        process.terminate()
        output, _ = process.communicate(timeout=8)
        self.assertNotEqual(process.returncode, 0, output)
        self.assertIn("commit did not complete", output)
        preserved = self.gate / "local-bytes"
        preserved.write_bytes(b"uncommitted")
        restart = self.spawn("serve")
        output, _ = restart.communicate(timeout=8)
        self.assertNotEqual(restart.returncode, 0, output)
        self.assertIn("already started", output)
        self.assertEqual(preserved.read_bytes(), b"uncommitted")
        self.assertEqual(commits.read_text(), "commit\n")
        self.assertFalse((self.gate / "ready").exists())

    def test_job_uses_distinct_attempts_and_refuses_fixed_prefix(self):
        manifest = list(yaml.safe_load_all((HERE / "example/full-namespace-job.yaml").read_text()))
        spec = manifest[-1]["spec"]["template"]["spec"]
        driver = spec["initContainers"][-1]
        app = spec["containers"][0]
        for container in (driver, app):
            uid = next(v for v in container["env"] if v["name"] == "POD_UID")
            self.assertEqual(uid["valueFrom"]["fieldRef"]["fieldPath"], "metadata.uid")
        self.assertIn('/bucketfs/results/attempts/$POD_UID', app["args"][0])
        self.env.update({v["name"]: v["value"] for v in driver["env"] if "value" in v})
        self.write_command("bucketfs", f'touch "{self.root}/called"')
        template = "[reference]\n[results]\nworkdir = /results/attempts/@POD_UID@\n"
        outputs = set()
        for uid in (UID, UID.replace("1", "9"), UID.replace("1", "8"), UID.replace("1", "7")):
            gate = self.root / uid
            gate.mkdir()
            self.script.write_text(self.script.read_text().replace(f"gate={self.gate}", f"gate={gate}"))
            self.gate = gate
            self.env["POD_UID"] = uid
            fixed = uid.startswith(("8", "7"))
            config_text = template.replace("@POD_UID@", "shared") if uid.startswith("8") else template
            if uid.startswith("7"):
                config_text += "workdir = /results/shared # ignored=\n"
            (self.root / "config").write_text(config_text)
            called = self.root / "called"
            called.unlink(missing_ok=True)
            self.spawn("serve").communicate(timeout=5)
            self.assertEqual(called.exists(), not fixed)
            if not fixed:
                config = self.root / "runtime/config"
                self.assertEqual(config.stat().st_mode & 0o777, 0o600)
                self.assertEqual(config.read_text(), template.replace("@POD_UID@", uid))
                outputs.add(config.read_text())
        self.assertEqual(len(outputs), 2)

    def test_example_keeps_sensitive_volumes_out_of_app(self):
        manifest = list(yaml.safe_load_all((HERE / "example/full-namespace-job.yaml").read_text()))
        spec = manifest[-1]["spec"]["template"]["spec"]
        self.assertEqual([c["name"] for c in spec["initContainers"]], ["mount-observer", "bucketfs"])
        self.assertTrue(all(c["restartPolicy"] == "Always" for c in spec["initContainers"]))
        self.assertFalse(spec["automountServiceAccountToken"])
        app = spec["containers"][0]
        self.assertEqual(app["securityContext"]["capabilities"]["drop"], ["ALL"])
        self.assertEqual(app["securityContext"]["runAsUser"], 10001)
        self.assertEqual({m["name"] for m in app["volumeMounts"]}, {"export", "gate", "launch"})
        volumes = {v["name"]: v for v in spec["volumes"]}
        self.assertEqual(volumes["export"]["emptyDir"]["medium"], "Memory")
        self.assertNotIn("medium", volumes["disk"]["emptyDir"])
        self.assertTrue(all("hostPath" not in v and "persistentVolumeClaim" not in v for v in volumes.values()))


if __name__ == "__main__":
    unittest.main(verbosity=2)
