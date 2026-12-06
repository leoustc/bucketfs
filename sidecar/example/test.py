#!/usr/bin/env python3
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml


HERE = Path(__file__).resolve().parent


class ExampleTests(unittest.TestCase):
    def test_manifest_wires_native_sidecar_and_workdir(self):
        storage, service, account, role, binding, runtime = yaml.safe_load_all((HERE / "k8s.yaml").read_text())
        self.assertEqual([obj["kind"] for obj in (storage, service, account, role, binding, runtime)],
                         ["Pod", "Service", "ServiceAccount", "Role", "RoleBinding", "Pod"])
        self.assertEqual(service["spec"]["selector"], storage["metadata"]["labels"])
        self.assertEqual(service["spec"]["ports"][0]["port"], 9000)
        self.assertEqual(storage["spec"]["volumes"], [{"name": "storage", "emptyDir": {}}])
        spec = runtime["spec"]
        self.assertEqual(spec["restartPolicy"], "Always")
        self.assertFalse(spec["automountServiceAccountToken"])
        self.assertEqual(spec["serviceAccountName"], account["metadata"]["name"])
        self.assertEqual(role["rules"], [{"apiGroups": [""], "resources": ["pods"],
                                          "resourceNames": [runtime["metadata"]["name"]], "verbs": ["get"]}])
        self.assertEqual(binding["roleRef"]["name"], role["metadata"]["name"])
        self.assertGreaterEqual(spec["terminationGracePeriodSeconds"], 60)
        seed, sidecar = spec["initContainers"]
        (app,) = spec["containers"]
        self.assertEqual(seed["name"], "seed")
        self.assertNotIn("restartPolicy", seed)
        self.assertEqual(sidecar["restartPolicy"], "Always")
        self.assertNotIn("livenessProbe", sidecar)
        self.assertEqual(sidecar["startupProbe"]["exec"]["command"], ["/usr/bin/test", "-f", "/run/bucketfs/ready"])
        self.assertTrue(sidecar["securityContext"]["privileged"])
        sidecar_env = {env["name"]: env for env in sidecar["env"]}
        values = {name: env["value"] for name, env in sidecar_env.items() if "value" in env}
        self.assertEqual(values["BUCKETFS_ENDPOINT"], f'http://{service["metadata"]["name"]}:9000')
        self.assertEqual(values["BUCKETFS_REGION"], "us-east-1")
        self.assertLess(list(sidecar_env).index("POD_UID"), list(sidecar_env).index("BUCKETFS_WORKDIR_PREFIX"))
        self.assertEqual(str(app["securityContext"]["runAsUser"]), values["BUCKETFS_WORKDIR_UID"])
        self.assertEqual(str(app["securityContext"]["runAsGroup"]), values["BUCKETFS_WORKDIR_GID"])
        self.assertFalse(spec.get("hostNetwork", False))
        self.assertFalse(spec.get("shareProcessNamespace", False))
        self.assertEqual(spec["volumes"][0], {"name": "scratch", "emptyDir": {}})
        self.assertIn("projected", spec["volumes"][1])
        self.assertEqual(sidecar["volumeMounts"], [
            {"name": "scratch", "mountPath": "/var/lib/bucketfs/cache"},
            {"name": "kube-auth", "mountPath": "/var/run/secrets/bucketfs", "readOnly": True},
        ])
        self.assertEqual(app["volumeMounts"], [{
            "name": "scratch",
            "mountPath": "/workdir",
            "subPathExpr": f'.{values["BUCKETFS_BUCKET"]}/{values["BUCKETFS_WORKDIR_PREFIX"]}',
        }, {
            "name": "scratch", "mountPath": "/run/writer-gate", "readOnly": True,
            "subPath": "bucketfs-sidecar-control/writers",
        }])
        uid_env = {"name": "POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}}
        self.assertEqual(app["env"], [uid_env])
        for container in (sidecar, seed):
            self.assertIn(uid_env, container["env"])
            for env in container["env"]:
                if env["name"] in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
                    self.assertEqual(env["valueFrom"]["secretKeyRef"]["name"], "bucketfs-demo-s3")
        for script in (seed["args"][0], app["command"][2], app["args"][2]):
            subprocess.run(["/bin/sh", "-n", "-c", script], check=True)

    def test_app_restart_preserves_existing_output_and_honors_seal(self):
        runtime = list(yaml.safe_load_all((HERE / "k8s.yaml").read_text()))[-1]
        app = runtime["spec"]["containers"][0]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "input.txt").write_text("seeded input\n")
            (root / "lock").touch()
            command = app["command"] + app["args"]
            command[2] = command[2].replace("/run/writer-gate", temp)
            command[-1] = command[-1].replace("/workdir", temp).replace("sleep infinity", ":")
            subprocess.run(command, check=True, capture_output=True)
            self.assertEqual((root / "output.txt").read_bytes(), b"SEEDED INPUT\n")
            (root / "output.txt").write_text("live output\n")
            subprocess.run(command, check=True, capture_output=True)
            self.assertEqual((root / "output.txt").read_bytes(), b"live output\n")
            (root / "sealed").touch()
            (root / "output.txt").unlink()
            self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
            self.assertFalse((root / "output.txt").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
