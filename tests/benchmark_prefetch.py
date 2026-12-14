"""Matched loopback transfers with simulated mounts. Run make benchmark-transfers."""

import ctypes
import os
from pathlib import Path
import statistics
import sys
import time

from lifecycle import LifecycleTests


WORKERS = (1, 2, 4, 8)


def benchmark(name, sizes):
    case = LifecycleTests()
    case.setUp()
    case.env["LD_PRELOAD"] = str(Path(sys.argv[1]).resolve(strict=True))
    try:
        server = case.endpoint(keep_alive=True)
        bucket = case.bucket("bench")
        prefix = f"/{bucket}/job/"
        marker = prefix + "status/done"
        inputs = {prefix + str(i): bytes([i]) * size for i, size in enumerate(sizes)}
        # Half same-size edits, half new keys. Keep the payload distribution identical.
        outputs = {prefix + (f"new-{i}" if i % 2 else str(i)): bytes([255 - i]) * size
                   for i, size in enumerate(sizes)}

        def delay(method, path):
            if method in ("GET", "PUT") and path.startswith(prefix):
                time.sleep(0.010)

        server.observe_request = delay
        timings = {phase: {n: [] for n in WORKERS} for phase in ("start", "commit", "cpu", "rss")}
        for order in (WORKERS, reversed(WORKERS), WORKERS[2:] + WORKERS[:2]):
            for n in order:
                case.write_config((bucket, server, True), workers=n)
                server.objects = inputs.copy()
                server.operations.clear()
                server.download_connections.clear()
                server.upload_connections.clear()
                before = time.perf_counter()
                result = case.start()
                timings["start"][n].append(time.perf_counter() - before)
                case.assertEqual(result.returncode, 0, result.stderr)
                case.assertLessEqual(len(server.download_connections), n)
                case.assertEqual(len(server.operations), len(inputs) + 1)
                case.assertTrue(all(method == "GET" for method, _ in server.operations))
                root = case.workdir(bucket)
                for key, data in inputs.items():
                    case.assertEqual((root / key[len(prefix):]).read_bytes(), data)
                for i in range(1, len(sizes), 2):
                    (root / str(i)).unlink()
                for key, data in outputs.items():
                    (root / key[len(prefix):]).write_bytes(data)
                (root / "status").mkdir()
                (root / "status/done").write_bytes(b"done")
                server.operations.clear()
                before = time.perf_counter()
                result = case.commit()
                timings["commit"][n].append(time.perf_counter() - before)
                case.assertEqual(result.returncode, 0, result.stderr)
                pid = int(case.read_events()[-1][0])
                case.wait_for(lambda: os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT))
                _, status, usage = os.wait4(pid, 0)
                case.assertEqual(status, 0)
                timings["cpu"][n].append(usage.ru_utime + usage.ru_stime)
                timings["rss"][n].append(usage.ru_maxrss)
                case.assertFalse(server.multipart)
                case.assertLessEqual(len(server.upload_connections), n)
                case.assertCountEqual(server.operations[:-1], [("PUT", key) for key in outputs])
                case.assertEqual(server.operations[-1], ("PUT", marker))
                case.assertEqual(server.objects, inputs | outputs | {marker: b"done"})

        mib = sum(sizes) / 2**20
        print(f"{name} | {len(sizes)} files | {mib:g} MiB | 10 ms/object | bytes and marker last verified")
        for phase, results in timings.items():
            if phase in ("cpu", "rss"):
                unit = "CPU seconds" if phase == "cpu" else "peak RSS KiB"
                for n, runs in results.items():
                    print(f"daemon {n} workers | median {statistics.median(runs):.4f} {unit}")
                continue
            baseline = statistics.median(results[1])
            for n, runs in results.items():
                median = statistics.median(runs)
                samples = ", ".join(f"{seconds:.4f}" for seconds in runs)
                print(f"{phase} {n} workers | [{samples}] s | median {median:.4f} s | "
                      f"{mib / median:.2f} MiB/s | {baseline / median:.2f}x")
    finally:
        case.doCleanups()


if __name__ == "__main__":
    # Adopt the detached test daemon so wait4 reports its CPU and peak RSS.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):  # Linux PR_SET_CHILD_SUBREAPER
        raise RuntimeError("cannot collect daemon resource usage")
    benchmark("small", [16 * 1024] * 96)
    benchmark("mixed", ([16 * 1024] * 8 + [256 * 1024] * 3 + [2 * 1024**2]) * 8)
    benchmark("large", [8 * 1024**2] * 8)
