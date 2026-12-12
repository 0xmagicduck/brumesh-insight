from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import base64
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import select
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Thread
from time import perf_counter
import unittest
from unittest.mock import patch

from meshinsight import api, coverage
from meshinsight.compute import tasks
from meshinsight.compute.__main__ import assemble, cycle, work_units
from meshinsight.compute.experiment import compare, save
from meshinsight.compute.service import Service
from meshinsight.compute.store import LEASE, MAX_ATTEMPTS, QueueError, Store
from meshinsight.compute import worker as worker_module
from meshinsight.compute.worker import Worker
from tests import test_coverage as cov_fixtures


class Artifacts:
    def __init__(self):
        self.objects = {}
        self.endpoint = None
        self.downloaded = 0

    def host(self):
        return "bucket.fra1.example.test"

    def put(self, key, body):
        self.objects[key] = body

    def presign(self, method, key, ttl, **kwargs):
        assert method == "GET" and 0 < ttl <= LEASE
        return self.endpoint + "/" + key

    def get_to(self, key, stream, limit):
        raw = self.objects[key]
        assert len(raw) <= limit
        stream.write(raw)
        return len(raw)


@contextmanager
def http_servers(compute, artifacts, community=None, *, downloads=None):
    ready = Event()
    instances = []
    failures = []

    def make(address, handler):
        server = ThreadingHTTPServer(address, handler)
        instances.append(server)
        ready.set()
        return server

    def serve_api():
        try:
            api.serve(None, "127.0.0.1", 0, compute=compute, community=community)
        except BaseException as exc:
            failures.append(exc)
            ready.set()

    class Objects(BaseHTTPRequestHandler):
        def do_GET(self):
            if downloads:
                downloads.wait(timeout=10)
            raw = artifacts.objects[self.path[1:]]
            artifacts.downloaded += len(raw)
            self.send_response(200)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            try:
                self.wfile.write(raw)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Objects) as objects, patch.object(api, "ThreadingHTTPServer", make):
        artifacts.endpoint = f"http://127.0.0.1:{objects.server_port}"
        artifact_thread = Thread(target=objects.serve_forever)
        api_thread = Thread(target=serve_api)
        artifact_thread.start()
        api_thread.start()
        try:
            if not ready.wait(10):
                raise RuntimeError("API did not start")
            if failures:
                raise failures[0]
            yield instances[0].server_port
        finally:
            if instances:
                instances[0].shutdown()
            objects.shutdown()
            artifact_thread.join(timeout=10)
            api_thread.join(timeout=10)


def call(port, path, *, host="bemeshlink.test", token=None, body=None, headers=None, basic=None):
    headers = {"Host": host, **(headers or {})}
    if token:
        headers["Authorization"] = "Bearer " + token
    if basic:
        authorization = base64.b64encode(("owner:" + basic).encode()).decode()
        headers["Authorization"] = "Basic " + authorization
    if body is not None:
        body = tasks.encode(body)
        headers["Content-Type"] = "application/json"
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.request("GET" if body is None else "POST", path, body=body, headers=headers)
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        connection.close()


class QueueFixture:
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.now = 1_800_000_000.0
        self.store = Store(self.root / "compute.db", clock=lambda: self.now)
        self.store.migrate()
        self.artifacts = Artifacts()
        self.admin = "a" * 43
        self.service = Service(self.store, self.artifacts, "127.0.0.1", self.admin)
        self.cpu1 = self.store.invite("trusted", "cpu", visible=True)["token"]
        self.cpu2 = self.store.invite("trusted", "cpu")["token"]

    def enqueue(self, name, *, public=True, resource="cpu"):
        task = next(tasks.tiles(bytes([0, 100, 250, 255] * 64)))
        job = self.store.enqueue(tasks.digest(name.encode()), task, resource, public, self.artifacts.put)
        return job, tasks.execute(task)

class QueueTests(QueueFixture, unittest.TestCase):
    def test_two_workers_active_cutoff_recovery_duplicate_and_late_result(self):
        job_a, result = self.enqueue("A")
        job_b, _ = self.enqueue("B")
        with ThreadPoolExecutor(2) as pool:
            a, b = list(pool.map(self.store.claim, (self.cpu1, self.cpu2)))
        self.assertEqual({a["id"], b["id"]}, {job_a, job_b})
        self.assertIsNone(self.store.claim(self.cpu1))
        self.now += LEASE - 3
        self.store.heartbeat(self.cpu2, b["id"], b["lease"])
        self.now += 4
        self.store.submit(self.cpu2, b["id"], b["lease"], result, self.artifacts.put)
        replay = self.store.claim(self.cpu2)
        self.assertEqual(replay["id"], a["id"])
        self.assertNotEqual(replay["lease"], a["lease"])
        with self.assertRaisesRegex(QueueError, "périmé"):
            self.store.submit(self.cpu1, a["id"], a["lease"], result, self.artifacts.put)
        self.store.submit(self.cpu2, replay["id"], replay["lease"], result, self.artifacts.put)
        self.store.submit(self.cpu2, replay["id"], replay["lease"], result, self.artifacts.put)
        self.assertEqual(self.enqueue("A")[0], job_a)
        self.assertEqual(self.enqueue("A", public=False, resource="gpu")[0], job_a)
        state = self.store.dashboard()
        self.assertEqual([x["status"] for x in state["jobs"]], ["validated", "validated"])
        self.assertEqual(sum(row["attempts"] for row in state["jobs"]), 3)
        self.assertEqual(sum("results" in key for key in self.artifacts.objects), 2)

    def test_private_inaccessible_pause_quarantine_resume_and_revocation(self):
        volunteer = self.store.invite("volunteer", "cpu")["token"]
        private, _ = self.enqueue("private", public=False)
        self.enqueue("gpu", resource="gpu")
        with self.assertRaisesRegex(QueueError, "fermé"):
            self.store.claim(volunteer)
        self.store.control("flag", "community", True)
        self.assertIsNone(self.store.claim(volunteer))
        self.store.control("flag", "cpu_paused", True)
        self.assertIsNone(self.store.claim(self.cpu1))
        self.store.control("flag", "cpu_paused", False)
        job = self.store.claim(self.cpu1)
        self.assertEqual(job["id"], private)
        with self.assertRaisesRegex(QueueError, "périmé"):
            self.store.heartbeat(volunteer, private, job["lease"])
        with self.assertRaisesRegex(QueueError, "quarantaine"):
            self.store.submit(self.cpu1, private, job["lease"], {"version": 2}, self.artifacts.put)
        self.assertIn("quarantined", {j["status"] for j in self.store.dashboard()["jobs"]})
        self.assertFalse(any("results" in key for key in self.artifacts.objects))
        self.store.control("retry", private, None)
        self.store.control("revoke", self.cpu1.split(".")[0], None)
        with self.assertRaisesRegex(QueueError, "Jeton invalide"):
            self.store.claim(self.cpu1)
        self.assertEqual(self.store.claim(self.cpu2)["id"], private)
        self.assertNotIn(self.cpu1, json.dumps(self.store.dashboard()))

    def test_bounded_attempts_and_spaces_failure(self):
        job, result = self.enqueue("retries")
        for attempt in range(MAX_ATTEMPTS):
            current = self.store.claim(self.cpu1)
            if attempt == 0:
                def offline(*_):
                    raise OSError("Spaces unavailable")
                with self.assertRaises(OSError):
                    self.store.submit(self.cpu1, job, current["lease"], result, offline)
            self.now += LEASE + 1
        self.assertIsNone(self.store.claim(self.cpu1))
        self.assertEqual(self.store.dashboard()["jobs"][0]["status"], "failed")
        self.store.control("retry", job, None)
        self.assertEqual(Store(self.store.path, clock=lambda: self.now).claim(self.cpu1)["id"], job)

    def test_site_status_is_private_and_reports_disabled_sources(self):
        with http_servers(self.service, self.artifacts) as port:
            self.assertEqual(call(port, "/admin/site")[0], 401)
            self.assertEqual(call(port, "/admin/site", token=self.cpu1)[0], 401)
            self.assertEqual(call(port, "/admin/site", basic=self.admin, host="127.0.0.1")[0], 404)
            status, headers, body = call(port, "/admin/site", basic=self.admin)
            self.assertEqual(status, 200)
            self.assertEqual(headers["Cache-Control"], "no-store")
            self.assertEqual(json.loads(body), dict.fromkeys(
                ("report", "reception", "wardrive", "scans"), {"status": "disabled"}))

    def test_http_owner_authentication_and_two_real_worker_clients(self):
        first, _ = self.enqueue("first")
        second, _ = self.enqueue("second")
        with http_servers(self.service, self.artifacts, downloads=Barrier(2)) as port:
            self.assertEqual(call(port, "/admin")[0], 401)
            self.assertEqual(call(port, "/admin/style.css")[0], 401)
            self.assertEqual(call(port, "/admin/state", token=self.cpu1)[0], 401)
            self.store.control("flag", "community", False)
            self.assertEqual(call(port, "/api/compute/v1/enroll", host="127.0.0.1", body={})[0], 403)
            self.store.control("flag", "community", True)
            ok, _, body = call(port, "/api/compute/v1/enroll", host="127.0.0.1", body={})
            self.assertEqual(ok, 200)
            joined = json.loads(body)["token"]
            self.assertEqual(call(port, "/api/compute/v1/claim", host="127.0.0.1", token=joined, body={})[0], 200)
            self.assertEqual(call(port, "/api/compute/v1/enroll", host="127.0.0.1", body={"x": 1})[0], 400)
            self.assertEqual(call(port, "/api/compute/v1/enroll", host="127.0.0.1", body={"resource": "tpu"})[0], 400)
            ok, _, body = call(port, "/api/compute/v1/enroll", host="127.0.0.1", body={"resource": "gpu"})
            self.assertEqual(ok, 200)
            with self.store.connect() as conn:
                row = conn.execute("SELECT trust,resource,visible FROM workers WHERE id=?",
                                   (json.loads(body)["worker"],)).fetchone()
            self.assertEqual(tuple(row), ("volunteer", "gpu", 1))
            status, headers, script = call(port, "/worker-install")
            self.assertEqual((status, headers["Content-Type"]), (200, "text/plain; charset=utf-8"))
            self.assertTrue(script.startswith(b"#!/bin/sh"))
            self.assertIn(b"/api/compute/v1/enroll", script)
            self.assertEqual(call(port, "/worker-install", host="127.0.0.1")[0], 200)
            self.assertEqual(call(port, "/worker-install", body={})[0], 405)
            # No invitation route: enrollment is the only way in.
            self.assertEqual(call(port, "/admin/invite", basic=self.admin, body={"trust": "trusted", "resource": "cpu"},
                                  headers={"X-BeMesh-Admin": "1"})[0], 404)
            self.store.control("flag", "community", False)
            ok, _, body = call(port, "/api/compute/v1/bootstrap", host="127.0.0.1")
            self.assertEqual(ok, 200)
            self.assertEqual(json.loads(body)["space_host"], "bucket.fra1.example.test")
            self.assertEqual(call(port, "/api/compute/v1/bootstrap")[0], 404)
            self.assertEqual(call(port, "/admin/control", body={})[0], 401)
            self.assertEqual(call(port, "/admin/control", basic=self.admin, body={})[0], 403)
            self.assertEqual(call(port, "/admin/control", basic=self.admin, body={},
                                  headers={"X-BeMesh-Admin": "1", "Origin": "https://wrong.test"})[0], 403)
            self.assertEqual(call(port, "/admin", basic=self.admin, host="127.0.0.1")[0], 404)
            self.assertEqual(call(port, "/api/compute/v1/claim", token=self.cpu1, body={})[0], 404)
            ok, headers, body = call(port, "/admin/state", basic=self.admin)
            self.assertEqual(ok, 200)
            self.assertEqual(headers["Cache-Control"], "no-store")
            self.assertIn(first, [j["id"] for j in json.loads(body)["jobs"]])
            start = perf_counter()
            def run(token):
                return Worker(f"http://127.0.0.1:{port}", token, "cpu", loopback=True).run_once(Event())
            with ThreadPoolExecutor(2) as pool:
                self.assertEqual(list(pool.map(run, (self.cpu1, self.cpu2))), [True, True])
            self.assertLess(perf_counter() - start, 10)
            jobs = self.store.dashboard()["jobs"]
            self.assertEqual({j["id"] for j in jobs if j["status"] == "validated"}, {first, second})
            self.store.control("revoke", self.cpu1.split(".")[0], None)
            self.assertEqual(call(port, "/api/compute/v1/claim", host="127.0.0.1", token=self.cpu1, body={})[0], 401)

    def test_worker_process_killed_during_calculation_is_replaced(self):
        for name in ("first", "second"):
            self.enqueue(name)
        with http_servers(self.service, self.artifacts) as port:
            origin = f"http://127.0.0.1:{port}"
            command = (
                "from threading import Event\n"
                "from meshinsight.compute import tasks\n"
                "from meshinsight.compute.worker import Worker\n"
                "import sys\n"
                "def slow_compute(*args):\n"
                "    print('computing', flush=True)\n"
                "    Event().wait(30)\n"
                "tasks.execute = slow_compute\n"
                "Worker(sys.argv[1], sys.stdin.readline().strip(), 'cpu', loopback=True).run_once(Event())\n"
            )
            with subprocess.Popen([sys.executable, "-c", command, origin],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
                try:
                    process.stdin.write(self.cpu1 + "\n")
                    process.stdin.close()
                    self.assertTrue(select.select([process.stdout], [], [], 5)[0])
                    self.assertEqual(process.stdout.readline().strip(), "computing")
                    second = Worker(origin, self.cpu2, "cpu", loopback=True)
                    self.assertTrue(second.run_once(Event()))
                    process.kill()
                    self.assertLess(process.wait(timeout=5), 0)
                    self.now += LEASE + 1
                    self.assertTrue(second.run_once(Event()))
                    rows = self.store.dashboard()["jobs"]
                    self.assertEqual({row["status"] for row in rows}, {"validated"})
                    self.assertEqual(sorted(row["attempts"] for row in rows), [1, 2])
                finally:
                    if process.poll() is None:
                        process.kill()

    def test_assembly_requires_all_units_and_revalidates_spaces(self):
        raw = bytes([0, 100, 250, 255] * 100)
        report = self.root / "report.json"
        report.write_text(json.dumps({"meta": {"region": {"code": "be"}},
                                      "coverage": {"ok": True, "grid": {"size": 20, **coverage.encode_grid(raw, 20)}}}))
        units = list(work_units(report))
        ids = [self.store.enqueue(unit, task, "cpu", True, self.artifacts.put) for unit, task in units]
        hist = [raw.count(i) for i in range(tasks.BIN_COUNT)]
        expected = {"version": 1, "histogram": hist, "nodata": raw.count(255)}
        with self.assertRaisesRegex(ValueError, "incomplet"):
            assemble(self.store, self.artifacts, ids, expected)
        while job := self.store.claim(self.cpu1):
            task = json.loads(self.artifacts.objects[job["input_key"]])
            self.store.submit(self.cpu1, job["id"], job["lease"], tasks.execute(task), self.artifacts.put)
        result = assemble(self.store, self.artifacts, ids, expected)
        self.assertEqual(result["histogram"], hist)
        key = next(key for key in self.artifacts.objects if "results" in key)
        self.artifacts.objects[key] += b" "
        with self.assertRaisesRegex(ValueError, "altéré"):
            assemble(self.store, self.artifacts, ids, expected)


    def national_report(self, raw):
        report = self.root / "report.json"
        report.write_text(json.dumps({"meta": {"region": {"code": "be"}},
                                      "coverage": {"ok": True, "grid": {"size": 20, **coverage.encode_grid(raw, 20)}}}))
        return report

    def drain(self, token):
        while job := self.store.claim(token):
            task = json.loads(self.artifacts.objects[job["input_key"]])
            self.store.submit(token, job["id"], job["lease"], tasks.execute(task), self.artifacts.put)

    def test_production_cycle_feeds_waits_verifies_and_retires_old_grids(self):
        old = self.national_report(bytes([1, 100, 250, 255] * 100))
        ticks = iter(range(0, 10_000, 10))
        idle = cycle(self.store, self.artifacts, old, wait=30, sleeper=lambda _: None, clock=lambda: next(ticks))
        self.assertEqual((idle["status"], idle["pending"], idle["blocked"]), ("incomplete", 4, []))
        self.now += 7200
        report = self.national_report(bytes([0, 100, 250, 255] * 100))
        ticks = iter(range(0, 10_000, 10))
        done = cycle(self.store, self.artifacts, report, wait=600,
                     sleeper=lambda _: self.drain(self.cpu1), clock=lambda: next(ticks))
        self.assertEqual((done["status"], done["jobs"], done["retired"]), ("verified", 4, 4))
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM jobs WHERE status='queued'").fetchone()[0], 0)
        # The same grid again: units are deduplicated and already verified.
        again = cycle(self.store, self.artifacts, report, wait=0, sleeper=lambda _: None)
        self.assertEqual((again["status"], again["retired"]), ("verified", 0))

    def test_worker_backoff_and_liveness(self):
        for failures in range(1, 12):
            self.assertLessEqual(Worker.backoff(failures), worker_module.BACKOFF_MAX + 1)
        self.assertGreaterEqual(Worker.backoff(1), 6)

        class Refused:
            headers = {"Retry-After": "42"}
        self.assertEqual(worker_module.retry_after(Refused(), 7), 42)
        Refused.headers = {"Retry-After": "soon"}
        self.assertEqual(worker_module.retry_after(Refused(), 7), 7)
        with patch.object(worker_module, "ALIVE", self.root / "alive"):
            self.assertFalse(worker_module.healthy())
            worker_module.alive()
            self.assertTrue(worker_module.healthy())
            self.assertFalse(worker_module.healthy(max_age=-1))

    def test_dashboard_exposes_worker_reliability(self):
        worker = self.store.dashboard()["workers"][0]
        self.assertEqual((worker["reliability"], worker["maxdev"]), ("nouveau", None))


class TilingTests(unittest.TestCase):
    def test_tiles_share_terrain_clutter_and_centered_model(self):
        from tests import test_fastgrid as fast
        original, _ = fast.scene(field=True)
        nodes = {node[0]: [node[3], node[4], node[5], node[6]] for node in original.nodes}
        # Use the same learned payload as the existing CPU/GPU parity scene.
        model = {**fast.MODEL}
        frozen = original.learned.payload
        field = original.field.to_json()
        plan = {"model": model, "nodes": nodes}
        reach = coverage.Reach(model, nodes, nodes, original.center, sigma_db=original.sigma,
                               terrain=original.terrain, clutter=original.clutter,
                               clutter_ref=original.clutter_ref, learned=frozen, field=field)
        grid = reach.grid(16.0, 4.0, quad=3, backend=None, workers=1)
        with TemporaryDirectory() as directory:
            path = Path(directory) / "coverage.json"
            save(path, plan, reach, list(nodes), frozen, field, None, 16.0, 4.0, 3, grid)
            result = compare(path, rows=2, processes=2)
        self.assertEqual(result["different_cells"], 0)
        self.assertEqual(result["different_edge_cells"], 0)
        self.assertEqual(result["different_metrics"], [])

    def test_tiles_match_national_boundaries_and_field(self):
        radius, step, quad = 152.0, 5.0, 3
        nodes = cov_fixtures.TestReach.nodes
        field = {"step_km": 10, "bandwidth_km": 10, "columns": 3, "cells": [[0, 0, 0.4]]}
        reach = coverage.Reach(cov_fixtures.MODEL, nodes, nodes, cov_fixtures.CENTER, sigma_db=4, field=field)
        grid = reach.grid(radius, step, quad=quad, backend=None, workers=1)
        plan = {"model": cov_fixtures.MODEL, "nodes": nodes}
        with TemporaryDirectory() as directory:
            path = Path(directory) / "coverage.json"
            save(path, plan, reach, list(nodes), None, field, None, radius, step, quad, grid)
            result = compare(path, rows=7, processes=2)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertGreater(result["tiles"], 2)
        self.assertEqual(result["different_cells"], 0)
        self.assertEqual(result["different_edge_cells"], 0)
        self.assertEqual(result["different_metrics"], [])


if __name__ == "__main__":
    unittest.main()
