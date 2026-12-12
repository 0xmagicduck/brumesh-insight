"""The community coverage map (compute/grid.py, compute/coordinator.py): exact tiles, secret checks, strikes, credit."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from meshinsight import accel
from meshinsight.compute import coordinator, grid, store as queue
from meshinsight.compute.community import Community, migrate as migrate_community
from meshinsight.compute.store import QueueError, Store
from meshinsight.compute.worker import BlobCache, Worker, default_slots
from tests import test_coverage as cov_fixtures

try:
    from tests import test_fastgrid as fast
except Exception:                     # pragma: no cover - fixtures need NumPy only for scenes
    fast = None

CPU = accel.backend("cpu")
RADIUS, STEP, QUAD = 16.0, 2.0, 3


class Spaces:
    def __init__(self):
        self.objects = {}
        self.endpoint = None
        self.downloaded = 0

    def host(self):
        return "bucket.fra1.example.test"

    def put(self, key, body):
        self.objects[key] = body

    def presign(self, method, key, ttl, **kwargs):
        return f"{self.endpoint}/{key}"


class Pure(unittest.TestCase):
    def test_tiles_are_whole_rows_covering_every_cell_once(self):
        nodes = cov_fixtures.TestReach.nodes
        reach = cov_fixtures.C.Reach(cov_fixtures.MODEL, nodes, nodes, cov_fixtures.CENTER, sigma_db=4)
        cells = reach.grid_cells(152.0, 5.0)
        size = 2 * int(152.0 // 5.0) + 1
        parts = grid.tiles(cells, size, 200)
        self.assertEqual([(a, b) for _, _, a, b in parts], list(zip([p[2] for p in parts], [p[2] for p in parts[1:]] + [len(cells)])))
        self.assertEqual(parts[0][2], 0)
        for r0, r1, a, b in parts:
            self.assertEqual({q // size for q, _, _ in cells[a:b]}, set(range(r0, r1)))
            self.assertEqual(reach.grid_cells(152.0, 5.0, range(r0, r1)), cells[a:b])
        self.assertTrue(all(b - a >= 200 for _, _, a, b in parts[:-1]))

    def test_values_round_trip_and_refuse_bad_results(self):
        values = [0.0, 0.25, 1.0, 1 / 3]
        encoded = json.loads(json.dumps(grid.encode_values(values)))
        self.assertEqual(grid.decode_values(encoded, 4), values)
        for bad, cells in ((encoded, 5), ({"version": 2, "values": encoded["values"]}, 4),
                           ({"version": 1, "values": "***"}, 4), (grid.encode_values([0.5, 2.0, 0, 0]), 4),
                           (grid.encode_values([float("nan"), 0, 0, 0]), 4), ([], 4)):
            with self.assertRaises(ValueError):
                grid.decode_values(bad, cells)

    def test_blobs_are_deterministic_and_checked(self):
        digest, raw = grid.pack({"b": [1, 2], "a": 1})
        self.assertEqual(grid.pack({"a": 1, "b": [1, 2]}), (digest, raw))
        self.assertEqual(grid.unpack(raw, digest), {"a": 1, "b": [1, 2]})
        with self.assertRaisesRegex(ValueError, "modifié"):
            grid.unpack(raw + b"x", digest)
        spec = grid.spec("a" * 64, {"b" * 64: b""}, (3, 5), 120)
        self.assertEqual(grid.check_spec(json.loads(json.dumps(spec))), spec)
        for broken in ({**spec, "rows": [5, 3]}, {**spec, "cells": 0}, {**spec, "extra": 1}, {**spec, "blobs": []}):
            with self.assertRaises(ValueError):
                grid.check_spec(broken)

    def test_endgame_takes_unheld_tiles_first_then_the_latest_leases(self):
        parts = [(k, k + 1, 10 * k, 10 * k + 10) for k in range(6)]
        values = {0: [], 5: []}
        # 1 and 3 are out with volunteers (3 taken last), 2 and 4 are held by nobody.
        order = coordinator.Distributor.endgame(parts, values, 1000, {1: 100.0, 3: 200.0})
        self.assertEqual(order, [4, 2, 3, 1])
        self.assertEqual(coordinator.Distributor.endgame(parts, values, 15, {1: 100.0, 3: 200.0}), [4, 2])

    def test_slots_share_the_forest_without_a_threading_layer(self):
        # Numba's default "workqueue" layer aborts the process when two threads enter a parallel
        # region: a one-thread slot must use the serial walk, with the same sums.
        try:
            import numba  # noqa: F401
        except ImportError:
            self.skipTest("Numba missing")
        import subprocess
        import sys
        code = """
import threading, numpy as np
from meshinsight.forestfast import Forest
rng = np.random.default_rng(1)
t, w = 40, 7
feat = rng.integers(0, 5, (t, w)); feat[:, 3:] = -1
left = np.tile(np.array([1, 3, 5, 0, 0, 0, 0]), (t, 1)); right = np.tile(np.array([2, 4, 6, 0, 0, 0, 0]), (t, 1))
feat[:, 1:3] = rng.integers(0, 5, (t, 2))
thr, nl, val = rng.normal(size=(t, w)), rng.integers(0, 2, (t, w)), rng.normal(size=(t, w))
X = rng.normal(size=(5000, 5)); X[::7, 2] = np.nan
one, many = Forest(feat, thr, nl, left, right, val, 0.5, workers=1), Forest(feat, thr, nl, left, right, val, 0.5, workers=4)
ref = many.predict(X)
out = {}
ts = [threading.Thread(target=lambda k=k: out.__setitem__(k, [one.predict(X) for _ in range(20)][-1])) for k in range(4)]
[x.start() for x in ts]; [x.join() for x in ts]
assert all(np.array_equal(v, ref) for v in out.values()), "serial and parallel sums differ"
print("ok")
"""
        with TemporaryDirectory() as cache:
            env = {**os.environ, "NUMBA_THREADING_LAYER": "workqueue", "NUMBA_NUM_THREADS": "4",
                   "NUMBA_CACHE_DIR": cache, "PYTHONPATH": str(Path(__file__).resolve().parents[1])}
            done = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=300)
        self.assertEqual(done.returncode, 0, done.stderr[-2000:])
        self.assertIn("ok", done.stdout)

    def test_postgres_connections_are_capped_per_process_and_reused(self):
        import threading
        from types import SimpleNamespace
        from meshinsight.compute import store as store_module

        class Fake:
            opened = 0
            created = 0

            def __init__(self, *args, **kwargs):
                Fake.opened += 1
                Fake.created += 1
                self.in_transaction = False
                self.db = SimpleNamespace(closed=False, info=SimpleNamespace(transaction_status=0))

            def execute(self, *args):
                return []

            def close(self):
                if not self.db.closed:
                    Fake.opened -= 1
                self.db.closed = True

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        with patch.object(store_module, "_DB_SLOTS", threading.BoundedSemaphore(1)), \
                patch.object(store_module, "_DB_POOL", []), \
                patch.object(store_module, "DB_WAIT", 0.05), \
                patch.object(store_module.database, "Postgres", Fake):
            queue = Store()
            with queue.connect() as first:
                with self.assertRaises(QueueError) as busy:      # the cap: one at a time here
                    with queue.connect():
                        pass
                self.assertEqual(busy.exception.status, 503)
            with queue.connect(write=True) as again:             # reused: no new TLS handshake
                self.assertIs(again, first)
            self.assertEqual(Fake.created, 1)
            with self.assertRaises(ValueError):                  # an error leaves it reusable
                with queue.connect():
                    raise ValueError("boom")
            first.db.closed = True                               # dropped by the server: replaced
            Fake.opened -= 1
            with queue.connect() as fresh:
                self.assertIsNot(fresh, first)
            self.assertEqual(Fake.created, 2)
            with queue.session(), queue.connect(write=True):     # the pinned one counts once
                pass
            self.assertEqual(Fake.opened, 1)                     # only the pooled one stays open

    def test_relay_reaches_the_space_inside_digitalocean_only(self):
        from ipaddress import ip_address
        from meshinsight.compute.egress import reachable
        self.assertTrue(reachable(ip_address("162.243.189.2")))
        self.assertFalse(reachable(ip_address("10.110.15.254")))            # origin: public only
        self.assertTrue(reachable(ip_address("10.110.15.254"), private=True))  # Space from a Droplet
        for blocked in ("127.0.0.1", "169.254.169.254", "192.168.1.1", "172.17.0.1", "0.0.0.0", "::1"):
            self.assertFalse(reachable(ip_address(blocked), private=True), blocked)

    def test_kernel_follows_the_propagation_code(self):
        self.assertRegex(grid.KERNEL, r"^[0-9a-f]{24}$")
        with patch.object(grid, "KERNEL_FILES", grid.KERNEL_FILES[:-1]):
            self.assertNotEqual(grid.kernel(), grid.KERNEL)

    def test_slots_follow_cores_and_memory(self):
        self.assertEqual(default_slots("cpu", 4, 8192), 4)
        self.assertEqual(default_slots("cpu", 4, 665), 1)         # a 1 GB Raspberry Pi's container
        self.assertEqual(default_slots("cpu", 4, 1728), 4)
        self.assertEqual(default_slots("cpu", 4, 400), 1)
        self.assertEqual(default_slots("cpu", 64, 1 << 20), 32)
        self.assertEqual(default_slots("gpu", 16, 32768), 4)

    def test_blob_cache_keeps_verified_blobs_on_disk(self):
        digest, raw = grid.pack({"terrain": list(range(100))})
        calls = []
        with TemporaryDirectory() as directory:
            cache = BlobCache(directory)
            for _ in range(2):
                self.assertEqual(cache.get(digest, "url", lambda url: calls.append(url) or raw)["terrain"][99], 99)
            self.assertEqual(calls, ["url"])
            (Path(directory) / f"{digest}.json.gz").write_bytes(b"corrupt")
            cache.get(digest, "url", lambda url: calls.append(url) or raw)
            self.assertEqual(len(calls), 2)
            with self.assertRaises(ValueError):
                BlobCache(directory).get("0" * 64, "url", lambda url: raw)


@unittest.skipIf(CPU is None or fast is None, "NumPy is not installed")
class CommunityMap(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.now = 1_800_000_000.0
        self.store = Store(self.root / "compute.db", clock=lambda: self.now)
        self.store.migrate()
        migrate_community(self.store)
        self.store.control("flag", "community", True)
        self.spaces = Spaces()
        self.reach, _ = fast.scene(field=True)
        self.cells = self.reach.grid_cells(RADIUS, STEP)
        self.monolithic = self.reach.grid_values(self.cells, "street", QUAD, None, None, CPU, 1)
        self.honest = self.store.enroll("cpu")["token"]
        self.cheat = self.store.enroll("cpu")["token"]
        self.caps = {"slots": 1, "kernels": {grid.CATEGORY: grid.KERNEL}}
        self.distributor = coordinator.Distributor(self.store, self.spaces, tile_cells=25, local_cells=25, poll=0)
        patcher = patch.object(queue, "CROSS_PERCENT", 0)      # no second worker unless a test asks
        patcher.start()
        self.addCleanup(patcher.stop)

    def blob(self, digest):
        return grid.unpack(self.spaces.objects[grid.blob_key(digest)], digest)

    def volunteer(self, token, count, *, lie=False, shift=0.0):
        """Claim and compute ``count`` tiles from the north, as a 2.48 worker does."""
        done = []
        for _ in range(count):
            job = self.store.claim(token, self.caps)
            if job is None:
                break
            task = job["task"]
            snap = grid.Snapshot(self.blob(task["snapshot"]), self.blob)
            values = snap.compute(task["rows"], CPU, 0)
            if lie:
                values = [min(1.0, v + 0.2) for v in values]
            if shift:
                values = [min(1.0, max(0.0, v + shift)) for v in values]
            self.store.submit(token, job["id"], job["lease"], grid.encode_values(values), self.spaces.put)
            done.append(job["id"])
        return done

    def test_volunteer_tiles_are_checked_merged_and_credited(self):
        self.store.claim(self.honest, self.caps)       # announces itself (no job queued yet)
        self.assertEqual(self.store.volunteers(grid.KERNEL), 1)
        ids, parts = self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        self.assertGreater(len(parts), 5)
        honest = self.volunteer(self.honest, 3)
        cheated = self.volunteer(self.cheat, 1, lie=True)
        self.assertEqual(ids[:4], honest + cheated)                # volunteers start from the north
        values = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        self.assertEqual(grid.decode_values(grid.encode_values(self.monolithic), len(self.cells)), self.monolithic)
        expected = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1)
        self.assertEqual(values["data"], expected["data"])
        self.assertEqual(values["expected_km2"], expected["expected_km2"])
        stats = self.distributor.stats
        self.assertEqual((stats["community_tiles"], stats["rejected"], stats["workers"]), (3, 1, 1))
        state = {job["id"]: job["status"] for job in self.store.dashboard()["jobs"]}
        self.assertEqual({state[job] for job in honest}, {"validated"})
        self.assertEqual(state[cheated[0]], "quarantined")
        self.assertTrue(all(state[job] == "local" for job in ids[4:]))
        # Every cell of a worker's first tiles is recomputed; credit is per hundred cells.
        self.assertEqual(stats["checked_cells"], sum(parts[k][3] - parts[k][2] for k in range(4)))
        board = Community(self.store, {"compute"}).standings("compute", "week")["scores"]
        self.assertEqual([score["points"] for score in board],
                         [sum(grid.points(parts[k][3] - parts[k][2]) for k in range(3))])
        workers = {w["id"]: w for w in self.store.dashboard()["workers"]}
        self.assertEqual(workers[self.cheat.split(".")[0]]["strikes"], 1)
        self.assertEqual(workers[self.honest.split(".")[0]]["verified"], 3)

    # ---- worker reliability (history of the coordinator's recomputations)
    def record(self, worker, n, *, bad=0, maxdev=0.001, full=False, verified=3):
        """n checks for a worker, newest last, as Store.verdicts writes them."""
        with self.store.connect(write=True) as conn:
            conn.execute("UPDATE workers SET verified=? WHERE id=?", (verified, worker))
            for _ in range(n):
                conn.execute("INSERT INTO checks(worker,at,job,cells,bad,maxdev,whole) VALUES (?,?,?,?,?,?,?)",
                             (worker, self.now, "j", 24, bad, maxdev, int(full)))

    def reliability(self, token):
        worker = token.split(".")[0]
        with self.store.connect() as conn:
            return self.store.reliability(conn, worker)

    def test_reliability_new_worker_is_nouveau(self):
        self.assertEqual(self.reliability(self.honest), "nouveau")

    def test_reliability_honest_fp32_deviation_stays_fiable(self):
        self.record(self.honest.split(".")[0], 30, maxdev=0.004)
        self.assertEqual(self.reliability(self.honest), "fiable")

    def test_reliability_outlier_makes_suspect(self):
        worker = self.honest.split(".")[0]
        self.record(worker, 5)
        self.record(worker, 1, bad=1, maxdev=0.2, verified=3)
        self.record(worker, 5)
        self.assertEqual(self.reliability(self.honest), "suspect")

    def test_reliability_two_rejected_tiles_make_suspect_one_does_not(self):
        worker = self.honest.split(".")[0]
        self.record(worker, 1, bad=1, maxdev=0.01)
        self.record(worker, 5)
        self.assertEqual(self.reliability(self.honest), "fiable")
        self.record(worker, 1, bad=1, maxdev=0.01)
        self.assertEqual(self.reliability(self.honest), "suspect")

    def test_reliability_recovers_after_ten_clean_full_checks(self):
        worker = self.honest.split(".")[0]
        self.record(worker, 1, bad=1, maxdev=0.2)
        self.record(worker, 9, full=True)
        self.assertEqual(self.reliability(self.honest), "suspect")
        self.record(worker, 1, full=True)
        self.assertEqual(self.reliability(self.honest), "fiable")

    def test_reliability_stays_fiable_after_recovery_when_a_sampled_check_follows(self):
        worker = self.honest.split(".")[0]
        self.record(worker, 1, bad=1, maxdev=0.2)
        self.record(worker, 10, full=True)
        self.record(worker, 1)                                   # the next tile is only spot-checked
        self.assertEqual(self.reliability(self.honest), "fiable")

    def test_outlier_threshold_is_ten_times_the_tolerance(self):
        self.assertAlmostEqual(queue.OUTLIER, 10 * coordinator.TOLERANCE)

    def test_three_tuple_verdict_writes_no_check_and_checks_are_pruned(self):
        self.store.claim(self.honest, self.caps)
        self.settle()
        first, = self.volunteer(self.honest, 1)
        self.store.verdicts([(first, True, None)])
        self.assertEqual(self.state(first)["status"], "validated")
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM checks").fetchone()[0], 0)
        worker = self.honest.split(".")[0]
        self.record(worker, queue.KEEP_CHECKS + 5)
        second, = self.volunteer(self.honest, 1)
        self.store.verdicts([(second, True, None, (24, 0, 0.0, True))])
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM checks WHERE worker=?", (worker,)).fetchone()[0],
                             queue.KEEP_CHECKS)

    def test_verify_records_deviation_and_checks_suspects_in_full(self):
        worker = self.cheat.split(".")[0]
        self.store.claim(self.cheat, self.caps)
        self.settle()
        first, = self.volunteer(self.cheat, 1, lie=True)
        self.verify()
        with self.store.connect() as conn:
            row = dict(conn.execute("SELECT cells,bad,maxdev,whole AS full FROM checks WHERE worker=?", (worker,)).fetchone())
        self.assertEqual((row["bad"] > 0, row["full"], round(row["maxdev"], 1)), (True, 1, 0.2))
        self.assertEqual(self.reliability(self.cheat), "nouveau")
        self.record(worker, 25)                                  # past FULL_CHECKS, clean history
        self.record(worker, 1, bad=1, maxdev=0.2)
        self.settle()
        second, = self.volunteer(self.cheat, 1)
        self.verify()
        self.assertEqual(self.stats["checked_cells"], self.parts[self.index[second]][3] - self.parts[self.index[second]][2])

    def test_unreadable_payload_counts_as_a_rejected_check(self):
        worker = self.honest.split(".")[0]
        self.store.claim(self.honest, self.caps)
        self.settle()
        first, = self.volunteer(self.honest, 1)
        with self.store.connect(write=True) as conn:
            conn.execute("UPDATE jobs SET payload='{}' WHERE id=?", (first,))
        self.verify()
        with self.store.connect() as conn:
            row = dict(conn.execute("SELECT cells,bad FROM checks WHERE worker=?", (worker,)).fetchone())
        self.assertEqual(row, {"cells": 0, "bad": 1})

    # ---- second-worker cross-check of sampled tiles
    def settle(self, sampled=True):
        """One verification pass over a fresh map, as Distributor.run does between batches."""
        from meshinsight.fastgrid import ArrayReach
        ids, parts = self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        engine = ArrayReach(CPU, self.reach, terrain=None, max_samples=None)
        self.ids, self.parts = ids, parts
        self.index = {job: seq for seq, job in enumerate(ids)}
        self.values = {}
        self.stats = {"community_tiles": 0, "community_cells": 0, "rejected": 0, "checked_cells": 0, "workers": set()}
        self.evaluate = lambda points: engine.probability([c[1] for c in points], [c[2] for c in points], "street", QUAD).tolist()
        self.sampled = sampled
        return ids

    def verify(self):
        self.distributor.verify(self.ids, self.index, self.parts, self.cells, self.values, self.evaluate, self.stats)

    def state(self, job):
        with self.store.connect() as conn:
            return dict(conn.execute("SELECT status,worker,exclude,check_of,error FROM jobs WHERE id=?", (job,)).fetchone())

    def points(self):
        return {row["nickname"]: row["points"] for row in
                Community(self.store, {"compute"}).standings("compute", "week")["scores"]}

    def test_sampled_tile_waits_for_a_different_second_worker_then_publishes(self):
        other = self.store.enroll("cpu")["token"]
        self.store.claim(self.honest, self.caps)
        with patch.object(queue, "CROSS_PERCENT", 100):
            ids = self.settle()
            first, = self.volunteer(self.honest, 1)
            self.verify()
        check = ids[-1]
        self.assertEqual(len(ids), len(self.parts) + 1)
        self.assertEqual(self.state(first)["status"], "crosscheck")
        self.assertEqual(self.points(), {})                       # not published yet
        held = self.state(check)
        self.assertEqual((held["status"], held["check_of"], held["exclude"]), ("queued", first, self.state(first)["worker"]))
        self.assertNotEqual(self.store.claim(self.honest, self.caps)["id"], check)   # never its own recompute
        job = self.store.claim(other, self.caps)
        self.assertEqual(job["id"], check)
        snap = grid.Snapshot(self.blob(job["task"]["snapshot"]), self.blob)
        self.store.submit(other, check, job["lease"], grid.encode_values(snap.compute(job["task"]["rows"], CPU, 0)), self.spaces.put)
        with patch.object(queue, "CROSS_PERCENT", 100):
            self.verify()
        self.assertEqual((self.state(first)["status"], self.state(check)["status"]), ("validated", "validated"))
        self.assertEqual(len(self.points()), 2)                   # both workers are credited

    def test_disagreeing_second_worker_keeps_the_tile_out_of_the_standings(self):
        other = self.store.enroll("cpu")["token"]
        self.store.claim(self.honest, self.caps)
        with patch.object(queue, "CROSS_PERCENT", 100):
            self.settle()
            first, = self.volunteer(self.honest, 1, shift=0.004)    # each within TOLERANCE of the recompute...
            self.verify()
            self.volunteer(other, 1, shift=-0.004)                 # ...but 0.008 apart
            with patch("sys.stderr"):          # the disagreement is logged there
                self.verify()
        self.assertEqual(self.state(first)["status"], "quarantined")
        self.assertEqual(self.state(first)["error"], "Désaccord du second worker")
        self.assertNotIn(self.state(first)["worker"], [self.state(j)["worker"] for j in self.ids if self.state(j)["status"] == "validated"])
        workers = {w["id"]: w for w in self.store.dashboard()["workers"]}
        self.assertEqual(workers[self.honest.split(".")[0]]["strikes"], 1)

    def test_failed_or_missing_second_recalculation_never_publishes(self):
        other = self.store.enroll("cpu")["token"]
        self.store.claim(self.honest, self.caps)
        with patch.object(queue, "CROSS_PERCENT", 100):
            ids = self.settle()
            first, = self.volunteer(self.honest, 1)
            self.verify()
            check = ids[-1]
            self.volunteer(other, 1, lie=True)                     # a wrong second result
            self.verify()
        self.assertEqual((self.state(first)["status"], self.state(first)["error"]), ("quarantined", "Second recalcul invalide"))
        self.assertEqual(self.state(check)["status"], "quarantined")
        # And an expired second lease: the map ends and closes the held tile.
        self.now += 60
        self.reach.learned.shift += 0.5
        with patch.object(queue, "CROSS_PERCENT", 100):
            ids = self.settle()
            first, = self.volunteer(self.honest, 1)
            self.verify()
            self.store.claim(other, self.caps)                     # taken, never returned
            self.now += 5000
        self.store.close_tiles(ids)
        self.assertEqual(self.state(first)["status"], "failed")
        self.assertEqual(self.points(), {})

    def test_unsampled_tiles_keep_the_current_behaviour(self):
        self.store.claim(self.honest, self.caps)
        ids = self.settle()
        first, = self.volunteer(self.honest, 1)
        self.verify()
        self.assertEqual((len(ids), self.state(first)["status"]), (len(self.parts), "validated"))
        self.assertEqual(len(self.points()), 1)

    def test_sampling_is_reproducible_and_near_the_set_share(self):
        ids = [queue.tasks.digest(str(n).encode()) for n in range(2000)]
        picked = [queue.sampled(job) for job in ids]
        self.assertEqual(picked, [queue.sampled(job) for job in ids])
        self.assertEqual(sum(picked), 0)                           # setUp patched it off
        with patch.object(queue, "CROSS_PERCENT", 10):
            self.assertAlmostEqual(sum(map(queue.sampled, ids)) / len(ids), 0.10, delta=0.03)

    def test_late_results_lose_nothing_and_cheats_are_counted_not_suspended(self):
        self.store.claim(self.honest, self.caps)
        ids, _ = self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        held = self.store.claim(self.honest, self.caps)       # never returned before the map ends
        self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        with self.assertRaisesRegex(QueueError, "périmé|indisponible"):
            self.store.submit(self.honest, held["id"], held["lease"], grid.encode_values([0.5]), self.spaces.put)
        self.assertEqual(self.distributor.stats["community_tiles"], 0)
        self.assertIsNone(self.store.claim(self.honest, self.caps))   # nothing left queued
        # Strikes: a second map, the cheat lies three times. Each lie is counted and recomputed,
        # but nobody is suspended automatically: that is the owner's call in /admin.
        self.now += 60
        self.reach.learned.shift += 0.5
        ids, _ = self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        self.volunteer(self.cheat, 3, lie=True)
        self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        workers = {w["id"]: w for w in self.store.dashboard()["workers"]}
        self.assertEqual(workers[self.cheat.split(".")[0]]["strikes"], 3)
        self.assertEqual(workers[self.cheat.split(".")[0]]["status"], "active")
        self.assertNotIn("auto-suspend", [row["action"] for row in self.store.dashboard()["audit"]])

    def test_a_failed_analysis_closes_its_tiles_and_maintenance_forgets_them(self):
        self.store.claim(self.honest, self.caps)
        expected = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1)
        # The queue fails mid-map: the map ends here, and its tiles are closed anyway.
        with patch.object(coordinator.Distributor, "pick", side_effect=MemoryError):
            got = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        self.assertEqual(got["data"], expected["data"])
        self.assertIsNone(self.store.claim(self.honest, self.caps))
        # The run itself fails after queueing: the map is computed here and the tiles closed.
        self.reach.learned.shift += 0.25
        prepare = coordinator.Distributor.prepare

        def broken(distributor, *args):
            distributor.ids = prepare(distributor, *args)[0]
            raise RuntimeError("engine lost")

        with patch.object(coordinator.Distributor, "run", lambda d, r, *a: broken(d, r, *a[:6], a[7])):
            self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        self.assertIsNone(self.store.claim(self.honest, self.caps))
        self.assertEqual({job["status"] for job in self.store.dashboard()["jobs"]}, {"failed"})
        # An analysis killed outright leaves its queue: maintenance closes it after an hour.
        self.distributor.prepare(self.reach, RADIUS, STEP + 1, "street", QUAD, None, None,
                                 self.reach.grid_cells(RADIUS, STEP + 1))
        self.now += 3601
        self.store.prune()
        self.assertIsNone(self.store.claim(self.honest, self.caps))
        self.now += 2 * 86400 + 1
        self.assertGreater(self.store.prune(), 0)
        self.assertEqual(self.store.dashboard()["jobs"], [])

    def test_no_volunteer_or_no_queue_keeps_the_map_local(self):
        expected = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1)
        got = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        self.assertEqual(got["data"], expected["data"])
        self.assertIsNone(self.distributor.stats)               # nobody available: not even published
        self.assertEqual(self.spaces.objects, {})
        self.store.claim(self.honest, self.caps)

        class Broken(Spaces):
            def put(self, key, body):
                raise OSError("Spaces down")

        broken = coordinator.Distributor(self.store, Broken(), tile_cells=40)
        got = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=broken)
        self.assertEqual(got["data"], expected["data"])

    def test_the_site_works_alone_while_the_community_is_too_small_to_win(self):
        from meshinsight.compute.store import SLOT_RATE
        self.assertEqual(self.store.capacity(grid.KERNEL), 0.0)
        self.store.claim(self.honest, {"slots": 3, "kernels": {grid.CATEGORY: grid.KERNEL}})
        self.assertEqual(self.store.capacity(grid.KERNEL), 3 * SLOT_RATE["cpu"])
        self.assertEqual(self.store.capacity("0" * 24), 0.0)
        expected = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1)
        gated = coordinator.Distributor(self.store, self.spaces, tile_cells=40, min_share=10.0)
        got = self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=gated)
        self.assertEqual(got["data"], expected["data"])
        self.assertTrue(gated.stats["skipped"])
        self.assertEqual(self.spaces.objects, {})                # nothing published, no tile queued
        self.assertEqual(self.store.dashboard()["jobs"], [])

    def test_capacity_measures_the_worker_not_the_wait_for_validation(self):
        self.store.claim(self.honest, self.caps)
        ids, parts = self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        job = self.store.claim(self.honest, self.caps)
        task = job["task"]
        values = grid.Snapshot(self.blob(task["snapshot"]), self.blob).compute(task["rows"], CPU, 0)
        self.now += 2
        self.store.submit(self.honest, job["id"], job["lease"], grid.encode_values(values), self.spaces.put)
        self.now += 120                                           # the coordinator checks it later
        self.store.verdict(job["id"], True)
        with self.store.connect() as conn:
            cost = conn.execute("SELECT cost FROM jobs WHERE id=?", (job["id"],)).fetchone()["cost"]
        self.assertAlmostEqual(self.store.capacity(grid.KERNEL), 100 * cost / 2)   # 2 s, not 122

    def test_http_worker_downloads_blobs_once_and_computes_tiles(self):
        from tests.test_compute import call, http_servers
        from meshinsight.compute.service import Service
        service = Service(self.store, self.spaces, "127.0.0.1", "a" * 43)
        self.store.claim(self.honest, self.caps)
        ids, parts = self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        with http_servers(service, self.spaces) as port:
            status, _, body = call(port, "/api/compute/v1/claim", host="127.0.0.1", token=self.cheat,
                                   body={"capabilities": {"slots": 99}})
            self.assertEqual(status, 400)
            with TemporaryDirectory() as cache:
                worker = Worker(f"http://127.0.0.1:{port}", self.honest, "cpu", loopback=True, slots=2, cache=cache)
                self.assertEqual(worker.caps["kernels"], {grid.CATEGORY: grid.KERNEL})
                for slot in (0, 1, 0):
                    self.assertTrue(worker.run_once(Event(), slot))
                self.assertEqual(len(list(Path(cache).glob("*.json.gz"))), len(self.store.known_blobs(
                    [key.split("/")[-1].split(".")[0] for key in self.spaces.objects])))
                self.assertEqual(len(worker.snapshots), 1)
        self.reach.grid(RADIUS, STEP, quad=QUAD, backend=CPU, workers=1, distribute=self.distributor)
        self.assertEqual(self.distributor.stats["community_tiles"], 3)

    def test_old_kernel_workers_get_no_tiles_and_ask_for_an_update(self):
        self.store.claim(self.honest, self.caps)
        self.distributor.prepare(self.reach, RADIUS, STEP, "street", QUAD, None, None, self.cells)
        self.assertIsNone(self.store.claim(self.cheat, {"slots": 1, "kernels": {grid.CATEGORY: "0" * 24}}))
        self.assertIsNone(self.store.claim(self.cheat))                  # a 2.47 worker
        with TemporaryDirectory() as directory, patch("meshinsight.compute.worker.UPDATE", Path(directory) / "update"):
            from meshinsight.compute import worker as module
            module.mark_update("f" * 24)
            self.assertTrue((Path(directory) / "update").exists())


if __name__ == "__main__":
    unittest.main()
