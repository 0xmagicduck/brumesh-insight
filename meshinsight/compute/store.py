"""Persistent queue. Only the coordinator opens this database."""
from __future__ import annotations

from contextlib import contextmanager
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import threading
import time

from .. import database
from . import tasks

SCHEMA = """
CREATE TABLE IF NOT EXISTS queue_flags (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY, secret TEXT NOT NULL, alias TEXT NOT NULL UNIQUE,
    trust TEXT NOT NULL, resource TEXT NOT NULL, status TEXT NOT NULL,
    visible INTEGER NOT NULL, created REAL NOT NULL, seen REAL,
    hour INTEGER NOT NULL DEFAULT 0, claims INTEGER NOT NULL DEFAULT 0,
    caps TEXT, strikes INTEGER NOT NULL DEFAULT 0, verified INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, category TEXT NOT NULL, resource TEXT NOT NULL, public INTEGER NOT NULL,
    input_key TEXT NOT NULL, input_hash TEXT NOT NULL, expected TEXT NOT NULL, status TEXT NOT NULL,
    created REAL NOT NULL, queued REAL NOT NULL, started REAL, ended REAL,
    worker TEXT REFERENCES workers(id), lease TEXT, expires REAL, attempts INTEGER NOT NULL DEFAULT 0,
    round_attempts INTEGER NOT NULL DEFAULT 0, error TEXT, result_key TEXT, result_hash TEXT,
    kernel TEXT NOT NULL DEFAULT '', seq INTEGER NOT NULL DEFAULT 0, cost INTEGER NOT NULL DEFAULT 1,
    spec TEXT, payload TEXT
);
CREATE INDEX IF NOT EXISTS compute_jobs_claim ON jobs(status, resource, public, queued);
CREATE INDEX IF NOT EXISTS compute_jobs_worker ON jobs(worker, status);
CREATE INDEX IF NOT EXISTS compute_jobs_ended ON jobs(status, ended);
CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY, at REAL NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS worker_activity (
    worker TEXT NOT NULL REFERENCES workers(id), bucket INTEGER NOT NULL, state TEXT NOT NULL,
    PRIMARY KEY (worker, bucket)
);
CREATE TABLE IF NOT EXISTS queue_activity (
    bucket INTEGER PRIMARY KEY, counts TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS checks (
    id INTEGER PRIMARY KEY, worker TEXT NOT NULL, at REAL NOT NULL, job TEXT NOT NULL,
    cells INTEGER NOT NULL, bad INTEGER NOT NULL, maxdev REAL, whole INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS compute_checks_worker ON checks(worker, id);
CREATE TABLE IF NOT EXISTS blobs (digest TEXT PRIMARY KEY, size INTEGER NOT NULL, created REAL NOT NULL);
"""
# Columns added after the first release: migrate() adds them to existing queues.
COLUMNS = (
    ("workers", "caps", "TEXT"), ("workers", "strikes", "INTEGER NOT NULL DEFAULT 0"),
    ("workers", "verified", "INTEGER NOT NULL DEFAULT 0"),
    ("jobs", "kernel", "TEXT NOT NULL DEFAULT ''"), ("jobs", "seq", "INTEGER NOT NULL DEFAULT 0"),
    ("jobs", "cost", "INTEGER NOT NULL DEFAULT 1"), ("jobs", "spec", "TEXT"), ("jobs", "payload", "TEXT"),
    ("jobs", "exclude", "TEXT"), ("jobs", "check_of", "TEXT"),
)
INDEXES = "CREATE INDEX IF NOT EXISTS compute_jobs_tiles ON jobs(status, kernel, seq);"

LEASE = 45
MAX_RUNTIME = 300
TILE_RUNTIME = 900           # a coverage tile on one slow core, first blob downloads included
MAX_ATTEMPTS = 3
MAX_TOTAL_ATTEMPTS = 9
# Claims per worker and hour: a national map is ~800 tiles every 30 min, which a fast GPU worker
# can take alone; a worker that would hog the queue still leaves the south to the coordinator.
QUOTA = {"trusted": 20000, "volunteer": 6000}
ENROLL_PER_HOUR = 60
STALE = 3600
# Share of the coverage tiles (picked by job id, so reproducible) whose result is published to the
# standings only once a second, different worker recomputed it and agreed.
CROSS_PERCENT = 10
# Reliability of a worker, from the coordinator's recomputations of its last tiles: a tile far
# off (OUTLIER) or two rejected ones in RELIABILITY_WINDOW make it suspect, whose tiles are then
# recomputed in full until RELIABILITY_RECOVER clean full checks in a row.
RELIABILITY_WINDOW = 20
RELIABILITY_RECOVER = 10
OUTLIER = 0.05               # 10 x coordinator.TOLERANCE
FULL_CHECKS = 3              # first tiles of a worker, always recomputed in full
KEEP_CHECKS = 200
# Simultaneous leases per resource across the fleet, and per worker (its declared slots).
CAPACITY = {"cpu": 8192, "gpu": 2048}
MAX_SLOTS = 32
SLOT_RATE = {"cpu": 10.0, "gpu": 1000.0}   # cells/s a slot is assumed to compute before it has tiles
# PostgreSQL connections one process may hold at once. The managed database has 22 for every
# service, and from the home origin each round trip costs ~250 ms: without a cap, a fast GPU
# worker's requests queued on the queue lock until every slot was taken (2026-12-11).
DB_CONNECTIONS = int(os.environ.get("BEMESH_COMPUTE_DB_CONNECTIONS", "6"))
DB_WAIT = 20                 # seconds a request waits for a connection before answering 503
_DB_SLOTS = threading.BoundedSemaphore(max(1, DB_CONNECTIONS))
# Connections kept open between requests: a new TLS connection from the home origin costs
# 0.5-0.8 s, more than the request itself. At most DB_CONNECTIONS exist at once (the semaphore);
# one idle longer than DB_IDLE seconds is closed rather than reused.
DB_IDLE = 240
_DB_POOL: list = []
_DB_POOL_LOCK = threading.Lock()
SNAPSHOT_EVERY = 10          # seconds between two queue snapshots for the admin charts


def sampled(job_id):
    """Reproducible pick of the tiles a second worker must confirm (job ids are sha256 hex)."""
    return int(job_id[:8], 16) % 100 < CROSS_PERCENT


def _pooled():
    now = time.monotonic()
    with _DB_POOL_LOCK:
        while _DB_POOL:
            conn, since = _DB_POOL.pop()
            if now - since < DB_IDLE and not conn.db.closed:
                return conn
            try:
                conn.close()
            except Exception:
                pass
    conn = database.Postgres("bemesh_compute", immediate=True)
    try:
        conn.execute("SET search_path TO bemesh_compute, pg_temp")
    except BaseException:
        conn.close()
        raise
    return conn


def _release(conn):
    """Back to the pool if the connection is open and outside any transaction, else closed."""
    if not conn.in_transaction and not conn.db.closed \
            and int(conn.db.info.transaction_status) == 0:       # libpq PQTRANS_IDLE
        with _DB_POOL_LOCK:
            _DB_POOL.append((conn, time.monotonic()))
            return
    try:
        conn.close()
    except Exception:
        pass
RECENT = 600                 # a worker seen this recently counts as available for the next map
KEEP_LOCAL = 2 * 86400       # finished tiles the coordinator computed itself are pruned after this
BUCKET = 60
CREDENTIAL = re.compile(r"[a-f0-9]{32}\.[A-Za-z0-9_-]{43}")
JOB_ID = re.compile(r"[a-f0-9]{64}")


class QueueError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Store:
    def __init__(self, path=None, *, clock=time.time):
        self.path = Path(path) if path else None
        self.clock = clock
        self._pinned = threading.local()

    @contextmanager
    def session(self):
        """Reuse one PostgreSQL connection in this thread: from the home origin a new TLS
        connection costs ~0.5 s, which the coordinator's map loop paid several times a batch
        while the GPU waited."""
        if self.path is not None or getattr(self._pinned, "conn", None) is not None:
            yield
            return
        if not _DB_SLOTS.acquire(timeout=DB_WAIT):
            raise QueueError(503, "Service de calcul occupé")
        try:
            conn = database.Postgres("bemesh_compute", immediate=True)
        except BaseException:
            _DB_SLOTS.release()
            raise
        try:
            conn.execute("SET search_path TO bemesh_compute, pg_temp")
            self._pinned.conn = conn
            yield
        finally:
            self._pinned.conn = None
            conn.close()
            _DB_SLOTS.release()

    @contextmanager
    def connect(self, write=False):
        pinned = getattr(self._pinned, "conn", None)
        if pinned is not None:
            with pinned:
                if write:
                    pinned.execute("BEGIN IMMEDIATE")
                yield pinned
            return
        if self.path is None:
            if not _DB_SLOTS.acquire(timeout=DB_WAIT):
                raise QueueError(503, "Service de calcul occupé")
            try:
                conn = _pooled()
            except BaseException:
                _DB_SLOTS.release()
                raise
            try:
                with conn:              # rolls back on error: the connection is then idle again
                    if write:
                        conn.execute("BEGIN IMMEDIATE")
                    yield conn
            finally:
                _release(conn)
                _DB_SLOTS.release()
            return
        conn = sqlite3.connect(self.path, timeout=5)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                if write:
                    conn.execute("BEGIN IMMEDIATE")
                yield conn
        finally:
            conn.close()

    def migrate(self):
        if self.path is None:
            # Bootstrap is an explicit coordinator operation.
            import psycopg
            from os import environ
            with psycopg.connect(environ["MESHINSIGHT_POSTGRES_DSN"], connect_timeout=10) as conn:
                conn.execute("CREATE SCHEMA IF NOT EXISTS bemesh_compute")
                conn.execute("SET LOCAL search_path TO bemesh_compute")
                conn.execute(database.ddl(SCHEMA))
                for table, column, declaration in COLUMNS:
                    conn.execute(database.ddl(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {declaration}"))
                conn.execute(INDEXES)
        else:
            with self.connect() as conn:
                conn.executescript("PRAGMA journal_mode=WAL;" + SCHEMA)
                for table, column, declaration in COLUMNS:
                    if column not in {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}:
                        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")
                conn.execute(INDEXES)

    @staticmethod
    def audit(conn, now, action, target):
        conn.execute("INSERT INTO audit(at,action,target) VALUES (?,?,?)", (now, action, target))

    @staticmethod
    def flag(conn, name):
        row = conn.execute("SELECT value FROM queue_flags WHERE name=?", (name,)).fetchone()
        return bool(row and row["value"])

    def invite(self, trust, resource, visible=False):
        """Owner-side credential (tests and manual seeding). There is no HTTP route for it anymore."""
        if trust not in QUOTA or resource not in CAPACITY or type(visible) is not bool:
            raise QueueError(400, "Type de worker invalide")
        worker = secrets.token_hex(16)
        token = f"{worker}.{secrets.token_urlsafe(32)}"
        with self.connect(write=True) as conn:
            now = self.clock()
            conn.execute("INSERT INTO workers(id,secret,alias,trust,resource,status,visible,created)"
                         " VALUES (?,?,?,?,?,'active',?,?)",
                         (worker, tasks.digest(token.encode()), f"worker-{secrets.token_hex(8)}",
                          trust, resource, int(visible), now))
            self.audit(conn, now, "invite", worker)
        return {"worker": worker, "token": token}

    def enroll(self, resource="cpu"):
        """Self-service volunteer worker, the only way to join, while the owner keeps community mode open.

        Enrolled workers are public under their random alias and always ranked."""
        if resource not in CAPACITY:
            raise QueueError(400, "Type de worker invalide")
        worker = secrets.token_hex(16)
        token = f"{worker}.{secrets.token_urlsafe(32)}"
        with self.connect(write=True) as conn:
            now = self.clock()
            if not self.flag(conn, "community"):
                raise QueueError(403, "Pilote communautaire fermé")
            recent = conn.execute("SELECT COUNT(*) FROM audit WHERE action='enroll' AND at>?", (now - 3600,)).fetchone()[0]
            if recent >= ENROLL_PER_HOUR:
                raise QueueError(429, "Trop d’inscriptions, réessayez plus tard")
            conn.execute("INSERT INTO workers(id,secret,alias,trust,resource,status,visible,created)"
                         " VALUES (?,?,?,'volunteer',?,'active',1,?)",
                         (worker, tasks.digest(token.encode()), f"worker-{secrets.token_hex(8)}", resource, now))
            self.audit(conn, now, "enroll", worker)
        return {"worker": worker, "token": token}

    def authenticate(self, conn, token, *, allow_closed=False):
        if not isinstance(token, str) or not CREDENTIAL.fullmatch(token):
            raise QueueError(401, "Jeton invalide")
        row = conn.execute("SELECT * FROM workers WHERE id=?", (token.split(".")[0],)).fetchone()
        if (row is None or row["status"] == "revoked" or (row["status"] != "active" and not allow_closed)
                or not hmac.compare_digest(row["secret"], tasks.digest(token.encode()))):
            raise QueueError(401, "Jeton invalide")
        if not allow_closed and row["trust"] == "volunteer" and not self.flag(conn, "community"):
            raise QueueError(403, "Pilote communautaire fermé")
        return row

    def snapshot_queue(self, conn, now, *, force=False):
        """The queue's counts for the admin charts: a scan of every job, so at most once every
        SNAPSHOT_EVERY seconds (each claim and result used to pay it)."""
        if not force and now - getattr(self, "_snapshot_at", float("-inf")) < SNAPSHOT_EVERY:
            return
        self._snapshot_at = now
        bucket = int(now // BUCKET)
        counts = [dict(row) for row in conn.execute(
            "SELECT category,status,COUNT(*) AS count FROM jobs GROUP BY category,status ORDER BY category,status")]
        conn.execute("INSERT INTO queue_activity(bucket,counts) VALUES (?,?)"
                     " ON CONFLICT(bucket) DO UPDATE SET counts=excluded.counts",
                     (bucket, tasks.encode(counts).decode()))
        conn.execute("DELETE FROM queue_activity WHERE bucket<?", (bucket - 10,))

    @staticmethod
    def activity(conn, worker, now, state):
        bucket = int(now // BUCKET)
        conn.execute("UPDATE workers SET seen=? WHERE id=?", (now, worker))
        conn.execute("INSERT INTO worker_activity(worker,bucket,state) VALUES (?,?,?)"
                     " ON CONFLICT(worker,bucket) DO UPDATE SET state=excluded.state", (worker, bucket, state))
        conn.execute("DELETE FROM worker_activity WHERE worker=? AND bucket<?", (worker, bucket - 10))

    def expire(self, conn, now):
        changed = 0
        for row in conn.execute("SELECT id,round_attempts,attempts FROM jobs WHERE status='running' AND expires<=?", (now,)):
            self.release(conn, row, now, "Bail expiré")
            changed += 1
        if changed:
            self.snapshot_queue(conn, now)

    @staticmethod
    def release(conn, job, now, reason):
        retry = job["round_attempts"] < MAX_ATTEMPTS and job["attempts"] < MAX_TOTAL_ATTEMPTS
        conn.execute("UPDATE jobs SET status=?,ended=?,queued=?,expires=NULL,error=? WHERE id=?",
                     ("queued" if retry else "failed", None if retry else now, now, reason, job["id"]))

    def enqueue(self, unit, task, resource, public, put):
        if resource not in CAPACITY or type(public) is not bool or not JOB_ID.fullmatch(unit):
            raise ValueError("Unité de travail invalide")
        body = tasks.encode(task)
        expected = tasks.execute(task)
        input_hash = tasks.digest(body)
        job = tasks.job_id(unit, input_hash)
        key = f"compute/v1/inputs/{job}.json"
        with self.connect() as conn:
            if conn.execute("SELECT 1 FROM jobs WHERE id=?", (job,)).fetchone():
                return job
        put(key, body)
        with self.connect(write=True) as conn:
            now = self.clock()
            conn.execute("INSERT INTO jobs(id,category,resource,public,input_key,input_hash,expected,status,created,queued)"
                         " VALUES (?,?,?,?,?,?,?,'queued',?,?) ON CONFLICT(id) DO NOTHING",
                         (job, tasks.CATEGORY, resource, int(public), key, input_hash,
                          tasks.encode(expected).decode(), now, now))
            self.snapshot_queue(conn, now)
        return job

    @staticmethod
    def capabilities(caps):
        """What a worker declares on claim: its slots and the tile kernels it runs (bounded, echoed to the admin)."""
        if not caps:
            return None
        if not isinstance(caps, dict) or set(caps) - {"slots", "kernels", "engine", "arch", "cores", "memory_mb", "version"}:
            raise QueueError(400, "Capacités invalides")
        slots = caps.get("slots", 1)
        kernels = caps.get("kernels", {})
        if (type(slots) is not int or not 1 <= slots <= MAX_SLOTS or not isinstance(kernels, dict) or len(kernels) > 8
                or not all(isinstance(k, str) and isinstance(v, str) and len(k) <= 40 and len(v) <= 64
                           for k, v in kernels.items())
                or not all(isinstance(caps.get(k, ""), str) and len(caps.get(k, "")) <= 40 for k in ("engine", "arch", "version"))
                or not all(type(caps.get(k, 0)) is int and 0 <= caps.get(k, 0) <= 1 << 24 for k in ("cores", "memory_mb"))):
            raise QueueError(400, "Capacités invalides")
        return caps

    def claim(self, token, caps=None):
        caps = self.capabilities(caps)
        with self.connect(write=True) as conn:
            worker = self.authenticate(conn, token)
            now = self.clock()
            self.expire(conn, now)
            if caps is not None:
                conn.execute("UPDATE workers SET caps=? WHERE id=?", (tasks.encode(caps).decode(), worker["id"]))
            slots = caps["slots"] if caps else 1
            running = conn.execute("SELECT COUNT(*) AS n FROM jobs WHERE worker=? AND status='running'",
                                   (worker["id"],)).fetchone()["n"]
            busy = running >= slots
            self.activity(conn, worker["id"], now, "occupied" if running else "online")
            if busy or self.flag(conn, worker["resource"] + "_paused"):
                return None
            active = conn.execute("SELECT COUNT(*) AS n FROM jobs j JOIN workers w ON w.id=j.worker"
                                  " WHERE w.resource=? AND j.status='running'", (worker["resource"],)).fetchone()["n"]
            hour = int(now // 3600)
            claims = worker["claims"] if worker["hour"] == hour else 0
            if active >= CAPACITY[worker["resource"]] or claims >= QUOTA[worker["trust"]]:
                return None
            # Legacy jobs need no kernel; coverage tiles go to workers built from the same code.
            kernels = sorted(set((caps or {}).get("kernels", {}).values())) or [""]
            marks = ",".join("?" * len(kernels))
            job = conn.execute("SELECT * FROM jobs WHERE status='queued' AND (resource=? OR resource='any')"
                               f" AND (public=1 OR ?=1) AND (kernel='' OR kernel IN ({marks}))"
                               " AND (exclude IS NULL OR exclude<>?) ORDER BY seq,queued,id LIMIT 1",
                               (worker["resource"], int(worker["trust"] == "trusted"), *kernels,
                                worker["id"])).fetchone()
            if job is None:
                return None
            lease = secrets.token_urlsafe(32)
            conn.execute("UPDATE jobs SET status='running', worker=?, lease=?, expires=?, started=?,"
                         " attempts=attempts+1,round_attempts=round_attempts+1 WHERE id=?",
                         (worker["id"], lease, now + LEASE, now, job["id"]))
            conn.execute("UPDATE workers SET hour=?,claims=? WHERE id=?", (hour, claims + 1, worker["id"]))
            self.activity(conn, worker["id"], now, "occupied")
            self.snapshot_queue(conn, now)
            out = {"id": job["id"], "lease": lease, "category": job["category"], "resource": worker["resource"],
                   "input_hash": job["input_hash"], "input_key": job["input_key"], "lease_seconds": LEASE,
                   "expires": now + LEASE}
            if job["spec"]:
                out["task"] = json.loads(job["spec"])
                out["max_seconds"] = TILE_RUNTIME
            return out

    @staticmethod
    def owned(conn, worker, job_id, lease, now, *, finished=False):
        row = conn.execute("SELECT * FROM jobs WHERE id=? AND worker=? AND lease=?",
                           (job_id, worker["id"], lease)).fetchone()
        if row is not None and row["status"] == "running" and row["expires"] > now:
            return row
        if row is not None and finished and row["status"] in ("validated", "submitted"):
            return row
        raise QueueError(409, "Bail périmé ou tâche indisponible")

    def heartbeat(self, token, job_id, lease):
        with self.connect(write=True) as conn:
            worker = self.authenticate(conn, token)
            now = self.clock()
            job = self.owned(conn, worker, job_id, lease, now)
            runtime = TILE_RUNTIME if job["spec"] else MAX_RUNTIME
            deadline = min(now + LEASE, job["started"] + runtime)
            conn.execute("UPDATE jobs SET expires=? WHERE id=?", (deadline, job_id))
            self.activity(conn, worker["id"], now, "occupied")

    @staticmethod
    def strike(conn, worker, now):
        """One more quarantined result, counted for the owner to see. It no longer suspends the
        worker: the tile is recomputed anyway, and an honest GPU differs now and then by a few FP32
        ulps at the tolerance edge. Suspending stays a decision taken in /admin."""
        conn.execute("UPDATE workers SET strikes=strikes+1 WHERE id=?", (worker,))

    def submit_tile(self, token, job_id, lease, result):
        """A volunteer's coverage tile: checked for shape here, against recomputed cells by the analysis."""
        from .grid import decode_values
        with self.connect(write=True) as conn:
            worker = self.authenticate(conn, token)
            now = self.clock()
            job = self.owned(conn, worker, job_id, lease, now, finished=True)
            raw = tasks.encode(result) if isinstance(result, dict) else b""
            if job["status"] != "running":
                if job["status"] == "submitted" and job["payload"] == raw.decode():
                    return
                raise QueueError(409, "Résultat déjà reçu")
            try:
                decode_values(result, json.loads(job["spec"])["cells"])
            except ValueError:
                conn.execute("UPDATE jobs SET status='quarantined',ended=?,expires=NULL,error=? WHERE id=?",
                             (now, "Résultat mal formé", job_id))
                self.strike(conn, worker["id"], now)
                self.snapshot_queue(conn, now)
                valid = False
            else:
                conn.execute("UPDATE jobs SET status='submitted',ended=?,expires=NULL,payload=?,result_hash=? WHERE id=?",
                             (now, raw.decode(), tasks.digest(raw), job_id))
                self.activity(conn, worker["id"], now, "online")
                self.snapshot_queue(conn, now)
                valid = True
        if not valid:
            raise QueueError(422, "Résultat en quarantaine")

    def submit(self, token, job_id, lease, result, put):
        with self.connect() as conn:
            worker = self.authenticate(conn, token)
            job = self.owned(conn, worker, job_id, lease, self.clock(), finished=True)
        if job["spec"]:
            return self.submit_tile(token, job_id, lease, result)
        valid = tasks.validate(result, json.loads(job["expected"]))
        raw = tasks.encode(result) if valid else b""
        digest = tasks.digest(raw)
        if job["status"] == "validated":
            if valid and digest == job["result_hash"]:
                return
            raise QueueError(409, "Résultat déjà validé")
        key = f"compute/v1/results/{job_id}/{tasks.digest(lease.encode())}.json"
        if valid:
            put(key, raw)
        with self.connect(write=True) as conn:
            worker = self.authenticate(conn, token)
            now = self.clock()
            current = self.owned(conn, worker, job_id, lease, now, finished=True)
            if current["status"] == "validated":
                if valid and current["result_hash"] == digest:
                    return
                raise QueueError(409, "Résultat déjà validé")
            conn.execute("UPDATE jobs SET status=?,ended=?,expires=NULL,error=?,result_key=?,result_hash=? WHERE id=?",
                         ("validated" if valid else "quarantined", now,
                          None if valid else "Résultat différent du recalcul", key if valid else None,
                          digest if valid else None, job_id))
            if not valid:
                self.strike(conn, worker["id"], now)
            self.activity(conn, worker["id"], now, "online")
            self.snapshot_queue(conn, now)
        if not valid:
            raise QueueError(422, "Résultat en quarantaine")

    # ------------------------------------------------------------------ community map (grid.py)
    def volunteers(self, kernel):
        """Active workers seen lately that run this tile kernel."""
        with self.connect() as conn:
            rows = conn.execute("SELECT caps FROM workers WHERE status='active' AND seen>? AND caps IS NOT NULL",
                                (self.clock() - RECENT,)).fetchall()
        return sum(kernel in (json.loads(row["caps"]).get("kernels") or {}).values() for row in rows)

    def capacity(self, kernel, history=3600):
        """Cells a second the active workers of this kernel can compute: each worker's slots times
        the median rate of its validated tiles of the last hour (lease to submission, so slow
        rather than fast), or SLOT_RATE without any. An hour, not a day: a worker measured while
        the coordinator was slow would otherwise stay below the sharing threshold, never get a
        tile, and never be measured again."""
        now = self.clock()
        with self.connect() as conn:
            workers = conn.execute("SELECT id,resource,caps FROM workers WHERE status='active' AND seen>?"
                                   " AND caps IS NOT NULL", (now - RECENT,)).fetchall()
            done = conn.execute("SELECT worker,cost,started,ended FROM jobs WHERE kernel<>'' AND status='validated'"
                                " AND ended>? AND started IS NOT NULL", (now - history,)).fetchall()
        rates = {}
        for row in done:
            if row["ended"] > row["started"]:
                rates.setdefault(row["worker"], []).append(100 * row["cost"] / (row["ended"] - row["started"]))
        total = 0.0
        for row in workers:
            caps = json.loads(row["caps"])
            if kernel not in (caps.get("kernels") or {}).values():
                continue
            seen = sorted(rates.get(row["id"], ()))
            rate = seen[len(seen) // 2] if seen else SLOT_RATE.get(row["resource"], SLOT_RATE["cpu"])
            total += max(1, min(MAX_SLOTS, int(caps.get("slots") or 1))) * rate
        return total

    def known_blobs(self, digests):
        if not digests:
            return set()
        with self.connect() as conn:
            return {row["digest"] for row in conn.execute(
                f"SELECT digest FROM blobs WHERE digest IN ({','.join('?' * len(digests))})", tuple(digests))}

    def add_blobs(self, sizes):
        if not sizes:
            return
        with self.connect(write=True) as conn:
            now = self.clock()
            for digest, size in sizes.items():
                conn.execute("INSERT INTO blobs(digest,size,created) VALUES (?,?,?) ON CONFLICT(digest) DO NOTHING",
                             (digest, size, now))

    def enqueue_tiles(self, units, kernel):
        """[(job id, seq, spec, cells)] of one map; returns the ids in seq order."""
        from .grid import CATEGORY, points
        with self.connect(write=True) as conn:
            now = self.clock()
            for job, seq, spec, cells in units:
                body = tasks.encode(spec)
                conn.execute("INSERT INTO jobs(id,category,resource,public,input_key,input_hash,expected,status,created,queued,"
                             "kernel,seq,cost,spec) VALUES (?,?,'any',1,'',?,'','queued',?,?,?,?,?,?)"
                             " ON CONFLICT(id) DO NOTHING",
                             (job, CATEGORY, tasks.digest(body), now, now, kernel, seq, points(cells), body.decode()))
            self.snapshot_queue(conn, now)
        return [unit[0] for unit in units]

    def take(self, ids, count):
        """The coordinator's next batch: up to ``count`` queued tiles from the end of the map."""
        if count <= 0:
            return []
        with self.connect(write=True) as conn:
            now = self.clock()
            self.expire(conn, now)
            queued = [row["id"] for row in conn.execute(
                f"SELECT id,seq FROM jobs WHERE status='queued' AND id IN ({','.join('?' * len(ids))})"
                " ORDER BY seq DESC LIMIT ?", (*ids, count))]
            # One statement for the batch: from the home origin every round trip costs ~250 ms.
            if queued:
                conn.execute(f"UPDATE jobs SET status='local',started=? WHERE id IN ({','.join('?' * len(queued))})",
                             (now, *queued))
            return queued

    def leases(self, ids):
        """{job: lease start} of the tiles volunteers still hold."""
        with self.connect(write=True) as conn:
            self.expire(conn, self.clock())
            return {row["id"]: row["started"] for row in conn.execute(
                f"SELECT id,started FROM jobs WHERE status='running' AND id IN ({','.join('?' * len(ids))})", tuple(ids))}

    def finish_local(self, ids):
        """Tiles the coordinator computed: done, whoever else still holds a lease on them (a
        quarantined tile stays so, as evidence)."""
        with self.connect(write=True) as conn:
            now = self.clock()
            if ids:
                conn.execute("UPDATE jobs SET status='local',ended=?,expires=NULL,payload=NULL"
                             f" WHERE id IN ({','.join('?' * len(ids))}) AND status IN ('queued','running','local','failed')",
                             (now, *ids))
            self.snapshot_queue(conn, now)

    def submitted(self, ids):
        with self.connect() as conn:
            rows = [dict(row) for row in conn.execute(
                "SELECT j.id,j.worker,j.payload,w.verified FROM jobs j JOIN workers w ON w.id=j.worker"
                f" WHERE j.status='submitted' AND j.id IN ({','.join('?' * len(ids))}) ORDER BY j.seq", tuple(ids))]
            history = self.histories(conn, sorted({row["worker"] for row in rows}))
            for row in rows:
                row["reliability"] = self.judge(row["verified"], history[row["worker"]])
            return rows

    @staticmethod
    def histories(conn, workers):
        """{worker: [(bad, maxdev, whole)] newest first, RELIABILITY_WINDOW rows} in one query."""
        out = {worker: [] for worker in workers}
        if workers:
            for row in conn.execute(
                    "SELECT worker,bad,maxdev,whole FROM (SELECT worker,bad,maxdev,whole,"
                    " ROW_NUMBER() OVER (PARTITION BY worker ORDER BY id DESC) AS n FROM checks"
                    f" WHERE worker IN ({','.join('?' * len(workers))})) t WHERE n<=? ORDER BY worker,n",
                    (*workers, RELIABILITY_WINDOW)):
                out[row["worker"]].append((row["bad"], row["maxdev"], row["whole"]))
        return out

    @staticmethod
    def judge(verified, last):
        """``nouveau`` (its first tiles), ``suspect`` (far-off or repeatedly rejected tiles lately)
        or ``fiable``. Not a suspension: the owner decides in /admin. ``last``: newest first.
        Checks older than ten clean full ones in a row no longer count: a recovered worker stays so."""
        if verified < FULL_CHECKS:
            return "nouveau"
        for start in range(len(last) - RELIABILITY_RECOVER + 1):
            if all(whole and not bad for bad, _, whole in last[start:start + RELIABILITY_RECOVER]):
                last = last[:start]
                break
        rejected = sum(1 for bad, _, _ in last if bad)
        return "suspect" if rejected >= 2 or any((dev or 0) > OUTLIER for _, dev, _ in last) else "fiable"

    def reliability(self, conn, worker, verified=None):
        if verified is None:
            verified = conn.execute("SELECT verified FROM workers WHERE id=?", (worker,)).fetchone()["verified"]
        return self.judge(verified, self.histories(conn, [worker])[worker])

    def verdict(self, job_id, ok, reason=None):
        self.verdicts([(job_id, ok, reason)])

    def verdicts(self, items):
        """Settle checked tiles, ``(job, ok, reason)`` or ``(job, ok, reason, stats)`` each, in one
        transaction and a handful of statements whatever their number: one by one, 266 tiles cost
        ~500 s of round trips to the managed database from the home origin (2026-12-11).
        ``stats`` is ``(cells checked, cells off, largest deviation, checked in full)``."""
        if not items:
            return []
        items = [(*item, None) if len(item) == 3 else item for item in items]
        from .grid import CATEGORY
        with self.connect(write=True) as conn:
            now = self.clock()
            ids = [item[0] for item in items]
            owner = {row["id"]: row for row in conn.execute(
                "SELECT id,worker,check_of,payload,result_hash,cost,seq,kernel,spec,input_hash FROM jobs"
                f" WHERE status='submitted' AND id IN ({','.join('?' * len(ids))})", tuple(ids))}
            groups, verified, struck, held, checks, final, recorded = {}, {}, [], [], [], {}, []
            for job, ok, reason, stats in items:
                if job not in owner:
                    continue
                row = owner[job]
                if stats:
                    recorded.append((row["worker"], now, job, stats[0], stats[1], stats[2], int(stats[3])))
                groups.setdefault(("validated", None) if ok else ("quarantined", reason), []).append(job)
                if ok:
                    verified[row["worker"]] = verified.get(row["worker"], 0) + 1
                else:
                    struck.append(row["worker"])
                if row["check_of"]:        # the second worker's verdict settles the first one's tile
                    final[row["check_of"]] = (ok, row)
                elif ok and sampled(job):
                    held.append(row)
            # ended stays the submission time: capacity() measures the worker, not how long the
            # coordinator took to get to the tile (62 s against 4 s for a Vast.ai GPU, 2026-12-11).
            for (status, reason), jobs in groups.items():
                held_ids = {row["id"] for row in held}
                for keep, subset in ((True, [j for j in jobs if j in held_ids]), (False, [j for j in jobs if j not in held_ids])):
                    if subset:       # a sampled tile keeps its result and waits for the second worker
                        conn.execute("UPDATE jobs SET status=?,ended=COALESCE(ended,?),"
                                     f"{'' if keep else 'payload=NULL,'}error=?"
                                     f" WHERE id IN ({','.join('?' * len(subset))})",
                                     ("crosscheck" if keep else status, now, reason, *subset))
            for row in held:
                check = tasks.digest(tasks.encode(["check", row["id"]]))
                conn.execute("INSERT INTO jobs(id,category,resource,public,input_key,input_hash,expected,status,created,queued,"
                             "kernel,seq,cost,spec,exclude,check_of) VALUES (?,?,'any',1,'',?,'','queued',?,?,?,?,?,?,?,?)"
                             " ON CONFLICT(id) DO NOTHING",
                             (check, CATEGORY, row["input_hash"], now, now, row["kernel"], row["seq"],
                              row["cost"], row["spec"], row["worker"], row["id"]))
                checks.append((check, row["seq"]))
            for first, (ok, second) in final.items():
                self.cross_settle(conn, now, first, ok, second, struck)
            if recorded:
                conn.executemany("INSERT INTO checks(worker,at,job,cells,bad,maxdev,whole) VALUES (?,?,?,?,?,?,?)", recorded)
                for worker in {record[0] for record in recorded}:
                    conn.execute("DELETE FROM checks WHERE worker=? AND id NOT IN"
                                 " (SELECT id FROM checks WHERE worker=? ORDER BY id DESC LIMIT ?)",
                                 (worker, worker, KEEP_CHECKS))
            for worker, count in verified.items():
                conn.execute("UPDATE workers SET verified=verified+? WHERE id=?", (count, worker))
            for worker in struck:
                self.strike(conn, worker, now)
            if groups:
                self.snapshot_queue(conn, now)
            return checks

    @staticmethod
    def cross_settle(conn, now, first_id, ok, second, struck):
        """Publish the sampled tile (status validated) only if the second worker's result agrees
        with the first's; otherwise it stays out of the standings and the disagreement is logged."""
        from .coordinator import TOLERANCE, log
        from .grid import decode_values
        first = conn.execute("SELECT worker,payload,result_hash,spec FROM jobs WHERE id=? AND status='crosscheck'",
                             (first_id,)).fetchone()
        if first is None:
            return
        agree = False
        if ok:
            cells = json.loads(first["spec"])["cells"]
            a = decode_values(json.loads(first["payload"]), cells)
            b = decode_values(json.loads(second["payload"]), cells)
            agree = all(abs(x - y) <= TOLERANCE for x, y in zip(a, b))
        if agree:
            conn.execute("UPDATE jobs SET status='validated',payload=NULL,error=NULL WHERE id=?", (first_id,))
            return
        reason = "Désaccord du second worker" if ok else "Second recalcul invalide"
        log(f"validation croisée refusée : tâche {first_id[:12]}, workers {first['worker'][:8]} / "
            f"{second['worker'][:8]}, résultats {(first['result_hash'] or '')[:12]} / "
            f"{(second['result_hash'] or '')[:12]} : {reason}")
        conn.execute("UPDATE jobs SET status='quarantined',payload=NULL,error=? WHERE id=?", (reason, first_id))
        if ok:
            struck.append(first["worker"])

    def close_tiles(self, ids):
        """The map is assembled: tiles still out are no longer needed (no credit, no strike)."""
        with self.connect(write=True) as conn:
            now = self.clock()
            conn.execute(f"UPDATE jobs SET status='failed',ended=?,expires=NULL,payload=NULL,error='Carte terminée'"
                         f" WHERE status IN ('queued','running','submitted','crosscheck') AND id IN ({','.join('?' * len(ids))})",
                         (now, *ids))
            self.snapshot_queue(conn, now)

    def prune(self, older=KEEP_LOCAL):
        """Close tiles of maps abandoned for an hour (an analysis that died) and forget finished
        tiles nobody is credited for (the standings keep validated ones)."""
        with self.connect(write=True) as conn:
            now = self.clock()
            conn.execute("UPDATE jobs SET status='failed',ended=?,expires=NULL,payload=NULL,error='Carte abandonnée'"
                         " WHERE kernel<>'' AND status IN ('queued','running','submitted','local','crosscheck') AND created<?"
                         " AND ended IS NULL", (now, now - STALE))
            cursor = conn.execute("DELETE FROM jobs WHERE kernel<>'' AND status IN ('local','failed') AND ended<?",
                                  (now - older,))
            return max(0, cursor.rowcount or 0)

    def fail(self, token, job_id, lease):
        with self.connect(write=True) as conn:
            worker = self.authenticate(conn, token)
            now = self.clock()
            job = self.owned(conn, worker, job_id, lease, now)
            self.release(conn, job, now, "Échec de calcul signalé par le worker")
            self.activity(conn, worker["id"], now, "online")
            self.snapshot_queue(conn, now)

    def control(self, action, target, enabled):
        with self.connect(write=True) as conn:
            now = self.clock()
            if action in ("revoke", "suspend", "resume"):
                row = conn.execute("SELECT status FROM workers WHERE id=?", (target,)).fetchone()
                if row is None or row["status"] == "revoked":
                    raise QueueError(404, "Worker indisponible")
                state = {"revoke": "revoked", "suspend": "suspended", "resume": "active"}[action]
                conn.execute("UPDATE workers SET status=? WHERE id=?", (state, target))
                if action != "resume":
                    conn.execute("UPDATE jobs SET expires=? WHERE status='running' AND worker=?", (now, target))
                    self.expire(conn, now)
            elif action == "flag" and target in ("cpu_paused", "gpu_paused", "community") and type(enabled) is bool:
                conn.execute("INSERT INTO queue_flags(name,value) VALUES (?,?)"
                             " ON CONFLICT(name) DO UPDATE SET value=excluded.value", (target, int(enabled)))
                if target == "community" and not enabled:
                    conn.execute("UPDATE jobs SET expires=? WHERE status='running' AND worker IN"
                                 " (SELECT id FROM workers WHERE trust='volunteer')", (now,))
                    self.expire(conn, now)
                action = f"{target}:{'on' if enabled else 'off'}"
            elif action == "retry":
                changed = conn.execute("UPDATE jobs SET status='queued',queued=?,ended=NULL,round_attempts=0"
                                       " WHERE id=? AND status IN ('failed','quarantined') AND attempts<?",
                                       (now, target, MAX_TOTAL_ATTEMPTS)).rowcount
                if not changed:
                    raise QueueError(409, "Relance indisponible ou plafond de tentatives atteint")
                self.snapshot_queue(conn, now)
            else:
                raise QueueError(400, "Action inconnue")
            self.audit(conn, now, action, target)

    def states(self, ids):
        with self.connect(write=True) as conn:
            self.expire(conn, self.clock())
            found = {}
            for job in ids:
                row = conn.execute("SELECT status FROM jobs WHERE id=?", (job,)).fetchone()
                found[job] = row["status"] if row else "missing"
            return found

    def retire(self, keep, older=STALE):
        """Fail queued tiles of replaced snapshots, so workers never spend time on an old grid."""
        keep = set(keep)
        with self.connect(write=True) as conn:
            now = self.clock()
            stale = [row["id"] for row in conn.execute(
                "SELECT id FROM jobs WHERE status='queued' AND created<?", (now - older,)) if row["id"] not in keep]
            for job in stale:
                conn.execute("UPDATE jobs SET status='failed',ended=?,error='Instantané remplacé' WHERE id=?", (now, job))
            if stale:
                self.audit(conn, now, "retire", str(len(stale)))
                self.snapshot_queue(conn, now)
            return len(stale)

    def sweep(self):
        with self.connect(write=True) as conn:
            self.expire(conn, self.clock())

    def worker_rows(self, conn):
        rows = [dict(row) for row in conn.execute(
            "SELECT id,alias,trust,resource,status,visible,created,seen,caps,strikes,verified"
            " FROM workers ORDER BY created DESC LIMIT 200")]
        history = self.histories(conn, [row["id"] for row in rows])
        for row in rows:
            last = history[row["id"]]
            row["reliability"] = self.judge(row["verified"], last)
            row["maxdev"] = max((dev for _, dev, _ in last if dev is not None), default=None)
        return rows

    def dashboard(self):
        with self.connect(write=True) as conn:
            now = self.clock()
            self.expire(conn, now)
            return {
                "workers": self.worker_rows(conn),
                "jobs": [dict(row) for row in conn.execute(
                    "SELECT id,category,resource,status,attempts,created,queued,started,ended,worker,error,cost"
                    " FROM jobs ORDER BY CASE status WHEN 'running' THEN 0 WHEN 'submitted' THEN 1 WHEN 'queued' THEN 2"
                    " ELSE 3 END,"
                    " created DESC LIMIT 200")],
                "counts": [dict(row) for row in conn.execute(
                    "SELECT resource,status,COUNT(*) AS count FROM jobs GROUP BY resource,status")],
                "flags": {name: self.flag(conn, name) for name in ("cpu_paused", "gpu_paused", "community")},
                "audit": [dict(row) for row in conn.execute(
                    "SELECT at,action,target FROM audit ORDER BY id DESC LIMIT 100")],
                "now": now,
            }
