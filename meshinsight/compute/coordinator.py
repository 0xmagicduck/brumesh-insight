"""The coordinator's side of the community coverage map: Reach.grid's values, shared between the
site's engine and the community workers (tiles, spot checks, verdicts).

Kept out of compute/grid.py on purpose: grid.py is part of the kernel id (grid.KERNEL_FILES), so a
change here, which never alters a tile's numbers, does not send every worker to rebuild."""
from __future__ import annotations

from contextlib import nullcontext
from hashlib import sha256
import json
import secrets
import sys
import time

from .grid import CATEGORY, KERNEL, TILE_CELLS, blob_key, canonical, decode_values, snapshot, spec, tiles

TOLERANCE = 0.005            # GPU (FP32 terrain profiles) against CPU (FP64): < 2e-3 in tests
SPOT_CELLS = 24
LOCAL_CELLS = {"gpu": 120_000, "cpu": 6_000}
# The site's own rate (cells/s; the CPU one per thread): the home RTX 2070 SUPER does the national
# map in 321 s. Sharing costs the analysis ~25 % (queue round trips, a slower engine inside the
# analysis), so below MIN_SHARE of this rate the community cannot win and the site works alone.
LOCAL_RATE = {"gpu": 3600.0, "cpu": 30.0}
MIN_SHARE = 0.3


def log(message):
    print(f"[community] {message}", file=sys.stderr, flush=True)


class Distributor:
    """Reach.grid's values, shared between the coordinator's engine and the community."""

    def __init__(self, store, spaces, *, poll: float = 0.5, clock=time.monotonic, sleeper=time.sleep,
                 min_workers: int = 1, tile_cells: int = TILE_CELLS, local_cells: int | None = None,
                 min_share: float = 0.0):
        self.store, self.spaces, self.min_share = store, spaces, min_share
        self.poll, self.clock, self.sleeper = poll, clock, sleeper
        self.min_workers, self.tile_cells, self.local_cells = min_workers, tile_cells, local_cells
        self.stats = None
        self.ids = []

    def __call__(self, reach, radius_km, step_km, device, quad, terrain, max_samples, backend, cells):
        if backend is None or not cells:
            return None
        self.ids, self.stats = [], None
        try:
            if self.store.volunteers(KERNEL) < self.min_workers:
                return None
            if self.min_share > 0:
                from ..parallel import worker_count
                local = LOCAL_RATE["gpu"] if backend.gpu else LOCAL_RATE["cpu"] * worker_count(None)
                community = self.store.capacity(KERNEL)
                if community < self.min_share * local:
                    log(f"carte calculée par le site seul : communauté {community:.0f} cellules/s, "
                        f"moins de {100 * self.min_share:.0f} % des {local:.0f} du site")
                    self.stats = {"skipped": True, "capacity": round(community, 1), "local_rate": local}
                    return None
            return self.run(reach, radius_km, step_km, device, quad, terrain, max_samples, backend, cells)
        except Exception as exc:            # the map never depends on the community
            log(f"carte calculée localement : {type(exc).__name__}: {exc}")
            if self.ids:
                try:                        # volunteers must not work for a map nobody will assemble
                    self.store.close_tiles(self.ids)
                except Exception:
                    pass
            return None

    def publish(self, blobs):
        known = self.store.known_blobs(list(blobs))
        for digest, raw in blobs.items():
            if digest not in known:
                self.spaces.put(blob_key(digest), raw)
        self.store.add_blobs({digest: len(raw) for digest, raw in blobs.items() if digest not in known})

    def prepare(self, reach, radius_km, step_km, device, quad, terrain, max_samples, cells):
        """Publish the map's inputs and queue its tiles (idempotent): (job ids, tiles)."""
        size = 2 * int(radius_km // step_km) + 1
        parts = tiles(cells, size, self.tile_cells)
        manifest, blobs = snapshot(reach, radius_km, step_km, device, quad, terrain, max_samples)
        self.publish(blobs)
        units = []
        for seq, (r0, r1, a, b) in enumerate(parts):
            task = spec(manifest, blobs, (r0, r1), b - a)
            units.append((sha256(canonical([CATEGORY, task])).hexdigest(), seq, task, b - a))
        return self.store.enqueue_tiles(units, KERNEL), parts

    def run(self, reach, radius_km, step_km, device, quad, terrain, max_samples, backend, cells):
        from .. import accel
        from ..fastgrid import ArrayReach
        start = self.clock()
        ids, parts = self.prepare(reach, radius_km, step_km, device, quad, terrain, max_samples, cells)
        self.ids = ids
        index = {job: seq for seq, job in enumerate(ids)}
        values: dict[int, list[float]] = {}
        stats = {"tiles": len(parts), "cells": len(cells), "community_tiles": 0, "community_cells": 0,
                 "rejected": 0, "checked_cells": 0, "workers": set()}
        budget = self.local_cells or LOCAL_CELLS["gpu" if backend.gpu else "cpu"]
        online = True
        session = getattr(self.store, "session", None)
        with (session() if session else nullcontext()), accel.gpu_lock(backend):
            engine = ArrayReach(backend, reach, terrain=terrain, max_samples=max_samples)

            def evaluate(points_):
                got = engine.probability([c[1] for c in points_], [c[2] for c in points_], device, quad)
                return got.tolist()

            while len(values) < len(parts):
                if online:
                    try:
                        self.verify(ids, index, parts, cells, values, evaluate, stats)
                        taken = self.store.take(ids[:len(parts)], self.pick(parts, budget, values))
                    except Exception as exc:
                        log(f"file indisponible, fin de carte locale : {type(exc).__name__}")
                        online, taken = False, []
                else:
                    taken = []
                todo = [index[job] for job in taken]
                if not todo:
                    # Endgame: nothing queued, so compute what volunteers still hold, one small batch
                    # at a time so that every result they return meanwhile is used.
                    leases = {}
                    if online:
                        try:
                            leases = self.store.leases(ids[:len(parts)])
                        except Exception:
                            online = False
                    todo = self.endgame(parts, values, max(1, budget // 4), {index[j]: t for j, t in leases.items()})
                if not todo:
                    self.sleeper(self.poll)
                    continue
                flat = [cell for seq in todo for cell in cells[parts[seq][2]:parts[seq][3]]]
                got = evaluate(flat)
                offset = 0
                for seq in todo:
                    n = parts[seq][3] - parts[seq][2]
                    values.setdefault(seq, got[offset:offset + n])
                    offset += n
                if online:
                    try:
                        self.store.finish_local([ids[seq] for seq in todo])
                    except Exception:
                        online = False
            if online:
                try:      # results that arrived during the last batch still earn their credit
                    self.verify(ids, index, parts, cells, values, evaluate, stats)
                except Exception:
                    online = False
            del engine
            backend.free()
        try:      # even after a queue error: volunteers must not keep working for this map
            self.store.close_tiles(ids)
        except Exception:
            pass
        stats["workers"] = len(stats["workers"])
        stats["seconds"] = round(self.clock() - start, 2)
        stats["community_share"] = round(stats["community_cells"] / len(cells), 4)
        self.stats = stats
        log(f"{stats['community_tiles']}/{stats['tiles']} tuiles par {stats['workers']} worker(s) "
            f"({100 * stats['community_share']:.1f} % des cellules) en {stats['seconds']} s")
        return [v for seq in range(len(parts)) for v in values[seq]]

    def pick(self, parts, budget, values):
        """How many tiles the next local batch takes (about ``budget`` cells)."""
        sizes = [parts[seq][3] - parts[seq][2] for seq in range(len(parts)) if seq not in values]
        if not sizes:
            return 0
        return max(1, budget // max(1, sum(sizes) // len(sizes)))

    @staticmethod
    def endgame(parts, values, budget, leases=None):
        """Tiles to compute here once nothing is queued: first those nobody holds (failed,
        quarantined, expired), then those taken most recently, the furthest from being returned."""
        leases = leases or {}
        left = [seq for seq in range(len(parts) - 1, -1, -1) if seq not in values]
        left.sort(key=lambda seq: (seq in leases, -leases.get(seq, 0.0)))
        todo, total = [], 0
        for seq in left:
            todo.append(seq)
            total += parts[seq][3] - parts[seq][2]
            if total >= budget:
                break
        return todo

    def verify(self, ids, index, parts, cells, values, evaluate, stats):
        pending = self.store.submitted(ids)
        if not pending:
            return
        draw = secrets.SystemRandom()
        checks, settled = [], []
        for row in pending:
            seq = index[row["id"]]
            a, b = parts[seq][2], parts[seq][3]
            try:
                got = decode_values(json.loads(row["payload"]), b - a)
            except (ValueError, TypeError):
                settled.append((row["id"], False, "Résultat illisible", (0, 1, None, False)))
                stats["rejected"] += 1
                continue
            full = row["reliability"] != "fiable"
            picked = list(range(b - a)) if full else sorted(draw.sample(range(b - a), min(SPOT_CELLS, b - a)))
            checks.append((row, seq, got, picked, full))
        if not checks:
            self.store.verdicts(settled)
            return
        ref = evaluate([cells[parts[seq][2] + k] for _, seq, _, picked, _ in checks for k in picked])
        offset = 0
        for row, seq, got, picked, full in checks:
            mine = ref[offset:offset + len(picked)]
            offset += len(picked)
            gaps = [abs(got[k] - r) for k, r in zip(picked, mine)]
            bad = sum(gap > TOLERANCE for gap in gaps)
            ok = bad == 0
            stats["checked_cells"] += len(picked)
            settled.append((row["id"], ok, None if ok else "Cellules différentes du recalcul",
                            (len(picked), bad, max(gaps, default=0.0), full)))
            if ok:
                if seq not in values:      # a second worker's copy of a sampled tile adds no cells
                    stats["community_tiles"] += 1
                    stats["community_cells"] += len(got)
                values.setdefault(seq, got)
                stats["workers"].add(row["worker"])
            else:
                stats["rejected"] += 1
        # One transaction for the batch. Sampled tiles come back with their second-worker copy,
        # which joins ids (after the tiles) so that it is verified like any other result.
        for check, seq in self.store.verdicts(settled) or ():
            index[check] = seq
            ids.append(check)


def from_environment():
    """The community map when the owner opened it (BEMESH_COMPUTE_COVERAGE=1), else None."""
    from os import environ
    if environ.get("BEMESH_COMPUTE_ENABLED") != "1" or environ.get("BEMESH_COMPUTE_COVERAGE") != "1":
        return None
    from .service import spaces_from_env, store_from_env
    try:
        share = float(environ.get("BEMESH_COMPUTE_MIN_SHARE", MIN_SHARE))
        return Distributor(store_from_env(), spaces_from_env(), min_share=share)
    except Exception as exc:
        log(f"pilote indisponible : {type(exc).__name__}")
        return None
