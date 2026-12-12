# Worker standing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give each community worker a `nouveau` / `fiable` / `suspect` standing computed from the coordinator's recomputation history, check a `suspect`'s tiles in full, and show the standing in `/admin`.

**Architecture:** `Distributor.verify` already recomputes cells; it now also reports per tile (cells checked, cells out of tolerance, max deviation). `Store.verdicts` records them in a new `checks` table. `Store.standing` derives the state from the last checks; `verify` reads it to decide full or sampled checks; `dashboard()` exposes it.

**Tech Stack:** Python 3.10 stdlib, sqlite (PostgreSQL in prod via `database`), vanilla JS admin page.

**Spec:** `docs/superpowers/specs/2026-12-12-worker-standing-design.md`

## Global Constraints

- `compute/grid.py` is in the kernel id: do NOT edit it (it would send every worker to rebuild). Edit only `store.py`, `coordinator.py`, `web/compute-admin.js`.
- No automatic suspension; `Store.strike` unchanged.
- Window 20 tiles, recovery 10 consecutive clean fully-checked tiles, outlier = deviation > 10 × `TOLERANCE` (0.05); keep 200 `checks` rows per worker.
- Code and comments in English; admin UI strings in French.

## Review Focus

- Honest GPU deviating up to `TOLERANCE` on many tiles stays `fiable` (test in Task 1).
- Malformed payload (no stats) counts as a rejected tile (Task 2).
- Worker with no checks yet is `nouveau`, not `suspect` (Task 1).
- Existing 3-tuple `verdicts` callers (`tests/test_compute_grid.py:368`) keep working (Task 1).
- Queue DB created before this change gets the `checks` table (Task 1, via `SCHEMA` `IF NOT EXISTS`).

---

### Task 1: Record checks and derive standing in the store

**Files:**
- Modify: `meshinsight/compute/store.py` (`SCHEMA`, `verdicts` ~l.592, new `standing`, `submitted` ~l.583, `dashboard` ~l.713)
- Test: `tests/test_compute_grid.py` (new class `StandingTests`, reuse that file's store setup)

**Interfaces:**
- Produces: `Store.verdicts(items)` where an item is `(job, ok, reason)` or `(job, ok, reason, stats)`, `stats = (cells: int, bad: int, maxdev: float, full: bool)` or `None`; `Store.standing(conn, worker: str) -> "nouveau" | "fiable" | "suspect"`; `submitted()` rows gain `"standing"`; `dashboard()["workers"][i]["standing"]` and `["maxdev"]` (max deviation of the last 20 checks, float or None).
- Constants in `store.py`: `STANDING_WINDOW = 20`, `STANDING_RECOVER = 10`, `OUTLIER = 0.05`, `FULL_CHECKS = 3`, `KEEP_CHECKS = 200`.

- [ ] **Step 1: Write failing tests** in `StandingTests` (helper `record(worker, n, bad=0, maxdev=0.001, full=False)` writing via `verdicts` on tiles in `submitted` state; follow how line 368 prepares a job):
  - `test_new_worker_is_nouveau`: 0 checks → `nouveau`.
  - `test_honest_fp32_stays_fiable`: `verified=3`, 30 checks `bad=0, maxdev=0.004` → `fiable`.
  - `test_outlier_makes_suspect`: `verified=3`, one check `maxdev=0.2` among clean ones → `suspect`.
  - `test_two_rejected_make_suspect`: two checks `bad=1` in the last 20 → `suspect`; one only → `fiable`.
  - `test_recovery`: suspect, then 10 clean `full=True` checks → `fiable`; 9 → still `suspect`.
  - `test_three_tuple_verdict_still_works`: `verdicts([(job, True, None)])` marks validated, writes no check row.
  - `test_checks_pruned_to_200`.
- [ ] **Step 2: Run** `python3 -m unittest tests.test_compute_grid.StandingTests` → FAIL (no `standing`).
- [ ] **Step 3: Implement.** Add `checks(id INTEGER PRIMARY KEY, worker TEXT NOT NULL, at REAL NOT NULL, job TEXT NOT NULL, cells INTEGER NOT NULL, bad INTEGER NOT NULL, maxdev REAL, full INTEGER NOT NULL)` plus index on `(worker, id)` to `SCHEMA`. In `verdicts`, for items with stats insert a row (`bad` ≥ 1 and `maxdev` NULL for a rejected tile without stats: pass `(0, 1, None, False)`), then prune each touched worker beyond `KEEP_CHECKS`. `standing`: `nouveau` if `verified < FULL_CHECKS`; else take last `STANDING_WINDOW` checks, trigger = any `maxdev > OUTLIER` or ≥ 2 rows with `bad > 0`; trigger is overridden when the last `STANDING_RECOVER` rows are all `full=1, bad=0`. `submitted()` adds `standing` per row; `dashboard()` adds `standing` and `maxdev` per worker.
- [ ] **Step 4: Run** the new tests plus `python3 -m unittest tests.test_compute tests.test_compute_grid tests.test_compute_community` → PASS.
- [ ] **Step 5: Commit** `git add meshinsight/compute/store.py tests/test_compute_grid.py && git commit -m "Compute: record tile checks and derive worker standing"`

### Task 2: Verify uses standing and reports check stats

**Files:**
- Modify: `meshinsight/compute/coordinator.py` (`Distributor.verify` l.186-225)
- Test: `tests/test_compute_community.py`

**Interfaces:**
- Consumes: `submitted()` row key `standing`; 4-tuple `verdicts` items from Task 1.

- [ ] **Step 1: Write failing tests** following that file's existing `Distributor` fixtures:
  - `test_suspect_tiles_are_checked_in_full`: worker with `standing="suspect"` and `verified` ≥ 3 → `evaluate` receives every cell of the tile (not `SPOT_CELLS`).
  - `test_fiable_tiles_are_sampled`: `fiable` → `SPOT_CELLS` cells.
  - `test_verdict_stats_recorded`: after a tile with one wrong cell (deviation 0.2), a `checks` row exists with `bad=1`, `maxdev≈0.2`, and the worker's standing becomes `suspect`.
  - `test_unreadable_payload_counts_as_rejected`: a malformed payload writes a `checks` row `bad=1`.
- [ ] **Step 2: Run** `python3 -m unittest tests.test_compute_community` → FAIL.
- [ ] **Step 3: Implement.** In `verify`: `full = row["standing"] != "fiable"` (replaces the `verified < FULL_CHECKS` test; `nouveau` is covered by `standing`). Per tile compute `bad = count of picked cells with |got-ref| > TOLERANCE`, `maxdev = max |got-ref|`; `ok = bad == 0`; settle items as `(id, ok, reason, (len(picked), bad, maxdev, full))`; unreadable payload as `(id, False, "Résultat illisible", (0, 1, None, False))`. Drop the now-unused `FULL_CHECKS` constant in `coordinator.py` only if no test imports it (grep first).
- [ ] **Step 4: Run** `python3 -m unittest discover -s tests` → PASS.
- [ ] **Step 5: Commit** `git add meshinsight/compute/coordinator.py tests/test_compute_community.py && git commit -m "Compute: check suspect workers' tiles in full and record deviations"`

### Task 3: Show the standing in /admin

**Files:**
- Modify: `meshinsight/web/compute-admin.js` (worker row ~l.258), its stylesheet if badges exist for `.fault`
- Test: `tests/test_compute.py` (dashboard payload)

- [ ] **Step 1: Write failing test** `test_dashboard_exposes_standing`: `store.dashboard()["workers"][0]` has `standing == "nouveau"` and `maxdev is None` for a fresh worker.
- [ ] **Step 2: Run** `python3 -m unittest tests.test_compute` → FAIL if Task 1 skipped dashboard; otherwise PASS (then keep as regression).
- [ ] **Step 3: Implement** in `compute-admin.js`: next to the `faute(s)` line add `el("small", {class: worker.standing === "suspect" ? "fault" : null, text: {nouveau: "Nouveau", fiable: "Fiable", suspect: "Suspect"}[worker.standing] + (worker.maxdev > 0.005 ? ", écart " + worker.maxdev.toFixed(3) : "")})`.
- [ ] **Step 4: Run** the full suite `python3 -m unittest discover -s tests` → PASS; open `/admin` locally (`python3 -m meshinsight serve`) only if a compute store is configured, otherwise state it was not checked visually.
- [ ] **Step 5: Commit** `git add meshinsight/web/compute-admin.js tests/test_compute.py && git commit -m "Admin: show worker standing"`
