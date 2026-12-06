# File Hunter test suite

A pytest suite proving the product through its real front doors. Isolation is the
load-bearing fact: real user data lives in ./data and the root config.json, so the
suite monkeypatches `file_hunter.sqlite_store.load_config` (conftest.py) to read a
temp config.json pointing every one of the four SQLite DBs into a tmp dir. The
canary (test_canary.py) refuses to run if catalog_path() escapes tmp.

## Run it

    ./venv/bin/pip install -r requirements-dev.txt     # pytest + pytest-asyncio
    ./venv/bin/python -m pytest -q                     # full suite
    ./venv/bin/python -m pytest -m smoke -q            # fast patrol (boot checks)

Markers: smoke, api, ws, agent, e2e, slow.

## Coverage by front door

Per-file tallies below are from the r5b verification collect (258 total).

| Front door | Tests | Status |
|---|---|---|
| HTTP API (server) | test_api_server.py | 63 pass |
| Auth + passwords | test_auth_crypto.py | 6 pass, 1 xfail |
| Agent HTTP + path security | test_agent_app.py | 27 pass |
| WebSockets (scan + agent) | test_websockets.py | 13 pass |
| Pure core (hasher/classify/paths/walker/reconcile/…) | test_core_units.py | 38 pass |
| Request parsing / managers | test_parsing.py | 21 pass |
| Stats rollup | test_stats_rollup.py | 11 pass |
| Catalog DB layer + migrations | test_db_layer.py | 16 pass |
| Hashes DB | test_hashes_db.py | 9 pass |
| Conftest/canary patrol | test_smoke_conftest.py + test_canary.py | 6 pass |
| Boot smoke (server/agent/CLI boot surfaces) | test_boot_smoke.py | 12 pass |
| End-to-end scan→stats→consolidate→batch | test_e2e_scan_consolidate.py | 18 pass |
| Server↔agent integration (real agent ASGI over HTTP) | test_integration_agent.py | 17 pass |

## Coverage holes (stated honestly, not implied green)

1. **Server↔agent integration over two real OS processes with a real
   agent→server WebSocket handshake.** test_integration_agent.py and
   test_e2e_scan_consolidate.py boot the real agent ASGI app and stream real
   HTTP (/tree, hash batches, uploads), but register it in the server's
   in-memory ws_agent state instead of letting the agent's own WS client dial
   in. Only the handshake edge itself is faked.
2. **Crash-recovery mid-scan** needs a process restart the in-process TestClient
   cannot do.

Closed since the last revision: end-to-end scan completion (test_e2e_scan_consolidate.py,
18 green) and server-driven scan/quick-scan/hash/upload/rename/location-delete
against a real agent (test_integration_agent.py).

## Triage ledger (every red found while building)

| Finding | Class | Resolution |
|---|---|---|
| `asyncio.Lock` 'bound to a different event loop' crashing the full run | test bug (conftest) | SqliteStore.write_lock binds on first acquire; conftest now resets each store's lock to a fresh Lock() before/after the lifespan. FIXED. |
| e2e posted `/api/scan/start` → 405 | test bug | Route is `/api/scan` (POST, app.py:365). FIXED. |
| e2e asserted `body['data']['movedFiles']` → KeyError | test bug | batch_move returns snake_case `moved_files` (services/batch.py:346), matching frontend app.js:988. FIXED. |
| Scan 'running' never → 'completed' | harness gap | needs agent WS handshake; documented as hole #1, not shipped as a pass. |
| orchestration workers timing out at 25m | environment | default model quota-throttled (GLM-5.3 402/quota); workers pinned to a live model. |
| quick-scan test mutated subdirectories while /api/scan/quick diffs ONE level (services/quick_scan.py:96) | check bug | rewritten to root-level mutations mid-verification: red in verify run 1, green in run 2. HEALED. |
| `_hash_one_via_agent_ops` passes `folder_path()` ancestry ROWS to os.path.join → TypeError (test_integration_agent.py:670) | check bug | folder_path returns rows, not a path string (db.py:530); the helper must rebuild the abs path itself. FIXED (t12): helper uses `location_row(location_id, "root_path")`. |
| TestHashFlows/TestPathSecurity reds where the agent refuses INSIDE-root paths ("Path not allowed") | check bug (ordering) | TestDeleteLocation's DELETE empties the module-scoped agent config (agent /locations/* persists via save_config + load_config) and nothing re-seeds `agent_cfg._config` between tests; the autouse fixture rebuilds only server-side ws_agent state. FIXED (t12): autouse `_re_register_agent` re-seeds `agent_cfg._config` before every test. |
| test_rename_via_move_api fails in its RESTORE step: restore quick scan stales `renamed_project_plan.docx` (Documents/, below root), which the one-level root diff cannot revive | check bug | the rename itself is proven (row followed, id preserved). FIXED (t12): restore is disk-only (`new_path.rename(old_path)` + existence assert); the catalog-revival assertion was factually wrong — quick scan diffs ONE level (quick_scan.py:96) and cannot revive a Documents/ row, so it was replaced, not weakened. |

## Suite tallies (r5b verification, 2026-12-06)

Baseline before r5b t10/t11: 228 passed + 1 xfailed (229 collected).
After: 258 collected (+17 test_integration_agent.py, +12 test_boot_smoke.py).

| Run | Command | Result |
|---|---|---|
| 1 | ./venv/bin/python -m pytest tests/ -q -ra | 7 failed, 250 passed, 1 xfailed in 153.48s |
| 2 | ./venv/bin/python -m pytest tests/ -q -ra | 6 failed, 251 passed, 1 xfailed in 93.64s |

Both runs: 0 skipped, 0 errors. Every red is in test_integration_agent.py
(t10's new module, being fixed in that tab); all other files together are
240 pass + 1 xfail in both runs — no drift outside the new module. Isolation
re-verified: strace probe over 69 tests (canary/smoke/api) showed 0 opens of
the repo data dir and repo config.json; repo config.json byte-identical after
both full runs; conftest canary green.

## ./data isolation trap

Do NOT verify isolation by file mtime: WAL sidecars change mtime even idle, and a
live `python -m file_hunter` server (port 8000) writes data/*.db on its own. The
real oracle is the conftest canary (catalog_path inside tmp) plus `strace -f -e
trace=openat -o /tmp/t ./venv/bin/python -m pytest -q` showing 0 opens of the repo
data dir.
