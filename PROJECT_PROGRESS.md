# KidSmart Project Progress

## Phase 0: Environment inspection (16 Dec 2026)
Status: inspection complete, approved.

### Environment
- Windows 11 (build 26300), WSL 2.6.3, Ubuntu 26.04.1
- Docker 29.10.1, Docker Compose 5.8.1 (about 7.4 GiB memory)
- Kafka 3.9.2 and ZooKeeper 3.8.4 in `~/kafka_2.13-3.9.2`
- Airflow 3.4.0+astro.1 (LocalExecutor), Astro CLI 1.48.0 on Windows
- Java 17; Python 3.14 (Windows and Ubuntu); Node 26 (Windows only)

### Tests run by the user
| Test | Result |
|---|---|
| ZooKeeper `srvr` on 2181 | Pass (standalone mode) |
| Kafka broker startup | Pass |
| Kafka topic listing | Pass (no topics listed) |
| Windows to Kafka, port 9092 | Pass |
| Docker container to Kafka (`host.docker.internal:9092`) | Fail |
| Send and receive a Kafka message | Not run yet |

### Planned architecture
- Ubuntu: ZooKeeper, Kafka, backend, outbox publisher, consumer
- Docker: PostgreSQL (port 5433), KidSmart Airflow (separate Astro project)
- Windows: frontend development, browser
- Airflow reads raw event files from a shared project folder, not from Kafka

### Known issues (to handle in Phase 2)
- Kafka and ZooKeeper data are in `/tmp`; move to a permanent folder
- Kafka advertises `DEVIL.localdomain`; set it to `localhost`
- Ports 8080 and 5432 are used by another Airflow project
- Limited memory; stop unused Airflow projects

### Files created
- `PROJECT_PROGRESS.md`

## Phases 1 and 2: architecture and infrastructure
Status: files written; NOT yet verified on the user's machine.
User asked to continue without per-phase approval and fix errors afterwards.

## Phase 3: database and backend
Files written. API flow test run by the assistant on SQLite (not PostgreSQL).
Still missing: wishlist, profile edit, admin product update and customer/payment views.

## Phase 4: website
Production build and backend test run by the assistant. Not tested in a browser.
Wishlist is stored in the browser only. Admin screen manages order status only.

## Phase 5: Kafka publisher and consumer
Tests with stand-in Kafka objects run by the assistant. NOT tested against a real broker.
Delivery is at-least-once; the ETL must remove repeated event_id values.

## Phase 6: Airflow DAG
Assistant ran the DAG once on Apache Airflow 3.4.0 (plain install, SQLite) with one test event: success.
A database connection-closing traceback appeared after the run finished.
Not yet tested: Astro runtime, scheduled runs, task retry.

## Phase 7: ETL reports
Unit test of revenue, cancellation, invalid rows and repeated generation; DAG run on Airflow 3.4.0.
Spec task names are combined into generate_reports and validate_output_files.
Not yet tested on the user machine.

## Review of phases 1-7 (16 Dec 2026, assistant, in the sandbox; no Kafka, Airflow or PostgreSQL available there)
Found and fixed:
- Phase 8 files were NOT in the uploaded zip (an earlier note said it was done). Rebuilt below.
- Missing spec features added: server-side wishlist, profile edit, order tracking, admin product update, categories, inventory, customers, payments.
- Reports counted an admin login as a customer; customers are now people who registered or ordered.
- The ETL called new orders CREATED while the website says PLACED; now PLACED.
- A timestamp without a timezone would crash the report; it is now treated as UTC.
- The architecture doc showed a DAG that did not match the real one; corrected.
- The wishlist table is new; the backend creates it on start.

## Phase 8: analytics dashboard (rebuilt)
Files: backend/app/analytics.py, frontend/src/Admin.jsx, frontend/src/lib.js, tests/test_phase8.py, tests/flow_phase8.py.
Tests run (sandbox, SQLite, stand-in Kafka): full flow website -> outbox -> raw files -> incremental ETL -> reports -> analytics API.
Revenue matches the orders; a repeated ETL run does not double count; date filter; download allow-list; Airflow status parsing against a fake server;
Kafka and Airflow shown honestly as down. 7 tests pass. Frontend production build passes.
NOT tested: real Kafka status, real Airflow API login (Astro may need other credentials), the browser.

## Phase 9: complete system integration
Files: scripts/check_system.py, scripts/run_check.sh, scripts/env.sh, start_backend.sh, start_publisher.sh, start_consumer.sh, .env.example, requirements.txt.
Run (sandbox): real PostgreSQL 16 + real API + stand-in Kafka + local ETL; 9 passed, 0 failed, 2 skipped (Kafka CLI step, Airflow trigger), repeated twice.
Real Airflow 3.4.1 `dag.test()` ran all 7 tasks; a second run with no new events skipped correctly.
NOT tested: real Kafka broker, Astro runtime, browser. Use `bash scripts/run_check.sh` on your machine.

## Phase 10: final testing
Files: tests/test_security.py, test_consistency.py, test_dag.py, scripts/generate_test_events.py. Details: docs/TEST_REPORT.md.
18 passed, 1 skipped (DAG test needs Airflow; passes in the Airflow venv). Concurrency test on PostgreSQL: no overselling.
Bugs fixed: customers counted from rejected orders.

## Phase 11: delivery
KIDSMART_COMPLETE_PROJECT.zip: README (install, start, URLs, accounts, troubleshooting), docs (architecture, events, test report), samples (events, CSV, Excel), tests, scripts.
Zip extracted to a fresh folder: 18 passed, 1 skipped; frontend `npm ci` and build OK. No screenshots (no browser available).

## Known issues
- Kafka UI not included (containers could not reach host Kafka in Phase 0).
- Spec DAG tasks clean/transform/summary/export are merged into generate_reports.
- Reports refresh only when new events arrive (a stock-only change does not trigger a run).
- Dashboard Airflow status needs valid Airflow credentials in .env.

## Next
You run the system on your machine (README, then `bash scripts/run_check.sh`) and send me any errors.
