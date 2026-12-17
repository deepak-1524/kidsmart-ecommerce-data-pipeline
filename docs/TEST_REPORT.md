# KidSmart test report (16 Dec 2026)
Everything below was actually executed by the assistant in a Linux sandbox. Items marked NOT TESTED were not run and must be checked on your machine.

## Executed
| Area | What was run | Result |
|---|---|---|
| Automated tests | `pytest tests` (system Python, SQLite): shopping flow, security, consistency, ETL, outbox, consumer, analytics | 18 passed, 1 skipped (DAG test needs Airflow) |
| Automated tests with Airflow | same plus `tests/test_dag.py` in a venv with Apache Airflow 3.4.1 | all passed |
| Backend on real PostgreSQL 16 | live API, `scripts/check_system.py --skip-kafka --run-etl-locally`, run twice | 9 passed, 0 failed, 2 skipped; each order added exactly +1 order and its exact revenue to the dashboard |
| Airflow DAG | `dag.test()` on Airflow 3.4.1 with real raw events | all 7 tasks success; a second run with no new events skipped every task after the check |
| Concurrency | 10 simultaneous checkouts for the last unit, PostgreSQL | exactly one 201, nine 409, stock 0 (never negative) |
| ETL correctness | 60 generated orders incl. repeated and broken events vs independently computed totals | revenue, orders, cancellations, customers, daily and category sums all match; 2 bad rows rejected; repeat stored once |
| Retry safety | task killed between saving events and saving checkpoint, then retried | no double counting |
| Late events | events dated in the past arriving after an earlier run | included once, totals correct |
| Security | every admin route: no login 401, customer 403; bad, expired and forged tokens; other user's orders; input limits; SQL-injection text; hashed passwords | pass |
| Images | every product image file exists | pass |
| Frontend | `npm ci` and production build | builds |
| Fresh extraction | zip extracted to a new folder, tests and build run there | see PROJECT_PROGRESS.md |

## Bugs found and fixed during testing
Admin logins counted as customers; rejected orders counted their customer; order status naming mismatch (CREATED vs PLACED); timestamps without timezone; a Postgres-only publisher race existed only in my test harness (real publisher retries); test isolation between two API test files.

## NOT TESTED (needs your machine)
- Real Kafka broker: topics, producer, consumer restart, consumer lag display. The publisher and consumer logic was tested with stand-in Kafka objects only. Use `bash scripts/run_check.sh` and the Kafka commands in the README.
- Astro runtime and the Airflow web UI and REST login used by the dashboard status tab (credentials may differ from admin / admin); scheduled runs by the clock.
- The website in a browser (layout, clicks). Only the production build and the API behind it were tested.
- Docker restart (`docker compose down` then `up`): the volume `pgdata` keeps shop data; not run here. Kafka data is in `~/kidsmart-kafka`, outside /tmp.
- Screenshots were not produced (no browser here).
