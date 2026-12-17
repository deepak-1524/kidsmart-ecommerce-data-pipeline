# KidSmart: kids e-commerce with Kafka, Airflow, Docker and an ETL pipeline

A shop for children's products (51 products, 17 categories). Every customer action becomes an event:
website -> FastAPI -> PostgreSQL + outbox -> Kafka -> consumer -> raw JSONL files -> Airflow ETL -> CSV + Excel -> admin dashboard.
Kafka does not trigger Airflow. Airflow runs on a schedule and reads only the NEW raw events (checkpoint + de-duplication by `event_id`).

Diagrams: `docs/ARCHITECTURE.md`. Event format: `docs/EVENTS.md`. Test results: `docs/TEST_REPORT.md`.

## Where things run
| Part | Runs in | Port |
|---|---|---|
| ZooKeeper, Kafka | Ubuntu (WSL) | 2181, 9092 |
| Backend API, publisher, consumer | Ubuntu (WSL) | 8000 |
| PostgreSQL (shop data) | Docker | 5433 |
| Airflow (Astro) and its database | Docker | 8081, 5434 |
| Website (React) | Windows | 5173 |

Airflow reads the raw files from the shared project folder (`airflow/include/data`), never from Kafka directly.
Docker containers could not reach Kafka on the Ubuntu side in the Phase 0 test, so Kafka UI is not included; use the Kafka command-line tools shown below.

## Requirements
Windows 11, WSL2 with Ubuntu, Docker Desktop, Astro CLI, Java 17 and Kafka 3.9.x in `~/kafka_2.13-3.9.2`, Python 3 and Node.js.

## One-time setup
**Windows PowerShell** (project folder, for example `C:\Users\Deepakkumar\Desktop\kidsmart`)

    Copy-Item .env.example .env
    notepad .env            # change all passwords (letters and numbers only)
    docker compose up -d
    docker compose ps       # postgres should be "healthy"
    cd airflow
    astro dev init          # answer y if it asks about a non-empty folder; keep our dags and include folders
    astro config set api-server.port 8081
    astro config set postgres.port 5434
    # make sure airflow\requirements.txt still contains pandas and openpyxl
    astro dev start         # Airflow UI: http://localhost:8081

If Docker memory is short, stop other Airflow projects first: `docker compose -p <their-project-name> stop`.

**Ubuntu terminal 1** (project folder, for example `cd /mnt/c/Users/Deepakkumar/Desktop/kidsmart`)

    python3 -m venv ~/kidsmart-venv && source ~/kidsmart-venv/bin/activate
    pip install -r requirements.txt
    bash scripts/setup_kafka.sh        # makes KidSmart copies of the Kafka config (permanent data folder, localhost advertised)
    bash scripts/start_zookeeper.sh    # leave running

**Ubuntu terminal 2:** `bash scripts/start_kafka.sh` (leave running)
**Ubuntu terminal 3:** `bash scripts/create_and_test_topics.sh` (expect "PASS: message sent and received")

## Every-day start (Ubuntu, one terminal each, project folder)
    bash scripts/start_zookeeper.sh
    bash scripts/start_kafka.sh
    bash scripts/start_backend.sh      # creates tables, loads 51 products and the admin and sample accounts on first run
    bash scripts/start_publisher.sh    # outbox -> Kafka. Run ONE copy only
    bash scripts/start_consumer.sh     # Kafka -> raw files
**Windows PowerShell:** `docker compose up -d`, `cd airflow; astro dev start`, then `cd frontend; npm ci; npm run dev`

## Addresses and accounts
| What | Address |
|---|---|
| Website | http://localhost:5173 |
| Admin dashboard | http://localhost:5173/admin (log in on the Account page first) |
| API documentation | http://localhost:8000/docs |
| Airflow | http://localhost:8081 (Astro default login admin / admin) |

Admin: `admin@kidsmart.local`, password = `ADMIN_PASSWORD` in `.env`. Sample customer: `customer@kidsmart.local`, password = `SAMPLE_PASSWORD`.
No passwords are stored in the code or the zip.

## Airflow
Switch ON `kidsmart_ecommerce_etl` (toggle), press Trigger to run now, click the run to see each task and its log. Switch OFF to pause.
A run where every task after the first is "skipped" means there were no new events.
Schedule: add ONE line to `airflow/.env`, then `astro dev restart`:

    KIDSMART_SCHEDULE=*/5 * * * *     # every 5 minutes (default, testing)
    KIDSMART_SCHEDULE=@hourly
    KIDSMART_SCHEDULE=@daily

Tasks: check_raw_data_availability, extract_kafka_events, validate_raw_data, remove_duplicates, archive_processed_events, generate_reports, validate_output_files.
(The spec's separate clean/transform/summary/export tasks are inside `generate_reports`, which rebuilds every report from the de-duplicated store, so reruns never double count.)

## Check the whole system
With everything running (Ubuntu, project folder):

    bash scripts/run_check.sh                      # shop -> Kafka -> raw file -> Airflow -> CSV/Excel -> dashboard
    bash scripts/run_check.sh --skip-kafka --run-etl-locally   # if Kafka or Airflow is not running; ETL runs directly

Each step prints PASS, FAIL or SKIP. Look at the dashboard afterwards: revenue and orders have gone up by exactly that order.
Manual Kafka check:

    ~/kafka_2.13-3.9.2/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order_events --from-beginning --max-messages 1
    ~/kafka_2.13-3.9.2/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group kidsmart-raw-writer

## Tests and sample data
    pytest tests -q                                           # 18 tests (the DAG test runs only where Airflow is installed)
    python scripts/generate_test_events.py --orders 50 --bad  # fake events (ids start TEST-) incl. repeats and broken rows
Examples: `samples/events/sample_events.jsonl`, `samples/output/` (CSV and Excel produced from them).
Real outputs: `airflow/include/data/output/` (also downloadable from the admin dashboard). Rules: revenue excludes cancelled orders; dates use India time.
To remove test events and start the pipeline clean: stop the consumer and Airflow, delete `airflow/include/data`.

## Troubleshooting
| Problem | Fix |
|---|---|
| `kafka` import error on new Python | `pip install -U "kafka-python>=2.2"` |
| Publisher says "publish failed, retrying" | Kafka is not running or advertises a wrong name; run `scripts/setup_kafka.sh` again, restart Kafka |
| Dashboard says "No ETL output yet" | Place an order, wait for the consumer, trigger the DAG |
| Dashboard shows Airflow "NOT available" | Set `AIRFLOW_URL`, `AIRFLOW_USER`, `AIRFLOW_PASSWORD` in `.env`, restart the backend; the message shows the real error |
| Port 8080 or 5432 busy | Another Airflow project uses them; KidSmart uses 8081, 5433, 5434 |
| Website cannot reach API | Backend must run on port 8000 (Vite forwards `/api` to it) |
| Out of memory | Stop other Docker projects; Kafka is limited to 512 MB, ZooKeeper to 256 MB |
| Never share `.env` | It holds your passwords |
