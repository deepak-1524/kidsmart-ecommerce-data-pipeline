# KidSmart architecture

## System and data flow
```mermaid
flowchart LR
  B[Browser] --> F[React] --> A[FastAPI] --> P[(PostgreSQL :5433)]
  P --> O[Outbox publisher] --> K[Kafka :9092] --> C[Consumer] --> R[Raw JSONL]
  Z[ZooKeeper :2181] --- K
  R --> D[Airflow ETL] --> X[CSV and Excel] --> A
```
## Kafka event flow
Topics: user_events, product_events, cart_events, order_events, payment_events, review_events.
Each has 3 partitions and replication factor 1. The consumer saves an event to disk BEFORE committing its offset; repeats are removed by event_id.

## Airflow DAG: kidsmart_ecommerce_etl
```mermaid
flowchart TD
  check_raw_data_availability --> extract_kafka_events --> validate_raw_data --> remove_duplicates --> archive_processed_events --> generate_reports --> validate_output_files
```
## Database
```mermaid
erDiagram
  USERS ||--o{ ORDERS : places
  USERS ||--o| CARTS : has
  CARTS ||--o{ CART_ITEMS : contains
  PRODUCTS ||--o{ CART_ITEMS : in
  CATEGORIES ||--o{ PRODUCTS : groups
  PRODUCTS ||--|| INVENTORY : stocked
  ORDERS ||--|{ ORDER_ITEMS : contains
  PRODUCTS ||--o{ ORDER_ITEMS : sold
  ORDERS ||--o{ PAYMENTS : paid
  USERS ||--o{ REVIEWS : writes
  PRODUCTS ||--o{ REVIEWS : gets
  OUTBOX { uuid event_id  string topic  json payload  timestamp published_at }
```
## Ports
| Service | Runs in | Port |
|---|---|---|
| ZooKeeper / Kafka | Ubuntu | 2181 / 9092 |
| FastAPI | Ubuntu | 8000 |
| PostgreSQL (shop) | Docker | 5433 |
| Airflow UI / its database | Docker | 8081 / 5434 |
| React dev server | Windows | 5173 |

The backend reads Airflow's output files and asks Kafka and Airflow for their status (AIRFLOW_URL, KAFKA_SERVERS).

## Folders
backend: API and outbox. consumer: Kafka to files. airflow/include/etl: ETL code. frontend: website. tests: automated tests. scripts: setup. docs: design. airflow: created by the Astro CLI; raw events go in airflow/include/data/raw.
