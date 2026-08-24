# Clickstream Lakehouse

![Project architecture placeholder](docs/images/architecture-placeholder.png)

> A local, reproducible e-commerce clickstream lakehouse built with Kafka,
> Spark Structured Streaming, Delta Lake, Airflow, PostgreSQL, dbt, and
> Metabase.

This project demonstrates a complete data engineering workflow:

`event generation -> streaming ingestion -> data quality -> medallion storage -> orchestration -> warehouse modeling -> BI`

It runs locally with Docker Desktop and does not require Databricks, cloud
credits, a paid service, or an external dataset.

## What This Project Demonstrates

- Synthetic event generation with a realistic e-commerce funnel
- Kafka topic creation, partitioning, acknowledgements, and retries
- Spark Structured Streaming with explicit schema parsing
- Watermarking for late-arriving events
- Quarantine handling for malformed and invalid records
- Delta Lake Bronze, Silver, and Gold layers
- Watermark-aware deduplication and derived enrichment
- Windowed conversion, active-shopper, and cart-abandonment metrics
- Airflow scheduling with retries and a Bronze freshness gate
- Idempotent Silver-to-PostgreSQL and Gold-to-PostgreSQL synchronization
- dbt staging, dimensions, fact modeling, and data tests
- Metabase dashboard queries over PostgreSQL

## Architecture

```text
Faker producer
      |
      v
Kafka: ecommerce.clickstream
      |
      v
Spark Structured Streaming
  - schema parsing
  - required-field validation
  - event-type validation
  - invalid-record quarantine
  - watermarking
      |
      +--> Bronze Delta: raw valid events and quarantine records
      |
      v
Bronze-to-Silver Spark job
  - watermark-aware deduplication
  - event date/hour derivation
  - revenue derivation
  - synthetic IP-to-region enrichment
      |
      v
Silver Delta: cleansed and enriched events
      |
      v
Silver-to-Gold Spark job
  - hourly conversion rate
  - five-minute active shoppers
  - hourly cart abandonment
  - foreachBatch plus Delta MERGE
      |
      +--> Gold Delta tables
      |        |
      |        +--> Gold PostgreSQL tables --> Metabase
      |
      +--> Silver PostgreSQL raw_events --> dbt
                                      |
                                      v
                    dim_users, dim_products, dim_time,
                    fact_user_sessions

Airflow runs the downstream batch chain every two minutes:
freshness gate -> Bronze-to-Silver -> Silver-to-Gold -> Silver sync
-> Gold sync -> dbt run and dbt test
```

## Services

| Service | Purpose | Host address |
|---|---|---|
| Zookeeper | Kafka coordination | Internal only |
| Kafka | Clickstream event broker | `localhost:9092` |
| Spark master | Spark cluster coordinator | `http://localhost:8080` |
| Spark worker | Spark execution worker | Internal only |
| PostgreSQL | Serving warehouse | `localhost:5432` |
| Airflow | Scheduling and orchestration | `http://localhost:8081` |
| Metabase | Optional BI dashboard | `http://localhost:3000` |

## Data Source

There is no static file to download. The producer uses Faker to generate
synthetic clickstream events with these event types:

| Event type | Default share |
|---|---:|
| `view_item` | 65% |
| `add_to_cart` | 20% |
| `purchase` | 10% |
| `remove_from_cart` | 5% |

Approximately 5% of generated events receive a backdated event timestamp to
exercise Spark watermarking. Generated Delta data is stored in:

```text
data/bronze/
data/silver/
data/gold/
data/_checkpoints/
```

The `data/` output is generated at runtime and is ignored by Git.

## Prerequisites

- Windows 10/11 with Docker Desktop running
- Docker Desktop configured to share the project directory
- Python 3.12 or 3.13
- PowerShell
- At least 8 GB RAM available to Docker Desktop

The host `requirements.txt` contains producer and test dependencies. Spark
dependencies are installed in the custom Spark image. Airflow runs from its
official container image.

## Run From a Clean Checkout

Run the following commands from PowerShell in the project root.

### 1. Create the host Python environment

```powershell
cd C:\Users\LENOVO\OneDrive\Desktop\ClickStream_Lakehouse
py -m venv datavenv
.\datavenv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

If PowerShell blocks activation, run this once in an elevated PowerShell:

```powershell
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
```

### 2. Configure the host path for Airflow

Airflow launches temporary Spark containers through the Docker socket. Those
containers need the real host project path for their bind mounts.

```powershell
$env:PWD = (Get-Location).Path
```

Set this variable again whenever a new PowerShell window is opened.

### 3. Build and start Docker

```powershell
docker compose down -v
docker compose build
docker compose up -d
docker compose ps
```

Wait for Zookeeper, Kafka, and PostgreSQL to show `healthy`. Other services
should show `Up`.

### 4. Create the Kafka topic

```powershell
docker compose exec kafka kafka-topics `
  --create `
  --topic ecommerce.clickstream `
  --bootstrap-server localhost:9092 `
  --partitions 3 `
  --replication-factor 1 `
  --if-not-exists
```

### 5. Start continuous Spark ingestion

Open PowerShell terminal 1 and leave this command running:

```powershell
docker compose exec spark-master `
  /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --conf spark.driver.extraPythonPath=/opt/project `
  --conf spark.executor.extraPythonPath=/opt/project `
  /opt/project/spark_jobs/stream_ingest.py
```

This reads Kafka and writes valid and quarantined records to Bronze Delta.

### 6. Start the event producer

Open PowerShell terminal 2:

```powershell
cd C:\Users\LENOVO\OneDrive\Desktop\ClickStream_Lakehouse
.\datavenv\Scripts\Activate.ps1
python -m producer.run_producer --events-per-second 20
```

Keep this terminal running. To generate a finite test batch instead:

```powershell
python -m producer.run_producer --events-per-second 20 --duration 30
```

### 7. Verify Bronze output

From PowerShell terminal 3:

```powershell
Get-ChildItem .\data -Recurse -File |
  Select-Object FullName, Length
```

Expected output includes files below:

```text
data\bronze\valid\
data\bronze\quarantine\
data\_checkpoints\bronze_valid\
data\_checkpoints\bronze_quarantine\
```

### 8. Enable and trigger Airflow

Run after Bronze has recent Delta commits:

```powershell
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags unpause clickstream_silver_gold_pipeline
docker compose exec airflow airflow dags trigger clickstream_silver_gold_pipeline
```

The DAG task order is:

```text
check_bronze_freshness
run_bronze_to_silver
run_silver_to_gold
sync_silver_to_postgres
sync_gold_to_postgres
run_dbt
```

Open Airflow at `http://localhost:8081` to view task logs and run status.

A run may remain queued while an earlier run is active because the DAG allows
only one active run at a time. Check the runs with:

```powershell
docker compose exec airflow airflow dags list-runs `
  --dag-id clickstream_silver_gold_pipeline `
  --no-backfill `
  -o table
```

### 9. Verify the warehouse

```powershell
docker compose exec postgres psql `
  -U lakehouse `
  -d warehouse `
  -c "\\dt"
```

Check event and Gold row counts:

```powershell
docker compose exec postgres psql -U lakehouse -d warehouse `
  -c "SELECT count(*) AS raw_events FROM raw_events;"

docker compose exec postgres psql -U lakehouse -d warehouse `
  -c "SELECT count(*) AS active_shopper_windows FROM gold_active_shoppers_5min;"

docker compose exec postgres psql -U lakehouse -d warehouse `
  -c "SELECT count(*) AS sessions FROM fact_user_sessions;"
```

## dbt Models

The dbt project is in `dbt/`:

```text
stg_events
dim_users
dim_products
dim_time
fact_user_sessions
```

To run dbt manually from the host, use a Python environment with the
requirements installed and set the connection variables:

```powershell
$env:POSTGRES_HOST = "localhost"
$env:POSTGRES_PORT = "5432"
$env:POSTGRES_USER = "lakehouse"
$env:POSTGRES_PASSWORD = "lakehouse"
$env:POSTGRES_DB = "warehouse"
Set-Location .\dbt
dbt run --profiles-dir . --project-dir .
dbt test --profiles-dir . --project-dir .
Set-Location ..
```

Airflow runs the same dbt commands automatically in the final DAG task.

## Metabase

Open `http://localhost:3000` and connect Metabase to PostgreSQL:

```text
Host: postgres
Port: 5432
Database: warehouse
Username: lakehouse
Password: lakehouse
```

Dashboard query files are located in `sql/dashboards/`:

- `conversion_funnel.sql`
- `active_users_over_time.sql`
- `top_products.sql`

![Dashboard screenshot placeholder](docs/images/dashboard-placeholder.png)

## Testing

Run the complete unit test suite after installing the dependencies:

```powershell
python -m pytest tests/unit -q
```

The tests cover producer behavior, schema validation, transformations, geo
enrichment, SQL generation, and Airflow freshness logic. End-to-end behavior
also requires Docker, Kafka, Spark, Delta, PostgreSQL, Airflow, and dbt.

## Troubleshooting

### `kafka.vendor.six.moves` import error

The old `kafka-python` package is installed in the active environment:

```powershell
python -m pip uninstall -y kafka-python kafka-python-ng
python -m pip install kafka-python-ng==2.2.3
```

### `service "airflow" is not running`

```powershell
docker compose up -d airflow
docker compose logs --tail 100 airflow
```

### DAG runs remain queued

Only one DAG run is allowed at a time. Check existing runs:

```powershell
docker compose exec airflow airflow dags list-runs `
  --dag-id clickstream_silver_gold_pipeline `
  --no-backfill `
  -o table
```

Wait for the active run to finish before triggering another one.

### No files appear under `data/bronze`

Confirm that Kafka is healthy, the producer is running, and the Spark
ingestion command is still running. Inspect logs:

```powershell
docker compose ps
docker compose logs --tail 100 spark-master
docker compose logs --tail 100 kafka
```

### Kafka or Zookeeper is unhealthy

```powershell
docker compose up -d zookeeper kafka
docker compose ps zookeeper kafka
docker compose logs --tail 100 kafka
```

## Stop and Reset

Stop containers while preserving Docker volumes:

```powershell
docker compose down
```

Stop containers and remove Docker volumes:

```powershell
docker compose down -v
```

To remove host Delta data and checkpoints as well, run:

```powershell
Remove-Item .\data\bronze\* -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\data\silver\* -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\data\gold\* -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\data\_checkpoints\* -Recurse -Force -ErrorAction SilentlyContinue
```

## Repository Layout

```text
producer/             Faker event generator and Kafka producer
spark_jobs/           Streaming, medallion, and PostgreSQL sync jobs
airflow/dags/         Airflow orchestration DAG
dbt/                  dbt project, staging model, marts, and tests
sql/                  PostgreSQL initialization and dashboard queries
tests/unit/           Unit tests
data/                 Runtime Delta tables and checkpoints
Dockerfile.spark      Custom Spark runtime image
spark_entrypoint.sh   Spark master/worker entrypoint
instructions.md       Detailed PowerShell runbook
ARCHITECTURE.md       Engineering decisions
LIMITATIONS.md        Known limitations and future work
demo_script.md        Portfolio demonstration checklist
```

## Engineering Decisions and Limitations

Read [ARCHITECTURE.md](ARCHITECTURE.md) for the reasoning behind the
pipeline design and [LIMITATIONS.md](LIMITATIONS.md) for known trade-offs,
including synthetic geography, local single-node Spark, SQLite Airflow
metadata, Docker socket access, and the absence of formal end-to-end
exactly-once semantics.

## Project Status

The core local pipeline is implemented through the following stages:

1. Local Docker infrastructure
2. Faker event generation and Kafka publishing
3. Spark streaming validation and quarantine
4. Delta Bronze/Silver/Gold processing
5. Airflow orchestration
6. PostgreSQL synchronization and dbt star schema
7. Optional Metabase dashboard
8. Documentation and demonstration materials

The stack is intended as a portfolio and learning project, not as a
production deployment blueprint.
