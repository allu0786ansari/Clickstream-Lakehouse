# Clickstream Lakehouse Run Instructions

These instructions are for Windows PowerShell with Docker Desktop.
Run every command from the project root:

```powershell
cd C:\Users\LENOVO\OneDrive\Desktop\ClickStream_Lakehouse
```

## 1. Prerequisites

Install and start:

- Docker Desktop
- Python 3.12 or 3.13
- PowerShell

Docker Desktop must be running and must be allowed to access the project directory.

The project does not use an external dataset. Faker generates synthetic e-commerce events.
Those events are written by Spark into `data/bronze`, `data/silver`, and `data/gold`.

## 2. Create the Python Environment

Create the environment once:

```powershell
py -m venv datavenv
```

Activate it:

```powershell
.\datavenv\Scripts\Activate.ps1
```

Install the host-side producer and test dependencies:

```powershell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

If the old Kafka import error appears (`kafka.vendor.six.moves`), remove the old client and reinstall:

```powershell
python -m pip uninstall -y kafka-python kafka-python-ng
python -m pip install kafka-python-ng==2.2.3
```

Verify the Kafka client:

```powershell
python -c "from kafka import KafkaProducer; print('Kafka client OK')"
```

## 3. Clean Start

Set the project path used by Airflow DockerOperator tasks:

```powershell
$env:PWD = (Get-Location).Path
```

For a completely fresh run, remove old containers, volumes, checkpoints, and Delta output:

```powershell
docker compose down -v
Remove-Item .\data\bronze\* -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\data\silver\* -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\data\gold\* -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\data\_checkpoints\* -Recurse -Force -ErrorAction SilentlyContinue
```

Do not run the delete commands if you want to preserve existing lakehouse data.

## 4. Build and Start Docker Services

Build the custom Spark image and start all services:

```powershell
docker compose build
docker compose up -d
docker compose ps
```

Wait until Kafka, Zookeeper, and Postgres show healthy. Spark, Airflow, and Metabase should show `Up`.

Expected services:

- `lakehouse-zookeeper`
- `lakehouse-kafka`
- `lakehouse-postgres`
- `lakehouse-spark-master`
- `lakehouse-spark-worker`
- `lakehouse-airflow`
- `lakehouse-metabase`

If Airflow is stopped, start it again:

```powershell
docker compose up -d airflow
```

Check Airflow logs if required:

```powershell
docker compose logs --tail 100 airflow
```

## 5. Create the Kafka Topic

Run after Kafka is healthy:

```powershell
docker compose exec kafka kafka-topics `
  --create `
  --topic ecommerce.clickstream `
  --bootstrap-server localhost:9092 `
  --partitions 3 `
  --replication-factor 1 `
  --if-not-exists
```

## 6. Start Spark Kafka Ingestion

Open PowerShell terminal 1 and run this command. Keep the terminal running:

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

This continuously reads Kafka and writes valid and quarantined records to the Bronze Delta paths.

## 7. Start the Synthetic Event Producer

Open PowerShell terminal 2, activate the environment, and run:

```powershell
cd C:\Users\LENOVO\OneDrive\Desktop\ClickStream_Lakehouse
.\datavenv\Scripts\Activate.ps1
python -m producer.run_producer --events-per-second 20
```

Keep this terminal running. The producer creates weighted clickstream events and simulates late arrivals.

To run a finite smoke test instead:

```powershell
python -m producer.run_producer --events-per-second 20 --duration 30
```

## 8. Verify Bronze Data

After 30 to 60 seconds, run from PowerShell terminal 3:

```powershell
Get-ChildItem .\data -Recurse -File |
  Select-Object FullName, Length
```

Expected paths include:

```text
data\bronze\valid\
data\bronze\quarantine\
data\_checkpoints\bronze_valid\
data\_checkpoints\bronze_quarantine\
```

The `valid` directory contains accepted events. The `quarantine` directory contains malformed or invalid events.

## 9. Enable and Trigger Airflow

Wait until Bronze has recent Delta commits, then run:

```powershell
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags unpause clickstream_silver_gold_pipeline
docker compose exec airflow airflow dags trigger clickstream_silver_gold_pipeline
```

The DAG runs these tasks in order:

```text
check_bronze_freshness
run_bronze_to_silver
run_silver_to_gold
sync_silver_to_postgres
sync_gold_to_postgres
run_dbt
```

Open the Airflow UI:

```text
http://localhost:8081
```

A run may remain queued while an earlier run is active because the DAG allows only one active run at a time. Check the runs with:

```powershell
docker compose exec airflow airflow dags list-runs `
  --dag-id clickstream_silver_gold_pipeline `
  --no-backfill `
  -o table
```

## 10. Verify Postgres and dbt Models

After the Airflow run succeeds:

```powershell
docker compose exec postgres psql `
  -U lakehouse `
  -d warehouse `
  -c "\\dt"
```

Check event counts:

```powershell
docker compose exec postgres psql `
  -U lakehouse `
  -d warehouse `
  -c "SELECT count(*) AS raw_event_count FROM raw_events;"
```

Check Gold tables:

```powershell
docker compose exec postgres psql `
  -U lakehouse `
  -d warehouse `
  -c "SELECT count(*) FROM gold_conversion_rate_hourly;"

docker compose exec postgres psql `
  -U lakehouse `
  -d warehouse `
  -c "SELECT count(*) FROM gold_active_shoppers_5min;"

docker compose exec postgres psql `
  -U lakehouse `
  -d warehouse `
  -c "SELECT count(*) FROM gold_cart_abandonment_hourly;"
```

The dbt models should be present:

```text
fact_user_sessions
dim_users
dim_products
dim_time
```

## 11. Open the User Interfaces

- Spark UI: http://localhost:8080
- Airflow UI: http://localhost:8081
- Metabase UI: http://localhost:3000

In Metabase, connect to:

```text
Host: postgres
Port: 5432
Database: warehouse
User: lakehouse
Password: lakehouse
```

The dashboard SQL files are in `sql/dashboards`.

## 12. Run Tests

Run tests that do not require a live Spark session first:

```powershell
python -m pytest tests/unit/test_event_factory.py tests/unit/test_geo.py tests/unit/test_sync_gold_to_postgres.py tests/unit/test_sync_silver_to_postgres.py -q
```

Run the complete test suite when all dependencies are installed:

```powershell
python -m pytest tests/unit -q
```

## 13. Stop the Project

Stop containers and preserve volumes:

```powershell
docker compose down
```

Stop containers and delete Docker volumes:

```powershell
docker compose down -v
```

Deleting Docker volumes removes Postgres, Kafka, and Metabase application data. Host Delta data under `data/` is removed only by the explicit PowerShell delete commands in section 3.

## Troubleshooting

### `kafka.vendor.six.moves` import error

The old `kafka-python` package is installed in the active virtual environment. Run:

```powershell
python -m pip uninstall -y kafka-python kafka-python-ng
python -m pip install kafka-python-ng==2.2.3
```

### `service "airflow" is not running`

Start Airflow and verify its logs:

```powershell
docker compose up -d airflow
docker compose logs --tail 100 airflow
```

### Kafka is unhealthy

Check the service:

```powershell
docker compose ps kafka zookeeper
docker compose logs --tail 100 kafka
```

Restart Kafka after Zookeeper is healthy:

```powershell
docker compose up -d zookeeper kafka
```

### No files appear under `data/bronze`

Confirm all three conditions:

1. Kafka is healthy.
2. The producer is running and sending events.
3. The Spark ingestion command is still running without an error.

Inspect Spark logs:

```powershell
docker compose logs --tail 100 spark-master
```

### DAG remains queued

Only one DAG run is allowed at a time. Inspect active runs:

```powershell
docker compose exec airflow airflow dags list-runs `
  --dag-id clickstream_silver_gold_pipeline `
  --no-backfill `
  -o table
```

Wait for the running run to finish before triggering another run.
