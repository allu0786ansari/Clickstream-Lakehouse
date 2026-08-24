# Known Limitations & Future Work

UPDATED after a proposal-compliance patch — three items below are marked
[FIXED], one is marked [PARTIALLY ADDRESSED] rather than removed outright,
since the fix is honest about its own limits.

## Schema & data contracts
- **producer/schemas.py and spark_jobs/schema.py are two hand-maintained
  copies of the same contract**, in two languages, with no automated
  check that they stay in sync. Still true after this patch (ip_address
  had to be added to both by hand). A shared JSON Schema or Avro
  contract with schema-registry validation on both ends would close
  this gap.
- **dim_products.avg_observed_price is an approximation.** The producer
  assigns a random price per *event*, not a fixed price per product —
  this column is an observed average, not a canonical list price.
- **[PARTIALLY ADDRESSED] Geo enrichment is synthetic, not real GeoIP.**
  spark_jobs/geo.py deterministically buckets IPs into regions rather
  than doing a real MaxMind/GeoLite2 lookup — a real lookup needs an
  account signup (breaks the zero-signup constraint) and would be
  attaching real-world answers to Faker-generated IPs anyway. The
  engineering pattern (parse IP, enrich with derived geography) is
  real; the specific region values are not.

## Duplicated logic
- **[FIXED] Active-users-over-time was computed twice** — now Gold is
  synced into Postgres (sync_gold_to_postgres.py) and the Metabase
  dashboard reads gold_active_shoppers_5min directly instead of
  recomputing the metric in raw SQL against raw_events.

## Operational scope
- **The host and container dependencies are intentionally separate.**
  `requirements.txt` supports the producer and local tests. Airflow runs from
  its official Docker image with the Docker provider bundled, and Spark
  dependencies are installed in the custom Spark image. This avoids
  installing Airflow 2.9.3 into the host's Python 3.13 environment, which is
  outside Airflow 2.9.3's supported runtime range.
- **Docker Desktop is required on Windows.** Airflow's DockerOperator uses the
  Docker socket and host bind mounts. The workflow is intended for Docker
  Desktop with the project directory shared, not a native Windows Spark run.
- **The Airflow container runs as root** (`user: "0:0"`) so it can read
  the mounted Docker socket for DockerOperator tasks — a reasonable
  local-dev trade-off, not something to carry into a real deployment.
- **[FIXED] dbt run is now a scheduled DAG task**, not a manual step —
  the 6th task in clickstream_pipeline.py, using the official
  dbt-postgres image.
- **No CDC and no true exactly-once semantics end-to-end.** At-least-once
  delivery plus idempotent dedup/upsert at each hop (Kafka key ordering,
  `dropDuplicatesWithinWatermark`, Delta MERGE, Postgres `ON CONFLICT`)
  gets close in practice, but this isn't a formally exactly-once pipeline.
- **Gold->Postgres sync is a full-snapshot upsert, not a Delta Change
  Data Feed stream.** Fine at Gold's current row count (one row per time
  window); would need CDF if Gold ever grew large enough for a full
  snapshot read to be expensive on every run.

## Scale
- **Single-node Spark cluster** (one master, one worker) — never tested
  at multi-node scale.
- **No schema registry.** Events are plain JSON with app-level validation
  in Spark, not Avro/Protobuf with a registry.

## Monitoring
- **Alerting is Airflow's own UI/logs only** — no Slack, PagerDuty, or
  email integration on task failure.
- **Metabase uses its bundled H2 database for its own app metadata**,
  not Postgres — acceptable for local single-user use only.