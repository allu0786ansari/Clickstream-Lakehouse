# Architecture & Engineering Decisions

Organized by layer, not by phase â€” this is the document to read (or point
an interviewer at) to understand *why* the pipeline is built the way it is.

## Ingestion (Kafka + Spark Structured Streaming)

- **Pinned official Spark runtime.** The custom image is based on
  `apache/spark:3.5.1-python3`, with `delta-spark==3.2.0` and
  `psycopg2-binary==2.9.9` installed. The former Bitnami tag is no longer
  available, so Spark startup is handled by `spark_entrypoint.sh` using the
  existing `SPARK_MODE` values for master and worker.

- **Weighted event mix, not uniform random.** The producer generates a
  funnel-shaped distribution (65% views, 10% purchases) because a uniform
  mix would make every downstream conversion metric meaningless.
- **Keyed by user_id.** Guarantees one user's events land on the same
  Kafka partition in order â€” required for Silver's session-aware dedup
  to behave correctly.
- **Simulated late arrivals.** ~5% of events carry an intentionally
  backdated timestamp, because watermarking has nothing to prove against
  perfectly-ordered data.
- **Three failure modes, one quarantine path.** Unparseable JSON, a
  missing required field, and an unknown event_type are all routed aside
  â€” never silently dropped â€” so nothing disappears without a trace.

## Medallion layers (Delta Lake)

- **Bronze is deliberately dumb.** Raw, append-only, unmodified except for
  the ingestion-time validation split. No dedup, no enrichment â€” that's
  what preserves full historical replay if a downstream bug ever needs
  reprocessing from scratch.
- **Silver dedups idempotently.** `dropDuplicatesWithinWatermark` only
  needs to remember `(event_id, event_timestamp)` values within the
  watermark window, not the table's entire history â€” state stays bounded
  on a long-running job. The persisted checkpoint is required for restart
  safety; rebuilding from scratch requires an explicit replay strategy.
- **Gold uses foreachBatch + MERGE, not append.** Streaming aggregations
  re-emit an *updated* total for a window as more data arrives; append
  would leave duplicate/stale rows for that window. MERGE keeps exactly
  one current row per window.

## Orchestration (Airflow)

- **Silver/Gold switched from continuous streaming to
  `trigger(availableNow=True)`.** This is what makes them schedulable â€”
  each run processes what's new since last time, then exits. Only Kafka
  ingestion stays a truly continuous process, since it has to keep up
  with a live topic. Real lakehouses use this pattern specifically to
  avoid paying for idle Spark clusters between runs.
- **A freshness gate runs first.** If Bronze hasn't received a new Delta
  commit recently, ingestion is probably down â€” there's no point running
  Silver/Gold against stale data, so the DAG fails loudly instead of
  quietly reprocessing nothing.
- **Airflow can see the shared lakehouse volume.** The Airflow service mounts
  the host `data/` directory at `/opt/lakehouse-data`, while DockerOperator
  tasks receive the Spark job and data mounts needed by their child
  containers.
- **DockerOperator launches fresh Spark containers per task**, on the
  same Docker network, rather than exec-ing into the always-running
  spark-master container â€” keeps each task's resource usage isolated and
  visible in `docker compose ps` / `docker stats`.

## Modeling (dbt + Postgres)

- **fact_user_sessions is grain-per-session, not per-event.** The
  standard star-schema move for clickstream data â€” every column is an
  aggregate over stg_events grouped by session_id.
- **stg_events is a thin pass-through.** Every mart model reads from it,
  never straight from the Postgres source table, so a source-column
  rename is a one-file fix instead of a hunt across every model.

## BI (Metabase)

- **Queries Postgres directly, not the Gold Delta tables.** Metabase
  speaks SQL over JDBC, not Delta/Parquet. Gold aggregates are therefore
  synced into Postgres before the dashboard reads them, so active-user
  values are not independently recomputed by the BI layer.
