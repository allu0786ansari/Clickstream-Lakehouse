# Project Proposal: Real-Time E-Commerce Clickstream Data Lakehouse
### (Fully Local, Zero-Cost, Reproducible via Docker)

## 1. Project Overview & Objective

E-commerce platforms generate huge volumes of user clickstream events (views, cart actions, purchases) that need to be ingested, cleaned, and aggregated in near real time to power analytics and business decisions.

This project builds a production-style **Data Lakehouse** using the **Medallion Architecture** (Bronze → Silver → Gold), backed by real-time stream processing and orchestrated batch transformations — entirely on local infrastructure via Docker. No paid cloud account, trial credits, or external SaaS signup is required to build, run, or demo this project.

**Goal:** demonstrate the core skill set expected of a fresher Data Engineer — streaming ingestion, distributed processing, lakehouse storage, orchestration, data modeling, and data quality — in a project that any interviewer can clone and run with one command.

---

## 2. Architecture

```
[ Data Source ]
     Python Event Generator (Faker) — simulates view_item, add_to_cart,
     purchase, remove_from_cart events as JSON
          │
          ▼
[ Ingestion ]
     Apache Kafka + Zookeeper (Docker containers)
     Topic: ecommerce.clickstream
          │
          ▼
[ Processing ]
     Apache Spark (Structured Streaming, local cluster in Docker —
     bitnami/spark image, no external cloud account)
     - Watermarking for late-arriving events
     - Schema validation & enforcement
     - Deduplication
          │
          ▼
[ Lakehouse Storage ]
     Delta Lake on local/mounted volume (Medallion layers)
     ├── Bronze: raw append-only JSON events
     ├── Silver: cleansed, deduplicated, enriched events
     └── Gold: windowed business aggregates (conversion rate,
               active shoppers per 5-min window, etc.)
          │
          ▼
[ Orchestration ]
     Apache Airflow (Docker) — schedules Silver→Gold jobs and dbt runs,
     handles retries/failure alerting
          │
          ▼
[ Modeling ]
     dbt Core + PostgreSQL (Docker) — Star Schema
     fact_user_sessions + dim_products / dim_users / dim_time
     + dbt tests (uniqueness, not-null, referential integrity)
          │
          ▼
[ BI Layer (optional/stretch) ]
     Apache Superset or Metabase (Docker) — dashboards
```

Everything above runs via a single `docker-compose up`. No Databricks, no managed cloud Spark, no paid infra of any kind.

---

## 3. Tech Stack

| Layer | Tool | Notes |
|---|---|---|
| Containerization | Docker & Docker Compose | Single command to spin up the whole stack |
| Event generation | Python + Faker | Multi-threaded, configurable event rate |
| Message broker | Apache Kafka + Zookeeper | Real-time event streaming |
| Processing | Apache Spark (PySpark, Structured Streaming) | Local cluster via `bitnami/spark`, no cloud |
| Storage | Delta Lake | ACID transactions on local/mounted object storage (e.g. MinIO or plain disk) |
| Orchestration | Apache Airflow | DAGs for scheduled batch steps |
| Transformation/modeling | dbt Core | Star schema, tests, documentation |
| Serving warehouse | PostgreSQL | Target for Gold-layer + dbt models |
| BI (optional) | Superset / Metabase | Dashboards on top of Postgres |

---

## 4. Phased Implementation Plan

### Phase 1 — Local Infrastructure Setup
**Goal:** everything runnable with one command, no external accounts.

- Write `docker-compose.yml` containing: Kafka, Zookeeper, Spark (master + worker), PostgreSQL, Airflow (webserver + scheduler), and optionally MinIO for local object storage.
- Verify all containers start cleanly and can talk to each other on a shared Docker network.
- Add a `Makefile` or `run.sh` wrapping `docker-compose up -d` for a true one-command demo.

**Deliverable:** `docker-compose.yml` + README section "Run this project in 2 commands."

### Phase 2 — Event Generation & Ingestion
- Build a Python event generator using Faker, emitting realistic e-commerce events (`view_item`, `add_to_cart`, `purchase`, `remove_from_cart`) as JSON.
- Make event rate and late-arrival probability configurable (to later test watermarking).
- Produce events into the `ecommerce.clickstream` Kafka topic.

**Deliverable:** `producer/generate_events.py`, sample event schema documented in README.

### Phase 3 — Stream Processing (Spark Structured Streaming)
- PySpark job subscribing to the Kafka topic.
- Apply `withWatermark()` to handle late-arriving events (e.g., up to 10 minutes late).
- Configure shuffle partitions appropriately to avoid data skew on a single-node local cluster.
- Parse and validate incoming JSON against an explicit schema; route malformed records to a "quarantine" path instead of silently dropping them (this is a strong talking point in interviews).

**Deliverable:** `spark_jobs/stream_ingest.py`, documented schema, notes on watermarking strategy.

### Phase 4 — Delta Lake Medallion Layers
- **Bronze:** raw, append-only capture of all events straight from Spark, no transformation — full replay capability.
- **Silver:** read from Bronze, deduplicate (`dropDuplicates` on event ID + timestamp), enrich (e.g., parse IP → rough geography, session-ify events by user), enforce mandatory fields.
- **Gold:** windowed aggregates — conversion rate per hour, active shoppers per 5-minute window, cart-abandonment rate.

**Deliverable:** `spark_jobs/bronze_to_silver.py`, `spark_jobs/silver_to_gold.py`, Delta tables on local volume.

### Phase 5 — Orchestration (Airflow)
- Define a DAG that runs the Silver→Gold Spark job on a schedule, then triggers the dbt run, with retry/failure handling and basic alerting (e.g., log-based or Slack webhook if desired).
- This is the piece that turns "a pipeline that works once" into "a pipeline that runs reliably" — a key fresher-vs-mid-level distinction.

**Deliverable:** `airflow/dags/clickstream_pipeline.py`.

### Phase 6 — Warehouse Modeling (dbt + PostgreSQL)
- Sync Gold-layer output into PostgreSQL.
- Build a Star Schema with dbt: `fact_user_sessions` plus `dim_products`, `dim_users`, `dim_time`.
- Add dbt tests: uniqueness, not-null, referential integrity between fact and dimensions.
- Generate and commit dbt docs (`dbt docs generate`) so the data model is self-documenting.

**Deliverable:** `dbt/models/`, `dbt/tests/`, generated docs site.

### Phase 7 — (Optional/Stretch) BI Dashboard
- Stand up Superset or Metabase against PostgreSQL.
- Build 2–3 dashboards: conversion funnel, active users over time, top products.
- **Priority note:** this is the first thing to cut if time runs short — a working pipeline without a dashboard is a stronger portfolio piece than a broken pipeline with one.

### Phase 8 — Documentation & Polish
- Write a README that documents not just *what* the project does but *why* each engineering decision was made: why this watermarking window, why this dedup key, what happens on schema drift, what you'd add for true production readiness (exactly-once semantics, CDC, dead-letter queues, etc.).
- Include an architecture diagram, setup instructions, and a short demo GIF or screen recording.
- Add a "Future Work" section listing intentionally out-of-scope items — this shows judgment about scope, which is itself a signal to interviewers.

---

## 5. Data Quality & Reliability Checklist
- [ ] Watermarking handles late-arriving events without unbounded state growth
- [ ] Malformed events are quarantined, not dropped silently
- [ ] Deduplication is idempotent (safe to replay Bronze → Silver)
- [ ] dbt tests pass on every model (uniqueness, not-null, referential integrity)
- [ ] Airflow DAG retries on failure and logs clearly
- [ ] Entire stack starts from a clean checkout with one command

## 6. Time Budget (suggested)
- Pipeline code (Phases 2–4): ~30%
- Infra reliability — Docker networking, Airflow, restart-safety (Phases 1, 5): ~40%
- Modeling, docs, polish (Phases 6–8): ~30%

## 7. Explicitly Out of Scope (documented, not built)
- Exactly-once end-to-end semantics
- Multi-node distributed Spark cluster
- CDC-based ingestion (e.g., Debezium)
- Cloud deployment / managed services

Listing these as deliberate scope decisions in the README is worth more in an interview than silently building none of them.
