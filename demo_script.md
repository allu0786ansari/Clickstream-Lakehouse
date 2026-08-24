# Demo Script (3â€“5 min screen recording)

A beat-by-beat checklist â€” not a script to read verbatim, just don't skip
a beat. Do one full clean run-through before recording for real (see
Phase 8, Day 4).

## Setup (before recording starts)
- [ ] `docker compose down -v; $env:PWD = (Get-Location).Path; make up` â€” fresh containers
- [ ] Producer and ingestion running in background terminals
- [ ] Airflow DAG unpaused, at least one scheduled run already green

The producer is the data source for this project. Do not download a separate
dataset; generated events populate the host `data/` directory through the
Bronze, Silver, and Gold Delta paths.

## Beats

1. **README.md architecture diagram** (10s) â€” orient the viewer: Kafka â†’
   Spark â†’ Delta medallion â†’ Airflow â†’ Postgres/dbt â†’ Metabase.

2. **Live event flow** (30s) â€” `kafka-console-consumer` showing real
   JSON events scrolling, then point out one with `"is_late": true`.

3. **Spark UI** (20s) â€” http://localhost:8080, one worker registered,
   active streaming query for Kafka ingestion.

4. **Delta tables growing** (30s) â€” quick `spark.read.format('delta')...
   .count()` on bronze/silver/gold, run twice a few seconds apart to
   show the count increasing live.

5. **Airflow DAG graph view** (30s) â€” http://localhost:8081, show the
   6-task DAG (freshness gate â†’ Bronzeâ†’Silver â†’ Silverâ†’Gold â†’ Silver
   sync â†’ Gold sync â†’ dbt run/test), click into a recent green run.

6. **Kill ingestion, show the freshness gate catch it** (30s) â€” stop
   `stream_ingest.py`, trigger the DAG, watch `check_bronze_freshness`
   actually fail. Restart ingestion, trigger again, watch it go green.
   This is the single most convincing 30 seconds of the whole demo.

7. **Postgres + dbt** (20s) â€” `dbt docs generate && dbt docs serve`,
   show the lineage graph: stg_events â†’ fact_user_sessions / dims.

8. **Metabase dashboard** (30s) â€” live conversion funnel, active users
   line chart, top products table.

9. **Close on LIMITATIONS.md** (10s) â€” "here's what I'd do next in a
   real deployment" â€” schema registry, formal exactly-once semantics, and
   production-grade alerting. Ends the demo on engineering judgment, not
   just working code.
