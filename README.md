# Group1_Capstone: Maven Market Lakehouse

An Azure Databricks lakehouse for the Maven Market retail dataset. Data arrives from three sources: CSV files on ADLS, MongoDB Atlas and Confluent Kafka. It lands raw in **Bronze**, then is checked, typed and de-duplicated in **Silver**; every rejected row goes to a quarantine table with its reasons. **Gold** is the dimensional model (SCD2 dimensions, facts, aggregates).

```
 CSV files (ADLS) ──Auto Loader──┐
 MongoDB Atlas ───full read──────┼──> bronze.bronze_<dataset> ──Lakeflow pipeline──> silver.<table>
 Confluent Kafka ──stream────────┘          (raw, strings,                           quarantine.<table>
                                             append only)
```

## Repository layout

```
00_setup/
  00_config.py                    shared settings, secrets, ADLS paths, logging helpers (loaded with %run)
  01_create_schemas.py            checks secrets and containers, creates schemas and the ingestion log
01_bronze/
  csv_adls/01_csv_autoloader_ingest.py   CSV landing folders -> bronze_<dataset>
  kafka/01_kafka_event_generator.py      source simulator: publishes events to Kafka (never scheduled)
  kafka/02_kafka_bronze_ingest.py        Kafka topics -> bronze_<topic>
  mongodb/00_mongo_source_loader.py      source simulator: loads staged files into MongoDB (never scheduled)
  mongodb/01_mongodb_ingest.py           MongoDB collections -> bronze_customers, bronze_products
02_silver/
  rules.py                        shared helpers: typing, Bronze readers, rule builders, publish()
  batch/silver_batch.py           calendar, regions, stores, promotions, transactions, returns
  batch/silver_mongo.py           customers, products
  streaming/silver_kafka.py       online_orders, inventory_events
  quality/dq_metrics.py           logging.dq_metrics: records checked / failed per rule
03_gold/
  model.py                        the dimensional model (keys, SCD2 dimensions, facts, aggregates) as plain DataFrame functions, shared with the unit tests
  gold_config.py                  Silver and Gold table names, table properties and comments
  batch/gold_dimensions.py        dim_date plus the five dimensions (materialized views over the Silver SCD2 tables)
  batch/gold_facts.py             fact_sales, fact_returns
  batch/gold_aggregates.py        agg_* business tables, metric_definitions
  realtime/gold_realtime.py       fact_online_orders and fact_inventory_events (streaming), agg_orders_per_minute, agg_payment_mix_minute
  01_gold_governance.py           region filter, masks, tags, secure views gold.v_*, grants
  02_gold_tests.py                Gold validation -> logging.gold_test_results
  persona_tests.sql               queries to run as each persona (evidence)
tests/unit/                       pytest unit tests (Silver rules, Gold model), run locally and in CI
tests/run_real.py                 end-to-end test on the open-source pipeline engine (see Testing)
.github/workflows/ci.yml          unit tests on every pull request
requirements-dev.txt              pytest and pyspark for the unit tests

The notebooks are Databricks source files (`.py` with `# Databricks notebook source`), so they open as notebooks in a Databricks Git folder.

## Prerequisites

| What | Details |
|---|---|
| Unity Catalog catalog | default `capstone_db_ws` (one per environment) |
| ADLS Gen2 storage account | containers `landing`, `reference` |
| Key Vault backed secret scope | default name `keyvault` |
| MongoDB Atlas | database `maven_db`, collections `customers` and `products` |
| Confluent Cloud | topics `online_orders` and `store_inventory_events` |

The secret scope must contain all of these secrets. `01_create_schemas` checks for them and stops if one is missing.

| Secret | Used for |
|---|---|
| `access-key` | ADLS account key, set only on the Spark session |
| `Mongo-host`, `Mongo-user`, `Mongo-password` | MongoDB Atlas (`mongodb+srv`, TLS) |
| `confluent-bootstrap`, `confluent-api-key`, `confluent-api-secret` | Confluent Kafka (SASL_SSL) |

No credentials are stored in this repository.

## Job parameters

Every notebook runs `00_config`, which reads these widgets:

| Parameter | Default | Meaning |
|---|---|---|
| `catalog` | `capstone_db_ws` | target catalog |
| `secret_scope` | `keyvault` | Key Vault backed scope |
| `storage_account` | *(required)* | ADLS account name |
| `landing_container` | `landing` | CSV landing folders |
| `reference_container` | `reference` | `master_ids.json` and the Mongo source files |

## Schemas

Created by `01_create_schemas`:

| Schema | Contents |
|---|---|
| `bronze` | raw data from all sources, plus ingestion metadata |
| `silver` | cleaned, typed and deduplicated data |
| `gold` | business-ready facts, dimensions and KPIs |
| `quarantine` | rows rejected by Silver rules, one table per Silver table (engineers only) |
| `logging` | `bronze_ingestion_log`, `kafka_health`, `kafka_answer_key`, `dq_metrics`, `gold_test_results` |

## Synthetic data

`maven_market_synthetic_data.zip` contains `synth_out/`, built from the original Maven Market CSVs with seed 42:

| Folder | Contents | Upload to |
|---|---|---|
| `batch/transactions`, `batch/returns` | 24 monthly files, 1997-01 to 1998-12 | `landing/transactions/`, `landing/returns/` |
| `batch/reference` | Calendar, Stores, Regions, Promotions | `landing/calendar/`, `landing/stores/`, `landing/regions/`, `landing/promotions/` |
| `batch/reference_changes` | defect rows for the reference tables (send as a later batch) | the same landing folders, after the first load |
| `batch/special` | file whose `quantity` column is renamed `qty` (schema drift test) | `landing/transactions/` |
| `mongo` | `customers_*.ndjson`, `products_*.ndjson` for stages `initial`, `changes_1`, `changes_2`, `defects` | `reference/` |
| `kafka/master_ids.json` | real customer, product and store IDs for the Kafka generator | `reference/` |
| `answer_key` | every planted defect (file, row, code, expected action) | not ingested; use it to verify quality results |

What the data contains:
- The calendar covers 1997-01-01 to 2026-12-31, so live Kafka events still join to it.
- July 1998 is an incident month, with a volume spike and about 8% bad rows (about 1% in other months).
- A `channel` column appears from September 1998, to test schema evolution.

## Run order

1. **Setup:** run `00_setup/01_create_schemas`.
2. **CSV:** upload the batch files to `landing/<dataset>/`, then run `01_bronze/csv_adls/01_csv_autoloader_ingest`.
3. **MongoDB:** for each stage, in the order `initial`, `changes_1`, `changes_2`, `defects`:
   1. Run `01_bronze/mongodb/00_mongo_source_loader` with that `stage`.
   2. Run `01_bronze/mongodb/01_mongodb_ingest`.

   Running the ingest after every stage keeps every document version in Bronze. To reload from scratch, run the `initial` stage with `reset = yes`.
4. **Kafka:**
   1. Run `01_bronze/kafka/01_kafka_event_generator` (parameters `duration_sec`, `orders_per_sec`).
   2. Run `01_bronze/kafka/02_kafka_bronze_ingest`. It can be scheduled every few minutes.
5. **Silver:** run the Silver pipeline (see below).
6. **Gold:** run the `gold_batch` pipeline, then the `gold_realtime` pipeline (it joins to the dimensions of `gold_batch`).
7. **Governance and tests:** run `03_gold/01_gold_governance`, then `03_gold/02_gold_tests`.

Each ingestion notebook is idempotent: a rerun adds 0 rows.

## Bronze

All Bronze tables are append only. Values are kept as strings, and the raw data is never cleaned here.

| Source | Table | How it loads | Metadata columns |
|---|---|---|---|
| CSV (ADLS) | `bronze_transactions`, `bronze_returns`, `bronze_calendar`, `bronze_stores`, `bronze_regions`, `bronze_promotions` | Auto Loader, `availableNow` | `_ingested_at`, `_source_file`, `_source_system`, `_batch_id`, `_rescued_data` |
| MongoDB | `bronze_customers`, `bronze_products` | full read, append of new versions only | `_ingested_at`, `_source_system`, `_batch_id` |
| Kafka | `bronze_online_orders`, `bronze_store_inventory_events` | Structured Streaming, `availableNow` | `_raw_payload`, `_kafka_key`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_ingested_at`, `_source_system`, `_batch_id` |

**CSV ingest:**
- The Auto Loader checkpoint remembers which files are already loaded. All checkpoints (CSV and Kafka) live in the managed Volume `bronze.checkpoints` (`/Volumes/<catalog>/bronze/checkpoints`), created by `01_create_schemas`.
- New columns are added to the table (`addNewColumns`). A new column stops the stream once on purpose, and the notebook retries up to 5 times.
- Values that do not fit the schema go to `_rescued_data`.

**MongoDB ingest:**
- Each document version is identified by a SHA-256 hash of its business fields. Only unseen versions are appended, so old versions stay (the input for SCD2 in Silver).

**Kafka ingest:**
- Messages are stored exactly as they arrived. Malformed JSON is kept, not dropped.
- `failOnDataLoss` is on, so expired offsets fail the run instead of being skipped silently.
- Stream health of each run (throughput, lag, last event time, seconds since it, quarantined events) goes to `logging.kafka_health`.

**Logging:** every run writes one row per dataset to `logging.bronze_ingestion_log`, with rows before, after and added, the status and any error message.

**Event generator:**
- The generator plants defects at the Data Dictionary rates: malformed JSON, missing IDs, bad quantities, unknown foreign keys, amount mismatches, unknown payment methods and event types, bad or late timestamps, orphan cancellations, out-of-order events and 2% duplicates.
- The label of each message is written only to `logging.kafka_answer_key`; it is never sent to Kafka.
