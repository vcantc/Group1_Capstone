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
  batch/silver_batch.py           pipeline silver_batch: calendar, regions, stores, customers, products, promotions, transactions, returns
  streaming/silver_kafka.py       pipeline silver_streaming: online_orders, inventory_events
  quality/dq_metrics.py           job notebook: creates the view logging.dq_metrics (records checked / failed per rule)
03_gold/
  batch/gold_batch.py             pipeline gold_batch: the six dimensions, fact_sales, fact_returns, agg_* business tables, metric_definitions
  realtime/gold_realtime.py       fact_online_orders and fact_inventory_events (streaming), agg_orders_per_minute, agg_payment_mix_minute
  03_gold_views.py                job notebook: gold.region_access and the secure views gold.v_* (row filter, masks, grants)
  01_gold_governance.py           earlier function-based version of the secure views; superseded by 03_gold_views.py
  02_gold_tests.py                Gold validation -> logging.gold_test_results
  persona_tests.sql               queries to run as each persona (evidence)
  dashboards/                     the AI/BI dashboard (Maven - Sales & Profit.lvdash.json); it reads only gold.v_* views and a few Gold tables
tests/unit/                       pytest contract tests (notebooks compile, dashboard columns exist in Gold), run locally and in CI
tests/run_real.py                 end-to-end test on the open-source pipeline engine (see Testing)
.github/workflows/ci.yml          unit tests, bundle validate on pull requests, bundle deploy on main
databricks.yml                    Databricks Asset Bundle: variables and targets
resources/                        pipelines.yml of the bundle; later/ holds silver_pipelines.yml and jobs.yml, not deployed yet
requirements-dev.txt              pytest for the unit tests
```

The notebooks are Databricks source files (`.py` with `# Databricks notebook source`), so they open as notebooks in a Databricks Git folder.

## Prerequisites

| What | Details |
|---|---|
| Unity Catalog catalog | default `capstone_db_ws` in the notebooks; the deployed workspace and the bundle's `prod` target use `capstone_ws` (one per environment) |
| ADLS Gen2 storage account | container `landing` (reference files are in the Volume `bronze.reference`) |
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

`maven_market_synthetic_data.zip` contains `synth_out/`, built from the original Maven Market CSVs with seed 42. The original data ends in 1998, so the batch files are re-sampled to cover every month from 1997-01 to 2026-09 with no gap (the live Kafka events are dated 2026):

| Folder | Contents | Upload to |
|---|---|---|
| `batch/transactions`, `batch/returns` | 357 monthly files each, 1997-01 to 2026-09, about 500 to 600 sales rows per month (about 194,000 transaction rows and 7,900 return rows in total) | `landing/transactions/`, `landing/returns/` |
| `batch/reference` | Calendar, Stores, Regions, Promotions | `landing/calendar/`, `landing/stores/`, `landing/regions/`, `landing/promotions/` |
| `batch/reference_changes` | defect rows for the reference tables (send as a later batch) | the same landing folders, after the first load |
| `batch/special` | file whose `quantity` column is renamed `qty` (schema drift test) | `landing/transactions/` |
| `mongo` | `customers_*.ndjson`, `products_*.ndjson` for stages `initial`, `changes_1`, `changes_2`, `defects` | Volume `/Volumes/<catalog>/bronze/reference/` |
| `kafka/master_ids.json` | real customer, product and store IDs for the Kafka generator | Volume `/Volumes/<catalog>/bronze/reference/` |
| `answer_key` | every planted defect (file, row, code, expected action) | not ingested; use it to verify quality results |

What the data contains:
- Every transaction row is a re-dated copy of a clean row of the original data, so all customer, product and store IDs are real. Reference tables, Mongo files and Kafka IDs are the full original size, not sampled.
- Returns are generated from the sales of the same month, so the "return has a matching sale" checks stay meaningful.
- Volume follows a mild seasonal pattern (low in winter, peak in December), so the dashboard trends are not flat.
- The calendar covers 1997-01-01 to 2026-12-31, so live Kafka events still join to it. Batch data stops at 2026-09 because Silver rejects dates in the future.
- About 1% of the rows per month carry planted defects, and every defect type appears at least a few times a year. July 1998 is the incident month with about 8% bad rows.
- Three Mongo customers who moved are included in every 1997 and 1998 month, so the SCD2 demonstration has sales to join.
- A `channel` column appears from September 1998, to test schema evolution.
- The answer key is rebuilt for these files.

## Run order

1. **Setup:** run `00_setup/01_create_schemas`, then upload `master_ids.json` and the Mongo `.ndjson` files to `/Volumes/<catalog>/bronze/reference/`.
2. **CSV:** upload the batch files to `landing/<dataset>/`, then run `01_bronze/csv_adls/01_csv_autoloader_ingest`.
3. **MongoDB:** for each stage, in the order `initial`, `changes_1`, `changes_2`, `defects`:
   1. Run `01_bronze/mongodb/00_mongo_source_loader` with that `stage`.
   2. Run `01_bronze/mongodb/01_mongodb_ingest`.

   Running the ingest after every stage keeps every document version in Bronze. To reload from scratch, run the `initial` stage with `reset = yes`.
4. **Kafka:**
   1. Run `01_bronze/kafka/01_kafka_event_generator` (parameters `duration_sec`, `orders_per_sec`).
   2. Run `01_bronze/kafka/02_kafka_bronze_ingest`. It can be scheduled every few minutes.
5. **Silver:** run the `silver_batch` pipeline, then `silver_streaming`, then the `02_silver/quality/dq_metrics` notebook (see below).
6. **Gold:** run the `gold_batch` pipeline, then the `gold_realtime` pipeline (it joins to the dimensions of `gold_batch`).
7. **Secure views and tests:** run `03_gold/03_gold_views` (as a Data Engineer or Admin), then `03_gold/02_gold_tests`. Run `03_gold_views` again after `gold_realtime` has produced its tables, because it skips a view whose Gold table does not exist yet.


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

## Silver

Two Lakeflow Declarative Pipelines run Silver: `silver_batch` (CSV and MongoDB tables) and `silver_streaming` (Kafka events, which needs `silver_batch` first). Silver does four things only: quality checks, quarantine, cleaning/typing and removal of exact duplicates. The five dimension datasets (customers, products, stores, regions, promotions) are also kept as SCD Type 2 history here, with the built-in AUTO CDC flow. Joins between tables belong to Gold.

### Pipeline settings

| Setting | Value |
|---|---|
| Setting | `silver_batch` | `silver_streaming` |
|---|---|---|
| Root folder | `02_silver` | `02_silver` |
| Source file | `batch/silver_batch.py` | `streaming/silver_kafka.py` |
| Default catalog / schema | your catalog / `silver` | your catalog / `silver` |
| Configuration | `source_catalog = <catalog that holds the bronze schema>` (required, no default) | same |

### How a table is built

Every table is built in the same four steps, written out in the notebook (no shared helper module):

| Step | Object | What it does |
|---|---|---|
| 1 | `<table>_typed` (view) | reads Bronze, types every column, checks the foreign keys and lists the rules each row breaks |
| 2 | `<table>_checked` (temporary table) | built-in expectations: **drop** rows that break a quarantine rule, **count** rows that break a warn rule |
| 3 | `silver.<table>` | the rows that passed (`dq_flags` lists the warn rules they broke) |
| 4 | `quarantine.<table>` | the dropped rows: `dataset`, `reasons`, `raw_record`, `source_file`, `ingestion_ts` |

For the five dimension datasets, step 3 is the target of `create_auto_cdc_flow(stored_as_scd_type=2)`: one row per version with `__START_AT` and `__END_AT` (NULL while current). Customers and products are sequenced by `last_modified`, the CSV dimensions by `ingestion_ts`.

A rule is a name and a SQL condition that is TRUE for a good row. A missing value passes every rule except its own completeness rule. The rule name starts with its quality dimension: `completeness_`, `validity_`, `accuracy_`, `consistency_` or `referential_integrity_`.

| Action | Effect |
|---|---|
| **quarantine** | the row goes to `quarantine.<table>` with the broken rule names in `reasons` |
| **warn** | the row stays in `silver.<table>`; the rule names are listed in `dq_flags` |
| **fail** | the update stops. Used once: Bronze must provide `_ingested_at` for transactions |

Referential integrity is checked against the Silver reference tables. Exact duplicates are the only rows removed silently: CSV rows equal on their raw columns, Kafka events by `event_id` within a 1 hour watermark.

Typing is safe: a value that cannot be converted becomes NULL and a rule catches it. Nothing raises an error on bad data.

### Data quality summary: `logging.dq_metrics`

A view created by the `02_silver/quality/dq_metrics` notebook, which runs as a job task after both pipelines: one row per table and failed rule with `table_name, kpi, rule, action, records_checked, records_failed, failure_pct, run_ts`. Only rules that failed at least one row appear, and `uniqueness / exact_duplicate` compares Bronze rows with Silver plus quarantine.

### Tables

| Silver table | Grain | Source | Notable rules |
|---|---|---|---|
| `calendar` | one row per date | CSV | date must parse |
| `regions` | one row per `region_id` and load | CSV | sales region present (quarantine) and approved (warn) |
| `stores` | one row per `store_id` and load | CSV | region must exist; areas and dates consistent |
| `promotions` | one row per `promotion_id` and load | CSV | valid dates and discount; brand should exist (warn) |
| `transactions` | one row per sales line (`txn_id`) | CSV | dates, keys, positive quantity, foreign keys, rescued data rejected |
| `returns` | one row per return line (`return_id`) | CSV | foreign keys, positive quantity; reason normalised (unknown becomes `UNKNOWN`) |
| `customers` | every customer version | MongoDB | ID, children counts and country required; email, birthdate, member card checked. Contains PII |
| `products` | every product version | MongoDB | positive price; cost not above price (warn) |
| `online_orders` | one row per `event_id` | Kafka | valid JSON, IDs, event type, payment method, foreign keys; amount mismatch, orphan cancellation, late events are warnings |
| `inventory_events` | one row per `event_id` | Kafka | valid JSON, event type, foreign keys, non-zero quantity, sign matches type; late events are a warning |

### Streaming details (`silver_kafka.py`)

- The JSON payload is parsed in Silver. A malformed message is quarantined with its original text.
- The watermark uses the event time capped at the Kafka arrival time, so one event stamped in the future cannot move it ahead.
- Messages without an `event_id` are keyed by Kafka partition and offset, so they are never merged with each other.
- An event is **late** when it reaches Kafka more than 15 minutes after its event time.

## Verifying data quality

Compare what Silver rejected or flagged with the planted defects:
- **Batch and Mongo:** `synth_out/answer_key/injected_defects.csv`
- **Kafka:** `logging.kafka_answer_key`

Rejected rows are in `quarantine.<table>` (`reasons`), warnings in `silver.<table>.dq_flags`, counts per rule in `logging.dq_metrics`.

## Gold

A star schema built by two Lakeflow Declarative Pipelines. Gold reads only `silver.*`. Each pipeline is one self-contained notebook. Every Gold table is a materialized view except `fact_online_orders` and `fact_inventory_events`, which are streaming tables fed by Kafka.

### Pipeline settings

| Setting | `gold_batch` | `gold_realtime` |
|---|---|---|
| Root folder | `03_gold` | `03_gold` |
| Source folder | `batch/` | `realtime/` |
| Default catalog / schema | your catalog / `gold` | your catalog / `gold` |
| Configuration | `source_catalog` (required) | `source_catalog` (required) |
| Trigger | after the Silver pipeline | every few minutes, or continuous for the demo |

### Model

- **Keys:** every surrogate key is `xxhash64` of the business key (dimensions: key plus version start), so a rebuild gives the same keys. There are no `UNKNOWN` rows: Silver already quarantines rows with a missing or unknown key, so a NULL key in Gold means a lost join and `02_gold_tests` fails on it.
- **SCD Type 2 on customer, product, store, region and promotion.** The history is built in Silver (AUTO CDC). Each `dim_<name>` is a materialized view over that Silver table that adds the surrogate key, `effective_from`, `effective_to` (end exclusive) and `is_current`. Late or out-of-order changes are placed by the Silver sequence column.
- **`dim_date`** is a plain materialized view over `silver.calendar`.
- **Facts report against the right history.** A fact joins each dimension version valid on its event date (`as_of`). A key's first version is valid from `1900-01-01` (initial-load convention), so facts older than the first recorded change use it. A store's region is the one valid on the same date.
- **`fact_sales`:** one row per product line sold, from a store receipt or an online order event. Price and cost are the product version valid on the sale date. A store line gets the matching promotion with the highest `discount_pct` (brand, date range, region or all regions). An `ORDER_CANCELLED` line has a negative quantity, so it reduces every total.
- **Other facts:** `fact_returns` (materialized view); `fact_online_orders` and `fact_inventory_events` (streaming tables in `gold_realtime`, joined to the dimensions as of each event date).
- **Business tables:** the `agg_*` materialized views (revenue by region, profit by category, returns % by month, customers, real-time minute tables) and `metric_definitions`, one definition per KPI. Ratios are fractions (0.25 = 25%).

### Governance

`03_gold_views` applies the policies through one dynamic secure view `gold.v_*` per Gold table, because the pipelines own the Gold tables and a pipeline table cannot take a per-viewer filter. The views are plain views, not pipeline tables: they re-run their filter for whoever queries them. **Dashboards and persona tests read only these views.** Run it as a Data Engineer or Admin, because the views run with the rights of their owner.

| Rule | Who | Result |
|---|---|---|
| Personal data (PII) | `Data Engineers`, `Admins` | clear values; everyone else sees `***MASKED***` (a masked date is empty) |
| Financial data (cost, profit, margin) | `Data Engineers`, `Admins`, `Executives`, `Regional Managers` | clear values; `Analysts` see an empty value |
| Region rows | `Data Engineers`, `Admins`, `Executives`, `Analysts` | every region |
| Region rows | anyone else (regional managers) | only the regions mapped to them, or to a group they belong to, in `gold.region_access` |
| Company-wide tables (no region column) | same as "every region" | a regional manager gets no rows, because a company total would reveal the other regions |

- **Region-mapping table:** `gold.region_access` has one row per principal (a user email or an account group) and the `sales_region` it may see. The region groups `north_west` and `central_west` are added on every run. The widgets `regional_manager` and `regional_manager_region` add one test user.
- **Business names:** the views use names like `Net Sales` and `Region`, and join the dimensions on the surrogate key, so a fact row keeps the dimension version valid on its date. A view has as many rows as its table before the region filter, and the notebook checks this.
- **Grants:** `Executives`, `Analysts` and `Regional Managers` get `USE CATALOG`, `USE SCHEMA` and `SELECT` on the views only, never on the Gold tables or `region_access`.
- **Not done yet:** governed tags (`PII`, `FINANCIAL`, `CONFIDENTIAL`, `INTERNAL`, `PUBLIC`) and native Unity Catalog row filters or column masks. The rules above are dynamic views, which the project allows as a fallback.
- `01_gold_governance` is the earlier version of this layer (SQL functions `region_filter`, `mask_pii`, `mask_financial`). It creates views with the same names, so do not run it after `03_gold_views`.

## Testing

| Level | What | How to run |
|---|---|---|
| Unit | Contract tests, no Spark needed: every notebook compiles, every Gold table and column the dashboard reads is produced by the notebooks, the bundle points at existing sources | `pip install -r requirements-dev.txt` then `python -m pytest tests/unit` |
| End to end | Bronze build, Silver and Gold on the open-source Spark Declarative Pipelines engine, with the answer-key comparison and Gold integrity checks | `tests/run_real.py` (needs a Spark Connect server; not part of the deployment) |
| Data | `02_gold_tests` notebook: keys, SCD2 integrity, row counts, unit bridge, measure identities, aggregate tie-out, defect leakage and freshness. Results in `logging.gold_test_results` | last task of the job |
| Security | `persona_tests.sql`, one run per persona | manual evidence |

The end-to-end run emulates AUTO CDC (not in the open-source engine) with a window function; the Unity Catalog parts (masks, row filters, grants) can only be proven in the workspace.

## CI/CD

The project is a Databricks Asset Bundle: the pipelines and jobs are defined in the repository and deployed from it, so nothing is created by hand in the workspace.

| File | Defines |
|---|---|
| `databricks.yml` | bundle name, the variables `catalog`, `secret_scope`, `storage_account`, and the `prod` target (catalog `capstone_ws`, deployed to `/Workspace/Shared/.bundle/maven_market_capstone/prod`) |
| `resources/pipelines.yml` | `gold_batch` and `gold_realtime`, the only resources deployed for now |
| `resources/later/` | `silver_pipelines.yml` and `jobs.yml` (`batch_ingest`, `streaming_ingest`), ready but not deployed; move a file up to `resources/` to include it |

`.github/workflows/ci.yml` has three jobs:
1. `test`: `pytest tests/unit` (Java 17, Python 3.11) on every pull request and push to `development` or `main`. No secrets.
2. `validate`: `databricks bundle validate -t prod` after the tests, on every pull request and push. Changes nothing in Databricks.
3. `deploy`: `databricks bundle deploy -t prod` on a push to `main` only. It updates the pipeline and job definitions and the notebook files; it never runs a job or starts a pipeline update.

`validate` and `deploy` need the repository secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` (the OAuth secret of a Databricks service principal).

### One-time setup before the first deploy

If `gold_batch` or `gold_realtime` already exist in the workspace, either delete them while they hold no tables, or bind them once (`databricks bundle deployment bind gold_batch <pipeline-id> -t prod`, the same for `gold_realtime`). Otherwise the first deploy creates duplicates that fight the old ones over the same tables. Deleting a pipeline also drops the tables it created.

The Gold pipelines read `silver.*`, so run them only after Silver exists.

## Known limitations

1. Day-grain SCD2: two versions on the same day collapse to the later one.
2. A store basket is a customer and day, because store transactions have no receipt id.
3. The first version of every key is valid from 1900-01-01.
4. A streaming Gold fact keeps the dimension version it joined at the time; a late dimension change is not restated.
5. Customer-attributed sales exclude rows with an unknown customer.
6. Rules that compare rows or tables (return before sale, return larger than sold, overlapping promotions, duplicate SKU) are not in Silver; they are reported as warnings by `02_gold_tests` (section E).
7. Exact-duplicate removal keeps state per distinct record (fine at this scale; Kafka uses a watermark).
8. `00_config` sets the ADLS account key on the Spark session. Serverless compute does not allow this setting (`CONFIG_NOT_AVAILABLE`), so the notebooks need classic compute until the landing container is reached through a Unity Catalog external location.


## Contributing

- Branch from `dev` (`feature/<topic>`) and open a pull request into `dev`; CI must pass.
- Keep notebooks as `.py` Databricks source files. Do not add an `.ipynb` with the same name as an existing notebook.
- Never commit secrets or connection strings.
