# Group1_Capstone: Maven Market Lakehouse

An Azure Databricks lakehouse for the Maven Market retail dataset. Data arrives from three sources: CSV files on ADLS, MongoDB Atlas and Confluent Kafka. It lands raw in **Bronze**, then is typed, validated and deduplicated in **Silver**. Every rejected row goes to a quarantine table, along with the reason it was rejected.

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
  rules.py                        shared helpers: typing, Bronze readers, publish()
  batch/silver_batch.py           calendar, regions, stores, promotions, transactions, returns
  batch/silver_mongo.py           customers_changes, products
  streaming/silver_kafka.py       online_orders, inventory_events
03_gold/
  transforms.py                   every Gold transformation as a plain DataFrame function (shared with the unit tests)
  common.py                       Silver and Gold table names, table comments
  batch/gold_dimensions.py        dim_date, dim_region, dim_store, dim_product, dim_promotion, dim_customer (SCD2)
  batch/gold_facts.py             fact_sales, fact_returns, fact_inventory_events
  batch/gold_aggregates.py        agg_* business tables, metric_definitions
  streaming/gold_stream.py        fact_online_orders, agg_orders_per_minute, agg_payment_mix_minute
  01_gold_governance.py           region filter, masks, tags, secure views gold.v_*, grants
  02_gold_tests.py                Gold validation -> logging.gold_test_results
  dashboards/*.sql                one dataset per file, read by the dashboards and by the tests
  persona_tests.sql               queries to run as each persona (evidence)
tests/                            pytest unit tests for transforms.py on a hand-made fixture
maven_market_synthetic_data.zip   synthetic source data and the answer key of planted defects
```

The notebooks are Databricks source files (`.py` with `# Databricks notebook source`), so they open as notebooks in a Databricks Git folder.

## Prerequisites

| What | Details |
|---|---|
| Unity Catalog catalog | default `capstone_db_ws` (one per environment) |
| ADLS Gen2 storage account | containers `landing`, `checkpoints`, `reference` |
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
| `checkpoint_container` | `checkpoints` | streaming checkpoints and Auto Loader schemas |
| `reference_container` | `reference` | `master_ids.json` and the Mongo source files |

## Schemas

Created by `01_create_schemas`:

| Schema | Contents |
|---|---|
| `bronze` | raw data from all sources, plus ingestion metadata |
| `silver` | cleaned, typed and deduplicated data |
| `gold` | business-ready facts, dimensions and KPIs |
| `quarantine` | rows rejected by Silver rules, one table per Silver table (engineers only) |
| `logging` | `bronze_ingestion_log`, `kafka_ingest_runs`, `kafka_answer_key` |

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
6. **Gold:** run the `gold_batch` pipeline, then start `gold_stream` (it joins to the dimensions of `gold_batch`).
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
- The Auto Loader checkpoint remembers which files are already loaded.
- New columns are added to the table (`addNewColumns`). A new column stops the stream once on purpose, and the notebook retries up to 5 times.
- Values that do not fit the schema go to `_rescued_data`.

**MongoDB ingest:**
- Each document version is identified by a SHA-256 hash of its business fields. Only unseen versions are appended, so old versions stay (the input for SCD2 in Gold).

**Kafka ingest:**
- Messages are stored exactly as they arrived. Malformed JSON is kept, not dropped.
- `failOnDataLoss` is on, so expired offsets fail the run instead of being skipped silently.
- Throughput and lag for each run go to `logging.kafka_ingest_runs`.

**Logging:** every run writes one row per dataset to `logging.bronze_ingestion_log`, with rows before, after and added, the status and any error message.

**Event generator:**
- The generator plants defects at the Data Dictionary rates: malformed JSON, missing IDs, bad quantities, unknown foreign keys, amount mismatches, unknown payment methods and event types, bad or late timestamps, orphan cancellations, out-of-order events and 2% duplicates.
- The label of each message is written only to `logging.kafka_answer_key`; it is never sent to Kafka.

## Silver

One Lakeflow Declarative Pipeline (DLT) runs all of Silver.

### Pipeline settings

| Setting | Value |
|---|---|
| Root folder | `02_silver` |
| Source folders | `batch/` and `streaming/` |
| Default catalog / schema | your catalog / `silver` |
| Configuration | `source_catalog = <catalog that holds the bronze schema>` (required, no default) |

### How a table is built

`rules.publish()` registers four objects for each table:

```
{name}_stage      view: typed columns, helper flags, _fail_reasons, _dq_flags
{name}_checked    temporary table carrying the expectations (pipeline metrics come from here)
silver.{name}     clean rows, final columns
quarantine.{name} rejected rows: dataset, reasons, raw_record, source_file, ingestion_ts
```

A rule is a SQL condition that is TRUE for a good row. A NULL result counts as a failure. Each table lists its rules inline, in two groups. One more rule is added automatically:

| Rule type | Effect |
|---|---|
| **quarantine** | the row is dropped from `silver.<name>` and written to `quarantine.<name>` |
| **warn** | the row is kept and the rule name is added to the `dq_flags` column |
| **contract** (added automatically) | Bronze must provide `_ingested_at`; otherwise the update fails |

The same rule dictionary feeds both the pipeline expectations and the quarantine table, so the two can never disagree.

Typing is safe: a value that cannot be converted becomes NULL, and a rule catches it. Nothing raises an error on bad data.

### Tables

| Silver table | Grain | Source | Notable rules |
|---|---|---|---|
| `calendar` | one row per date | CSV | date must parse |
| `regions` | one row per `region_id` (latest) | CSV | sales region present and in the approved list |
| `stores` | one row per `store_id` (latest) | CSV | region must exist; area, dates and phone format checked |
| `promotions` | one row per `promotion_id` (latest) | CSV | valid dates and discount; brand must exist; overlap with an earlier promotion is flagged |
| `transactions` | one row per sales line (`txn_id`) | CSV | dates, keys, positive quantity, foreign keys, renamed-column file rejected, rescued data rejected |
| `returns` | one row per return line (`return_id`) | CSV | foreign keys; not returned before first sale; reason normalised (unknown becomes `UNKNOWN`) |
| `customers_changes` | one row per `customer_id` and `last_modified` | MongoDB | ID, children counts and country required; email, birthdate and member card checked. Contains PII |
| `products` | one row per `product_id` (latest version) | MongoDB | positive price; cost not above price; SKU shared by two products is flagged |
| `online_orders` | one row per `event_id` | Kafka (streaming) | valid JSON, IDs, event type, payment method, foreign keys; amount mismatch, orphan cancellation and late events are flagged |
| `inventory_events` | one row per `event_id` | Kafka (streaming) | valid JSON, event type, foreign keys, non-zero quantity, sign matches event type; late events are flagged |

Every clean table ends with `ingestion_ts` and `dq_flags`. `transactions` and `returns` also carry `source_file`.

### Streaming details (`silver_kafka.py`)

- The JSON payload is parsed in Silver. A malformed message gets `_is_valid_json = false` and is quarantined with its original text.
- Duplicates are removed by `event_id` within a 1 hour watermark.
- The watermark uses the event time capped at the Kafka arrival time, so a single event stamped in the future cannot move it ahead.
- Messages without an `event_id` are keyed by Kafka partition and offset, so they are never merged with each other.
- An event is **late** when it reaches Kafka more than 15 minutes after its event time.

## Verifying data quality

Compare what Silver rejected or flagged with the planted defects:
- **Batch and Mongo:** `synth_out/answer_key/injected_defects.csv`
- **Kafka:** `logging.kafka_answer_key`

Rejected rows are in `quarantine.<table>`, with the failed rule names in the `reasons` column. Warnings are in `silver.<table>.dq_flags`. Pass and fail counts per rule are in the pipeline event log.

## Gold

A star schema built by two Lakeflow Declarative Pipelines. Gold reads only `silver.*`. Every transformation lives in `03_gold/transforms.py`, so the pipelines and the unit tests run the same code.

### Pipeline settings

| Setting | `gold_batch` | `gold_stream` |
|---|---|---|
| Root folder | `03_gold` | `03_gold` |
| Source folder | `batch/` | `streaming/` |
| Default catalog / schema | your catalog / `gold` | your catalog / `gold` |
| Configuration | `source_catalog` (required), `customer_cdc_mode` (optional) | `source_catalog` (required) |
| Trigger | after the Silver pipeline | every few minutes, or continuous for the demo |

### Model

- **Keys:** every surrogate key is `xxhash64` of the business key, so a rebuild gives the same keys. Every dimension has an `UNKNOWN` row with key `-1`, so a fact never loses a row.
- **Dimensions:** `dim_date` (`date_key` yyyymmdd), `dim_region`, `dim_store`, `dim_product` (SCD1), `dim_promotion` and `dim_customer` (SCD2).
- **`dim_customer`:**
  - Each version has `effective_from`, `effective_to` (end exclusive) and `is_current`.
  - The first version is valid from `1900-01-01`, because source change dates are in 2026 and sales are 1997 to 1998.
  - Versions are ordered by `last_modified`, so a late change lands in the right place.
  - Two versions on the same day become one (the later).
- **`fact_sales`:** one row per product line sold, from either a store receipt or an online order event.
  - Store prices and costs are the current product values.
  - A store line gets the matching promotion with the highest `discount_pct`. A promotion matches on brand, date range, and region (or all regions).
  - An `ORDER_CANCELLED` line has a negative quantity, so it reduces every total.
- **Other facts:** `fact_returns`, `fact_online_orders` (streaming), `fact_inventory_events`.
- **Business tables:** the `agg_*` materialized views and `metric_definitions`, which holds one definition per KPI. Ratios are fractions (0.25 = 25%).

### Governance

`01_gold_governance` applies the policies through secure views `gold.v_*`, because the pipelines own the Gold tables. The views also give the columns business names for the dashboards.
- **Row filter:** `gold.region_filter`, driven by `gold.region_access`. The groups `data_engineers`, `executives`, `admins` and `analysts` map to `ALL`. Add a regional manager with the notebook parameters.
- **Masks:**
  - `gold.mask_pii` shows PII in clear only to data engineers and admins.
  - `gold.mask_financial` hides cost, profit and margin from analysts.
- **Tags:** the tag key `classification` takes the values `PII`, `FINANCIAL`, `INTERNAL` or `PUBLIC`.
- **Grants:** readers get `SELECT` on the views only.
- **Blockers:** anything the workspace refuses is listed at the end of the run, for the works / blocked note.

### Tests

- **`02_gold_tests`** covers keys and grain, SCD2, row counts, the unit bridge (into `logging.gold_reconciliation`), measure identities and aggregate tie-out. It also checks dashboard parity against independent queries on Silver, defect leakage and freshness.
  - Results go to `logging.gold_test_results`.
  - A failed `critical` test fails the task.
- **`pytest tests`** runs the known-answer fixture locally and in CI (`.github/workflows/gold-unit-tests.yml`). It needs Java 17 and `requirements-dev.txt`.
- **`persona_tests.sql`** holds the queries to run as each persona for evidence.

### Known limitations

1. Price and cost are current values, so historical margins use today's cost.
2. A store basket is a customer and day, because store transactions have no receipt id.
3. The first customer version is valid from 1900-01-01.
4. Customer-attributed sales exclude rows with an unknown customer.
5. `customer_cdc_mode = auto_cdc` uses the declarative AUTO CDC flow. It needs `silver.customers_changes` to be a streaming table. Today it is a materialized view, so the default mode builds SCD2 from the version rows.

## Contributing

- Branch from `dev` (`feature/<topic>`) and open a pull request into `dev`.
- Keep notebooks as `.py` Databricks source files. Do not add an `.ipynb` with the same name as an existing notebook, because Databricks would see two notebooks with one name.
- Never commit secrets or connection strings.
