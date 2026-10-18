# Databricks notebook source
# MAGIC %md
# MAGIC # 02_kafka_bronze_ingest: Confluent Kafka to Bronze
# MAGIC Reads the topics `online_orders` and `store_inventory_events` over SASL_SSL (TLS) and appends every message as it arrived: the raw text in `_raw_payload` plus Kafka key, topic, partition, offset and timestamp. Nothing is parsed or dropped, so malformed messages are kept; Silver parses, validates and removes duplicates.
# MAGIC `trigger(availableNow)` reads what is new and stops, so a job can run it every few minutes. The checkpoint (in ADLS) remembers the offsets.
# MAGIC Run metrics (throughput, lag) go to `logging.kafka_ingest_runs`.

# COMMAND ----------

# MAGIC %run ../../00_setup/00_config

# COMMAND ----------

import json
from pyspark.sql import functions as F

TOPICS = ["online_orders", "store_inventory_events"]   # the Bronze table is bronze_<topic>
METADATA = ("_raw_payload STRING, _kafka_key STRING, _kafka_topic STRING, _kafka_partition INT, _kafka_offset BIGINT, "
            "_kafka_timestamp TIMESTAMP, _ingested_at TIMESTAMP, _source_system STRING, _batch_id STRING")
RUNS_TABLE = f"{CATALOG}.{LOGGING}.kafka_ingest_runs"

jaas = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="{secret("confluent-api-key")}" password="{secret("confluent-api-secret")}";')
kafka_options = {
    "kafka.bootstrap.servers": secret("confluent-bootstrap"),
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": jaas,
    "startingOffsets": "earliest",      # first run only; afterwards the checkpoint decides
    "maxOffsetsPerTrigger": "10000",
    "failOnDataLoss": "true",           # fail loudly if offsets expired instead of skipping them silently
}

spark.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS_TABLE} (stream_name STRING, run_id STRING, started_at TIMESTAMP,
  finished_at TIMESTAMP, micro_batches INT, kafka_rows_read BIGINT, bronze_rows_added BIGINT, avg_rows_per_sec DOUBLE,
  offsets_behind_latest DOUBLE, bronze_total_rows BIGINT) COMMENT 'One row per Kafka to Bronze run: throughput and lag'""")


def ingest_topic(topic):
    table, run_id, started = bronze_table(topic), new_run_id(), datetime.now(timezone.utc)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({METADATA})")
    before = table_count(table)
    try:
        raw = spark.readStream.format("kafka").options(**kafka_options).option("subscribe", topic).load()
        query = (raw.select(F.col("value").cast("string").alias("_raw_payload"),
                            F.col("key").cast("string").alias("_kafka_key"),
                            F.col("topic").alias("_kafka_topic"),
                            F.col("partition").alias("_kafka_partition"),
                            F.col("offset").alias("_kafka_offset"),
                            F.col("timestamp").alias("_kafka_timestamp"),
                            F.current_timestamp().alias("_ingested_at"),
                            F.lit("KAFKA").alias("_source_system"),
                            F.lit(run_id).alias("_batch_id"))
                    .writeStream.format("delta")
                    .option("checkpointLocation", f"{CHECKPOINT}/kafka/{topic}")
                    .trigger(availableNow=True)
                    .toTable(table))
        query.awaitTermination()
    except Exception as e:
        log_ingestion("KAFKA", topic, table, run_id, started, before, table_count(table), "FAILED", str(e))
        raise
    # throughput and lag of this run
    progress = [json.loads(p.json) if hasattr(p, "json") else p for p in (query.recentProgress or [])]
    after = table_count(table)
    rates = [float(p["processedRowsPerSecond"]) for p in progress if p.get("numInputRows") and p.get("processedRowsPerSecond")]
    metrics = ((progress[-1].get("sources") or [{}])[0].get("metrics") or {}) if progress else {}
    lag = float(metrics["maxOffsetsBehindLatest"]) if "maxOffsetsBehindLatest" in metrics else None
    spark.createDataFrame([(topic, run_id, started, datetime.now(timezone.utc), len(progress),
                            sum(int(p.get("numInputRows") or 0) for p in progress), after - before,
                            round(sum(rates) / len(rates), 2) if rates else None, lag, after)],
                          "stream_name string, run_id string, started_at timestamp, finished_at timestamp, micro_batches int, "
                          "kafka_rows_read bigint, bronze_rows_added bigint, avg_rows_per_sec double, "
                          "offsets_behind_latest double, bronze_total_rows bigint").write.mode("append").saveAsTable(RUNS_TABLE)
    log_ingestion("KAFKA", topic, table, run_id, started, before, after, message=f"micro_batches={len(progress)}")
    print(f"{table}: {before} -> {after} (+{after - before}) | offsets behind latest: {lag}")


for topic in TOPICS:
    ingest_topic(topic)

# COMMAND ----------

document_table("online_orders", "Online order events from Kafka, payload parsed and raw message kept.", "one row per Kafka message", "KAFKA")
document_table("store_inventory_events", "Store inventory events from Kafka, payload parsed and raw message kept.", "one row per Kafka message", "KAFKA")
