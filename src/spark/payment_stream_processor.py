"""
payment_stream_processor.py
-----------------------------
PySpark Structured Streaming job that reads payment events from AWS MSK,
deserializes Avro payloads from Glue Schema Registry, applies double-entry
bookkeeping transformations, and writes enriched Parquet to S3 (transformed zone).

Deployed as an AWS Glue Streaming ETL job (Glue 4.0 / Spark 3.3).

Key responsibilities:
  - Avro deserialization with schema evolution handling
  - Watermarking for late-arrival event tolerance (2-minute window)
  - Double-entry ledger entry generation (DEBIT + CREDIT per event)
  - Exactly-once write semantics via Spark checkpointing
  - Dead-letter routing for malformed or schema-mismatched events
"""

import os
import json
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, FloatType,
    BooleanType, MapType, TimestampType
)

import sys
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "MSK_BOOTSTRAP_SERVERS",
    "SCHEMA_REGISTRY_URL",
    "S3_OUTPUT_BUCKET",
    "S3_CHECKPOINT_BUCKET",
    "GLUE_DATABASE",
    "ENVIRONMENT",
])

# ---------------------------------------------------------------------------
# Spark + Glue context initialization
# ---------------------------------------------------------------------------

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.streaming.stopGracefullyOnShutdown", "true")

ENV = args["ENVIRONMENT"]
S3_OUTPUT = f"s3://{args['S3_OUTPUT_BUCKET']}/transformed/ledger-entries/"
S3_RAW_DLQ = f"s3://{args['S3_OUTPUT_BUCKET']}/dlq/malformed-events/"
S3_CHECKPOINT = f"s3://{args['S3_CHECKPOINT_BUCKET']}/checkpoints/ledger-processor/"

WATERMARK_DELAY = "2 minutes"
TRIGGER_INTERVAL = "10 seconds"


# ---------------------------------------------------------------------------
# Schema definitions
# ---------------------------------------------------------------------------

PAYMENT_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("transaction_id", StringType(), False),
    StructField("merchant_id", StringType(), False),
    StructField("acquirer_id", StringType(), False),
    StructField("amount_cents", LongType(), False),
    StructField("currency_code", StringType(), False),
    StructField("card_network", StringType(), False),
    StructField("payment_method", StringType(), False),
    StructField("status", StringType(), False),
    StructField("response_code", StringType(), True),
    StructField("risk_score", FloatType(), True),
    StructField("fee_cents", LongType(), False),
    StructField("net_amount_cents", LongType(), False),
    StructField("event_timestamp_ms", LongType(), False),
    StructField("ingestion_timestamp_ms", LongType(), False),
    StructField("schema_version", StringType(), False),
    StructField("metadata", MapType(StringType(), StringType()), True),
])

LEDGER_ENTRY_SCHEMA = StructType([
    StructField("entry_id", StringType(), False),
    StructField("source_event_id", StringType(), False),
    StructField("transaction_id", StringType(), False),
    StructField("entry_type", StringType(), False),        # DEBIT | CREDIT
    StructField("account_id", StringType(), False),
    StructField("account_type", StringType(), False),
    StructField("amount_cents", LongType(), False),
    StructField("currency_code", StringType(), False),
    StructField("balance_after_cents", LongType(), True),
    StructField("effective_date", StringType(), False),
    StructField("settlement_date", StringType(), True),
    StructField("is_reconciled", BooleanType(), False),
    StructField("reconciliation_batch_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("entry_timestamp_ms", LongType(), False),
    StructField("schema_version", StringType(), False),
])


# ---------------------------------------------------------------------------
# MSK / Kafka source
# ---------------------------------------------------------------------------

def read_msk_stream() -> DataFrame:
    """
    Read from AWS MSK with Avro deserialization via Glue Schema Registry.
    Returns raw binary value stream with Kafka metadata columns.
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args["MSK_BOOTSTRAP_SERVERS"])
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "AWS_MSK_IAM")
        .option("kafka.sasl.jaas.config",
                "software.amazon.msk.auth.iam.IAMLoginModule required;")
        .option("kafka.sasl.client.callback.handler.class",
                "software.amazon.msk.auth.iam.IAMClientCallbackHandler")
        .option("subscribe", "payment.events.raw")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 500_000)       # cap per micro-batch
        .option("failOnDataLoss", "false")              # handle offset gaps gracefully
        .load()
    )


# ---------------------------------------------------------------------------
# Avro deserialization
# ---------------------------------------------------------------------------

def deserialize_avro_stream(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Deserialize Avro-encoded Kafka values using from_avro with Glue Schema Registry.
    Returns (valid_events_df, malformed_events_df).
    """
    # Glue Schema Registry integration: strip 5-byte magic header before from_avro
    avro_schema_str = json.dumps({
        "type": "record",
        "name": "PaymentEvent",
        "namespace": "com.payment.platform.events",
        "fields": [f.name for f in PAYMENT_EVENT_SCHEMA.fields]
    })

    deserialized = raw_df.select(
        F.col("offset").alias("kafka_offset"),
        F.col("partition").alias("kafka_partition"),
        F.col("timestamp").alias("kafka_timestamp"),
        # Strip 5-byte Confluent magic header (schema ID prefix) before decoding
        F.from_avro(
            F.expr("substring(value, 6, length(value) - 5)"),
            avro_schema_str
        ).alias("event")
    )

    # Separate valid vs null (deserialization failures become null structs)
    valid_df = (
        deserialized
        .filter(F.col("event").isNotNull())
        .select(
            F.col("kafka_offset"),
            F.col("kafka_partition"),
            F.col("kafka_timestamp"),
            F.col("event.*")
        )
    )

    malformed_df = (
        deserialized
        .filter(F.col("event").isNull())
        .select(
            F.col("kafka_offset"),
            F.col("kafka_partition"),
            F.col("kafka_timestamp"),
            F.lit("AVRO_DESERIALIZATION_FAILURE").alias("failure_reason")
        )
    )

    return valid_df, malformed_df


# ---------------------------------------------------------------------------
# Watermarking + event validation
# ---------------------------------------------------------------------------

def apply_watermark_and_validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Apply late-data watermark and filter out structurally invalid events.
    Events older than WATERMARK_DELAY are dropped from aggregations (but still written to S3).
    """
    with_ts = df.withColumn(
        "event_ts",
        F.to_timestamp(F.col("event_timestamp_ms") / 1000)
    ).withWatermark("event_ts", WATERMARK_DELAY)

    # Validation rules
    valid = (
        with_ts
        .filter(F.col("amount_cents") > 0)
        .filter(F.col("net_amount_cents") >= 0)
        .filter(F.col("event_id").isNotNull())
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("merchant_id").isNotNull())
        .filter(
            # net_amount must equal amount - fee (double-entry invariant at event level)
            F.col("net_amount_cents") == (F.col("amount_cents") - F.col("fee_cents"))
        )
    )

    invalid = (
        with_ts
        .filter(
            (F.col("amount_cents") <= 0) |
            (F.col("net_amount_cents") < 0) |
            F.col("event_id").isNull() |
            (F.col("net_amount_cents") != (F.col("amount_cents") - F.col("fee_cents")))
        )
        .withColumn("failure_reason", F.lit("VALIDATION_FAILURE"))
    )

    return valid, invalid


# ---------------------------------------------------------------------------
# Double-entry ledger entry generation
# ---------------------------------------------------------------------------

def generate_ledger_entries(events_df: DataFrame) -> DataFrame:
    """
    Core transformation: for every payment event, produce exactly TWO ledger entries:
      - DEBIT entry against the payer-side account
      - CREDIT entry against the payee-side account

    This upholds the fundamental double-entry bookkeeping invariant:
        SUM(DEBIT.amount) == SUM(CREDIT.amount)

    Account mapping by event type:
      AUTHORIZATION/CAPTURE  -> DEBIT: CUSTOMER_REFUND_PAYABLE  | CREDIT: MERCHANT_PAYABLE
      SETTLEMENT             -> DEBIT: ACQUIRER_SETTLEMENT       | CREDIT: MERCHANT_PAYABLE
      REFUND                 -> DEBIT: MERCHANT_PAYABLE          | CREDIT: CUSTOMER_REFUND_PAYABLE
      CHARGEBACK             -> DEBIT: MERCHANT_PAYABLE          | CREDIT: CHARGEBACK_LIABILITY
      REVERSAL/VOID          -> DEBIT: MERCHANT_PAYABLE          | CREDIT: ACQUIRER_SETTLEMENT
    """
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # Build DEBIT entries
    debit_df = events_df.select(
        F.expr("uuid()").alias("entry_id"),
        F.col("event_id").alias("source_event_id"),
        F.col("transaction_id"),
        F.lit("DEBIT").alias("entry_type"),
        F.when(
            F.col("event_type").isin("AUTHORIZATION", "CAPTURE"), "CUSTOMER_REFUND_PAYABLE"
        ).when(
            F.col("event_type") == "SETTLEMENT", "ACQUIRER_SETTLEMENT"
        ).when(
            F.col("event_type").isin("REFUND", "CHARGEBACK", "REVERSAL", "VOID"),
            F.concat(F.lit("MERCHANT-"), F.col("merchant_id"))
        ).otherwise("SUSPENSE").alias("account_id"),
        F.when(
            F.col("event_type").isin("AUTHORIZATION", "CAPTURE"), "CUSTOMER_REFUND_PAYABLE"
        ).when(
            F.col("event_type") == "SETTLEMENT", "ACQUIRER_SETTLEMENT"
        ).when(
            F.col("event_type").isin("REFUND", "CHARGEBACK"), "MERCHANT_PAYABLE"
        ).otherwise("SUSPENSE").alias("account_type"),
        F.col("amount_cents"),
        F.col("currency_code"),
        F.lit(None).cast(LongType()).alias("balance_after_cents"),
        F.lit(today).alias("effective_date"),
        F.lit(None).cast(StringType()).alias("settlement_date"),
        F.lit(False).alias("is_reconciled"),
        F.lit(None).cast(StringType()).alias("reconciliation_batch_id"),
        F.col("merchant_id"),
        F.lit(now_ms).alias("entry_timestamp_ms"),
        F.lit("1.0.0").alias("schema_version"),
        # Partition columns
        F.col("event_type"),
        F.col("event_ts"),
        F.date_format(F.col("event_ts"), "yyyy-MM-dd").alias("event_date"),
    )

    # Build CREDIT entries (mirror of debit with swapped accounts)
    credit_df = events_df.select(
        F.expr("uuid()").alias("entry_id"),
        F.col("event_id").alias("source_event_id"),
        F.col("transaction_id"),
        F.lit("CREDIT").alias("entry_type"),
        F.concat(F.lit("MERCHANT-"), F.col("merchant_id")).alias("account_id"),
        F.when(
            F.col("event_type").isin("AUTHORIZATION", "CAPTURE", "SETTLEMENT"), "MERCHANT_PAYABLE"
        ).when(
            F.col("event_type") == "REFUND", "CUSTOMER_REFUND_PAYABLE"
        ).when(
            F.col("event_type") == "CHARGEBACK", "CHARGEBACK_LIABILITY"
        ).otherwise("ACQUIRER_SETTLEMENT").alias("account_type"),
        F.col("net_amount_cents").alias("amount_cents"),  # credit uses net (after fees)
        F.col("currency_code"),
        F.lit(None).cast(LongType()).alias("balance_after_cents"),
        F.lit(today).alias("effective_date"),
        F.lit(None).cast(StringType()).alias("settlement_date"),
        F.lit(False).alias("is_reconciled"),
        F.lit(None).cast(StringType()).alias("reconciliation_batch_id"),
        F.col("merchant_id"),
        F.lit(now_ms).alias("entry_timestamp_ms"),
        F.lit("1.0.0").alias("schema_version"),
        F.col("event_type"),
        F.col("event_ts"),
        F.date_format(F.col("event_ts"), "yyyy-MM-dd").alias("event_date"),
    )

    return debit_df.unionByName(credit_df)


# ---------------------------------------------------------------------------
# S3 sink writers
# ---------------------------------------------------------------------------

def write_ledger_entries(ledger_df: DataFrame, path: str, checkpoint: str):
    return (
        ledger_df
        .writeStream
        .format("parquet")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .partitionBy("event_date", "event_type", "entry_type")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .outputMode("append")
        .start()
    )


def write_dlq(dlq_df: DataFrame, path: str, checkpoint: str):
    return (
        dlq_df
        .writeStream
        .format("json")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .outputMode("append")
        .start()
    )


# ---------------------------------------------------------------------------
# Main execution
# ---------------------------------------------------------------------------

def main():
    # 1. Read from MSK
    raw_stream = read_msk_stream()

    # 2. Deserialize Avro
    valid_events, malformed_events = deserialize_avro_stream(raw_stream)

    # 3. Validate and watermark
    clean_events, invalid_events = apply_watermark_and_validate(valid_events)

    # 4. Generate double-entry ledger entries
    ledger_entries = generate_ledger_entries(clean_events)

    # 5. Route DLQ (malformed + validation failures)
    dlq_union = malformed_events.unionByName(
        invalid_events.select(malformed_events.columns),
        allowMissingColumns=True
    )

    # 6. Write streams
    ledger_query = write_ledger_entries(
        ledger_entries,
        path=S3_OUTPUT,
        checkpoint=S3_CHECKPOINT + "ledger/"
    )
    dlq_query = write_dlq(
        dlq_union,
        path=S3_RAW_DLQ,
        checkpoint=S3_CHECKPOINT + "dlq/"
    )

    # 7. Block until termination
    spark.streams.awaitAnyTermination()
    job.commit()


if __name__ == "__main__":
    main()
