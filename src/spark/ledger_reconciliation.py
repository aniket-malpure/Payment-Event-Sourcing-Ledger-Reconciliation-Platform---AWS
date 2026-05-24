"""
ledger_reconciliation.py
--------------------------
Daily batch Spark job that runs double-entry bookkeeping validation across
all ledger entries produced by the streaming pipeline.

Reconciliation invariant (per transaction_id):
    SUM of all DEBIT entries == SUM of all CREDIT entries

Any transaction that violates this invariant is flagged as UNBALANCED and
written to an exception report table in Redshift for manual review.

Deployed as an AWS Glue Batch ETL job, triggered daily via AWS Step Functions.
"""

import sys
from datetime import datetime, timedelta, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "S3_LEDGER_BUCKET",
    "S3_OUTPUT_BUCKET",
    "REDSHIFT_URL",
    "REDSHIFT_TMP_DIR",
    "REDSHIFT_IAM_ROLE",
    "RECONCILIATION_DATE",      # YYYY-MM-DD or 'yesterday'
    "ENVIRONMENT",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.shuffle.partitions", "400")

# Resolve reconciliation date
if args["RECONCILIATION_DATE"] == "yesterday":
    RECON_DATE = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
else:
    RECON_DATE = args["RECONCILIATION_DATE"]

S3_LEDGER_PATH = f"s3://{args['S3_LEDGER_BUCKET']}/transformed/ledger-entries/event_date={RECON_DATE}/"
S3_EXCEPTION_PATH = f"s3://{args['S3_OUTPUT_BUCKET']}/reconciliation/exceptions/recon_date={RECON_DATE}/"
S3_SUMMARY_PATH = f"s3://{args['S3_OUTPUT_BUCKET']}/reconciliation/summary/recon_date={RECON_DATE}/"


# ---------------------------------------------------------------------------
# Load ledger entries for the target date
# ---------------------------------------------------------------------------

def load_ledger_entries() -> DataFrame:
    """Load all ledger entries for the reconciliation date from S3."""
    return (
        spark.read
        .format("parquet")
        .load(S3_LEDGER_PATH)
    )


# ---------------------------------------------------------------------------
# Core double-entry validation
# ---------------------------------------------------------------------------

def validate_double_entry(ledger_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Aggregate ledger entries by transaction_id and compare DEBIT vs CREDIT sums.

    Returns:
        balanced_df   - transactions where debits == credits
        unbalanced_df - transactions where debits != credits (reconciliation exception)
    """
    # Pivot DEBIT and CREDIT sums per transaction
    pivot_df = (
        ledger_df
        .groupBy("transaction_id", "currency_code")
        .pivot("entry_type", ["DEBIT", "CREDIT"])
        .agg(F.sum("amount_cents").alias("sum_cents"))
        .withColumnRenamed("DEBIT", "total_debit_cents")
        .withColumnRenamed("CREDIT", "total_credit_cents")
    )

    # Fill nulls (in case a transaction has only one side — always an error)
    pivot_df = (
        pivot_df
        .fillna({"total_debit_cents": 0, "total_credit_cents": 0})
        .withColumn(
            "imbalance_cents",
            F.col("total_debit_cents") - F.col("total_credit_cents")
        )
        .withColumn(
            "is_balanced",
            F.col("imbalance_cents") == 0
        )
        .withColumn("reconciliation_date", F.lit(RECON_DATE))
        .withColumn("validated_at_ms",
                    F.lit(int(datetime.now(timezone.utc).timestamp() * 1000)))
    )

    balanced_df = pivot_df.filter(F.col("is_balanced"))
    unbalanced_df = pivot_df.filter(~F.col("is_balanced"))

    return balanced_df, unbalanced_df


# ---------------------------------------------------------------------------
# Mark reconciled entries
# ---------------------------------------------------------------------------

def mark_reconciled(ledger_df: DataFrame, balanced_df: DataFrame) -> DataFrame:
    """
    Join balanced transaction IDs back to ledger entries and set is_reconciled = True.
    Uses a broadcast join since balanced_df is a small summary table.
    """
    batch_id = f"RECON-{RECON_DATE}"
    balanced_ids = balanced_df.select("transaction_id").distinct()

    return (
        ledger_df
        .join(F.broadcast(balanced_ids), on="transaction_id", how="left")
        .withColumn(
            "is_reconciled",
            F.when(balanced_ids["transaction_id"].isNotNull(), True).otherwise(False)
        )
        .withColumn(
            "reconciliation_batch_id",
            F.when(F.col("is_reconciled"), F.lit(batch_id)).otherwise(F.lit(None))
        )
        .drop(balanced_ids["transaction_id"])
    )


# ---------------------------------------------------------------------------
# Running balance computation (per account)
# ---------------------------------------------------------------------------

def compute_running_balances(ledger_df: DataFrame) -> DataFrame:
    """
    Compute running balance per account_id ordered by entry_timestamp_ms.
    CREDIT adds to balance; DEBIT subtracts from balance.
    """
    signed_amount = F.when(
        F.col("entry_type") == "CREDIT", F.col("amount_cents")
    ).otherwise(-F.col("amount_cents"))

    window = (
        Window
        .partitionBy("account_id")
        .orderBy("entry_timestamp_ms")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    return ledger_df.withColumn(
        "balance_after_cents",
        F.sum(signed_amount).over(window)
    )


# ---------------------------------------------------------------------------
# Merchant funding aggregation
# ---------------------------------------------------------------------------

def compute_merchant_funding_summary(ledger_df: DataFrame) -> DataFrame:
    """
    Aggregate net merchant payables from reconciled CREDIT entries on MERCHANT_PAYABLE accounts.
    Only processes reconciled entries to ensure balance integrity.
    """
    return (
        ledger_df
        .filter(F.col("account_type") == "MERCHANT_PAYABLE")
        .filter(F.col("entry_type") == "CREDIT")
        .filter(F.col("is_reconciled"))
        .groupBy("merchant_id", "currency_code")
        .agg(
            F.sum("amount_cents").alias("net_funding_cents"),
            F.count("entry_id").alias("transaction_count"),
            F.min("effective_date").alias("period_start"),
            F.max("effective_date").alias("period_end"),
        )
        .withColumn("reconciliation_date", F.lit(RECON_DATE))
        .withColumn("settlement_date",
                    F.date_add(F.lit(RECON_DATE), 1).cast("string"))  # T+1 settlement
        .withColumn("funding_status", F.lit("PENDING"))
        .withColumn("created_at_ms",
                    F.lit(int(datetime.now(timezone.utc).timestamp() * 1000)))
    )


# ---------------------------------------------------------------------------
# Reconciliation summary report
# ---------------------------------------------------------------------------

def compute_reconciliation_summary(
        balanced_df: DataFrame,
        unbalanced_df: DataFrame,
        ledger_df: DataFrame
) -> DataFrame:
    """Build a one-row summary record for this reconciliation run."""
    total_txns = balanced_df.count() + unbalanced_df.count()
    balanced_count = balanced_df.count()
    unbalanced_count = unbalanced_df.count()
    accuracy_pct = round((balanced_count / total_txns * 100) if total_txns > 0 else 0, 4)
    total_debit = ledger_df.filter(F.col("entry_type") == "DEBIT") \
        .agg(F.sum("amount_cents")).collect()[0][0] or 0
    total_credit = ledger_df.filter(F.col("entry_type") == "CREDIT") \
        .agg(F.sum("amount_cents")).collect()[0][0] or 0

    summary_data = [{
        "reconciliation_date": RECON_DATE,
        "total_transactions": total_txns,
        "balanced_transactions": balanced_count,
        "unbalanced_transactions": unbalanced_count,
        "balance_accuracy_pct": accuracy_pct,
        "total_debit_cents": total_debit,
        "total_credit_cents": total_credit,
        "net_imbalance_cents": total_debit - total_credit,
        "run_timestamp_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
        "environment": args["ENVIRONMENT"],
    }]
    return spark.createDataFrame(summary_data)


# ---------------------------------------------------------------------------
# Redshift writers (via Glue DynamicFrame)
# ---------------------------------------------------------------------------

def write_to_redshift(df: DataFrame, table_name: str):
    """Write a Spark DataFrame to Redshift via Glue's JDBC connector."""
    from awsglue.dynamicframe import DynamicFrame
    dyf = DynamicFrame.fromDF(df, glueContext, table_name)
    glueContext.write_dynamic_frame.from_jdbc_conf(
        frame=dyf,
        catalog_connection="redshift-payment-platform",
        connection_options={
            "dbtable": f"payment_ledger.{table_name}",
            "database": "payment_platform",
            "preactions": f"DELETE FROM payment_ledger.{table_name} "
                          f"WHERE reconciliation_date = '{RECON_DATE}'",
        },
        redshift_tmp_dir=args["REDSHIFT_TMP_DIR"],
        transformation_ctx=f"write_{table_name}"
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    print(f"[Reconciliation] Starting for date: {RECON_DATE}")

    # 1. Load ledger entries
    ledger_df = load_ledger_entries()
    total_entries = ledger_df.count()
    print(f"[Reconciliation] Loaded {total_entries:,} ledger entries")

    # 2. Double-entry validation
    balanced_df, unbalanced_df = validate_double_entry(ledger_df)
    balanced_count = balanced_df.count()
    unbalanced_count = unbalanced_df.count()
    print(f"[Reconciliation] Balanced: {balanced_count:,} | Unbalanced: {unbalanced_count:,}")

    # 3. Mark reconciled entries and compute running balances
    reconciled_df = mark_reconciled(ledger_df, balanced_df)
    reconciled_with_balance = compute_running_balances(reconciled_df)

    # 4. Merchant funding aggregation
    funding_df = compute_merchant_funding_summary(reconciled_with_balance)

    # 5. Summary report
    summary_df = compute_reconciliation_summary(balanced_df, unbalanced_df, ledger_df)

    # 6. Write exceptions to S3 for auditing
    if unbalanced_count > 0:
        unbalanced_df.write.mode("overwrite").parquet(S3_EXCEPTION_PATH)
        print(f"[Reconciliation] WARNING: {unbalanced_count:,} unbalanced transactions "
              f"written to {S3_EXCEPTION_PATH}")

    # 7. Write summary to S3
    summary_df.write.mode("overwrite").json(S3_SUMMARY_PATH)

    # 8. Write reconciled ledger + funding to Redshift
    write_to_redshift(reconciled_with_balance, "reconciled_ledger_entries")
    write_to_redshift(funding_df, "merchant_funding_daily")
    write_to_redshift(summary_df, "reconciliation_summary")
    write_to_redshift(unbalanced_df, "reconciliation_exceptions")

    print(f"[Reconciliation] Complete | accuracy={balanced_count / (total_entries or 1) * 200:.2f}%")
    job.commit()


if __name__ == "__main__":
    main()
