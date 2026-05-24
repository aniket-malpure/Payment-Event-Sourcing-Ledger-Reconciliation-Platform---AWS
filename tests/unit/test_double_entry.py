"""
test_double_entry.py
---------------------
Pytest unit tests for the double-entry bookkeeping validation logic.
Tests the core invariant: SUM(DEBIT) == SUM(CREDIT) per transaction.

Uses a local SparkSession (no AWS dependencies) for isolated, fast testing.
Run with: pytest tests/unit/test_double_entry.py -v
"""

import uuid
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# SparkSession fixture (session-scoped for performance)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    """Create a local SparkSession for unit testing."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("PaymentPlatformUnitTests")
        .config("spark.sql.shuffle.partitions", "4")  # small for unit tests
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def make_ledger_entry(
    entry_type: str,
    amount_cents: int,
    transaction_id: str = None,
    account_type: str = "MERCHANT_PAYABLE",
    merchant_id: str = "MERCHANT-000001",
    is_reconciled: bool = False,
) -> dict:
    """Factory for ledger entry test data."""
    return {
        "entry_id": str(uuid.uuid4()),
        "source_event_id": str(uuid.uuid4()),
        "transaction_id": transaction_id or str(uuid.uuid4()),
        "entry_type": entry_type,
        "account_id": f"{account_type}-{merchant_id}",
        "account_type": account_type,
        "amount_cents": amount_cents,
        "currency_code": "USD",
        "balance_after_cents": None,
        "effective_date": "2025-08-01",
        "settlement_date": None,
        "is_reconciled": is_reconciled,
        "reconciliation_batch_id": None,
        "merchant_id": merchant_id,
        "entry_timestamp_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
        "schema_version": "1.0.0",
    }


# ---------------------------------------------------------------------------
# Test: double-entry invariant validation
# ---------------------------------------------------------------------------

class TestDoubleEntryValidation:

    def test_balanced_transaction_passes_validation(self, spark):
        """A transaction with equal DEBIT and CREDIT sums should be BALANCED."""
        txn_id = str(uuid.uuid4())
        entries = [
            make_ledger_entry("DEBIT", 10000, transaction_id=txn_id),
            make_ledger_entry("CREDIT", 9750, transaction_id=txn_id),  # after fees
        ]
        # Slightly modified to use platform fee as balance check
        # For this test we check a pure balanced scenario (same amounts)
        txn_id_balanced = str(uuid.uuid4())
        balanced_entries = [
            make_ledger_entry("DEBIT", 10000, transaction_id=txn_id_balanced),
            make_ledger_entry("CREDIT", 10000, transaction_id=txn_id_balanced),
        ]
        df = spark.createDataFrame(balanced_entries)

        # Apply the double-entry validation logic (extracted from ledger_reconciliation.py)
        result = (
            df.groupBy("transaction_id", "currency_code")
            .pivot("entry_type", ["DEBIT", "CREDIT"])
            .agg(F.sum("amount_cents"))
            .fillna(0)
            .withColumnRenamed("DEBIT", "total_debit_cents")
            .withColumnRenamed("CREDIT", "total_credit_cents")
            .withColumn("imbalance_cents", F.col("total_debit_cents") - F.col("total_credit_cents"))
            .withColumn("is_balanced", F.col("imbalance_cents") == 0)
        )

        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["is_balanced"] is True
        assert rows[0]["imbalance_cents"] == 0

    def test_unbalanced_transaction_flagged(self, spark):
        """A transaction with mismatched DEBIT/CREDIT should be UNBALANCED."""
        txn_id = str(uuid.uuid4())
        entries = [
            make_ledger_entry("DEBIT", 10000, transaction_id=txn_id),
            make_ledger_entry("CREDIT", 8000, transaction_id=txn_id),  # wrong amount
        ]
        df = spark.createDataFrame(entries)

        result = (
            df.groupBy("transaction_id", "currency_code")
            .pivot("entry_type", ["DEBIT", "CREDIT"])
            .agg(F.sum("amount_cents"))
            .fillna(0)
            .withColumnRenamed("DEBIT", "total_debit_cents")
            .withColumnRenamed("CREDIT", "total_credit_cents")
            .withColumn("imbalance_cents", F.col("total_debit_cents") - F.col("total_credit_cents"))
            .withColumn("is_balanced", F.col("imbalance_cents") == 0)
        )

        rows = result.collect()
        assert rows[0]["is_balanced"] is False
        assert rows[0]["imbalance_cents"] == 2000

    def test_transaction_missing_credit_entry_is_unbalanced(self, spark):
        """A transaction with only a DEBIT entry (missing CREDIT) must be flagged."""
        txn_id = str(uuid.uuid4())
        entries = [
            make_ledger_entry("DEBIT", 15000, transaction_id=txn_id),
        ]
        df = spark.createDataFrame(entries)

        result = (
            df.groupBy("transaction_id", "currency_code")
            .pivot("entry_type", ["DEBIT", "CREDIT"])
            .agg(F.sum("amount_cents"))
            .fillna(0)
            .withColumnRenamed("DEBIT", "total_debit_cents")
            .withColumnRenamed("CREDIT", "total_credit_cents")
            .withColumn("imbalance_cents", F.col("total_debit_cents") - F.col("total_credit_cents"))
            .withColumn("is_balanced", F.col("imbalance_cents") == 0)
        )

        rows = result.collect()
        assert rows[0]["is_balanced"] is False
        assert rows[0]["total_credit_cents"] == 0
        assert rows[0]["imbalance_cents"] == 15000

    def test_multiple_transactions_validated_independently(self, spark):
        """Each transaction is reconciled independently. Mixed results handled correctly."""
        txn_balanced = str(uuid.uuid4())
        txn_unbalanced = str(uuid.uuid4())

        entries = [
            # Balanced transaction
            make_ledger_entry("DEBIT", 10000, transaction_id=txn_balanced),
            make_ledger_entry("CREDIT", 10000, transaction_id=txn_balanced),
            # Unbalanced transaction
            make_ledger_entry("DEBIT", 5000, transaction_id=txn_unbalanced),
            make_ledger_entry("CREDIT", 3000, transaction_id=txn_unbalanced),
        ]
        df = spark.createDataFrame(entries)

        result = (
            df.groupBy("transaction_id", "currency_code")
            .pivot("entry_type", ["DEBIT", "CREDIT"])
            .agg(F.sum("amount_cents"))
            .fillna(0)
            .withColumnRenamed("DEBIT", "total_debit_cents")
            .withColumnRenamed("CREDIT", "total_credit_cents")
            .withColumn("imbalance_cents", F.col("total_debit_cents") - F.col("total_credit_cents"))
            .withColumn("is_balanced", F.col("imbalance_cents") == 0)
        )

        balanced = result.filter(F.col("is_balanced")).count()
        unbalanced = result.filter(~F.col("is_balanced")).count()

        assert balanced == 1, f"Expected 1 balanced transaction, got {balanced}"
        assert unbalanced == 1, f"Expected 1 unbalanced transaction, got {unbalanced}"

    def test_large_amount_precision_preserved(self, spark):
        """Verify no integer overflow for large payment amounts (long type)."""
        txn_id = str(uuid.uuid4())
        large_amount = 99_999_999_99  # ~$1B in cents

        entries = [
            make_ledger_entry("DEBIT", large_amount, transaction_id=txn_id),
            make_ledger_entry("CREDIT", large_amount, transaction_id=txn_id),
        ]
        df = spark.createDataFrame(entries)

        result = (
            df.groupBy("transaction_id")
            .pivot("entry_type", ["DEBIT", "CREDIT"])
            .agg(F.sum("amount_cents"))
            .fillna(0)
            .withColumnRenamed("DEBIT", "total_debit_cents")
            .withColumnRenamed("CREDIT", "total_credit_cents")
            .withColumn("imbalance_cents", F.col("total_debit_cents") - F.col("total_credit_cents"))
        )

        rows = result.collect()
        assert rows[0]["total_debit_cents"] == large_amount
        assert rows[0]["imbalance_cents"] == 0


# ---------------------------------------------------------------------------
# Test: running balance computation
# ---------------------------------------------------------------------------

class TestRunningBalanceComputation:

    def test_running_balance_credit_increases_balance(self, spark):
        """CREDIT entries should increase account balance."""
        from pyspark.sql.window import Window

        entries = [
            {**make_ledger_entry("CREDIT", 10000, account_type="MERCHANT_PAYABLE"),
             "entry_timestamp_ms": 1000, "account_id": "MERCHANT_PAYABLE-MERCHANT-000001"},
            {**make_ledger_entry("CREDIT", 5000, account_type="MERCHANT_PAYABLE"),
             "entry_timestamp_ms": 2000, "account_id": "MERCHANT_PAYABLE-MERCHANT-000001"},
        ]
        df = spark.createDataFrame(entries)

        signed_amount = F.when(
            F.col("entry_type") == "CREDIT", F.col("amount_cents")
        ).otherwise(-F.col("amount_cents"))

        window = (
            Window
            .partitionBy("account_id")
            .orderBy("entry_timestamp_ms")
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )

        result = (
            df.withColumn("balance_after_cents", F.sum(signed_amount).over(window))
            .orderBy("entry_timestamp_ms")
        )
        rows = result.collect()

        assert rows[0]["balance_after_cents"] == 10000
        assert rows[1]["balance_after_cents"] == 15000

    def test_running_balance_debit_decreases_balance(self, spark):
        """DEBIT entries should decrease account balance."""
        from pyspark.sql.window import Window

        entries = [
            {**make_ledger_entry("CREDIT", 20000, account_type="MERCHANT_PAYABLE"),
             "entry_timestamp_ms": 1000, "account_id": "MERCHANT_PAYABLE-MERCHANT-000001"},
            {**make_ledger_entry("DEBIT", 5000, account_type="MERCHANT_PAYABLE"),
             "entry_timestamp_ms": 2000, "account_id": "MERCHANT_PAYABLE-MERCHANT-000001"},
        ]
        df = spark.createDataFrame(entries)

        signed_amount = F.when(
            F.col("entry_type") == "CREDIT", F.col("amount_cents")
        ).otherwise(-F.col("amount_cents"))

        window = (
            Window
            .partitionBy("account_id")
            .orderBy("entry_timestamp_ms")
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )

        result = df.withColumn("balance_after_cents", F.sum(signed_amount).over(window)) \
                   .orderBy("entry_timestamp_ms")
        rows = result.collect()

        assert rows[0]["balance_after_cents"] == 20000
        assert rows[1]["balance_after_cents"] == 15000


# ---------------------------------------------------------------------------
# Test: event validation rules
# ---------------------------------------------------------------------------

class TestPaymentEventValidation:

    def test_event_with_zero_amount_is_invalid(self, spark):
        """amount_cents must be > 0."""
        from pyspark.sql.types import (
            StructType, StructField, StringType, LongType, FloatType, BooleanType, MapType
        )
        events = [{"event_id": "e1", "amount_cents": 0, "net_amount_cents": 0, "fee_cents": 0}]
        df = spark.createDataFrame(events)
        valid = df.filter(F.col("amount_cents") > 0)
        assert valid.count() == 0

    def test_event_net_amount_validation(self, spark):
        """net_amount_cents must equal amount_cents - fee_cents."""
        events = [
            {"event_id": "e1", "amount_cents": 10000, "fee_cents": 250, "net_amount_cents": 9750},  # valid
            {"event_id": "e2", "amount_cents": 10000, "fee_cents": 250, "net_amount_cents": 9000},  # invalid
        ]
        df = spark.createDataFrame(events)
        valid = df.filter(F.col("net_amount_cents") == (F.col("amount_cents") - F.col("fee_cents")))
        assert valid.count() == 1
        assert valid.collect()[0]["event_id"] == "e1"

    def test_merchant_funding_aggregation(self, spark):
        """Net funding = sum of CREDIT MERCHANT_PAYABLE entries for reconciled transactions."""
        entries = [
            make_ledger_entry("CREDIT", 9750,  merchant_id="MERCHANT-001",
                              account_type="MERCHANT_PAYABLE", is_reconciled=True),
            make_ledger_entry("CREDIT", 19500, merchant_id="MERCHANT-001",
                              account_type="MERCHANT_PAYABLE", is_reconciled=True),
            make_ledger_entry("CREDIT", 5000,  merchant_id="MERCHANT-001",
                              account_type="MERCHANT_PAYABLE", is_reconciled=False),  # not reconciled
            make_ledger_entry("DEBIT",  10000, merchant_id="MERCHANT-001",
                              account_type="MERCHANT_PAYABLE", is_reconciled=True),  # debit excluded
        ]
        df = spark.createDataFrame(entries)

        result = (
            df.filter(F.col("account_type") == "MERCHANT_PAYABLE")
            .filter(F.col("entry_type") == "CREDIT")
            .filter(F.col("is_reconciled"))
            .groupBy("merchant_id")
            .agg(F.sum("amount_cents").alias("net_funding_cents"),
                 F.count("*").alias("transaction_count"))
        )

        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["net_funding_cents"] == 29250  # 9750 + 19500 (unreconciled excluded)
        assert rows[0]["transaction_count"] == 2
