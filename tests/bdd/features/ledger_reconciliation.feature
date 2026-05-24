# ledger_reconciliation.feature
# BDD specification for double-entry bookkeeping validation and merchant funding.

Feature: Double-Entry Ledger Reconciliation and Merchant Funding
  As the payment platform finance team
  I want every payment transaction to produce balanced double-entry ledger entries
  So that the ledger always reconciles and merchants receive accurate funding

  Background:
    Given the reconciliation Glue batch job is deployed
    And the Redshift cluster "payment-platform-redshift" is running
    And the S3 transformed zone contains ledger entries for the test date

  # ---------------------------------------------------------------------------
  # Double-entry bookkeeping invariant
  # ---------------------------------------------------------------------------

  Scenario: AUTHORIZATION event produces balanced DEBIT and CREDIT entries
    Given a AUTHORIZATION payment event:
      | field            | value          |
      | event_id         | evt-auth-001   |
      | transaction_id   | txn-001        |
      | merchant_id      | MERCHANT-00001 |
      | amount_cents     | 10000          |
      | fee_cents        | 250            |
      | net_amount_cents | 9750           |
      | currency_code    | USD            |
    When the PySpark ledger transformation processes the event
    Then exactly 2 ledger entries should be created for transaction "txn-001"
    And 1 entry should have entry_type "DEBIT" with amount_cents 10000
    And 1 entry should have entry_type "CREDIT" with amount_cents 9750
    And the DEBIT entry account_type should be "CUSTOMER_REFUND_PAYABLE"
    And the CREDIT entry account_type should be "MERCHANT_PAYABLE"
    And the CREDIT entry merchant_id should be "MERCHANT-00001"

  Scenario: REFUND event reverses the original AUTHORIZATION entries
    Given a REFUND payment event for transaction "txn-001" with amount_cents 5000
    When the ledger transformation processes the REFUND
    Then the DEBIT entry should target account_type "MERCHANT_PAYABLE"
    And the CREDIT entry should target account_type "CUSTOMER_REFUND_PAYABLE"
    And both entries should reference source_event_id of the refund event

  Scenario: CHARGEBACK event creates CHARGEBACK_LIABILITY ledger entry
    Given a CHARGEBACK event with amount_cents 10000 for merchant "MERCHANT-00001"
    When the ledger transformation processes the CHARGEBACK
    Then the CREDIT entry account_type should be "CHARGEBACK_LIABILITY"
    And a Datadog metric "payment_platform.chargebacks.count" should increment

  Scenario Outline: All payment event types produce balanced ledger entries
    Given a <event_type> event with amount_cents <amount> and fee_cents <fee>
    When the ledger transformation processes the event
    Then total DEBIT amount_cents across all entries should equal <amount>
    And total CREDIT amount_cents across all entries should equal <net>
    And the imbalance between DEBIT and CREDIT equals the platform fee of <fee>

    Examples:
      | event_type    | amount | fee | net   |
      | AUTHORIZATION | 20000  | 500 | 19500 |
      | CAPTURE       | 20000  | 500 | 19500 |
      | SETTLEMENT    | 19500  | 0   | 19500 |
      | REFUND        | 10000  | 0   | 10000 |
      | CHARGEBACK    | 20000  | 0   | 20000 |

  # ---------------------------------------------------------------------------
  # Reconciliation batch validation
  # ---------------------------------------------------------------------------

  Scenario: Daily reconciliation achieves 99.9% accuracy on balanced transactions
    Given 1000000 payment transactions have been processed for reconciliation_date "2025-08-01"
    And all transactions were generated with valid double-entry entries
    When the ledger_reconciliation Glue batch job runs for "2025-08-01"
    Then the reconciliation_summary table should show balance_accuracy_pct >= 99.9
    And the unbalanced_transactions count should be less than 1000
    And all balanced transactions should have is_reconciled set to TRUE
    And the reconciliation_batch_id should be set to "RECON-2025-08-01"

  Scenario: Unbalanced transaction is flagged and written to exception table
    Given a transaction "txn-corrupt-001" where the CREDIT entry is missing
    When the reconciliation job runs
    Then "txn-corrupt-001" should appear in the reconciliation_exceptions table
    And the imbalance_cents should equal the DEBIT amount
    And is_balanced should be FALSE for "txn-corrupt-001"
    And an SNS alert should be published to the "payment-platform-ops-alerts" topic

  Scenario: Running balance computation is correct per account
    Given the following ledger entries for account "MERCHANT-000001":
      | entry_type | amount_cents | entry_timestamp_ms |
      | CREDIT     | 9750         | 1000               |
      | DEBIT      | 2000         | 2000               |
      | CREDIT     | 5000         | 3000               |
    When the running balance computation runs
    Then balance_after_cents for the 1st entry should be 9750
    And balance_after_cents for the 2nd entry should be 7750
    And balance_after_cents for the 3rd entry should be 12750

  # ---------------------------------------------------------------------------
  # Merchant funding aggregation
  # ---------------------------------------------------------------------------

  Scenario: Merchant funding is computed correctly from reconciled CREDIT entries
    Given merchant "MERCHANT-00042" has the following reconciled CREDIT entries on "2025-08-01":
      | amount_cents |
      | 9750         |
      | 19500        |
      | 4875         |
    When the merchant funding aggregation runs for "2025-08-01"
    Then the merchant_funding_daily table should show:
      | merchant_id    | net_funding_cents | transaction_count | settlement_date |
      | MERCHANT-00042 | 34125             | 3                 | 2025-08-02      |
    And funding_status should be "PENDING"
    And double_entry_validated should be TRUE

  Scenario: Merchant with chargebacks has funding correctly offset
    Given merchant "MERCHANT-00099" has:
      | entry type | amount_cents |
      | CREDIT     | 50000        |
      | CHARGEBACK | 10000        |
    When funding aggregation runs
    Then net_funding_cents for "MERCHANT-00099" should be 40000

  # ---------------------------------------------------------------------------
  # Redshift materialized views
  # ---------------------------------------------------------------------------

  Scenario: Materialized view mv_merchant_funding_daily refreshes successfully
    Given the reconciliation batch job has completed for "2025-08-01"
    When the Step Functions pipeline invokes the MV refresh Lambda
    Then the materialized view "payment_ledger.mv_merchant_funding_daily" should be refreshed
    And the view should contain rows for reconciliation_date "2025-08-01"
    And the view refresh should complete within 120 seconds

  Scenario: Query on mv_payment_funnel_summary completes within SLA
    Given the materialized view "payment_ledger.mv_payment_funnel_summary" is populated
    When a BI tool queries conversion rates for the last 30 days
    Then the Redshift query should complete in under 5 seconds at p99
    And the query should scan materialized view data rather than base tables

  # ---------------------------------------------------------------------------
  # Data quality gate
  # ---------------------------------------------------------------------------

  Scenario: Data quality gate passes when all Great Expectations checks succeed
    Given the reconciled ledger entries have been loaded to Redshift
    And all DQ rules pass:
      | check                                        | result |
      | NULL rate on entry_id < 0.001%               | PASS   |
      | NULL rate on transaction_id < 0.001%         | PASS   |
      | entry_type is in [DEBIT, CREDIT]              | PASS   |
      | amount_cents > 0 for all rows                | PASS   |
      | is_reconciled count > 99% of total           | PASS   |
    When the Step Functions DQ gate Lambda runs
    Then the pipeline should proceed to PublishPipelineSuccessMetrics
    And no SNS alerts should be triggered

  Scenario: Data quality gate blocks pipeline on critical failure
    Given 2% of ledger entries have NULL entry_id (exceeds 0.001% threshold)
    When the DQ gate Lambda runs
    Then the pipeline should transition to "AlertDQFailure" state
    And an SNS message should be published with the failed expectation details
    And the pipeline should terminate in "PipelineFailed" state
