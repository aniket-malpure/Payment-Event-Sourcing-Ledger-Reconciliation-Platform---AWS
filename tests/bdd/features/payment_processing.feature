# payment_processing.feature
# Cucumber BDD feature specification for the Payment Event Sourcing pipeline.
# Covers: event ingestion, Avro schema enforcement, MSK routing, DLQ fallback.

Feature: Payment Event Ingestion and MSK Routing
  As the payment platform
  I want to reliably ingest payment events from upstream systems
  So that every transaction is captured, validated, and routed without data loss

  Background:
    Given the MSK cluster "payment-events-cluster" is running
    And the Glue Schema Registry "payment-platform-registry" is configured
    And the payment topic "payment.events.raw" exists with 12 partitions
    And the DLQ topic "payment.events.dlq" exists

  # ---------------------------------------------------------------------------
  # Happy path — valid event ingestion
  # ---------------------------------------------------------------------------

  Scenario Outline: Successful ingestion of valid payment events by type
    Given a valid <event_type> payment event for merchant "MERCHANT-000001"
    And the event has amount_cents <amount_cents> and fee_cents <fee_cents>
    And net_amount_cents equals amount_cents minus fee_cents
    When the producer serializes the event as Avro using the registered schema
    And publishes to MSK topic "payment.events.raw" with key "MERCHANT-000001"
    Then the event should land in the topic within 500 milliseconds
    And the Kafka offset should be recorded in the event metadata
    And the Glue streaming job should read the event in the next micro-batch
    And exactly 2 ledger entries should be written to S3 (1 DEBIT, 1 CREDIT)
    And the ledger entries should be partitioned by event_date and event_type

    Examples:
      | event_type    | amount_cents | fee_cents |
      | AUTHORIZATION | 10000        | 250       |
      | CAPTURE       | 10000        | 250       |
      | SETTLEMENT    | 9750         | 0         |
      | REFUND        | 5000         | 0         |
      | CHARGEBACK    | 10000        | 0         |

  Scenario: High-throughput ingestion sustains 5M events per day
    Given the producer is configured for 1000 transactions per second
    When the producer runs for 60 seconds
    Then at least 55000 events should be confirmed delivered to MSK
    And the consumer lag should remain below 10000 messages
    And the DLQ should contain 0 messages
    And the end-to-end latency at p99 should be under 3 seconds

  Scenario: Events are partitioned by merchant_id for ordering guarantees
    Given 100 payment events for merchant "MERCHANT-000042"
    When all events are produced with key "MERCHANT-000042"
    Then all 100 events should land in the same MSK partition
    And events for "MERCHANT-000042" should be consumed in order of kafka_offset

  # ---------------------------------------------------------------------------
  # Schema validation — Glue Schema Registry enforcement
  # ---------------------------------------------------------------------------

  Scenario: Valid Avro event passes schema registry check
    Given a payment event conforming to version "1.0.0" of the PaymentEvent schema
    When the producer serializes and publishes the event
    Then no schema registry rejection should occur
    And the schema version in the event header should be "1.0.0"

  Scenario: Event with missing required field is rejected to DLQ
    Given a payment event where "merchant_id" field is omitted
    When the producer attempts to serialize the event
    Then the Avro serializer should raise a schema validation error
    And the event should be routed to "payment.events.dlq" with reason "AVRO_DESERIALIZATION_FAILURE"
    And the DLQ message should include the original event payload and failure timestamp

  Scenario: Event with incompatible schema version is handled gracefully
    Given a payment event with schema_version "0.9.0" (deprecated)
    When the Glue streaming job reads the event from MSK
    Then the event should fail schema compatibility check
    And be routed to S3 DLQ path "s3://bucket/dlq/malformed-events/"
    And a CloudWatch metric "SchemaCompatibilityFailures" should increment by 1

  Scenario: Schema evolution with backward-compatible new optional field
    Given the PaymentEvent schema is updated to version "1.1.0" with a new optional field "processor_id"
    When both v1.0.0 and v1.1.0 events are in the same MSK topic
    Then the Glue streaming job should process both versions without error
    And v1.0.0 events should have "processor_id" as null in the output
    And no events should be routed to the DLQ due to schema mismatch

  # ---------------------------------------------------------------------------
  # Dead-letter queue handling
  # ---------------------------------------------------------------------------

  Scenario: Malformed binary event (non-Avro) is routed to DLQ
    Given a raw binary payload that is not valid Avro
    When published directly to "payment.events.raw"
    Then the streaming job should catch the deserialization exception
    And the event should be written to "payment.events.dlq"
    And the DLQ message should contain failure_reason "AVRO_DESERIALIZATION_FAILURE"
    And the main pipeline should continue processing without interruption

  Scenario: DLQ depth alert triggers when threshold exceeded
    Given 1001 malformed events have been routed to the DLQ
    When the pipeline monitor Lambda runs its health check
    Then a CloudWatch alarm "DLQDepthCritical" should transition to ALARM state
    And an SNS notification should be sent to the on-call topic
    And a Datadog event should be created with severity "error"

  # ---------------------------------------------------------------------------
  # Exactly-once semantics
  # ---------------------------------------------------------------------------

  Scenario: Duplicate event_id does not produce duplicate ledger entries
    Given a payment event with event_id "evt-duplicate-test-001"
    When the same event is published to MSK twice (simulating producer retry)
    Then the Glue streaming job deduplicates on event_id using Spark watermark
    And exactly 2 ledger entries should exist for event_id "evt-duplicate-test-001"
    And the S3 Parquet output should not contain duplicate rows

  Scenario: Glue job restart replays from checkpoint without data loss
    Given the Glue streaming job has processed 10000 events with checkpoint saved
    When the job is killed and restarted
    Then the job should resume from the last committed Kafka offset
    And no events should be skipped or re-processed beyond the checkpoint boundary
    And the S3 output should contain exactly the expected 10000 event records
