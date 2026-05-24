"""
payment_event_producer.py
--------------------------
Simulates high-throughput payment event production to AWS MSK (Kafka).
- Serializes events as Avro using the Glue Schema Registry client.
- Supports configurable TPS (transactions per second) and burst mode.
- Routes events to MSK topic partitions by merchant_id hash for ordering guarantees.
- Dead-letter queue (DLQ) handling for schema validation failures.

Usage:
    python payment_event_producer.py --env dev --tps 1000 --duration 60
"""

import argparse
import json
import logging
import os
import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Dict, Optional

import boto3
from confluent_kafka import Producer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("PaymentEventProducer")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class ProducerConfig:
    env: str
    tps: int
    duration_seconds: int
    msk_bootstrap_servers: str
    schema_registry_url: str
    payment_topic: str = "payment.events.raw"
    dlq_topic: str = "payment.events.dlq"
    num_merchants: int = 500
    num_acquirers: int = 20


def load_config(env: str) -> ProducerConfig:
    """Load config from environment variables or AWS SSM Parameter Store."""
    ssm = boto3.client("ssm", region_name=os.environ.get("AWS_REGION", "us-east-1"))

    def get_param(name: str, default: Optional[str] = None) -> str:
        try:
            response = ssm.get_parameter(
                Name=f"/payment-platform/{env}/{name}",
                WithDecryption=True
            )
            return response["Parameter"]["Value"]
        except Exception:
            if default:
                return default
            raise

    return ProducerConfig(
        env=env,
        tps=int(os.environ.get("PRODUCER_TPS", 1000)),
        duration_seconds=int(os.environ.get("PRODUCER_DURATION", 300)),
        msk_bootstrap_servers=get_param(
            "msk/bootstrap-servers",
            default="localhost:9092"  # local dev fallback
        ),
        schema_registry_url=get_param(
            "glue/schema-registry-url",
            default="http://localhost:8081"  # local dev fallback
        ),
    )


# ---------------------------------------------------------------------------
# Avro Serializer setup against Glue Schema Registry
# ---------------------------------------------------------------------------

def build_avro_serializer(schema_registry_url: str, schema_str: str) -> AvroSerializer:
    """
    Wire up a Confluent Avro serializer backed by Glue Schema Registry.
    Glue exposes a Confluent-compatible REST endpoint.
    """
    sr_conf = {"url": schema_registry_url}
    sr_client = SchemaRegistryClient(sr_conf)
    return AvroSerializer(sr_client, schema_str)


def load_avro_schema(path: str) -> str:
    schema_path = os.path.join(os.path.dirname(__file__), "../../schemas", path)
    with open(schema_path) as f:
        return json.dumps(json.load(f))


# ---------------------------------------------------------------------------
# Event generation
# ---------------------------------------------------------------------------

EVENT_TYPES = ["AUTHORIZATION", "CAPTURE", "SETTLEMENT", "REFUND", "CHARGEBACK", "REVERSAL"]
CARD_NETWORKS = ["VISA", "MASTERCARD", "AMEX", "DISCOVER"]
PAYMENT_METHODS = ["CREDIT", "DEBIT", "PREPAID", "ACH"]
STATUSES = ["APPROVED", "APPROVED", "APPROVED", "DECLINED", "FAILED"]  # weighted
CURRENCIES = ["USD", "EUR", "GBP", "CAD"]
RESPONSE_CODES = ["00", "05", "14", "51", "54"]


def generate_payment_event(merchant_ids: list, acquirer_ids: list) -> dict:
    """Generate a realistic-looking payment event."""
    amount_cents = random.randint(100, 500_000)   # $1 to $5,000
    fee_rate = random.uniform(0.015, 0.03)        # 1.5% to 3% platform fee
    fee_cents = int(amount_cents * fee_rate)
    net_amount_cents = amount_cents - fee_cents

    event_ts_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(EVENT_TYPES),
        "transaction_id": str(uuid.uuid4()),
        "merchant_id": random.choice(merchant_ids),
        "acquirer_id": random.choice(acquirer_ids),
        "amount_cents": amount_cents,
        "currency_code": random.choice(CURRENCIES),
        "card_network": random.choice(CARD_NETWORKS),
        "payment_method": random.choice(PAYMENT_METHODS),
        "status": random.choice(STATUSES),
        "response_code": random.choice(RESPONSE_CODES),
        "risk_score": round(random.uniform(0.0, 1.0), 4),
        "fee_cents": fee_cents,
        "net_amount_cents": net_amount_cents,
        "event_timestamp_ms": event_ts_ms,
        "ingestion_timestamp_ms": event_ts_ms,
        "kafka_partition": None,
        "kafka_offset": None,
        "schema_version": "1.0.0",
        "metadata": {
            "source_system": "payment-gateway",
            "region": "us-east-1",
        }
    }


# ---------------------------------------------------------------------------
# Kafka Producer with retry + DLQ routing
# ---------------------------------------------------------------------------

class PaymentEventProducer:
    MAX_RETRIES = 3
    RETRY_BACKOFF_MS = 100

    def __init__(self, config: ProducerConfig):
        self.config = config
        self.merchant_ids = [f"MERCHANT-{i:06d}" for i in range(1, config.num_merchants + 1)]
        self.acquirer_ids = [f"ACQUIRER-{i:04d}" for i in range(1, config.num_acquirers + 1)]

        schema_str = load_avro_schema("payment_event.avsc")
        self.avro_serializer = build_avro_serializer(config.schema_registry_url, schema_str)

        kafka_conf = {
            "bootstrap.servers": config.msk_bootstrap_servers,
            "acks": "all",                      # wait for all ISR replicas
            "retries": 10,
            "retry.backoff.ms": self.RETRY_BACKOFF_MS,
            "linger.ms": 5,                     # small batching window for throughput
            "batch.size": 65536,                # 64KB batches
            "compression.type": "lz4",          # fast compression for high-TPS
            "enable.idempotence": True,          # exactly-once producer semantics
            "max.in.flight.requests.per.connection": 5,
        }
        self.producer = Producer(kafka_conf)

        self.sent_count = 0
        self.error_count = 0
        self.dlq_count = 0

    def _delivery_report(self, err, msg):
        """Kafka delivery callback — fires after broker ACK or failure."""
        if err is not None:
            logger.error("Delivery failed: %s [topic=%s, partition=%s]",
                         err, msg.topic(), msg.partition())
            self.error_count += 1
        else:
            self.sent_count += 1

    def _partition_key(self, event: dict) -> str:
        """Use merchant_id as partition key for ordering within a merchant's events."""
        return event["merchant_id"]

    def _serialize_event(self, event: dict) -> bytes:
        ctx = SerializationContext(self.config.payment_topic, MessageField.VALUE)
        return self.avro_serializer(event, ctx)

    def _route_to_dlq(self, event: dict, reason: str):
        """Send malformed/unserializable events to the DLQ topic."""
        dlq_payload = json.dumps({
            "original_event": event,
            "failure_reason": reason,
            "failed_at_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
        }).encode("utf-8")
        self.producer.produce(
            topic=self.config.dlq_topic,
            value=dlq_payload,
            key=event.get("event_id", "unknown").encode("utf-8"),
        )
        self.dlq_count += 1
        logger.warning("Event %s sent to DLQ: %s", event.get("event_id"), reason)

    def produce_event(self, event: dict):
        """Serialize and produce a single payment event with DLQ fallback."""
        try:
            serialized = self._serialize_event(event)
            self.producer.produce(
                topic=self.config.payment_topic,
                value=serialized,
                key=self._partition_key(event).encode("utf-8"),
                on_delivery=self._delivery_report,
            )
            # Poll to trigger delivery callbacks without blocking
            self.producer.poll(0)
        except Exception as exc:
            self._route_to_dlq(event, str(exc))

    def run(self):
        """Main production loop — rate-limited to configured TPS."""
        logger.info(
            "Starting producer | env=%s | tps=%d | duration=%ds",
            self.config.env, self.config.tps, self.config.duration_seconds
        )

        interval = 1.0 / self.config.tps
        end_time = time.time() + self.config.duration_seconds
        batch_log_interval = 10  # log stats every 10 seconds
        last_log = time.time()

        while time.time() < end_time:
            loop_start = time.time()

            event = generate_payment_event(self.merchant_ids, self.acquirer_ids)
            self.produce_event(event)

            # Log throughput stats periodically
            now = time.time()
            if now - last_log >= batch_log_interval:
                logger.info(
                    "Stats | sent=%d | errors=%d | dlq=%d | elapsed=%.1fs",
                    self.sent_count, self.error_count, self.dlq_count,
                    now - (end_time - self.config.duration_seconds)
                )
                last_log = now

            # Throttle to target TPS
            elapsed = time.time() - loop_start
            sleep_time = interval - elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)

        # Flush remaining messages
        logger.info("Flushing remaining messages...")
        self.producer.flush(timeout=30)
        logger.info(
            "Producer done | total_sent=%d | total_errors=%d | dlq=%d",
            self.sent_count, self.error_count, self.dlq_count
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(description="Payment Event MSK Producer")
    parser.add_argument("--env", default="dev", help="Deployment environment (dev/staging/prod)")
    parser.add_argument("--tps", type=int, default=1000, help="Target events per second")
    parser.add_argument("--duration", type=int, default=300, help="Run duration in seconds")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    os.environ["PRODUCER_TPS"] = str(args.tps)
    os.environ["PRODUCER_DURATION"] = str(args.duration)

    config = load_config(args.env)
    producer = PaymentEventProducer(config)
    producer.run()
