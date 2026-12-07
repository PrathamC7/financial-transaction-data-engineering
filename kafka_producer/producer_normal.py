
from __future__ import annotations

import json
import logging
import signal
import time
from dataclasses import replace
from confluent_kafka import Producer

from config import Settings, load_settings
from customer_generator import CustomerGenerator
from merchant_generator import MerchantGenerator
from fraud_engine import FraudEngine
from transaction_generator import TransactionGenerator
from utils import validate_json_payload


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


def _build_payload(txn) -> dict:
    payload = txn.to_dict()

    # Do not expose fraud-related fields in normal transaction events.
    payload.pop("fraud_score", None)
    payload.pop("fraud_reason", None)

    return payload


def _create_producer(settings: Settings) -> Producer:
    config = {
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": "credit-card-stream-simulator-normal",
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 500,
        "enable.idempotence": True,
    }

    return Producer(config)


def main() -> None:
    settings = load_settings()

    # Disable forced fraud generation.
    settings_no_fraud = replace(
        settings,
        fraud_percentage=0.0
    )

    producer = _create_producer(settings_no_fraud)

    data_dir = settings_no_fraud.base_dir / "data"

    # Generate customers.
    customers = CustomerGenerator(
        total_customers=settings_no_fraud.total_customers,
        seed=settings_no_fraud.random_seed,
        output_path=data_dir / "customers" / "customers.csv",
    ).generate()

    # Generate merchants.
    merchants = MerchantGenerator(
        total_merchants=settings_no_fraud.total_merchants,
        seed=settings_no_fraud.random_seed,
        output_path=data_dir / "merchants" / "merchants.csv",
    ).generate()

    # Initialize fraud engine.
    fraud_engine = FraudEngine(
        fraud_percentage=settings_no_fraud.fraud_percentage,
        seed=settings_no_fraud.random_seed
    )

    # Initialize transaction generator.
    txn_gen = TransactionGenerator(
        customers=customers,
        merchants=merchants,
        fraud_engine=fraud_engine,
        random_seed=settings_no_fraud.random_seed,
        transactions_per_second=settings_no_fraud.transactions_per_second,
    )

    running = True

    def _handle_signal(sig, frame):
        nonlocal running
        logger.warning("Received signal %s. Stopping.", sig)
        running = False

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        logger.info(
            "Starting normal producer for topic=%s",
            settings_no_fraud.topic_name
        )

        while running:
            txn = txn_gen.generate_transaction()

            payload = _build_payload(txn)

            if not validate_json_payload(payload):
                logger.error("Invalid payload generated; skipping")
                continue

            producer.produce(
                topic=settings_no_fraud.topic_name,
                key=txn.transaction_id,
                value=json.dumps(payload),
            )

            producer.poll(0)

            logger.info(
                "Produced %s | Amount=%.2f",
                txn.transaction_id,
                txn.amount
            )

            time.sleep(
                1 / settings_no_fraud.transactions_per_second
            )

    except KeyboardInterrupt:
        logger.info("Interrupted by user; shutting down.")

    except Exception:
        logger.exception("Normal producer encountered an error.")

    finally:
        logger.info("Flushing producer and exiting.")
        remaining = producer.flush(timeout=10)

        if remaining:
            logger.warning(
                "%s message(s) were not delivered before timeout.",
                remaining
            )


if __name__ == "__main__":
    main()
