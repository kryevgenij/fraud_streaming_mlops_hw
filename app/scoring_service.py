from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd

from app.config import INPUT_TOPIC, METADATA_PATH, MODEL_PATH, OUTPUT_TOPIC
from app.kafka_utils import ensure_topics, make_json_consumer, make_json_producer
from src.features import make_features

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)


def load_model_and_threshold():
    model_path = Path(MODEL_PATH)
    meta_path = Path(METADATA_PATH)
    if not model_path.exists():
        raise FileNotFoundError(f"Model file not found: {model_path}")
    if not meta_path.exists():
        raise FileNotFoundError(f"Metadata file not found: {meta_path}")

    model = joblib.load(model_path)
    metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    threshold = float(metadata.get("threshold", 0.5))
    return model, threshold


def score_payload(model, threshold: float, message: dict) -> dict:
    payload = message.get("payload", message)
    transaction_id = int(message.get("transaction_id", -1))

    row = pd.DataFrame([payload])
    features = make_features(row)
    score = float(model.predict_proba(features)[:, 1][0])
    fraud_flag = int(score >= threshold)

    return {
        "transaction_id": transaction_id,
        "score": score,
        "fraud_flag": fraud_flag,
        "us_state": payload.get("us_state"),
        "merch": payload.get("merch"),
        "cat_id": payload.get("cat_id"),
        "amount": payload.get("amount"),
        "transaction_time": payload.get("transaction_time"),
        "scored_at": datetime.now(timezone.utc).isoformat(),
        "raw": payload,
    }


def main() -> None:
    ensure_topics([INPUT_TOPIC, OUTPUT_TOPIC])
    model, threshold = load_model_and_threshold()
    producer = make_json_producer(client_id="fraud-scoring-producer")
    consumer = make_json_consumer(INPUT_TOPIC, group_id="fraud-scoring-service", client_id="fraud-scoring-consumer")

    logger.info("Scoring service started. input_topic=%s output_topic=%s threshold=%.6f", INPUT_TOPIC, OUTPUT_TOPIC, threshold)
    for msg in consumer:
        try:
            result = score_payload(model, threshold, msg.value)
            producer.send(OUTPUT_TOPIC, key=result["transaction_id"], value=result)
            producer.flush(timeout=10)
            logger.info(
                "Scored transaction_id=%s score=%.6f fraud_flag=%s",
                result["transaction_id"],
                result["score"],
                result["fraud_flag"],
            )
        except Exception:
            logger.exception("Failed to process Kafka message: %s", msg.value)


if __name__ == "__main__":
    main()
