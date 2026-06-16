from __future__ import annotations

import logging
from datetime import datetime

import psycopg2.extras

from app.config import OUTPUT_TOPIC
from app.db import connect, init_db
from app.kafka_utils import ensure_topics, make_json_consumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)


def _to_float_or_none(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except Exception:
        return None


def _to_datetime_or_none(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except Exception:
        return None


def insert_result(result: dict) -> None:
    sql = """
    INSERT INTO scored_transactions (
        transaction_id,
        score,
        fraud_flag,
        us_state,
        merch,
        cat_id,
        amount,
        transaction_time,
        scored_at,
        raw
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()), %s)
    """
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                (
                    int(result["transaction_id"]),
                    float(result["score"]),
                    int(result["fraud_flag"]),
                    result.get("us_state"),
                    result.get("merch"),
                    str(result.get("cat_id")) if result.get("cat_id") is not None else None,
                    _to_float_or_none(result.get("amount")),
                    _to_datetime_or_none(result.get("transaction_time")),
                    _to_datetime_or_none(result.get("scored_at")),
                    psycopg2.extras.Json(result),
                ),
            )
        conn.commit()


def main() -> None:
    init_db()
    ensure_topics([OUTPUT_TOPIC])
    consumer = make_json_consumer(OUTPUT_TOPIC, group_id="postgres-sink", client_id="postgres-sink-consumer")
    logger.info("Postgres sink started. output_topic=%s", OUTPUT_TOPIC)
    for msg in consumer:
        try:
            insert_result(msg.value)
            logger.info("Inserted transaction_id=%s into Postgres", msg.value.get("transaction_id"))
        except Exception:
            logger.exception("Failed to insert result: %s", msg.value)


if __name__ == "__main__":
    main()
