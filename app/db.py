from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg2
from psycopg2.extras import RealDictCursor

from app.config import POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_PORT, POSTGRES_USER

logger = logging.getLogger(__name__)


def connect():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def wait_for_postgres(timeout_sec: int = 120) -> None:
    deadline = time.time() + timeout_sec
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            with connect() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    return
        except Exception as exc:
            last_error = exc
            logger.info("Waiting for Postgres at %s:%s: %s", POSTGRES_HOST, POSTGRES_PORT, exc)
            time.sleep(3)
    raise RuntimeError(f"Postgres is not available after {timeout_sec} seconds: {last_error}")


def init_db() -> None:
    wait_for_postgres()
    ddl = """
    CREATE TABLE IF NOT EXISTS scored_transactions (
        id BIGSERIAL PRIMARY KEY,
        transaction_id BIGINT NOT NULL,
        score DOUBLE PRECISION NOT NULL,
        fraud_flag INTEGER NOT NULL,
        us_state TEXT,
        merch TEXT,
        cat_id TEXT,
        amount DOUBLE PRECISION,
        transaction_time TIMESTAMP NULL,
        scored_at TIMESTAMP NOT NULL DEFAULT NOW(),
        raw JSONB NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_scored_transactions_scored_at
        ON scored_transactions (scored_at DESC);
    CREATE INDEX IF NOT EXISTS idx_scored_transactions_fraud_flag
        ON scored_transactions (fraud_flag);
    CREATE INDEX IF NOT EXISTS idx_scored_transactions_us_state
        ON scored_transactions (us_state);
    CREATE INDEX IF NOT EXISTS idx_scored_transactions_merch
        ON scored_transactions (merch);
    CREATE INDEX IF NOT EXISTS idx_scored_transactions_cat_id
        ON scored_transactions (cat_id);
    """
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
    logger.info("Postgres table scored_transactions is ready")


@contextmanager
def dict_cursor() -> Iterator[RealDictCursor]:
    with connect() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
