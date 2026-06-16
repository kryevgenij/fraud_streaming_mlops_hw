from __future__ import annotations

import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "transactions_raw")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "transactions_scored")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "fraud")
POSTGRES_USER = os.getenv("POSTGRES_USER", "fraud")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fraud")

MODEL_PATH = os.getenv("MODEL_PATH", "/app/artifacts/fraud_sklearn_pipeline.joblib")
METADATA_PATH = os.getenv("METADATA_PATH", "/app/artifacts/model_metadata.json")
DEFAULT_INPUT_CSV = os.getenv("DEFAULT_INPUT_CSV", "/app/input/test.csv")
