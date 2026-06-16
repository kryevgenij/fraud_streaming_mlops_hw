from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
import streamlit as st

from app.config import DEFAULT_INPUT_CSV, INPUT_TOPIC
from app.db import connect, init_db
from app.kafka_utils import ensure_topics, make_json_producer

st.set_page_config(page_title="Fraud streaming MLOps", layout="wide")


@st.cache_data(show_spinner=False)
def load_default_csv(path: str) -> pd.DataFrame:
    return pd.read_csv(path)


def normalize_value(value):
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def row_to_message(row: pd.Series, transaction_id: int) -> dict:
    payload = {column: normalize_value(value) for column, value in row.to_dict().items()}
    return {
        "transaction_id": int(transaction_id),
        "sent_at": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }


def get_producer():
    ensure_topics([INPUT_TOPIC])
    return make_json_producer(client_id="streamlit-producer")


def fetch_last_fraud(limit: int = 10) -> pd.DataFrame:
    query = """
    SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, amount, transaction_time, scored_at
    FROM scored_transactions
    WHERE fraud_flag = 1
    ORDER BY scored_at DESC
    LIMIT %s;
    """
    with connect() as conn:
        return pd.read_sql_query(query, conn, params=(limit,))


def fetch_last_scores(limit: int = 100) -> pd.DataFrame:
    query = """
    SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, scored_at
    FROM scored_transactions
    ORDER BY scored_at DESC
    LIMIT %s;
    """
    with connect() as conn:
        return pd.read_sql_query(query, conn, params=(limit,))


def fetch_counts() -> dict:
    query = """
    SELECT
        COUNT(*) AS total_rows,
        COALESCE(SUM(fraud_flag), 0) AS fraud_rows,
        MAX(scored_at) AS last_scored_at
    FROM scored_transactions;
    """
    with connect() as conn:
        df = pd.read_sql_query(query, conn)
    if df.empty:
        return {"total_rows": 0, "fraud_rows": 0, "last_scored_at": None}
    return df.iloc[0].to_dict()


st.title("Скоринг фродовых транзакций через Kafka")
st.caption("UI имитирует поток данных: читает test.csv и отправляет выбранное количество строк в Kafka topic.")

source_mode = st.radio("Источник данных", ["/app/input/test.csv", "Загрузить CSV через UI"], horizontal=True)

if source_mode == "/app/input/test.csv":
    input_path = Path(DEFAULT_INPUT_CSV)
    if not input_path.exists():
        st.warning("Файл /app/input/test.csv не найден. Положи test.csv в папку input перед docker compose up.")
        st.stop()
    df = load_default_csv(str(input_path))
else:
    uploaded = st.file_uploader("Загрузи CSV формата test.csv", type=["csv"])
    if uploaded is None:
        st.stop()
    df = pd.read_csv(uploaded)

st.success(f"Загружено строк: {len(df):,}")
st.dataframe(df.head(10), use_container_width=True)

if "offset" not in st.session_state:
    st.session_state.offset = 0

left, right = st.columns([1, 2])
with left:
    batch_size = st.number_input("Сколько транзакций отправить в Kafka", min_value=1, max_value=5000, value=100, step=50)
    start_from = st.number_input("Начать с индекса", min_value=0, max_value=max(len(df) - 1, 0), value=int(st.session_state.offset), step=1)
    st.session_state.offset = int(start_from)

    if st.button("Отправить транзакции в Kafka", type="primary"):
        producer = get_producer()
        start = int(st.session_state.offset)
        end = min(start + int(batch_size), len(df))
        chunk = df.iloc[start:end]
        for idx, row in chunk.iterrows():
            message = row_to_message(row, transaction_id=int(idx))
            producer.send(INPUT_TOPIC, key=int(idx), value=message)
        producer.flush(timeout=30)
        st.session_state.offset = end
        st.success(f"Отправлено сообщений: {len(chunk)}. Следующий индекс: {end}")

with right:
    st.info(
        "После отправки scoring-service читает сообщения из Kafka, считает score и fraud_flag, "
        "пишет результат в другой Kafka topic, а postgres-sink сохраняет витрину в Postgres."
    )

st.divider()
st.header("Результаты скоринга")

if st.button("Посмотреть результаты"):
    try:
        init_db()
        counts = fetch_counts()
        m1, m2, m3 = st.columns(3)
        m1.metric("Всего записей в Postgres", int(counts["total_rows"]))
        m2.metric("Фродовых записей", int(counts["fraud_rows"]))
        m3.metric("Последний скоринг", str(counts["last_scored_at"]))

        fraud_df = fetch_last_fraud(limit=10)
        st.subheader("10 последних транзакций с fraud_flag = 1")
        if fraud_df.empty:
            st.write("Пока нет транзакций с fraud_flag = 1.")
        else:
            st.dataframe(fraud_df, use_container_width=True)

        scores_df = fetch_last_scores(limit=100)
        st.subheader("Гистограмма scores последних 100 транзакций")
        if scores_df.empty:
            st.write("Пока нет результатов скоринга.")
        else:
            fig, ax = plt.subplots(figsize=(8, 4))
            ax.hist(scores_df["score"], bins=20)
            ax.set_xlabel("score")
            ax.set_ylabel("count")
            ax.set_title("Distribution of latest prediction scores")
            st.pyplot(fig)
            st.dataframe(scores_df, use_container_width=True)
    except Exception as exc:
        st.error(f"Не удалось получить результаты из Postgres: {exc}")
