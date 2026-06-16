# Fraud Streaming MLOps Service

Сервис скоринга фродовых транзакций для задания по ML Ops.

Проект развивает простую batch-версию из ДЗ 1: вместо чтения статичного файла внутри одного контейнера здесь поднят потоковый контур:

- Streamlit UI имитирует поставку транзакций из `test.csv` в Kafka topic;
- scoring-service читает Kafka topic, применяет ML-модель и считает `score` + `fraud_flag`;
- postgres-sink читает результирующий Kafka topic и сохраняет витрину в Postgres;
- Streamlit UI умеет показывать последние результаты из Postgres;
- Grafana подключена к Postgres и показывает графики мониторинга.

## Состав проекта

```text
.
├── app/
│   ├── producer_ui.py        # Streamlit UI: отправка транзакций в Kafka и просмотр результатов
│   ├── scoring_service.py    # Kafka consumer + ML inference + Kafka producer
│   ├── postgres_sink.py      # Kafka consumer + запись результатов в Postgres
│   ├── db.py                 # подключение и инициализация Postgres
│   ├── kafka_utils.py        # создание producer/consumer/topics
│   └── config.py             # переменные окружения
├── src/
│   └── features.py           # препроцессинг признаков из соревнования
├── artifacts/
│   ├── fraud_sklearn_pipeline.joblib
│   └── model_metadata.json
├── grafana/
│   ├── provisioning/
│   └── dashboards/
├── input/
│   └── .gitkeep              # сюда локально нужно положить test.csv
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Модель

Используется CPU-only sklearn pipeline:

- препроцессинг признаков из `src/features.py`;
- логистическая модель `SGDClassifier(loss="log_loss")`;
- сохраненная модель лежит в `artifacts/fraud_sklearn_pipeline.joblib`;
- порог для флага фрода берется из `artifacts/model_metadata.json`.

Обучение внутри контейнеров не выполняется, используется только inference.

## Как запустить

### 1. Положить входной файл

Скопируйте файл соревнования `test.csv` в папку:

```text
input/test.csv
```

Файл `test.csv` специально не добавляется в GitHub, потому что это данные соревнования.

### 2. Собрать и поднять контейнеры

```bash
docker compose up --build
```

Если нужно запустить в фоне:

```bash
docker compose up --build -d
```

### 3. Открыть Streamlit UI

Откройте в браузере:

```text
http://localhost:8501
```

В UI можно:

1. загрузить `test.csv` из `/app/input/test.csv`;
2. выбрать количество транзакций;
3. нажать кнопку **"Отправить транзакции в Kafka"**;
4. нажать **"Посмотреть результаты"**, чтобы увидеть:
   - количество обработанных записей;
   - 10 последних транзакций с `fraud_flag = 1`;
   - гистограмму распределения `score` по последним 100 транзакциям.

### 4. Открыть Grafana

Откройте:

```text
http://localhost:3000
```

Логин и пароль:

```text
admin / admin
```

Дашборд находится в папке **Fraud Monitoring** и называется:

```text
Fraud scoring monitoring
```

В Grafana реализованы:

- фильтры по `us_state` и `merch`;
- график TPS обработки транзакций;
- график плотности распределения `score`;
- barplot средней доли фродовых транзакций по `cat_id` в последних 1000 транзакциях.

## Проверка работы через логи

Логи scoring-service:

```bash
docker compose logs -f scoring-service
```

Логи postgres-sink:

```bash
docker compose logs -f postgres-sink
```

Проверка таблицы Postgres:

```bash
docker compose exec postgres psql -U fraud -d fraud -c "SELECT COUNT(*) FROM scored_transactions;"
```

Последние скоринговые записи:

```bash
docker compose exec postgres psql -U fraud -d fraud -c "SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, scored_at FROM scored_transactions ORDER BY scored_at DESC LIMIT 10;"
```

## Остановка

Остановить контейнеры:

```bash
docker compose down
```

Остановить и удалить volume с Postgres-данными:

```bash
docker compose down -v
```

## Основные переменные окружения

| Переменная | Значение по умолчанию | Назначение |
|---|---:|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | адрес Kafka внутри docker-compose |
| `INPUT_TOPIC` | `transactions_raw` | topic сырых транзакций |
| `OUTPUT_TOPIC` | `transactions_scored` | topic скоринговых результатов |
| `POSTGRES_DB` | `fraud` | база Postgres |
| `POSTGRES_USER` | `fraud` | пользователь Postgres |
| `POSTGRES_PASSWORD` | `fraud` | пароль Postgres |
| `DEFAULT_INPUT_CSV` | `/app/input/test.csv` | путь к входному CSV внутри UI-контейнера |

## Что реализовано по требованиям

### Зачет на 4

- проект оформлен как GitHub-ready репозиторий;
- `docker-compose.yml` поднимает Kafka, Postgres, Streamlit UI, scoring-service, postgres-sink и Grafana;
- поток данных имитируется через Streamlit UI;
- сервис читает сообщения из Kafka;
- модель применяется для каждого сообщения;
- результат `transaction_id`, `score`, `fraud_flag` выгружается в результирующий Kafka topic;
- отдельный сервис складывает результаты в Postgres;
- UI показывает последние результаты и гистограмму scores.

### Зачет на 5

- добавлен Grafana dashboard;
- есть фильтры по `us_state` и `merch`;
- есть график плотности распределения scores;
- есть график TPS обработки транзакций;
- есть barplot средней доли фродовых транзакций по `cat_id` в последних 1000 транзакциях.
