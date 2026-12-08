# txguard: антифрод-мониторинг платежей в реальном времени (учебный highload event-driven проект)

Цель: показать event-driven архитектуру, Kafka, Redis PubSub, asyncio + multiprocessing и полную наблюдаемость на нагрузке 100–100 000 событий/с, которой управляет ползунок в дашборде.

- Архитектура, топики, схемы событий, ключи Redis, метрики: @docs/architecture.md
- Этапы и критерии приёмки: @docs/roadmap.md

## Стек
- Python 3.13, `uv`, `uvloop`
- FastAPI, Pydantic v2, pydantic-settings, httpx (loadgen)
- Kafka 3.x (KRaft, без ZooKeeper), клиент `aiokafka`
- Redis 7 (`redis.asyncio` + hiredis): PubSub, окна признаков, идемпотентность
- Postgres 16, SQLAlchemy 2 async + asyncpg, Alembic
- scikit-learn (HistGradientBoostingClassifier), joblib
- OpenTelemetry → OTel Collector → Tempo (трейсы), Prometheus (метрики), Loki (логи); Grafana
- structlog (JSON-логи с `trace_id`/`span_id`)
- pytest, pytest-asyncio, testcontainers; ruff, mypy (strict)
- k6 для HTTP-нагрузки; собственный `loadgen` для управляемой нагрузки

## Команды
Контракт, который реализует этап 0. Пока Makefile нет, эти команды не работают.
- `make up` / `make down`: поднять или остановить весь стек (`docker compose`)
- `make infra`: только инфраструктура (kafka, redis, postgres, observability)
- `make logs s=<service>`: логи сервиса
- `make scale s=scoring-worker n=4`: масштабирование (для демонстрации rebalance)
- `make train`: обучить модель, артефакт в `models/`
- `make test`, `make test-one t=tests/path::test_name`
- `make lint` (ruff check + ruff format --check + mypy), `make fmt`
- `make migrate`: Alembic upgrade head
- `make topics`: создать топики Kafka

## Архитектура
Один Python-пакет `src/txguard/`, один Docker-образ, сервисы различаются командой запуска `python -m txguard.services.<name>`.

```
src/txguard/
  common/      # config, telemetry, logging, kafka (producer/consumer base), redis, db, idempotency
  events/      # Pydantic-схемы событий и envelope. Единственный источник контрактов
  domain/      # бизнес-логика без I/O: правила, признаки, решения, synthetic-генератор
  ml/          # train.py, model loading, feature vector
  services/<name>/   # __main__.py + логика сервиса; только оркестрация I/O
dashboard/     # статический HTML/JS (ползунок, лента алертов), без сборщиков
deploy/        # конфиги otel-collector, prometheus, grafana (provisioning), tempo, loki
migrations/    # Alembic
tests/         # unit/ и integration/ (testcontainers)
load/          # сценарии k6
```

Правила:
- Бизнес-логика только в `domain/` и `ml/`, это чистые функции без I/O. Сервисы занимаются только вводом-выводом и оркестрацией.
- Контракты событий меняй только в `events/`. Ломающее изменение означает новую версию топика `*.v2`, а не правку `v1`.
- Работа с Kafka идёт только через базовые классы из `common/kafka`. Там уже есть трейсинг, метрики, retry/DLQ, идемпотентность и graceful shutdown. Не создавай `AIOKafkaConsumer` в обход них.
- CPU-bound код (скоринг, обучение) выполняй только в `ProcessPoolExecutor`, в event loop его не вызывай. Модель загружай один раз на процесс в `initializer` пула.
- Новый сервис нужно добавить в `docker-compose.yml`, в scrape-конфиг Prometheus и в таблицу сервисов в `docs/architecture.md`. Воркерам не публикуй порты на хост, иначе `make scale` сломается. Prometheus находит их через `dns_sd_configs`, пример в `deploy/prometheus.yml`.
- Список топиков задаётся только в `scripts/create_topics.py`. Его же запускает `kafka-init` в compose.

## Конвенции
- Все конфиги берутся из env через pydantic-settings, префикс `TXG_`. Значения по умолчанию рассчитаны на запуск в docker compose.
- ID событий: UUIDv7. Время: UTC, `datetime` с tzinfo. Деньги: `Decimal`, в JSON передаются строкой.
- Ключ сообщения Kafka: `account_id`. Он гарантирует порядок событий одного счёта.
- Контекст трейса передаётся в заголовках Kafka (W3C `traceparent`), а не в payload.
- Метрики называй с префиксом `txg_`, подробности в `docs/architecture.md`. Не используй высококардинальные лейблы (account_id, transaction_id).
- Логи пиши только через structlog, `print` запрещён.

## Подводные камни
- Kafka: снаружи `localhost:29092`, внутри compose `kafka:9092`. Если перепутать, будет таймаут без внятной ошибки.
- `aiokafka` не поддерживает cooperative-sticky rebalance, только eager. Offset коммить в `ConsumerRebalanceListener.on_partitions_revoked`, иначе после rebalance будут дубли.
- Число партиций `transactions.*` равно 12. Это потолок параллелизма одной consumer group: 13-й инстанс будет простаивать.
- 100k RPS через HTTP и outbox на одной машине недостижимы. Для высоких скоростей loadgen работает в режиме `kafka` (пишет напрямую в `transactions.v1`), подробности в `docs/architecture.md`.
- Redis-клиент создавай только через `common/redis.init_redis`: дефолтный пул redis-py при inflight больше 100 бросает `Too many connections`, и события молча уходят в retry.
- Падение воркера имитируй через `docker exec <id> sh -c 'kill -9 -1'` (у сервисов `init: true`): `docker kill` Docker считает ручной остановкой и не перезапускает контейнер.
- Prometheus читает `deploy/prometheus.yml` только при старте: после правки делай `docker compose restart prometheus`.
- sklearn (HistGradientBoosting) в каждом процессе поднимает OpenMP-потоки на все ядра. В процессах пула ставь `OMP_NUM_THREADS=1` **до** загрузки модели: `threadpool_limits` до импорта sklearn ничего не ограничивает, и пул деградирует в сотни раз.
- Синтетика детерминирована (`DEFAULT_NOW`); реальное время передавай в генератор явно.
- Модель из `models/` не коммитится. Если артефакта нет, scoring-worker не стартует. Сначала выполни `make train`.
