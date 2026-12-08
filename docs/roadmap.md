# Roadmap txguard

Процесс по каждому этапу: Cursor собирает → Claude проверяет и доводит → следующий этап. Финальную шлифовку делает Claude.
Этап считается закрытым, когда все пункты «Приёмка» отмечены и `make lint test` проходит без ошибок.

---

## Этап 0. Каркас и инфраструктура
Цель: всё поднимается одной командой, и сквозной трейс уже виден.

Задачи:
- [x] `pyproject.toml` (uv, Python 3.13), структура `src/txguard/` по `CLAUDE.md`, ruff + mypy strict, pytest-asyncio
- [x] `Dockerfile` (multi-stage, uv, непривилегированный пользователь 1000:1000), один образ на все сервисы
- [x] `docker-compose.yml`: kafka (KRaft), kafka-ui, redis, postgres, otel-collector, tempo, loki, prometheus, grafana, kafka-exporter; порты по `docs/architecture.md` §10
- [x] `deploy/`: конфиги collector, prometheus (scrape всех сервисов), tempo, loki, grafana datasources (связка Tempo↔Loki↔Prometheus)
- [x] `Makefile` с целями из `CLAUDE.md` → «Команды»
- [x] `common/config.py` (pydantic-settings, `TXG_`), `common/logging.py` (structlog JSON + trace_id), `common/telemetry.py` (OTel tracer/meter, `/metrics`)
- [x] `events/`: envelope и все схемы из §4
- [x] скрипт создания топиков (`make topics`) по таблице §3
- [x] заглушки: `ingest-api` с `POST /transactions` пишет сразу в Kafka (outbox будет на этапе 1), `feature-worker` читает и логирует
- [x] `.gitignore`, `.env.example`, `CLAUDE.local.md` в `.gitignore`

Приёмка:
- [x] `make up` поднимает стек, все healthcheck зелёные
- [x] `curl -XPOST :8000/transactions` → в Tempo один трейс из спанов `POST /transactions` → `publish transactions.v1` → `process transactions.v1`
- [x] в Loki лог feature-worker с тем же `trace_id`, переход лог → трейс работает
- [x] Prometheus видит все targets в состоянии `UP`

## Этап 1. Надёжный конвейер
- [x] Postgres + Alembic: `transactions`, `outbox`, `accounts`, `ledger_entries`
- [x] ingest-api пишет транзакцию и outbox в одной транзакции БД; есть батч-эндпоинт `POST /transactions:batch`
- [x] outbox-relay: батчи, метрика `txg_outbox_pending`, корректная работа при 2+ инстансах (advisory lock вместо `SKIP LOCKED`, иначе ломается порядок по ключу)
- [x] базовый consumer в `common/kafka`: ручной commit, идемпотентность через Redis, retry → `.retry.v1` → `.dlq.v1`, rebalance listener, graceful shutdown, метрики и спаны
- [x] обработка параллельно по ключам с сохранением порядка внутри ключа, ограничение inflight (backpressure)
- [x] при остановке вызывать `shutdown()` у Tracer/Meter/LoggerProvider, чтобы не терять последние спаны и логи; stdlib-логи (aiokafka, uvicorn) пропускать через structlog

Приёмка:
- [x] integration-тесты (testcontainers): дубль события обрабатывается один раз; ядовитое сообщение уходит в DLQ; `kill -9` консьюмера не теряет сообщения и не создаёт двойных эффектов
- [x] при остановке relay события копятся в outbox и уходят после рестарта

## Этап 2. Признаки, ML, скоринг, решения, ledger
- [x] `domain/synthetic.py` со сценариями фрода, `domain/features.py`, `domain/rules.py`, `domain/decision.py` (чистые функции, unit-тесты)
- [x] `ml/train.py` + `make train`; `models/metrics.json` с ROC-AUC и PR-AUC
- [x] feature-worker: окна в Redis одним round-trip
- [x] scoring-worker: микробатчи, `ProcessPoolExecutor` с загрузкой модели в initializer, метрики батчей и пула
- [x] decision-service: пороги, `decisions.v1`, `txg_e2e_latency_seconds`
- [x] ledger-service: saga hold → capture/release, идемпотентность через UNIQUE
- [x] бенчмарк `scripts/bench_scoring.py`: inline в loop / ThreadPool / ProcessPool, результаты в README

Приёмка:
- [x] PR-AUC модели на отложенной выборке не ниже 0.8
- [x] сценарий account takeover из synthetic стабильно получает decline или review
- [x] сумма `held` по счетам равна сумме транзакций в статусе review

## Этап 3. Realtime и управление нагрузкой
- [x] loadgen: N процессов (`multiprocessing`) × asyncio, token bucket, режимы `http`/`kafka`, control API `POST/GET /config`, подписка на `loadgen.control`
- [x] decision-service публикует `alerts.*` и `stats.tick`
- [x] ws-gateway: одна PubSub-подписка на инстанс, fan-out в WS, heartbeat, раздача `dashboard/`
- [x] dashboard: лог-ползунок 100–100 000, fraud rate, режим, счётчики, лента алертов, ссылки на Grafana

Приёмка:
- [x] движение ползунка меняет `txg_loadgen_target_rps`, и фактический RPS в Grafana догоняет его за 5 с или быстрее (в пределах возможностей железа)
- [x] при двух инстансах ws-gateway алерты получают клиенты обоих

## Этап 4. Наблюдаемость: дашборды и алерты
- [x] Grafana provisioning: Overview, Workers, Infra (§9)
- [x] exemplars: переход с гистограммы латентности на трейс
- [x] Prometheus alert rules (§9)
- [x] динамический sampling через env, проверка overhead на высокой нагрузке

Приёмка:
- [x] сценарий демонстрации из §8 полностью виден на дашборде Overview без переключения вкладок

## Этап 5. Нагрузка, хаос, отчёт
- [x] k6-сценарий для HTTP-пути
- [x] хаос: kill воркера, `make scale`, перезапуск Kafka-брокера, недоступность Redis (что деградирует и как восстанавливается)
- [x] производительность консьюмера: hiredis, `max_batch_size` продюсера 256 КБ, без OTel-спанов на ключи идемпотентности, окна 24h через часовые бакеты вместо O(n) ZSET. Итог: feature-worker ~1000 → ~1700 сообщений/с. Не сделано: объединение `EXISTS`/окон в один round-trip (по-прежнему 3 обращения к Redis на событие)
- [x] README: архитектура, запуск за 3 команды, скриншоты Grafana, таблица результатов (max RPS по режимам, p99, время восстановления lag после rebalance), принятые решения и компромиссы
