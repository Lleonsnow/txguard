# Roadmap txguard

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

## Этап 6. CI
- [x] `.github/workflows/ci.yml`: на push и pull_request в `main`; `astral-sh/setup-uv` с кэшем, Python 3.13, `uv sync --frozen`
- [x] job `lint`: `make lint`
- [x] job `test`: `make test` целиком, включая integration (testcontainers работает с Docker раннера `ubuntu-latest`); модель для тестов обучается в `tmp_path`, `models/` не нужен
- [x] job `docker`: `docker build` образа без push (проверка Dockerfile)
- [x] `concurrency` с отменой устаревших запусков; таймаут job'ов 20 мин
- [x] бейдж CI в начале README

Приёмка:
- [x] все job'ы зелёные на `main`, бейдж показывает статус
- [x] сломанный тест или нарушение ruff в отдельной ветке краснит соответствующий job

## Этап 7. Денежное ядро
Цель: деньги сходятся при сбоях провайдера, дублях, гонках и нарушенном порядке событий. Реальных интеграций с PSP и криптой, а также KYC нет: провайдер — эмулятор.

Поток: `decision.made` approve → ledger в той же транзакции БД, где решение сопоставляется с hold, переводит платёж в `charging` и выдаёт `ledger.charge_requested` в `ledger.v1` → payments-service списывает через PSP (`Idempotency-Key = transaction_id`) → PSP шлёт вебхук → ingest-api проверяет подпись, дедуплицирует, пишет inbox + outbox → `payments.v1` → ledger: `charge.succeeded` → capture, `charge.failed` → release. При `TXG_PSP_ENABLED=false` (режим замеров нагрузки) approve сразу даёт capture, как сейчас.

Задачи:
- [x] `domain/payments.py`: чистая машина состояний платежа `authorized → captured → partially_refunded → refunded`, `authorized → failed`. Переход определяется событием провайдера, а не порядком прихода: устаревшее или обратное событие (`charge.failed` после `charge.succeeded`, повтор) не меняет состояние. `refund` допустим только из `captured`/`partially_refunded`, сумма > 0, сумма всех возвратов ≤ captured
- [x] `domain/limits.py`: лимиты на счёт (разовая сумма, сумма за сутки UTC); значения из таблицы `account_limits`, по умолчанию из `TXG_LIMIT_*`
- [x] `events/`: схемы `payment.charge_requested`, `psp.charge_succeeded`, `psp.charge_failed`, `psp.refund_succeeded`, `psp.refund_failed`, `refund.requested`; топик `payments.v1` (12 партиций, key=account_id) в `scripts/create_topics.py`
- [x] Alembic: `payments` (PK `transaction_id`, `status`, `captured`, `refunded`), `refunds` (PK `refund_id`, `transaction_id`, `amount`, `status`), `psp_events` (UNIQUE `provider_event_id`), `account_limits`, `reconciliation_issues`
- [x] сервис `psp-emulator` (FastAPI, порт 8003): `POST /charges`, `POST /refunds` с обязательным `Idempotency-Key` (повтор с тем же ключом возвращает тот же ответ, с другим телом — 422), `GET /charges/{id}`, `GET /refunds/{id}`, `GET /settlements?since=` (отчёт для сверки). Профиль сбоев через `TXG_PSP_*` и `POST /config`: доля 5xx, доля таймаутов (операция выполнена, ответ потерян), задержка, доля дублей вебхука, перестановка и задержка вебхуков, доля потерянных вебхуков, `decline_rate` (`psp.charge_failed`, HTTP 200). Вебхуки подписаны HMAC-SHA256 (`X-PSP-Signature: t=<unix>,v1=<hex>` по `t.body`)
- [x] perf ledger: один атомарный SQL на hold / charge_requested / psp capture|release|refund (без предварительных SELECT)
- [x] perf payments-service: семафор 128 + httpx pool 128, `TXG_PSP_HTTP_TIMEOUT_S=1`, масштабирование через `make scale`
- [x] reconciler сверяет refunds по settlements и восстанавливает через `GET /refunds/{id}`
- [x] ingest-api `POST /webhooks/psp`: проверка подписи `hmac.compare_digest`, окно времени 5 мин (защита от replay), дедупликация по `provider_event_id` через UNIQUE; `psp_events` и outbox в одной транзакции БД; дубль отвечает 200 без побочных эффектов, неверная подпись — 401
- [x] сервис `payments-service` (consumer `ledger.v1` и `payments.v1`; `decisions.v1` не читает): `ledger.charge_requested` → `POST /charges` через httpx. Решение «списывать или нет» принимает только ledger: hold, лимит и «транзакция рассчитывается один раз» проверяются там атомарно. Повторная доставка approve снова публикует `ledger.charge_requested` для уже записанного исхода (иначе падение между коммитом и публикацией потеряет списание), дубль гасит `Idempotency-Key`; таймаут и 5xx — инфраструктурная ошибка (повтор безопасен благодаря `Idempotency-Key`), 4xx — в DLQ
- [x] возвраты: ingest-api `POST /transactions/{id}/refunds {amount}` с `Idempotency-Key`. Резерв суммы — один атомарный `UPDATE payments SET refunded = refunded + :a WHERE transaction_id = :id AND status IN (…) AND captured - refunded >= :a`; 0 строк → 409. Затем outbox → payments-service → PSP; `refund.failed` возвращает резерв, `refund.succeeded` проводится в ledger (новый вид проводки `refund`, UNIQUE по `refund_id`)
- [x] лимиты в ledger: проверка в том же атомарном SQL, что и hold, в том числе когда hold ставит ранний `decision.made`; превышение → hold не ставится, событие `ledger.limit_exceeded`, последующий approve не выдаёт `ledger.charge_requested`
- [x] property-based тесты (Hypothesis): для `domain/payments.py` любая перестановка событий с дублями приводит к одному итоговому состоянию; `refunded ≤ captured` и `held ≥ 0` всегда; `RuleBasedStateMachine` на ledger (Postgres из testcontainers): `balance + held` сохраняется на hold/release, сумма проводок счёта равна изменению баланса
- [x] сервис `reconciler` (раз в `TXG_RECONCILE_INTERVAL_SECONDS`, по умолчанию 60): сверка charges и refunds с `GET /settlements`. Расхождение пишется в `reconciliation_issues`; потерянный вебхук восстанавливается через `GET /charges/{id}` или `GET /refunds/{id}` → outbox (идемпотентно). Метрики `txg_reconciliation_mismatches{kind}` (gauge), `txg_reconciliation_runs_total`, `txg_psp_requests_total{op,outcome}`, `txg_webhooks_total{outcome}` (ok/duplicate/bad_signature/stale)
- [x] обратная сверка stuck charging: payments в `charging` старше `TXG_RECONCILE_STUCK_SECONDS` → GET /charges/{id}; есть списание → `_recover_charge`; 404 → однократный outbox `ledger.charge_requested`; kind=`stuck_charging`, метрика `txg_reconciliation_mismatches{kind="stuck_charging"}`
- [x] Grafana: панели сверки, вебхуков и PSP на Overview; алерт `txg_reconciliation_mismatches > 0` дольше 2 интервалов
- [x] новые сервисы в compose, Prometheus и `docs/architecture.md` (§2–§6, §9); раздел «Денежное ядро» в README

Приёмка:
- [ ] `psp-emulator` с 10% 5xx, 10% таймаутов, 20% дублей и перестановкой вебхуков, 600 RPS 10 мин: ни одного двойного списания, `sum(captured)` по ledger равна сумме успешных списаний в отчёте PSP — **600 RPS на этом хосте недостижимы** (потолок с PSP ~300–450, `docs/architecture.md` §8). На 300 RPS (ledger ×5, payments ×4, psp ×3) 20+ мин: двойных списаний 0, суммы PSP и ledger совпали (724 699 списаний). Порог ждёт решения
- [ ] 5% потерянных вебхуков: `txg_reconciliation_mismatches` растёт, затем за 2 интервала reconciler возвращает его к 0 — на 300 RPS: метрика росла до ~1000, после выключения потерь вернулась к 0 за ~2,5 мин (grace 30 с + два интервала: ровно за 2 интервала при grace невозможно); все 2757 расхождений закрыты, суммы совпали. Формулировка ждёт решения
- [x] integration-тест: два параллельных возврата, которые вместе больше captured, — ровно один успешен, второй получает 409; возврат до capture — 409
- [x] integration-тест: вебхук с неверной подписью — 401, с `t` старше 5 мин — 401, повтор того же `provider_event_id` — 200 и один эффект
- [x] превышение суточного лимита не создаёт hold и списание, событие `ledger.limit_exceeded` есть в `ledger.v1`
- [x] Hypothesis-тесты проходят при `max_examples=500` и входят в `make test`

Иначе / сверх этапа: состояние эмулятора в Redis (масштабируется, порт на хост через `psp-lb`); webhook'и пачками (`/webhooks/psp:batch`); reconciler смотрит окно отчёта `TXG_RECONCILE_LOOKBACK_SECONDS` вместо суток.
