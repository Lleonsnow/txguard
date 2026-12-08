# Архитектура txguard

## 1. Поток данных

```
 dashboard (ползунок RPS / fraud rate / режим)
     │ POST /config
     ▼
 loadgen-control ──HSET + PUBLISH loadgen.control──► Redis ──► loadgen процессы ×N
                                                                 │
                         режим http ┌────────────────────────────┤ режим kafka
                                    ▼                            │
                    ingest-api (FastAPI)                         │
                       │ одна транзакция БД                       │
                       ▼                                         │
              Postgres: transactions + outbox                    │
                       │ outbox-relay                            │
                       ▼                                         ▼
              ┌──────────── Kafka: transactions.v1 (key=account_id, 12 партиций) ─┐
              ▼                                                                   ▼
        feature-worker ── окна в Redis ──► transactions.enriched.v1         ledger-service
                                                │                        (hold средств)
                                                ▼                              ▲
                                       scoring-worker ×N                       │
                              (батч → ProcessPoolExecutor → sklearn)           │
                                                │                              │
                                                ▼ transactions.scored.v1       │
                                       decision-service ──► decisions.v1 ──────┘
                                                │                     (capture / release = компенсация)
                                                ▼ PUBLISH alerts.* / stats.tick
                                        Redis PubSub
                                                ▼
                                        ws-gateway ×N ──WebSocket──► dashboard
```

Денежный путь (`TXG_PSP_ENABLED=true`): approve не делает capture сразу, а уходит во внешний PSP.

```
 decision.made approve ──► ledger-service: payments(status=charging) + ledger.charge_requested ──► ledger.v1
                                                                                                     │
                                                                                          payments-service
                                                                                                     │ POST /charges (Idempotency-Key)
                                                                                                     ▼
                                                                                       psp-emulator :8003
                                                                                                     │ webhook (HMAC, X-PSP-Signature)
                                                                                                     ▼
              ingest-api POST /webhooks/psp ──► psp_events (UNIQUE provider_event_id) + outbox ──► payments.v1
                                                                                                     │
                                         ledger-service: psp.charge_succeeded → capture, psp.charge_failed → release

 POST /transactions/{id}/refunds (Idempotency-Key) ──► refunds + outbox refund.requested ──► payments.v1
   ──► payments-service ──► PSP POST /refunds ──► webhook psp.refund_succeeded ──► ledger-service: refund (ledger.funds_refunded)

 reconciler (раз в TXG_RECONCILE_INTERVAL_SECONDS): PSP GET /settlements ↔ ledger capture/refund
   ──► reconciliation_issues; потерянный webhook: GET /charges/{id} или GET /refunds/{id} → psp_events + outbox
   ──► обратная сверка: payments.status=charging старше TXG_RECONCILE_STUCK_SECONDS → GET /charges/{id};
       есть списание → recover webhook; 404 → outbox ledger.charge_requested (kind=stuck_charging)
```

## 2. Сервисы

| Сервис | Модуль | Модель конкурентности | Вход | Выход | Порт |
|---|---|---|---|---|---|
| ingest-api | `services.ingest_api` | asyncio (uvicorn) | HTTP (в т.ч. `POST /webhooks/psp`, `POST /transactions/{id}/refunds`) | Postgres (tx + outbox) | 8000 |
| outbox-relay | `services.outbox_relay` | asyncio, батчи под `pg_try_advisory_xact_lock`: N инстансов, публикует один (HA без нарушения порядка) | outbox | `transactions.v1` | 9101 (metrics) |
| feature-worker | `services.feature_worker` | asyncio, параллельно по ключам, последовательно внутри ключа | `transactions.v1` | `transactions.enriched.v1` | 9102 |
| scoring-worker | `services.scoring_worker` | asyncio + `ProcessPoolExecutor` (батчи) | `transactions.enriched.v1` | `transactions.scored.v1` | 9103 |
| decision-service | `services.decision_service` | asyncio | `transactions.scored.v1` | `decisions.v1`, PubSub `alerts.*`, `stats.tick` | 9104 |
| ledger-service | `services.ledger_service` | asyncio, микробатч: до 200 событий в одной транзакции БД, до 4 батчей одновременно | `transactions.v1`, `decisions.v1`, `payments.v1` | Postgres (ledger, payments), `ledger.v1` | 9105 |
| payments-service | `services.payments_service` | asyncio, httpx к PSP (семафор 128, pool 128); 5xx/таймаут — `InfrastructureError`, 4xx — DLQ; на нагрузке масштабируется (`make scale`) | `ledger.v1` (`ledger.charge_requested`), `payments.v1` (`refund.requested`, `psp.refund_failed`) | HTTP PSP `/charges`, `/refunds` | 9106 (metrics) |
| psp-emulator | `services.psp_emulator` | asyncio (uvicorn), состояние и конфиг сбоев в Redis, поэтому масштабируется; на хост порт публикует `psp-lb` (nginx); идемпотентность по `Idempotency-Key` (запись одним Lua-скриптом), webhook'и с HMAC пачками на `/webhooks/psp:batch`; сбои через `TXG_PSP_*` и `POST /config` | HTTP | webhook → ingest-api `/webhooks/psp` | 8003 |
| reconciler | `services.reconciler` | asyncio, цикл раз в `TXG_RECONCILE_INTERVAL_SECONDS`, под `pg_try_advisory_xact_lock` (один активный инстанс) | PSP `/settlements`, Postgres | `reconciliation_issues`, outbox (`payments.v1`) | 9107 (metrics) |
| ws-gateway | `services.ws_gateway` | asyncio, 1 подписка PubSub → fan-out на WS-клиенты через очередь на клиента (1000 кадров, при переполнении кадр отбрасывается, `txg_ws_dropped_total`) | PubSub | WebSocket `/ws`, статика `dashboard/` | 8001 |
| loadgen | `services.loadgen` | `multiprocessing` (N процессов) × asyncio: token bucket + `TXG_LOADGEN_CONCURRENCY` параллельных отправителей на процесс | PubSub `loadgen.control` | HTTP ingest-api или `transactions.v1` | 8002 (control API + metrics) |

Метрики каждого сервиса: `/metrics` на указанном порту. У HTTP-сервисов это тот же порт.

## 3. Kafka

| Топик | Партиции | Ключ | Retention | Продюсер | Consumer groups |
|---|---|---|---|---|---|
| `transactions.v1` | 12 | account_id | 24h | outbox-relay, loadgen(kafka) | `feature-worker`, `ledger-service` |
| `transactions.enriched.v1` | 12 | account_id | 24h | feature-worker | `scoring-worker` |
| `transactions.scored.v1` | 12 | account_id | 24h | scoring-worker | `decision-service` |
| `decisions.v1` | 12 | account_id | 7d | decision-service | `ledger-service` |
| `ledger.v1` | 6 | account_id | 7d | ledger-service | `payments-service` (остальные события — для аудита и replay) |
| `payments.v1` | 12 | account_id | 7d | outbox-relay (webhook'и PSP, refund-запросы, reconciler) | `ledger-service`, `payments-service` |
| `<topic>.retry.v1` | 3 | исходный | 24h | базовый consumer | та же группа |
| `<topic>.dlq.v1` | 1 | исходный | 14d | базовый consumer | — (разбор вручную) |

Семантика доставки:
- Продюсер: `acks=all`, `enable_idempotence=True`, `linger_ms=5`, `max_batch_size=262144`, сжатие `lz4`.
- Консьюмер: `enable_auto_commit=False`. Offset коммитится после успешной обработки (at-least-once), по партиции только непрерывный префикс завершённых offset'ов, потому что обработка параллельна по ключам. Коммит раз в секунду и при rebalance/остановке; в полёте до `TXG_MAX_INFLIGHT` задач.
- Redis-пул блокирующий (`TXG_REDIS_MAX_CONNECTIONS`): задачи ждут свободное соединение. Пул redis-py по умолчанию при inflight больше 100 бросает `Too many connections`, и события уходят в retry.
- Идемпотентность: перед обработкой проверяется `idem:{group}:{event_id}`, ключ ставится **только после** успеха. Ставить его до обработки нельзя: kill -9 посреди обработки превратит событие в «дубль» и оно потеряется. Падение между handler и `SET` даёт повторную обработку, поэтому побочные эффекты должны быть идемпотентны сами (UNIQUE в ledger).
- Retry: при временной ошибке до 3 попыток в процессе с экспоненциальной паузой. Если не помогло, событие уходит в `.retry.v1` с заголовками `x-attempt` и `x-not-before` (пауза 1, 2, 4, 8 с: консьюмер ждёт до этого момента, прежде чем обработать), после `x-attempt>=5` в `.dlq.v1` с заголовками `x-error`, `x-original-topic`. Невалидное событие (не прошло схему) сразу идёт в DLQ.
- Недоступность инфраструктуры (обрыв соединения или таймаут Redis, Postgres, Kafka — по цепочке причин, `common/errors.py`) попыток не тратит: консьюмер ждёт с паузой 0.5 → 8 с и повторяет то же событие, `outcome=infra`. Ошибки данных (constraint, тип, Lua `ResponseError`) идут обычным путём retry → DLQ, иначе одно ядовитое событие навсегда заняло бы цепочку ключа и остановило коммит партиции.
- Rebalance: `ConsumerRebalanceListener`. В `on_partitions_revoked` дождаться задач по отзываемым партициям и закоммитить их offset. Метрика `txg_rebalances_total`.
- Сервисы приложения в compose: `restart: unless-stopped` и `init: true` (PID 1 — tini, он пробрасывает SIGTERM; `kill -9` по python — настоящее падение, а `docker kill` Docker считает ручной остановкой и не перезапускает).
- Graceful shutdown по SIGTERM: перестать брать новые сообщения, дождаться in-flight задач (таймаут 25 с), закоммитить, закрыть продюсер.

### Что такое rebalance
Это не балансировщик нагрузки. Партиции топика распределяются между инстансами одной consumer group. Когда инстанс добавляется (`make scale`), падает или долго не отвечает (`max.poll.interval.ms`), Kafka перераспределяет партиции. Во время rebalance (eager-протокол в aiokafka) группа ненадолго останавливается, и lag растёт. В Grafana это видно так: всплеск lag, затем рост throughput после добавления инстансов.

## 4. События

Общий envelope, JSON (Pydantic v2):

```
event_id: UUIDv7
event_type: str          # "transaction.created"
event_version: int       # 1
occurred_at: datetime    # UTC
producer: str            # имя сервиса
payload: <схема события>
```

Заголовки Kafka: `traceparent`, `tracestate`, `event-type`, `x-attempt` (опционально).

| event_type | Топик | Payload |
|---|---|---|
| `transaction.created` | transactions.v1 | `transaction_id, account_id, merchant_id, mcc, amount: Decimal, currency, country, device_id, ip, channel (card_present/ecom/p2p), created_at` |
| `transaction.enriched` | transactions.enriched.v1 | `transaction` (как выше) + `features: FeatureVector` |
| `transaction.scored` | transactions.scored.v1 | `transaction_id, account_id, amount, created_at, score: float, model_version, rules_hit: list[str], features` |
| `decision.made` | decisions.v1 | `transaction_id, account_id, amount, decision (approve/review/decline), reasons: list[str], score, created_at` |
| `ledger.funds_held` / `ledger.funds_captured` / `ledger.funds_released` | ledger.v1 | `transaction_id, account_id, amount, balance_after` |
| `ledger.charge_requested` | ledger.v1 | `transaction_id, account_id, amount` |
| `ledger.limit_exceeded` | ledger.v1 | `transaction_id, account_id, amount, reason` |
| `ledger.funds_refunded` | ledger.v1 | `transaction_id, account_id, refund_id, amount, balance_after` |
| `psp.charge_succeeded` | payments.v1 | `transaction_id, account_id, amount, provider_event_id, provider_charge_id, occurred_at` |
| `psp.charge_failed` | payments.v1 | `transaction_id, account_id, amount, provider_event_id, provider_charge_id, reason, occurred_at` |
| `psp.refund_succeeded` | payments.v1 | `transaction_id, account_id, refund_id, amount, provider_event_id, provider_refund_id, occurred_at` |
| `psp.refund_failed` | payments.v1 | `transaction_id, account_id, refund_id, amount, provider_event_id, reason, occurred_at` |
| `refund.requested` | payments.v1 | `transaction_id, account_id, refund_id, amount, idempotency_key, occurred_at` |

`FeatureVector` (рассчитывается в `domain/features.py`, тот же код используется при обучении; совпадение Redis-окон с обучающими проверяет `tests/integration/test_feature_windows.py`; все окна, включая `seconds_since_last_tx`, ограничены 24 часами):
`tx_count_1m, tx_count_1h, amount_sum_1h, amount_avg_24h, amount_ratio_to_avg, distinct_countries_24h, distinct_devices_24h, seconds_since_last_tx, is_new_device, is_night, mcc_risk, channel`.

Saga в ledger-service: `transaction.created` → hold. Затем `decision.made` approve → capture, decline → release (компенсация), review → hold остаётся. Транзакция и решение приходят из разных топиков, порядок между ними не гарантирован: если `decision.made` пришёл раньше hold, ledger ставит hold сам в той же транзакции БД, а поздний `transaction.created` становится no-op (UNIQUE). Ждать hold через retry нельзя: под нагрузкой это петля, где отставание по `transactions.v1` порождает retry, а retry увеличивает отставание. Транзакция рассчитывается один раз: повторная доставка в feature/scoring порождает новое решение с новым `event_id`, и если оно отличается (approve после decline), ledger ничего не меняет и возвращает уже записанный исход.

Денежное ядро (`TXG_PSP_ENABLED=true`): hold проверяет лимиты (`account_limits`, иначе `TXG_LIMIT_PER_TX` / `TXG_LIMIT_DAILY` по сумме hold за UTC-сутки); при превышении hold не ставится и публикуется `ledger.limit_exceeded`. Approve переводит платёж в `charging` и публикует `ledger.charge_requested`; capture или release делает уже webhook PSP (`psp.charge_succeeded` / `psp.charge_failed`). Статусы `payments` (`domain/payments.py`): `charging → captured → partially_refunded → refunded`, либо `charging → failed`. Webhook дедуплицируется по `provider_event_id` (UNIQUE в `psp_events`), подпись HMAC-SHA256 с меткой времени (окно 5 мин). Refund резервирует сумму в `payments.reserved` при приёме запроса; `psp.refund_succeeded` переносит её в `refunded`, `psp.refund_failed` возвращает резерв (оба — только при переходе `refunds.status` из `pending`, поэтому повторная доставка безопасна). Decline после approve ничего не меняет: списание уже запрошено, исход решает PSP. При `TXG_PSP_ENABLED=false` approve делает capture сразу, как раньше (режим для нагрузки).

Каждая операция ledger — один атомарный SQL (`INSERT … ON CONFLICT` + `UPDATE accounts`), без `SELECT FOR UPDATE`. События копятся в батч и коммитятся одной транзакцией: при коммите на каждое событие потолок задаёт fsync WAL (~1400 коммитов/с), и масштабирование не помогает. Внутри батча события сортируются по счёту (единый порядок блокировок между инстансами); если батч упал, события применяются по одному, и ошибка достаётся только виновному.

## 5. Redis

| Ключ / канал | Тип | Назначение | TTL |
|---|---|---|---|
| `feat:{account_id}:tx` | ZSET (score=ts, member=`tx_id:amount`) | точные окна count/sum 1m/1h | ~1h |
| `feat:{account_id}:buckets` | HASH (`c:{hour}`, `s:{hour}`, `last_ts`) | 24h агрегаты часовыми бакетами; `seconds_since_last_tx` тоже ограничен 24h | ~25h |
| `feat:{account_id}:snap` | HASH (member → снимок признаков) | повторная доставка того же события возвращает тот же снимок и ничего не обновляет | ~1h |
| `feat:{account_id}:countries` | ZSET (member=country) | distinct countries 24h | 24h |
| `feat:{account_id}:devices` | ZSET (member=device_id) | distinct devices / new device | 30d |
| `idem:{group}:{event_id}` | STRING (`EXISTS` до обработки, `SET EX` после успеха) | идемпотентность консьюмеров: окно покрывает повторную доставку (rebalance, рестарт, retry-топик), а не сутки — при 1000 tx/s пять групп пишут ~5000 ключей/с, 24h заняли бы десятки ГБ | 15 min (`TXG_IDEMPOTENCY_TTL_SECONDS`) |
| `loadgen:config` | HASH | текущие `rps, fraud_rate, mode, accounts` | — |
| `loadgen.control` | PubSub канал | изменение конфига рассылается всем процессам loadgen | — |
| `alerts.decline`, `alerts.review` | PubSub каналы | алерты в дашборд | — |
| `stats.tick` | PubSub канал | агрегаты раз в секунду от decision-service | — |

Обновление окон признаков: Lua-скрипт через `EVALSHA` за один round-trip. Точные `tx_count_1m` / `tx_count_1h` / `amount_sum_1h` считаются по ZSET ~1h; `amount_sum_24h` / `tx_count_24h` — сумма часовых бакетов (текущий час + 23 предыдущих). Loadgen по умолчанию раскладывает поток на 100k счетов (`lg-000000…`).

Почему здесь Redis PubSub, а не Kafka: алерты и управление loadgen нужны «здесь и сейчас» всем подписчикам, хранить и перечитывать их не требуется, задержка важнее гарантий. Всё, что должно переживать сбой, идёт через Kafka.

## 6. Postgres

- `transactions` (PK `transaction_id`): сырая транзакция.
- `outbox` (`id bigserial, aggregate_id, topic, key, payload jsonb, headers jsonb, created_at, published_at null`). Индекс по `published_at IS NULL`.
- `accounts` (`account_id, balance, held`), `ledger_entries` (`id, transaction_id, account_id, kind, amount, refund_id null, created_at`). Частичные уникальные индексы: `(transaction_id, kind) WHERE refund_id IS NULL` (hold/capture/release) и `(refund_id) WHERE kind = 'refund'` (несколько частичных refund на транзакцию). Они обеспечивают идемпотентность ledger.
- `payments` (PK `transaction_id`, `account_id, status, amount, captured, refunded, reserved, updated_at`): состояние платежа в PSP; `reserved` — сумма возвратов в полёте.
- `refunds` (PK `refund_id`, `transaction_id, amount, status, idempotency_key` UNIQUE, `created_at`).
- `psp_events` (`id, provider_event_id` UNIQUE, `event_type, payload jsonb, created_at`): входящие webhook'и, дедупликация.
- `account_limits` (PK `account_id`, `per_tx, daily`): индивидуальные лимиты; без строки действуют `TXG_LIMIT_*`.
- `reconciliation_issues` (`id, kind` (`missing_webhook`/`missing_refund_webhook`/`amount_mismatch`/`stuck_charging`), `transaction_id, detail jsonb, resolved_at null, created_at`).

## 7. ML

- `domain/synthetic.py`: генератор транзакций с параметрами `fraud_rate` и сценариями фрода (card testing: серия мелких сумм; account takeover: новое устройство и страна плюс крупная сумма; ночная серия). Его используют и loadgen, и обучение.
- `ml/train.py`: генерирует N транзакций, считает признаки тем же `domain/features.py` (in-memory окна), обучает `HistGradientBoostingClassifier`, пишет `models/model-<version>.joblib` и `models/metrics.json` (ROC-AUC, PR-AUC).
- scoring-worker: копит батч до `TXG_SCORING_BATCH_SIZE=256` или `TXG_SCORING_BATCH_MS=20` мс и отдаёт в пул только векторы признаков (`score_feature_rows`); в полёте до `TXG_SCORING_PROCESSES` батчей одновременно (по умолчанию `os.cpu_count()`). Модель загружается в `initializer` с `OMP_NUM_THREADS=1`. Правила (`domain/rules.py`) дешёвые и считаются в основном процессе. `TXG_MAX_INFLIGHT` у scoring-worker должен быть больше размера батча, иначе батч не наберётся.
- Пороги решения (`domain/decision.py`): `score >= 0.9` → decline, `>= 0.6` → review, иначе approve. Сработавшее жёсткое правило (`hard`) означает decline независимо от score. Два и более мягких правила (`soft`) повышают approve до review.

## 8. Управление нагрузкой (ползунок)

Dashboard (`dashboard/index.html`, раздаётся ws-gateway):
- ползунок RPS, логарифмическая шкала 100 → 100 000;
- ползунок fraud rate 0–20 %;
- переключатель режима `http` / `kafka`;
- живые счётчики из `stats.tick` (approve/review/decline в секунду, e2e p99), лента алертов;
- ссылки и iframe на дашборды Grafana.

Цепочка: `POST :8002/config {rps, fraud_rate, mode}` → `HSET loadgen:config` + `PUBLISH loadgen.control` → каждый из N процессов loadgen ставит себе лимит `rps / N` в token bucket. При старте процесс читает `HGETALL loadgen:config`.

Режимы:
- `http`: полный путь через ingest-api, Postgres и outbox. Замер k6 (`load/http.js`, `POST /transactions`): один процесс ingest-api упирается в CPU на ~350 req/s (p99 0.44 с), на 250 req/s p99 56 мс; Postgres при этом загружен меньше чем наполовину. Для большего — `POST /transactions:batch` или несколько процессов uvicorn.
- `kafka`: loadgen пишет `transaction.created` прямо в `transactions.v1`, минуя HTTP и БД. Сам loadgen (4 процесса) выдаёт до ~30k событий/с точно по цели и около 33k при цели 100k (упирается в CPU).

`fraud_rate` означает долю строк-фрода в потоке, а не долю серий.

Потолок конвейера (замер на 16 ядрах, всё в одном compose): транзакция проходит пять консьюмеров (feature, scoring, decision и дважды ledger). Один feature-worker обрабатывает ~1700 сообщений/с (было ~1000 до hiredis, `max_batch_size` и бакетов), scoring и decision успевают за ним; ledger обрабатывает ~1000–1180 сообщений/с в зависимости от загрузки хоста, то есть ~500–590 tx/s (два события на транзакцию). Повторный A/B после этапа 7 в одинаковых условиях: ~973 до и ~1002 после, проверка лимитов в hold регрессии не дала. В режиме `TXG_PSP_ENABLED=false` payments-service всё равно читает `ledger.v1` и занимает почти ядро — на замерах без PSP его стоит остановить. С масштабированием полный конвейер вместе с ledger держит ~900–1000 tx/s, дальше упирается в CPU хоста; без ledger — до ~2000–2500 решений/с. Цифры выше этого показывают рост lag, а не обработку.

С денежным ядром (`TXG_PSP_ENABLED=true`, `TXG_TRACE_SAMPLE_RATIO=0.01`, ledger ×5, payments ×4, psp-emulator ×3, сбои PSP 10% 5xx / 10% таймаутов / 20% дублей): 300 RPS держатся без роста lag, 450 — край (lag ledger или payments растёт), 600 на этом хосте недостижимы. На транзакцию приходится ~4 события ledger и ~4 события payments-service плюс webhook через ingest-api и outbox.

Сценарий демонстрации (проверен на 900 RPS, `TXG_PSP_ENABLED=false`): поднять RPS → ledger-service первым упирается в CPU → в Grafana растёт consumer lag → `make scale s=ledger-service n=3` и `make scale s=feature-worker n=2` → rebalance (пауза, всплеск) → throughput ledger растёт примерно вдвое, lag уходит за ~4 минуты.

## 9. Наблюдаемость

Трейсинг (OpenTelemetry SDK, OTLP gRPC → `otel-collector:4317`):
- автоинструментация FastAPI, asyncpg/SQLAlchemy, redis;
- для Kafka своя обёртка в `common/kafka`: span `publish <topic>` (kind=PRODUCER) с инъекцией `traceparent` в заголовки; span `process <topic>` (kind=CONSUMER), родитель берётся из заголовков. Атрибуты `messaging.*` по semconv;
- батчи: spans `score_batch` (scoring, внутри пула трейсинг не ведётся) и `ledger_batch` — дочерние к первому семплированному сообщению батча, на остальные ставятся links. Без родителя они стали бы отдельными корневыми трейсами на каждый батч;
- семплирование: `parentbased_traceidratio`, `TXG_TRACE_SAMPLE_RATIO` (по умолчанию 1.0, на высокой нагрузке 0.01; одна переменная для всего compose: `TXG_TRACE_SAMPLE_RATIO=0.01 make up`). В режиме kafka решение принимает loadgen как корень трейса. Замер на 600 RPS: 1.0 против 0.01 стоит +15% CPU воркеров, +20% loadgen и e2e p99 0.12 против 0.07 с.

Метрики (`prometheus_client`; exemplars с `trace_id` на гистограммах):

| Метрика | Тип | Лейблы |
|---|---|---|
| `txg_events_consumed_total` | counter | service, topic, outcome (ok/retry/dlq/duplicate/infra; infra — каждая пауза ожидания инфраструктуры) |
| `txg_events_produced_total` | counter | service, topic |
| `txg_event_processing_seconds` | histogram | service, topic |
| `txg_e2e_latency_seconds` | histogram | decision (от `created_at` до решения) |
| `txg_decisions_total` | counter | decision |
| `txg_scoring_batch_size` | histogram | — |
| `txg_scoring_batch_seconds` | histogram | — |
| `txg_process_pool_inflight` | gauge | — |
| `txg_inflight_tasks` | gauge | service |
| `txg_rebalances_total` | counter | service, group |
| `txg_outbox_pending` | gauge | — |
| `txg_loadgen_target_rps` / `txg_loadgen_sent_total` | gauge / counter | mode, process |
| `txg_ws_connections` | gauge | instance |
| `txg_ws_dropped_total` | counter | instance |
| `txg_reconciliation_mismatches` | gauge | kind (missing_webhook/missing_refund_webhook/amount_mismatch/stuck_charging — за последний прогон; open — незакрытые issues) |
| `txg_reconciliation_runs_total` | counter | — |
| `txg_psp_requests_total` | counter | op (charge/refund), outcome (ok/4xx/5xx/timeout/error) |
| `txg_webhooks_total` | counter | outcome (ok/duplicate/bad_signature/stale) |
| `http_*` | стандартные метрики FastAPI-инструментации | — |

Consumer lag снимает `kafka-exporter` (`kafka_consumergroup_lag`).

Логи: structlog пишет JSON в stdout и одновременно шлёт запись по OTLP (`common/logging.py`) → OTel Collector → Loki (`/otlp`). Поля события (`trace_id, span_id, event_id, topic, partition, offset`) попадают в structured metadata, индексируется только метка `service_name`. Из лога в трейс ведёт derived field по `trace_id`, из трейса в логи ведёт `tracesToLogsV2` с запросом `{service_name=…} | trace_id=…`.

Дашборды Grafana (provisioning из `deploy/grafana/`):
1. **Overview**: target vs actual RPS, throughput по сервисам, e2e p50/p95/p99 (с exemplars → Tempo), решения в секунду, consumer lag по группам, rebalances, CPU на инстанс (кто упёрся в ядро), число инстансов по сервисам, запросы к PSP, webhook'и, расхождения сверки.
2. **Workers**: inflight, размер и время батча скоринга, загрузка пула, retry/DLQ.
3. **Infra**: Kafka (exporter), Redis, Postgres (опционально exporters).

Алерты (Prometheus rules, для демонстрации): lag > 10k в течение 1 мин, DLQ rate > 0, e2e p99 > 2 s, `txg_reconciliation_mismatches > 0` в течение 2 мин (два прогона сверки по умолчанию).

Переменные денежного ядра: `TXG_PSP_ENABLED` (по умолчанию `true`; `false` — capture сразу при approve, для нагрузки), `TXG_PSP_BASE_URL`, `TXG_PSP_WEBHOOK_URL`, `TXG_PSP_WEBHOOK_SECRET`, `TXG_PSP_HTTP_TIMEOUT_S` (по умолчанию 1 с); сбои эмулятора: `TXG_PSP_FAIL_5XX_RATE`, `TXG_PSP_TIMEOUT_RATE`, `TXG_PSP_DELAY_MS`, `TXG_PSP_WEBHOOK_DUP_RATE`, `TXG_PSP_WEBHOOK_REORDER_DELAY_MS`, `TXG_PSP_WEBHOOK_LOSS_RATE`, `TXG_PSP_DECLINE_RATE` (доля `charge.failed` с HTTP 200); лимиты `TXG_LIMIT_PER_TX`, `TXG_LIMIT_DAILY`; `TXG_RECONCILE_INTERVAL_SECONDS` (60), `TXG_RECONCILE_GRACE_SECONDS` (30: моложе — webhook ещё может быть в пути), `TXG_RECONCILE_LOOKBACK_SECONDS` (300: окно отчёта PSP; отчёт за сутки на сотнях тысяч списаний не укладывается в таймаут), `TXG_RECONCILE_STUCK_SECONDS` (300: payments в charging без прогресса — обратная сверка), `TXG_RECONCILE_HTTP_TIMEOUT_S` (30).

## 10. Порты (хост)

| Компонент | Порт |
|---|---|
| ingest-api | 8000 |
| ws-gateway + dashboard | 8001 |
| loadgen control | 8002 |
| psp-emulator | 8003 |
| Kafka (external) | 29092 |
| Kafka UI (kafbat/kafka-ui) | 8085 |
| kafka-exporter | 9308 |
| Postgres | 5433 |
| Redis | 6380 |
| Grafana | 3000 |
| Prometheus | 9090 |
| Tempo | 3200 |
| Loki | 3100 |
| OTel Collector | 4317 (gRPC), 4318 (HTTP) |
