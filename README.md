# txguard

[![CI](https://github.com/Lleonsnow/txguard/actions/workflows/ci.yml/badge.svg)](https://github.com/Lleonsnow/txguard/actions/workflows/ci.yml)

Учебный highload event-driven антифрод: Kafka → признаки → ML-скоринг → решения → ledger, с ползунком нагрузки в браузере и полной наблюдаемостью в Grafana.

Подробности: [`docs/architecture.md`](docs/architecture.md), [`docs/roadmap.md`](docs/roadmap.md).

## Запуск за 3 команды

```bash
uv sync
make train    # модель для scoring-worker
make up       # весь стек
```

Дашборд с ползунком: http://localhost:8001 · Grafana Overview: http://localhost:3000/d/txg-overview · ingest: http://localhost:8000

## Архитектура (кратко)

loadgen (или k6 через ingest-api + outbox) → `transactions.v1` → feature-worker (окна в Redis) → scoring-worker (микробатчи в ProcessPool) → decision-service → ledger-service (saga в Postgres). Алерты и `stats.tick` идут через Redis PubSub → ws-gateway → браузер. Трейсы, метрики и логи: OpenTelemetry → Tempo / Prometheus / Loki → Grafana.

## Денежное ядро

При approve ledger-service не делает capture сразу: платёж переходит в `charging`, в `ledger.v1` уходит `ledger.charge_requested`, payments-service вызывает PSP (`psp-emulator`, http://localhost:8003). PSP присылает подписанный HMAC webhook в ingest-api (`POST /webhooks/psp`), тот дедуплицирует его по `provider_event_id` и через outbox публикует в `payments.v1`; ledger-service делает capture (успех) или release (отказ). Refund: `POST /transactions/{id}/refunds` с `Idempotency-Key`. Reconciler раз в `TXG_RECONCILE_INTERVAL_SECONDS` сверяет settlements PSP с ledger и восстанавливает потерянные webhook'и. Лимиты на hold: `TXG_LIMIT_PER_TX`, `TXG_LIMIT_DAILY`.

Для нагрузочных прогонов PSP отключается: `TXG_PSP_ENABLED=false make up` (approve делает capture сразу, как до денежного ядра). Сбои PSP задаются `TXG_PSP_FAIL_5XX_RATE`, `TXG_PSP_TIMEOUT_RATE`, `TXG_PSP_WEBHOOK_DUP_RATE`, `TXG_PSP_WEBHOOK_LOSS_RATE` и др. (см. `.env.example`).

Порты: psp-emulator 8003, метрики payments-service 9106, reconciler 9107 (внутри compose).

## Результаты

Замеры на одной машине (16 ядер), весь стек в одном docker compose.

| Что | Результат |
|---|---|
| loadgen → Kafka (режим `kafka`, 4 процесса) | до ~30k событий/с точно по цели, ~33k при цели 100k (упор в CPU) |
| HTTP-путь, k6 → ingest-api → Postgres + outbox | ~350 req/s на процесс ingest-api (p99 0.44 с), на 250 req/s p99 56 мс |
| feature-worker, 1 инстанс | ~1700 сообщений/с (было ~1000 до hiredis, батча продюсера и часовых бакетов) |
| ledger-service, 1 инстанс | ~1180 сообщений/с ≈ 590 tx/s (микробатч, один коммит на батч) |
| Полный конвейер с ledger | ~900–1000 tx/s с масштабированием, дальше CPU хоста; e2e p99 0.17 с ниже потолка |
| Восстановление lag после `make scale` | 900 RPS, ledger 1 → 3: lag 85k → 0 примерно за 4 мин |

### Сценарий демонстрации и хаос в Grafana

![Overview во время хаос-прогона](docs/img/overview.png)

![Workers: ожидание инфраструктуры вместо retry/DLQ](docs/img/workers.png)

### Scoring: inline / ThreadPool / ProcessPool

```bash
uv run python scripts/bench_scoring.py
```

| Стратегия | строк/с | max задержка event loop, мс |
|---|---|---|
| inline | ~117k | ~9 |
| ThreadPool(4) | ~73k | ~3 |
| ProcessPool(4) | ~435k | ~3 |

## k6 (HTTP-путь)

```bash
docker compose stop loadgen   # чтобы не мешал
docker run --rm -i --network training_default \
  -e BASE_URL=http://ingest-api:8000 \
  grafana/k6 run - < load/http.js
docker compose start loadgen
```

Сценарий разгоняется до 2000 req/s и намеренно выходит за потолок одного ingest-api: порог `p(99)<2000ms` не проходит, видно, где начинается деградация.

## Хаос

```bash
./scripts/chaos.sh kill-worker feature-worker
./scripts/chaos.sh scale ledger-service 3
./scripts/chaos.sh kafka-restart
./scripts/chaos.sh redis-down 45
./scripts/chaos.sh postgres-down 45
```

Замер при фоновой нагрузке 300 RPS. «Восстановление» — время от конца воздействия до суммарного lag всех групп < 1000. Сообщения в DLQ и retry считались по end-offset'ам топиков.

| Сценарий | Что деградирует | Пик lag | Восстановление | retry / DLQ |
|---|---|---|---|---|
| kill -9 feature-worker | обработка его партиций стоит до рестарта | 8.2k | 20 с | 0 / 0 |
| kill -9 scoring-worker | то же, плюс пересоздание пула процессов | 4.8k | 31 с | 0 / 0 |
| kill -9 ledger-service | проводки стоят, повтор недокоммиченных событий | 7.8k | 21 с | 0 / 0 |
| `make scale` ledger 1 → 3 | короткая пауза группы (eager rebalance) | 1.2k | 13 с | 0 / 0 |
| рестарт Kafka | публикация и чтение стоят, продюсеры ждут | 2.2k | 26 с | 0 / 0 |
| Redis недоступен 45 с | окна признаков, идемпотентность, PubSub: воркеры ждут (`outcome=infra`), ws без `stats.tick` | 33k | 21 с | 0 / 0 |
| Postgres недоступен 45 с | ledger и ingest ждут, outbox копится | 29k | 14 с | 0 / 0 |

Повторная обработка после kill -9 не создаёт двойных эффектов: окна признаков возвращают тот же снимок для того же события, ledger рассчитывает транзакцию один раз.

## Решения и компромиссы

- **Outbox + `pg_try_advisory_xact_lock`** вместо `SKIP LOCKED`: несколько relay без нарушения порядка по ключу.
- **At-least-once + идемпотентность:** `EXISTS` до обработки, `SET` только после успеха (kill -9 посреди обработки не теряет событие). Окно идемпотентности 15 мин покрывает повторную доставку; 24 ч при 1000 tx/s заняли бы десятки ГБ Redis.
- **Инфраструктурные ошибки не ведут в DLQ:** при обрыве соединения консьюмер ждёт и повторяет; в DLQ попадают только ошибки данных.
- **Окна признаков:** 1m/1h точные (ZSET), 24h — часовые бакеты; тот же код считает признаки при обучении, совпадение проверяет тест.
- **Ledger:** атомарный SQL без `SELECT FOR UPDATE`, микробатч с одним коммитом (иначе потолок задаёт fsync WAL), ранний `decision.made` сам ставит hold.
- **Скоринг:** микробатчи в `ProcessPoolExecutor`, `OMP_NUM_THREADS=1` до загрузки модели; правила считаются в основном процессе.
- **Redis PubSub для алертов и управления loadgen:** важна задержка, а не сохранность; всё, что должно пережить сбой, идёт через Kafka.
- **Семплирование трейсов:** `TXG_TRACE_SAMPLE_RATIO` (loadgen по умолчанию 0.01); 1.0 против 0.01 стоит +15% CPU воркеров.
- **Python на hot path:** ~1700 сообщений/с на процесс — потолок одного asyncio-процесса; горизонтальное масштабирование ограничено 12 партициями и CPU хоста.
