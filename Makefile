COMPOSE ?= docker compose
UV ?= uv
SERVICE ?=
SCALE_N ?= 1

.PHONY: up down infra logs scale train test test-one lint fmt migrate topics

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down -v

infra:
	$(COMPOSE) up -d kafka kafka-ui redis postgres otel-collector tempo loki prometheus grafana kafka-exporter kafka-init

logs:
	@if [ -z "$(s)" ]; then echo "usage: make logs s=<service>"; exit 1; fi
	$(COMPOSE) logs -f $(s)

scale:
	@if [ -z "$(s)" ] || [ -z "$(n)" ]; then echo "usage: make scale s=<service> n=<count>"; exit 1; fi
	$(COMPOSE) up -d --scale $(s)=$(n) --no-recreate $(s)

train:
	$(UV) run python -m txguard.ml.train

test:
	$(UV) run pytest

test-one:
	@if [ -z "$(t)" ]; then echo "usage: make test-one t=tests/path::test_name"; exit 1; fi
	$(UV) run pytest $(t)

lint:
	$(UV) run ruff check src tests scripts
	$(UV) run ruff format --check src tests scripts
	$(UV) run mypy

fmt:
	$(UV) run ruff check --fix src tests scripts
	$(UV) run ruff format src tests scripts

migrate:
	$(UV) run alembic upgrade head

topics:
	$(UV) run python scripts/create_topics.py --bootstrap $${TXG_KAFKA_BOOTSTRAP:-localhost:29092}
