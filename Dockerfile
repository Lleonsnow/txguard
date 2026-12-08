FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim AS builder

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable

FROM python:3.13-slim-bookworm AS runtime

RUN groupadd --gid 1000 txguard \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash txguard

WORKDIR /app

COPY --from=builder --chown=1000:1000 /app/.venv /app/.venv
COPY --from=builder --chown=1000:1000 /app/src /app/src
COPY --chown=1000:1000 scripts ./scripts
COPY --chown=1000:1000 migrations ./migrations
COPY --chown=1000:1000 dashboard ./dashboard
COPY --chown=1000:1000 alembic.ini pyproject.toml README.md ./

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER 1000:1000

CMD ["python", "-m", "txguard.services.ingest_api"]
