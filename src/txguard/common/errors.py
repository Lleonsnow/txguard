from __future__ import annotations

from aiokafka import errors as kafka_errors
from asyncpg import exceptions as pg_errors
from redis import exceptions as redis_errors
from sqlalchemy import exc as sa_errors


class PermanentError(Exception):
    """Non-retryable processing error (schema/validation)."""


class InfrastructureError(Exception):
    """Temporary infrastructure failure; wait and retry without DLQ."""


_TRANSIENT: tuple[type[BaseException], ...] = (
    OSError,
    redis_errors.ConnectionError,
    redis_errors.TimeoutError,
    pg_errors.PostgresConnectionError,
    pg_errors.CannotConnectNowError,
    pg_errors.TooManyConnectionsError,
    pg_errors.OperatorInterventionError,
    sa_errors.TimeoutError,
    kafka_errors.KafkaConnectionError,
    kafka_errors.KafkaTimeoutError,
    kafka_errors.NodeNotReadyError,
    kafka_errors.RequestTimedOutError,
)


def is_infrastructure_error(exc: BaseException) -> bool:
    """Connection loss or timeout anywhere in the cause chain; data/constraint errors are not."""
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (InfrastructureError, *_TRANSIENT)):
            return True
        if isinstance(current, sa_errors.DBAPIError) and (
            current.connection_invalidated
            or (isinstance(current.orig, BaseException) and is_infrastructure_error(current.orig))
        ):
            return True
        current = current.__cause__ or current.__context__
    return False
