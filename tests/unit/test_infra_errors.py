from __future__ import annotations

import pytest
from aiokafka.errors import KafkaConnectionError
from asyncpg.exceptions import ConnectionDoesNotExistError, StringDataRightTruncationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from sqlalchemy.exc import DBAPIError, IntegrityError

from txguard.common.errors import InfrastructureError, PermanentError, is_infrastructure_error


def _sa(orig: Exception) -> DBAPIError:
    return DBAPIError("stmt", {}, orig)


@pytest.mark.parametrize(
    "exc",
    [
        RedisConnectionError("down"),
        KafkaConnectionError("down"),
        ConnectionRefusedError(),
        TimeoutError(),
        _sa(ConnectionDoesNotExistError("closed")),
        InfrastructureError("x"),
    ],
)
def test_transient_errors_wait(exc: Exception) -> None:
    assert is_infrastructure_error(exc)


@pytest.mark.parametrize(
    "exc",
    [
        ValueError("bad"),
        PermanentError("schema"),
        ResponseError("WRONGTYPE"),
        IntegrityError("stmt", {}, Exception("duplicate key")),
        _sa(StringDataRightTruncationError("value too long")),
    ],
)
def test_data_errors_do_not_wait(exc: Exception) -> None:
    assert not is_infrastructure_error(exc)


def test_cause_chain() -> None:
    try:
        try:
            raise RedisConnectionError("down")
        except RedisConnectionError as inner:
            raise RuntimeError("handler failed") from inner
    except RuntimeError as outer:
        assert is_infrastructure_error(outer)
