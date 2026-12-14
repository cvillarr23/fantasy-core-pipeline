"""Dependency checks behind GET /v1/health (src/api/routes.py)."""
import logging

import pika

from src.database import get_db_cursor
from src.queue_contracts import AMQP_URL

logger = logging.getLogger("HealthService")


class DatabaseUnavailableError(Exception):
    """Postgres didn't answer SELECT 1."""


class BrokerUnavailableError(Exception):
    """RabbitMQ refused or dropped a connection."""


def check_dependencies() -> None:
    """Checks Postgres, then RabbitMQ. Raises on the first one that's unreachable."""
    try:
        with get_db_cursor() as cursor:
            cursor.execute("SELECT 1;")
    except Exception as e:
        logger.error(f"Liveness probe failed database connection check: {e}")
        raise DatabaseUnavailableError(str(e)) from e

    try:
        params = pika.URLParameters(AMQP_URL)
        connection = pika.BlockingConnection(params)
        connection.close()
    except Exception as e:
        logger.error(f"Liveness probe failed message broker connection check: {e}")
        raise BrokerUnavailableError(str(e)) from e
