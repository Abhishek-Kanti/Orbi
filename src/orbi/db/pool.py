"""PostgreSQL connection pools with isolated search_path and commit semantics.

Per DOC-HLD-002 Section B.3 / Section L.1 and EVAL-04 Finding 5:
- ``app_pool`` uses ``autocommit=False`` and ``search_path=orbi_app,public``.
- ``checkpoint_pool`` uses ``autocommit=True`` and ``search_path=langgraph_checkpoints,public``
  because LangGraph's ``PostgresSaver`` requires autocommit connections.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from orbi.config import OrbiSettings


class DatabasePools:
    """Manages isolated `orbi_app`, `orbi_memory`, and `langgraph_checkpoints` pools."""

    def __init__(self, settings: OrbiSettings) -> None:
        self._settings = settings
        dsn = settings.psycopg_database_url

        self._app_pool: ConnectionPool[psycopg.Connection[dict[str, Any]]] = ConnectionPool(
            conninfo=dsn,
            min_size=settings.db_pool_min_size,
            max_size=settings.db_pool_max_size,
            open=False,
            kwargs={
                "autocommit": False,
                "row_factory": dict_row,
                "options": "-c search_path=orbi_app,public",
            },
        )
        self._memory_pool: ConnectionPool[psycopg.Connection[dict[str, Any]]] = ConnectionPool(
            conninfo=dsn,
            min_size=settings.memory_pool_min_size,
            max_size=settings.memory_pool_max_size,
            open=False,
            kwargs={
                "autocommit": False,
                "row_factory": dict_row,
                "options": "-c search_path=orbi_memory,public",
            },
        )
        self._checkpoint_pool: ConnectionPool[psycopg.Connection[dict[str, Any]]] = ConnectionPool(
            conninfo=dsn,
            min_size=settings.checkpoint_pool_min_size,
            max_size=settings.checkpoint_pool_max_size,
            open=False,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                "options": "-c search_path=langgraph_checkpoints,public",
            },
        )
        self._opened = False

    @property
    def app_pool(self) -> ConnectionPool[psycopg.Connection[dict[str, Any]]]:
        """Return the underlying `orbi_app` transactional pool."""
        return self._app_pool

    @property
    def memory_pool(self) -> ConnectionPool[psycopg.Connection[dict[str, Any]]]:
        """Return the underlying `orbi_memory` transactional pool."""
        return self._memory_pool

    @property
    def checkpoint_pool(self) -> ConnectionPool[psycopg.Connection[dict[str, Any]]]:
        """Return the underlying `langgraph_checkpoints` autocommit pool."""
        return self._checkpoint_pool

    def open(self, *, wait: bool = True, timeout: float = 15.0) -> None:
        """Open application, memory, and checkpoint connection pools."""
        if self._opened:
            return
        try:
            self._app_pool.open(wait=wait, timeout=timeout)
            self._memory_pool.open(wait=wait, timeout=timeout)
            self._checkpoint_pool.open(wait=wait, timeout=timeout)
        except Exception:
            self._app_pool.close(timeout=1.0)
            self._memory_pool.close(timeout=1.0)
            self._checkpoint_pool.close(timeout=1.0)
            raise
        self._opened = True

    def close(self, *, timeout: float = 5.0) -> None:
        """Close all connection pools gracefully."""
        if not self._opened:
            return
        try:
            self._app_pool.close(timeout=timeout)
        finally:
            try:
                self._memory_pool.close(timeout=timeout)
            finally:
                self._checkpoint_pool.close(timeout=timeout)
                self._opened = False

    def __enter__(self) -> DatabasePools:
        self.open()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    @contextmanager
    def app_connection(self) -> Iterator[psycopg.Connection[dict[str, Any]]]:
        """Yield a transactional connection bound to `orbi_app,public` (`autocommit=False`)."""
        if not self._opened:
            raise RuntimeError("DatabasePools must be opened before requesting app_connection()")
        with self._app_pool.connection() as conn:
            yield conn

    @contextmanager
    def memory_connection(self) -> Iterator[psycopg.Connection[dict[str, Any]]]:
        """Yield a transactional connection bound to `orbi_memory,public` (`autocommit=False`)."""
        if not self._opened:
            raise RuntimeError("DatabasePools must be opened before requesting memory_connection()")
        with self._memory_pool.connection() as conn:
            yield conn

    @contextmanager
    def checkpoint_connection(self) -> Iterator[psycopg.Connection[dict[str, Any]]]:
        """Yield an autocommit connection bound to `langgraph_checkpoints,public`."""
        if not self._opened:
            raise RuntimeError(
                "DatabasePools must be opened before requesting checkpoint_connection()"
            )
        with self._checkpoint_pool.connection() as conn:
            yield conn

    def healthcheck(self) -> bool:
        """Verify connectivity on the application, memory, and checkpoint pools."""
        if not self._opened:
            return False
        try:
            with self.app_connection() as conn:
                row = conn.execute("SELECT 1 AS ok").fetchone()
                if not row or row["ok"] != 1:
                    return False
            with self.memory_connection() as conn:
                row = conn.execute("SELECT 1 AS ok").fetchone()
                if not row or row["ok"] != 1:
                    return False
            with self.checkpoint_connection() as conn:
                row = conn.execute("SELECT 1 AS ok").fetchone()
                if not row or row["ok"] != 1:
                    return False
        except Exception:
            return False
        return True
