"""MOD-04: PostgreSQL-backed LangGraph checkpointer scoped strictly to ``langgraph_checkpoints``."""

from __future__ import annotations

from langgraph.checkpoint.postgres import PostgresSaver

from orbi.db.pool import DatabasePools


class OrbiPostgresCheckpointer:
    """EVAL-04 validated ``PostgresSaver`` wrapper over ``DatabasePools.checkpoint_pool``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools
        self._saver = PostgresSaver(pools.checkpoint_pool)
        self._initialized = False

    @property
    def saver(self) -> PostgresSaver:
        """Return underlying ``PostgresSaver`` instance passed to ``StateGraph.compile()``."""
        return self._saver

    def setup_once(self, *, force: bool = False) -> bool:
        """Create LangGraph checkpoint tables once inside ``langgraph_checkpoints`` if absent."""
        if self._initialized and not force:
            return False

        needs_setup = force
        if not needs_setup:
            with self._pools.checkpoint_connection() as conn:
                row = conn.execute(
                    "SELECT to_regclass('langgraph_checkpoints.checkpoints') AS tbl"
                ).fetchone()
                needs_setup = row is None or row["tbl"] is None

        if needs_setup:
            self._saver.setup()

        self._initialized = True
        return bool(needs_setup)

    def get_latest_checkpoint_id(self, thread_id: str) -> str | None:
        """Fetch latest ``checkpoint_id`` for ``thread_id`` in ``langgraph_checkpoints``."""
        with self._pools.checkpoint_connection() as conn:
            row = conn.execute(
                """
                SELECT checkpoint_id
                FROM langgraph_checkpoints.checkpoints
                WHERE thread_id = %s AND checkpoint_ns = ''
                ORDER BY checkpoint_id DESC
                LIMIT 1
                """,
                (thread_id,),
            ).fetchone()
            return str(row["checkpoint_id"]) if row is not None else None

    def get_latest_interrupt_checkpoint_id(self, thread_id: str) -> str | None:
        """Find the latest checkpoint carrying an ``__interrupt__`` write in ``checkpoint_writes``."""
        with self._pools.checkpoint_connection() as conn:
            row = conn.execute(
                """
                SELECT c.checkpoint_id
                FROM langgraph_checkpoints.checkpoints AS c
                JOIN langgraph_checkpoints.checkpoint_writes AS w
                  ON c.thread_id = w.thread_id
                 AND c.checkpoint_ns = w.checkpoint_ns
                 AND c.checkpoint_id = w.checkpoint_id
                WHERE c.thread_id = %s
                  AND c.checkpoint_ns = ''
                  AND w.channel = '__interrupt__'
                ORDER BY c.checkpoint_id DESC
                LIMIT 1
                """,
                (thread_id,),
            ).fetchone()
            return str(row["checkpoint_id"]) if row is not None else None

    def verify_checkpoint(
        self,
        thread_id: str,
        checkpoint_id: str,
        *,
        require_interrupt: bool = False,
    ) -> bool:
        """Verify checkpoint row (and ``__interrupt__`` write if required) exists and loads."""
        tup = self._saver.get_tuple(
            {
                "configurable": {
                    "thread_id": thread_id,
                    "checkpoint_ns": "",
                    "checkpoint_id": checkpoint_id,
                }
            }
        )
        if tup is None:
            return False
        if not require_interrupt:
            return True

        pending = getattr(tup, "pending_writes", None) or []
        if any(len(item) >= 2 and item[1] == "__interrupt__" for item in pending):
            return True

        with self._pools.checkpoint_connection() as conn:
            row = conn.execute(
                """
                SELECT 1
                FROM langgraph_checkpoints.checkpoint_writes
                WHERE thread_id = %s
                  AND checkpoint_ns = ''
                  AND checkpoint_id = %s
                  AND channel = '__interrupt__'
                LIMIT 1
                """,
                (thread_id, checkpoint_id),
            ).fetchone()
            return row is not None

    def count_checkpoints_for_thread(self, thread_id: str) -> int:
        """Count stored checkpoint rows for ``thread_id`` in ``langgraph_checkpoints``."""
        with self._pools.checkpoint_connection() as conn:
            row = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM langgraph_checkpoints.checkpoints
                WHERE thread_id = %s
                """,
                (thread_id,),
            ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    def purge_thread_checkpoints(self, thread_id: str) -> int:
        """Delete stored checkpoint rows, blobs, and pending writes for ``thread_id``."""
        with self._pools.checkpoint_connection() as conn:
            conn.execute(
                "DELETE FROM langgraph_checkpoints.checkpoint_writes WHERE thread_id = %s",
                (thread_id,),
            )
            conn.execute(
                "DELETE FROM langgraph_checkpoints.checkpoint_blobs WHERE thread_id = %s",
                (thread_id,),
            )
            cur = conn.execute(
                "DELETE FROM langgraph_checkpoints.checkpoints WHERE thread_id = %s",
                (thread_id,),
            )
            return int(cur.rowcount or 0)
