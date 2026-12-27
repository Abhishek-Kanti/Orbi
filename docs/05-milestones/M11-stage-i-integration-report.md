# MOD-11 M11 Stage I Integration Report

- **Branch**: `feature/dreaming`
- **Status**: Orchestration, `AutonomyExecutorPort`/`BoundedAutonomyExecutor`, per-proposal concurrency serialization, in-flight ambiguity protection, and `OrbiRuntimeContainer` wiring implemented and verified in-memory/application-level; live PostgreSQL/OpenFGA offline.
- **Call Graph**:
  `DreamingOrchestrator.run_cycle(..., action_proposals=...)` -> `AutonomyCoordinator.evaluate_proposal(...)` -> (`READY_TO_EXECUTE` only if low-risk & no approval required) -> `AutonomyCoordinator.execute_proposal(...)` -> `BoundedAutonomyExecutor.execute_action(...)`.
- **Restart & Recovery**: `InMemoryAutonomyStore` is non-durable across process restarts; in-flight `EXECUTING` records return `ambiguous_in_flight_requires_reconciliation` without blind replay; durable PostgreSQL autonomy tables remain an explicit M12 dependency.
