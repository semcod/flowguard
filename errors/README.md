# Error Catalog — semcod/flowguard

Consumer error catalog required by `wellmanifest/logs` for `semcod/flowguard`.

## Gate Failure Classifications (`src/flowguard/quarantine.py`)

| Code | Retryable | Trigger pattern / Source | Summary |
| --- | --- | --- | --- |
| `pin_mismatch` | `false` | `.*_DEPENDENCY_PIN_MISMATCH.*` | Deterministic dependency pin mismatch; task is quarantined to avoid head-of-line blocking. |
| `provider_rate_limit` | `true` | `.*SUBLLM-PROVIDER-RATE-LIMIT.*` or `.*429 Too Many Requests.*` | Provider rate limit; triggers provider-scoped backoff and retry up to `max_rate_limit_retries`. |
| `environment_missing` | `false` | `.*No such file or directory:.*python.*` or `.*ENVIRONMENT_UNAVAILABLE.*` | Required Python runtime or execution environment is unavailable. |
| `transient_timeout` | `true` | `GateFailureClassification.TRANSIENT_TIMEOUT` | Transient execution timeout classification. |
| `general_failure` | `false` | Fallback in `QuarantineManager.classify_and_quarantine` | Unclassified gate failure recorded in the quarantine ledger. |

## Validation and Runtime Exceptions

- `KeyError` (`src/flowguard/dag.py`): declared parent dependency is missing during DAG validation or scheduling.
- `ValueError` (`DependencyCycle`, `src/flowguard/dag.py`): cycle or self-dependency detected before scheduling any effects.
- `ValueError` (`src/flowguard/dag.py`, `governor.py`, `writer_isolation.py`, `engine.py`): duplicate task ID, unknown flowguard limit keys, invalid worktree path/root, invalid lease/fence state, or conflicting exclusive `writer:*` claims.
- `asyncio.CancelledError` (`src/flowguard/engine.py`): cancels running async actions, awaits cleanup, and marks interrupted nodes failed.

## Runbook Registration Rule

Whenever `semcod/flowguard` introduces a new structured failure code `{CODE}`, register it in the table above with a matching `errors/{CODE}.md` runbook.
