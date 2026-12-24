"""Independent adapter scheduling and single-writer-per-worktree guard (FG-01)."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

ISOLATION_SCHEMA = "semcod.flowguard.writer-isolation/v1"


def plan_adapter_writes(
    *,
    source: str,
    version: str,
    claims: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Allow disjoint independent adapters concurrently while blocking shared worktrees."""
    if not source.strip() or not version.strip():
        raise ValueError("source and version must be non-empty")

    owners: dict[str, str] = {}
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for claim in claims:
        adapter = str(claim.get("adapter") or "").strip()
        worktree = str(claim.get("worktree") or "").strip()
        writer = str(claim.get("writer") or "").strip()
        if not adapter or not worktree or not writer:
            raise ValueError("each claim requires non-empty adapter, worktree, and writer")
        existing = owners.get(worktree)
        if existing is not None and existing != writer:
            rejected.append(
                {
                    "adapter": adapter,
                    "worktree": worktree,
                    "writer": writer,
                    "reason": "worktree_writer_conflict",
                    "existing_writer": existing,
                }
            )
            continue
        owners[worktree] = writer
        accepted.append(
            {
                "adapter": adapter,
                "worktree": worktree,
                "writer": writer,
                "auto_push": False,
            }
        )

    return {
        "schema": ISOLATION_SCHEMA,
        "source": source.strip(),
        "version": version.strip(),
        "accepted": accepted,
        "rejected": rejected,
        "sends_changes": False,
        "status": "READY_NO_CONFLICT" if not rejected else "CONFLICT_BLOCKED",
        "deployment_verified": False,
    }
