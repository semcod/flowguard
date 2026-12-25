"""Independent adapter scheduling and single-writer-per-worktree guard (FG-01)."""

from __future__ import annotations

import posixpath
from typing import Any, Mapping, Sequence

ISOLATION_SCHEMA = "semcod.flowguard.writer-isolation/v1"


LEASE_STATES = frozenset({"live", "interrupted", "unknown", "released"})


def worktree_identity(repository: str, worktree: str, roots: Sequence[str] = ()) -> str:
    """Name one checkout in the same way on the host and in a container.

    ``roots`` are the paths at which the repository is visible, for example ``/home/me/app`` and ``/workspace``. The
    identity is the repository and the path below its root. A shared Git common directory is not an identity: all
    linked worktrees of a repository share it.
    """
    path = posixpath.normpath(worktree.strip())
    if posixpath.isabs(path):
        known = [posixpath.normpath(root) for root in roots]
        inside = [root for root in known if posixpath.commonpath([root, path]) == root]
        if inside:
            path = posixpath.relpath(path, max(inside, key=len))
        elif roots:
            raise ValueError(f"worktree is outside the known roots: {worktree}")
    elif path == ".." or path.startswith("../"):
        raise ValueError(f"worktree leaves the repository: {worktree}")
    return f"{repository.strip()}//{path}" if repository.strip() else path


def _held(leases: Sequence[Mapping[str, Any]], roots: Sequence[str]) -> dict[str, Mapping[str, Any]]:
    held: dict[str, Mapping[str, Any]] = {}
    for lease in leases:
        identity = worktree_identity(str(lease.get("repository") or ""), str(lease.get("worktree") or ""), roots)
        fence = lease.get("fence")
        if lease.get("state") not in LEASE_STATES or isinstance(fence, bool) or not isinstance(fence, int):
            raise ValueError("a lease needs a known state and an integer fence")
        if identity in held:
            raise ValueError(f"two leases for one worktree: {identity}")
        held[identity] = lease
    return held


def _lease_problem(lease: Mapping[str, Any] | None, writer: str, fence: Any) -> str | None:
    if lease is None:
        return None
    current = isinstance(fence, int) and not isinstance(fence, bool)
    if lease["state"] == "released":
        return None if current and fence > lease["fence"] else "stale_fence"
    if lease["state"] == "unknown":
        # Its last effect may or may not have happened. Nobody writes until someone has checked, the holder included.
        return "unknown_effect_held"
    if lease.get("writer") != writer:
        return "worktree_writer_conflict"
    return None if current and fence == lease["fence"] else "stale_fence"


def plan_adapter_writes(
    *,
    source: str,
    version: str,
    claims: Sequence[Mapping[str, Any]],
    roots: Sequence[str] = (),
    leases: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Allow disjoint independent adapters concurrently while blocking shared worktrees.

    ``leases`` are observed elsewhere, for example by the ticket allocator. An interrupted lease still belongs to its
    writer. Every accepted row has a ``resource`` for ``TaskDAG.add_task``, so that the scheduler uses the same name.
    """
    if not source.strip() or not version.strip():
        raise ValueError("source and version must be non-empty")

    held = _held(leases, roots)
    owners: dict[str, str] = {}
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for claim in claims:
        adapter = str(claim.get("adapter") or "").strip()
        worktree = str(claim.get("worktree") or "").strip()
        writer = str(claim.get("writer") or "").strip()
        if not adapter or not worktree or not writer:
            raise ValueError("each claim requires non-empty adapter, worktree, and writer")
        identity = worktree_identity(str(claim.get("repository") or ""), worktree, roots)
        problem = _lease_problem(held.get(identity), writer, claim.get("fence"))
        existing = owners.get(identity)
        if problem is not None:
            rejected.append(
                {
                    "adapter": adapter,
                    "worktree": worktree,
                    "writer": writer,
                    "reason": problem,
                    "existing_writer": held[identity].get("writer"),
                }
            )
            continue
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
        owners[identity] = writer
        accepted.append(
            {
                "adapter": adapter,
                "worktree": worktree,
                "writer": writer,
                "resource": f"writer:{identity}",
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
