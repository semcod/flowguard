"""Tests for FG-01 independent adapter isolation and single-writer-per-worktree."""

import asyncio

import pytest

from flowguard import FlowEngine, TaskDAG
from flowguard.writer_isolation import plan_adapter_writes, worktree_identity

HOST, CONTAINER = "/home/me/app", "/workspace"


def plan(*claims, **options):
    rows = [dict(zip(("adapter", "worktree", "writer", "fence"), claim)) for claim in claims]
    return plan_adapter_writes(source="fixture:fg-01", version="1.0.0", claims=rows, **options)


def reasons(result):
    return [row["reason"] for row in result["rejected"]]


def test_disjoint_adapters_do_not_block_each_other():
    res = plan_adapter_writes(
        source="fixture:fg-01",
        version="1.0.0",
        claims=[
            {"adapter": "adapter-a", "worktree": ".worktrees/ticket-001", "writer": "agent:a"},
            {"adapter": "adapter-b", "worktree": ".worktrees/ticket-002", "writer": "agent:b"},
        ],
    )
    assert res["status"] == "READY_NO_CONFLICT"
    assert len(res["accepted"]) == 2
    assert res["sends_changes"] is False
    assert all(row["auto_push"] is False for row in res["accepted"])


def test_second_writer_on_same_worktree_is_blocked():
    res = plan_adapter_writes(
        source="fixture:fg-01",
        version="1.0.0",
        claims=[
            {"adapter": "adapter-a", "worktree": ".worktrees/ticket-001", "writer": "agent:a"},
            {"adapter": "adapter-b", "worktree": ".worktrees/ticket-001", "writer": "agent:b"},
        ],
    )
    assert res["status"] == "CONFLICT_BLOCKED"
    assert len(res["accepted"]) == 1
    assert len(res["rejected"]) == 1
    assert res["rejected"][0]["reason"] == "worktree_writer_conflict"


@pytest.mark.parametrize("second", [
    "./.worktrees/t1/", ".worktrees/x/../t1", f"{HOST}/.worktrees/t1", f"{CONTAINER}/.worktrees/t1"])
def test_another_spelling_of_a_worktree_is_the_same_worktree(second):
    result = plan(("a", ".worktrees/t1", "agent:a"), ("b", second, "agent:b"), roots=[HOST, CONTAINER])
    assert reasons(result) == ["worktree_writer_conflict"]


def test_identity_is_not_shared_between_worktrees_or_repositories():
    names = {worktree_identity("o/a", ".worktrees/t1"), worktree_identity("o/a", ".worktrees/t2"),
             worktree_identity("o/a", "."), worktree_identity("o/b", ".worktrees/t1")}
    assert len(names) == 4
    assert worktree_identity("o/a", HOST + "-copy/x", ()) != worktree_identity("o/a", HOST + "/x", ())
    for outside in ("../other", HOST + "-copy/x"):
        with pytest.raises(ValueError):
            worktree_identity("o/a", outside, [HOST])


@pytest.mark.parametrize(("state", "writer", "fence", "reason"), [
    ("live", "agent:a", 4, None),
    ("live", "agent:a", 3, "stale_fence"),
    ("live", "agent:a", None, "stale_fence"),
    ("live", "agent:b", 4, "worktree_writer_conflict"),
    ("interrupted", "agent:a", 4, None),
    ("interrupted", "agent:b", 5, "worktree_writer_conflict"),
    ("unknown", "agent:a", 4, "unknown_effect_held"),
    ("unknown", "agent:b", 5, "unknown_effect_held"),
    ("released", "agent:b", 5, None),
    ("released", "agent:a", 4, "stale_fence"),
    ("released", "agent:a", True, "stale_fence"),
])
def test_lease_decides_who_may_write(state, writer, fence, reason):
    lease = {"worktree": f"{HOST}/.worktrees/t1", "writer": "agent:a", "fence": 4, "state": state}
    result = plan(("x", f"{CONTAINER}/.worktrees/t1", writer, fence), ("y", ".worktrees/t2", "agent:c"),
                  roots=[HOST, CONTAINER], leases=[lease])
    assert reasons(result) == ([reason] if reason else [])
    assert result["accepted"][-1]["adapter"] == "y", "an independent worktree goes on"


def test_unclear_leases_are_refused():
    lease = {"worktree": "t", "writer": "a", "fence": 1, "state": "live"}
    for bad in ([lease, {**lease, "worktree": "./t"}], [{**lease, "state": "?"}], [{**lease, "fence": True}], [{**lease, "fence": None}]):
        with pytest.raises(ValueError):
            plan(("x", "t", "a", 1), leases=bad)


def test_scheduler_runs_one_writer_per_worktree_and_others_beside_it():
    rows = plan(("a1", "t1", "agent:a"), ("a2", "./t1", "agent:a"), ("b", "t2", "agent:b"))["accepted"]
    active, together = set(), set()

    async def work(name):
        active.add(name)
        await asyncio.sleep(0.05)
        together.add(frozenset(active))
        active.discard(name)

    dag = TaskDAG()
    for row in rows:
        dag.add_task(row["adapter"], lambda name=row["adapter"]: work(name), resources={row["resource"]: 1}, resource_type="io")
    asyncio.run(FlowEngine().execute_dag(dag))
    assert not any({"a1", "a2"} <= group for group in together)
    assert any("b" in group and len(group) == 2 for group in together)
