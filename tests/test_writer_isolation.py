"""Tests for FG-01 independent adapter isolation and single-writer-per-worktree."""

from flowguard.writer_isolation import plan_adapter_writes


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
