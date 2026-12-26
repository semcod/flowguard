"""Native two-worker mount-alias, lease, and fencing acceptance tests (FG-01).

Spawns separate OS worker subprocesses viewing the same backing repository
through distinct host and container mount aliases (symlinks) and coordinating
through an ``fcntl.flock``-protected lease file on disk. Verifies that
``flowguard.writer_isolation.plan_adapter_writes`` blocks conflicting, stale,
interrupted, and unknown-effect writes without mutating files while allowing
disjoint worktrees to progress concurrently.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from flowguard import FlowEngine, TaskDAG
from flowguard.writer_isolation import plan_adapter_writes

WORKER_CODE = r"""
import fcntl
import json
import os
import sys
import time
from pathlib import Path

from flowguard.writer_isolation import plan_adapter_writes

payload = json.loads(sys.argv[1])
lease_file = Path(payload["lease_file"])
lock_dir = Path(payload["lock_dir"])
result_file = Path(payload["result_file"])
roots = payload["roots"]
claim = payload["claim"]
barrier_dir = payload.get("barrier_dir")
write_name = payload["write_name"]
write_value = payload["write_value"]
target_path = Path(payload["target_path"])

lock_dir.mkdir(parents=True, exist_ok=True)
with open(lease_file, "r+", encoding="utf-8") as lf:
    fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
    try:
        leases = json.loads(lf.read() or "[]")
        plan = plan_adapter_writes(
            source="native:fg-01-acceptance",
            version="1.0.0",
            claims=[claim],
            roots=roots,
            leases=leases,
        )
    finally:
        fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

if plan["status"] != "READY_NO_CONFLICT" or not plan["accepted"]:
    result_file.write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "status": "rejected",
                "plan": plan,
            }
        ),
        encoding="utf-8",
    )
    sys.exit(2)

accepted = plan["accepted"][0]
assert plan["sends_changes"] is False
assert accepted["auto_push"] is False

resource_key = accepted["resource"].replace("/", "__").replace(":", "__")
res_lock = lock_dir / f"{resource_key}.lock"
with open(res_lock, "a+", encoding="utf-8") as rf:
    fcntl.flock(rf.fileno(), fcntl.LOCK_EX)
    try:
        entered_ns = time.monotonic_ns()
        if barrier_dir:
            bdir = Path(barrier_dir)
            bdir.mkdir(parents=True, exist_ok=True)
            (bdir / f"{claim['adapter']}.ready").write_text(str(os.getpid()), encoding="utf-8")
            deadline = time.monotonic() + 5.0
            while len(list(bdir.glob("*.ready"))) < 2:
                if time.monotonic() > deadline:
                    raise TimeoutError("disjoint worker did not overlap at barrier")
                time.sleep(0.01)

        out = target_path / write_name
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(out.suffix + f".tmp.{os.getpid()}")
        tmp.write_text(write_value, encoding="utf-8")
        os.replace(tmp, out)
        exited_ns = time.monotonic_ns()
    finally:
        fcntl.flock(rf.fileno(), fcntl.LOCK_UN)

result_file.write_text(
    json.dumps(
        {
            "pid": os.getpid(),
            "status": "accepted",
            "resource": accepted["resource"],
            "realpath": os.path.realpath(target_path),
            "entered_ns": entered_ns,
            "exited_ns": exited_ns,
            "sends_changes": plan["sends_changes"],
            "auto_push": accepted["auto_push"],
        }
    ),
    encoding="utf-8",
)
"""


def _write_leases(lease_file: Path, leases: list[dict[str, Any]]) -> None:
    lease_file.parent.mkdir(parents=True, exist_ok=True)
    with open(lease_file, "a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            lf.seek(0)
            lf.truncate()
            lf.write(json.dumps(leases))
            lf.flush()
            os.fsync(lf.fileno())
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def _setup_mounts(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path]:
    backing = tmp_path / "backing-repo"
    (backing / ".worktrees" / "ticket-a").mkdir(parents=True)
    (backing / ".worktrees" / "ticket-b").mkdir(parents=True)
    (backing / ".worktrees" / "ticket-shared").mkdir(parents=True)

    host_mount = tmp_path / "host-mount"
    container_mount = tmp_path / "container-mount"
    os.symlink(backing, host_mount)
    os.symlink(backing, container_mount)

    lease_file = tmp_path / "leases.json"
    lock_dir = tmp_path / "locks"
    _write_leases(lease_file, [])
    return backing, host_mount, container_mount, lease_file, lock_dir


def _spawn_worker(
    tmp_path: Path,
    *,
    name: str,
    claim: dict[str, Any],
    roots: list[str],
    lease_file: Path,
    lock_dir: Path,
    target_path: Path,
    write_name: str,
    write_value: str,
    barrier_dir: Path | None = None,
) -> tuple[subprocess.Popen[str], Path]:
    result_file = tmp_path / f"result-{name}.json"
    payload = {
        "lease_file": str(lease_file),
        "lock_dir": str(lock_dir),
        "result_file": str(result_file),
        "roots": roots,
        "claim": claim,
        "target_path": str(target_path),
        "write_name": write_name,
        "write_value": write_value,
        "barrier_dir": str(barrier_dir) if barrier_dir else None,
    }
    env = os.environ.copy()
    src_path = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = f"{src_path}:{env['PYTHONPATH']}" if env.get("PYTHONPATH") else src_path
    proc = subprocess.Popen(
        [sys.executable, "-c", WORKER_CODE, json.dumps(payload)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    return proc, result_file


def _wait_worker(proc: subprocess.Popen[str], result_file: Path) -> tuple[int, dict[str, Any]]:
    stdout, stderr = proc.communicate(timeout=15)
    assert result_file.exists(), f"worker exited {proc.returncode} without result; stdout={stdout!r} stderr={stderr!r}"
    return proc.returncode, json.loads(result_file.read_text(encoding="utf-8"))


def test_native_disjoint_workers_overlap_across_mount_aliases(tmp_path: Path) -> None:
    backing, host_mount, container_mount, lease_file, lock_dir = _setup_mounts(tmp_path)
    roots = [str(host_mount), str(container_mount)]
    barrier = tmp_path / "barrier"

    proc_a, res_a = _spawn_worker(
        tmp_path,
        name="a",
        claim={
            "repository": "semcod/flowguard",
            "adapter": "worker-a",
            "worktree": str(host_mount / ".worktrees" / "ticket-a"),
            "writer": "agent:a",
            "fence": 1,
        },
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=host_mount / ".worktrees" / "ticket-a",
        write_name="proof.txt",
        write_value="from-worker-a",
        barrier_dir=barrier,
    )
    proc_b, res_b = _spawn_worker(
        tmp_path,
        name="b",
        claim={
            "repository": "semcod/flowguard",
            "adapter": "worker-b",
            "worktree": str(container_mount / ".worktrees" / "ticket-b"),
            "writer": "agent:b",
            "fence": 1,
        },
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=container_mount / ".worktrees" / "ticket-b",
        write_name="proof.txt",
        write_value="from-worker-b",
        barrier_dir=barrier,
    )

    rc_a, data_a = _wait_worker(proc_a, res_a)
    rc_b, data_b = _wait_worker(proc_b, res_b)

    assert rc_a == 0 and rc_b == 0
    assert data_a["pid"] != data_b["pid"]
    assert data_a["resource"] != data_b["resource"]
    assert data_a["sends_changes"] is False and data_b["sends_changes"] is False
    assert data_a["auto_push"] is False and data_b["auto_push"] is False
    assert (backing / ".worktrees" / "ticket-a" / "proof.txt").read_text(encoding="utf-8") == "from-worker-a"
    assert (backing / ".worktrees" / "ticket-b" / "proof.txt").read_text(encoding="utf-8") == "from-worker-b"


def test_native_mount_alias_blocks_second_writer_and_preserves_file(tmp_path: Path) -> None:
    backing, host_mount, container_mount, lease_file, lock_dir = _setup_mounts(tmp_path)
    roots = [str(host_mount), str(container_mount)]
    shared_host = host_mount / ".worktrees" / "ticket-shared"
    shared_container = container_mount / ".worktrees" / "ticket-shared"
    assert os.path.samefile(shared_host, shared_container)

    _write_leases(
        lease_file,
        [
            {
                "repository": "semcod/flowguard",
                "worktree": str(shared_host),
                "writer": "agent:a",
                "fence": 1,
                "state": "live",
            }
        ],
    )

    proc_a, res_a = _spawn_worker(
        tmp_path,
        name="owner",
        claim={
            "repository": "semcod/flowguard",
            "adapter": "worker-a",
            "worktree": str(shared_host),
            "writer": "agent:a",
            "fence": 1,
        },
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=shared_host,
        write_name="artifact.txt",
        write_value="owner-bytes",
    )
    rc_a, data_a = _wait_worker(proc_a, res_a)
    assert rc_a == 0

    for label, fence in (("same-fence", 1), ("higher-fence", 2)):
        proc_b, res_b = _spawn_worker(
            tmp_path,
            name=f"intruder-{label}",
            claim={
                "repository": "semcod/flowguard",
                "adapter": "worker-b",
                "worktree": str(shared_container),
                "writer": "agent:b",
                "fence": fence,
            },
            roots=roots,
            lease_file=lease_file,
            lock_dir=lock_dir,
            target_path=shared_container,
            write_name="artifact.txt",
            write_value="intruder-bytes",
        )
        rc_b, data_b = _wait_worker(proc_b, res_b)
        assert rc_b == 2
        assert data_b["status"] == "rejected"
        assert data_b["plan"]["rejected"][0]["reason"] == "worktree_writer_conflict"

    assert data_a["realpath"] == os.path.realpath(shared_container)
    assert (backing / ".worktrees" / "ticket-shared" / "artifact.txt").read_text(encoding="utf-8") == "owner-bytes"


def test_native_fencing_interrupted_unknown_and_released_transitions(tmp_path: Path) -> None:
    backing, host_mount, container_mount, lease_file, lock_dir = _setup_mounts(tmp_path)
    roots = [str(host_mount), str(container_mount)]
    shared_host = host_mount / ".worktrees" / "ticket-shared"
    shared_container = container_mount / ".worktrees" / "ticket-shared"
    artifact = backing / ".worktrees" / "ticket-shared" / "state.txt"
    artifact.write_text("initial", encoding="utf-8")

    # 1. Live lease with fence=5 rejects stale, future, missing, and bool fences.
    _write_leases(
        lease_file,
        [{"repository": "semcod/flowguard", "worktree": str(shared_host), "writer": "agent:a", "fence": 5, "state": "live"}],
    )
    for idx, bad_fence in enumerate((4, 6, None, True)):
        proc, res = _spawn_worker(
            tmp_path,
            name=f"bad-fence-{idx}",
            claim={"repository": "semcod/flowguard", "adapter": "w", "worktree": str(shared_container), "writer": "agent:a", "fence": bad_fence},
            roots=roots,
            lease_file=lease_file,
            lock_dir=lock_dir,
            target_path=shared_container,
            write_name="state.txt",
            write_value="corrupted",
        )
        rc, data = _wait_worker(proc, res)
        assert rc == 2 and data["plan"]["rejected"][0]["reason"] == "stale_fence"
    assert artifact.read_text(encoding="utf-8") == "initial"

    # 2. Interrupted lease blocks foreign writer even with higher fence; original holder resumes safely.
    _write_leases(
        lease_file,
        [{"repository": "semcod/flowguard", "worktree": str(shared_host), "writer": "agent:a", "fence": 7, "state": "interrupted"}],
    )
    proc, res = _spawn_worker(
        tmp_path,
        name="interrupted-foreign",
        claim={"repository": "semcod/flowguard", "adapter": "wb", "worktree": str(shared_container), "writer": "agent:b", "fence": 8},
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=shared_container,
        write_name="state.txt",
        write_value="stolen",
    )
    rc, data = _wait_worker(proc, res)
    assert rc == 2 and data["plan"]["rejected"][0]["reason"] == "worktree_writer_conflict"

    proc, res = _spawn_worker(
        tmp_path,
        name="interrupted-owner-resume",
        claim={"repository": "semcod/flowguard", "adapter": "wa", "worktree": str(shared_container), "writer": "agent:a", "fence": 7},
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=shared_container,
        write_name="state.txt",
        write_value="resumed-by-a",
    )
    rc, _ = _wait_worker(proc, res)
    assert rc == 0 and artifact.read_text(encoding="utf-8") == "resumed-by-a"

    # 3. Unknown effect blocks even the original holder until explicitly reconciled.
    _write_leases(
        lease_file,
        [{"repository": "semcod/flowguard", "worktree": str(shared_host), "writer": "agent:a", "fence": 9, "state": "unknown"}],
    )
    for label, writer, fence in (("owner", "agent:a", 9), ("foreign", "agent:b", 10)):
        proc, res = _spawn_worker(
            tmp_path,
            name=f"unknown-{label}",
            claim={"repository": "semcod/flowguard", "adapter": label, "worktree": str(shared_container), "writer": writer, "fence": fence},
            roots=roots,
            lease_file=lease_file,
            lock_dir=lock_dir,
            target_path=shared_container,
            write_name="state.txt",
            write_value="unsafe-retry",
        )
        rc, data = _wait_worker(proc, res)
        assert rc == 2 and data["plan"]["rejected"][0]["reason"] == "unknown_effect_held"
    assert artifact.read_text(encoding="utf-8") == "resumed-by-a"

    # 4. Released lease permits handoff strictly on fence > 10.
    _write_leases(
        lease_file,
        [{"repository": "semcod/flowguard", "worktree": str(shared_host), "writer": "agent:a", "fence": 10, "state": "released"}],
    )
    proc, res = _spawn_worker(
        tmp_path,
        name="released-stale",
        claim={"repository": "semcod/flowguard", "adapter": "wb", "worktree": str(shared_container), "writer": "agent:b", "fence": 10},
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=shared_container,
        write_name="state.txt",
        write_value="stale-handoff",
    )
    rc, data = _wait_worker(proc, res)
    assert rc == 2 and data["plan"]["rejected"][0]["reason"] == "stale_fence"

    proc, res = _spawn_worker(
        tmp_path,
        name="released-next",
        claim={"repository": "semcod/flowguard", "adapter": "wb", "worktree": str(shared_container), "writer": "agent:b", "fence": 11},
        roots=roots,
        lease_file=lease_file,
        lock_dir=lock_dir,
        target_path=shared_container,
        write_name="state.txt",
        write_value="handoff-to-b",
    )
    rc, _ = _wait_worker(proc, res)
    assert rc == 0 and artifact.read_text(encoding="utf-8") == "handoff-to-b"


def test_native_scheduler_serializes_aliased_identity_and_overlaps_disjoint(tmp_path: Path) -> None:
    _, host_mount, container_mount, _, _ = _setup_mounts(tmp_path)
    plan = plan_adapter_writes(
        source="native:fg-01-scheduler",
        version="1.0.0",
        roots=[str(host_mount), str(container_mount)],
        claims=[
            {"repository": "semcod/flowguard", "adapter": "a-host", "worktree": str(host_mount / ".worktrees/ticket-a"), "writer": "agent:a"},
            {"repository": "semcod/flowguard", "adapter": "a-container", "worktree": str(container_mount / ".worktrees/ticket-a"), "writer": "agent:a"},
            {"repository": "semcod/flowguard", "adapter": "b-container", "worktree": str(container_mount / ".worktrees/ticket-b"), "writer": "agent:b"},
        ],
    )
    assert plan["status"] == "READY_NO_CONFLICT"
    rows = plan["accepted"]
    assert rows[0]["resource"] == rows[1]["resource"]
    assert rows[0]["resource"] != rows[2]["resource"]

    active: set[str] = set()
    observed: list[frozenset[str]] = []

    async def task_body(name: str) -> None:
        active.add(name)
        await asyncio.sleep(0.05)
        observed.append(frozenset(active))
        active.discard(name)

    dag = TaskDAG()
    for row in rows:
        name = row["adapter"]
        dag.add_task(name, lambda n=name: task_body(n), resources={row["resource"]: 1}, resource_type="io")

    asyncio.run(FlowEngine().execute_dag(dag))
    assert not any({"a-host", "a-container"} <= snap for snap in observed)
    assert any("b-container" in snap and len(snap) == 2 for snap in observed)
