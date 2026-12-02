"""Checkpoints: an interrupted task continues from where it stopped, on another worker.

The image and sort tasks are short and restart from zero, so these tests register a small
stepped task of their own ("stepsum") to check the checkpoint machinery still works.
"""
import json
import socket

import pytest

from compute import tasks as task_module
from compute.tasks import run_stepped, run_task
from networking.protocol import recv_msg, send_msg
from tests.test_networking import FAST_STATUS, FakeWorker, Server, wait_for

STEPS = 20


def _plan_stepsum(params, payload):
    """Sum of squares of [start, end) in 20 fixed steps; acc is small JSON."""
    start, end = params["start"], params["end"]

    def step(k, acc):
        lo = start + (end - start) * k // STEPS
        hi = start + (end - start) * (k + 1) // STEPS
        return {"total": acc["total"] + sum(i * i for i in range(lo, hi))}

    return STEPS, {"total": 0}, step, lambda acc: json.dumps(acc).encode()


@pytest.fixture(autouse=True)
def stepsum(monkeypatch):
    monkeypatch.setitem(task_module.PLANS, "stepsum", _plan_stepsum)


CASES = [
    ("stepsum", {"start": 0, "end": 50_000}, b""),
    ("stepsum", {"start": 1000, "end": 400_000}, b""),
    ("matmul", {"n": 40, "row_start": 5, "row_end": 31, "seed": 1}, b""),   # the real checkpointed task
    ("nqueens", {"n": 9, "start": 3, "end": 60}, b""),
    ("collatz", {"lo": 1, "hi": 20_000}, b""),
]


@pytest.mark.parametrize("task_type,params,payload", CASES)
def test_resuming_from_any_step_gives_the_same_answer(task_type, params, payload):
    full, _ = run_task(task_type, params, payload)
    checkpoints = []
    run_stepped(task_type, params, payload, on_checkpoint=checkpoints.append)
    assert checkpoints, "a checkpointable task must report progress"
    for cp in (checkpoints[0], checkpoints[len(checkpoints) // 2], checkpoints[-1]):
        over_the_network = json.loads(json.dumps(cp))
        assert run_task(task_type, params, payload, checkpoint=over_the_network)[0] == full


def test_resume_skips_the_steps_already_done():
    task_type, params, payload = CASES[1]
    checkpoints = []
    run_stepped(task_type, params, payload, on_checkpoint=checkpoints.append)
    half = checkpoints[9]                                   # 10 of 20 steps done
    later = []
    run_stepped(task_type, params, payload, checkpoint=half, on_checkpoint=later.append)
    assert [cp["step"] for cp in later] == list(range(11, 20))   # only the leftover steps ran


def test_bad_checkpoint_is_ignored():
    task_type, params, payload = CASES[1]
    full, _ = run_task(task_type, params, payload)
    assert run_task(task_type, params, payload, checkpoint={"step": 5, "total": 999, "acc": {}})[0] == full


def test_worker_dies_halfway_and_the_next_worker_continues():
    params = {"start": 0, "end": 2_000_000}
    full, _ = run_task("stepsum", params)
    with Server(heartbeat_timeout=0.6) as server:
        # worker A: a raw connection, so we decide exactly how far it gets
        a = socket.create_connection(("127.0.0.1", server.port), timeout=5)
        send_msg(a, {"type": "REGISTER", "worker_id": "A", "status": FAST_STATUS})
        assert recv_msg(a)[0]["type"] == "ACK"
        server.coordinator.submit_tasks([{"task_id": "p1", "task_type": "stepsum", "params": params,
                                          "payload": b"", "name": "p1"}])
        from networking.server import wake_workers
        wake_workers(server.registry, server.coordinator, server.coordinator.lock)
        header = {"type": None}
        while header["type"] != "TASK":
            header, _ = recv_msg(a)
        assert "checkpoint" not in header                    # first attempt starts at 0

        # A does half the work, reports it, then its laptop dies
        checkpoints = []
        run_stepped("stepsum", params, on_checkpoint=checkpoints.append)
        send_msg(a, {"type": "PROGRESS", "task_id": "p1", "checkpoint": checkpoints[9]})
        assert wait_for(lambda: server.coordinator.checkpoint_of("p1") is not None)
        a.shutdown(socket.SHUT_RDWR)
        a.close()

        # worker B: a real worker; record the checkpoint it is given
        seen = []

        def recording_run_task(*args, **kwargs):
            seen.append(kwargs.get("checkpoint"))
            return run_task(*args, **kwargs)
        recording_run_task.supports_checkpoints = True

        b = FakeWorker(server.port, "B", task_fn=recording_run_task)
        b.start()
        try:
            assert wait_for(lambda: "p1" in server.coordinator.results, timeout=15)
            assert seen and seen[0]["step"] == 10 and seen[0]["total"] == 20
            assert server.coordinator.results["p1"]["result"] == full
            state = server.coordinator.task_state["p1"]
            assert state["resumed_from"] == 0.5 and state["tried_by"] == ["A", "B"]
            assert any("resumes at 50%" in text for _, text, _ in server.coordinator.snapshot()["events"])
        finally:
            b.kill()
