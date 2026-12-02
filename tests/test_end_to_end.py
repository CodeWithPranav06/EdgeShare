"""Smoke test: run before every merge to main.  python -m pytest"""
import socket
import threading

from compute.tasks import run_task
from monitoring.resource_monitor import get_status
from networking.protocol import recv_msg, send_msg
from networking.server import start_server


def test_worker_registers_with_coordinator():
    ready, stop, registry = threading.Event(), threading.Event(), {}
    t = threading.Thread(target=start_server, kwargs=dict(
        host="127.0.0.1", port=5055, ready=ready, stop=stop, registry=registry))
    t.start()
    assert ready.wait(3)
    try:
        with socket.create_connection(("127.0.0.1", 5055), timeout=5) as sock:
            send_msg(sock, {"type": "REGISTER", "worker_id": "w1"})
            header, _ = recv_msg(sock)
            assert header["type"] == "ACK"
            assert "w1" in registry
    finally:
        stop.set()
        t.join()


def test_tasks_and_status():
    from compute.jobs import sample_photo
    result, secs = run_task("resize", {"max_side": 64}, sample_photo(128, 96, seed=1))
    assert result[:8] == b"\x89PNG\r\n\x1a\n" and secs >= 0
    result, _ = run_task("sort", {"record_size": 4}, b"dddd" b"bbbb" b"cccc" b"aaaa")
    assert result == b"aaaabbbbccccdddd"
    assert set(get_status()) == {"cpu_count", "cpu_percent", "free_ram_mb",
                                 "battery_percent", "power_plugged"}
