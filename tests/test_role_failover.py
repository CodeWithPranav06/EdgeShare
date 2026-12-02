"""Titles follow a coordinator failover: the promoted worker becomes the "coordinator" and opens
its dashboard; the other workers stay "worker" on their worker page, now following the new one."""
import json
import threading
import urllib.request

import config
from compute.coordinator import TaskCoordinator
from gui.web_server import start_web_dashboard
from gui.worker_web import WorkerRole, start_worker_dashboard
from networking import client, failover
from networking.server import start_server
from tests.test_failover import fast, free_port, wait_for   # noqa: F401  (fast is a fixture)


def get_json(url):
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read())


def test_worker_role_transitions():
    role = WorkerRole("W2")
    assert role.snapshot()["role"] == "worker" and role.snapshot()["redirect_url"] is None
    role.following("10.0.0.5", "W1")
    snap = role.snapshot()
    assert snap["role"] == "worker" and snap["redirect_url"] is None       # stays on the worker page
    assert snap["coordinator"] == "10.0.0.5" and "W1" in snap["notice"]
    role.promoted("http://10.0.0.7:8080")
    snap = role.snapshot()
    assert snap["role"] == "coordinator" and snap["failovers"] == 2


def test_worker_page_serves_worker_title_and_role_api():
    role = WorkerRole("W3")
    server, url = start_worker_dashboard(role, port=free_port(), host="127.0.0.1")
    assert server is not None, url
    base = "http://127.0.0.1:%d" % server.server_address[1]
    try:
        with urllib.request.urlopen(base + "/", timeout=5) as r:
            page = r.read().decode()
        assert "WORKER" in page and "<title>EdgeShare - Worker</title>" in page
        assert not role.viewer_active()
        assert get_json(base + "/api/role")["role"] == "worker"
        assert role.viewer_active()                  # a browser tab is polling
    finally:
        server.shutdown()


def test_coordinator_dashboard_reports_role_and_successors():
    from tests.test_networking import FakeWorker, Server
    with Server() as server:
        http, _ = start_web_dashboard(server.coordinator, server.port, port=free_port(),
                                      host="127.0.0.1")
        base = "http://127.0.0.1:%d" % http.server_address[1]
        try:
            assert get_json(base + "/api/role") == {"role": "coordinator"}
            info = get_json(base + "/api/state")["coordinator"]
            assert info["role"] == "coordinator" and info["web_port"] == http.server_address[1]
            assert info["successors"] == []
        finally:
            http.shutdown()
    page = open(__import__("gui.web_server", fromlist=["PAGE"]).PAGE, encoding="utf-8").read()
    assert 'id="role-badge"' in page and "findNewCoordinator" in page


def test_failover_promotes_first_worker_and_redirects_the_rest(fast, monkeypatch, tmp_path):
    monkeypatch.setattr(config, "OPEN_DASHBOARD_ON_FAILOVER", False)
    port = free_port()
    old = TaskCoordinator()
    stop_old, ready = threading.Event(), threading.Event()
    threading.Thread(target=start_server,
                     kwargs=dict(host="0.0.0.0", port=port, coordinator=old,
                                 ready=ready, stop=stop_old), daemon=True).start()
    assert ready.wait(5)

    taken_over = []

    def become(p, tasks=()):
        local = failover.LocalCoordinator(p, web=False, discovery=False,
                                          out_dir=str(tmp_path / "recovered"))
        if not local.start():
            return None
        taken_over.append(local)
        return local

    monkeypatch.setattr(failover, "become_coordinator", become)

    roles = {wid: WorkerRole(wid, port) for wid in ("W1", "W2", "W3")}
    stop_workers = threading.Event()
    for wid, role in roles.items():
        threading.Thread(target=client.worker_loop, args=("127.0.0.1", port, wid),
                         kwargs=dict(stop=stop_workers, role=role), daemon=True).start()
        assert wait_for(lambda: roles[wid].snapshot()["connected"])
    assert wait_for(lambda: [s["worker_id"] for s in roles["W3"].snapshot()["successors"]]
                    == ["W1", "W2", "W3"])
    assert all(r.snapshot()["role"] == "worker" and r.snapshot()["redirect_url"] is None
               for r in roles.values())

    stop_old.set()                                   # the coordinator dies
    try:
        assert wait_for(lambda: roles["W1"].snapshot()["role"] == "coordinator"), "W1 not promoted"
        assert roles["W1"].snapshot()["redirect_url"].startswith("http://")   # W1 opens its dashboard
        assert wait_for(lambda: all(roles[w].snapshot()["failovers"] == 1 for w in ("W2", "W3")))
        for wid in ("W2", "W3"):                                # the rest stay workers, no redirect
            snap = roles[wid].snapshot()
            assert snap["role"] == "worker" and snap["redirect_url"] is None
            assert "W1" in snap["notice"]
        assert len(taken_over) == 1
    finally:
        stop_workers.set()
        for local in taken_over:
            local.close()
