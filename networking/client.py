"""Worker-side TCP client for EdgeShare.

    python main.py worker <coordinator-ip> [worker-id]

The worker registers with its resource status and runs tasks one at a time. A separate
heartbeat thread sends HEARTBEAT + fresh status every config.HEARTBEAT_INTERVAL_S, also
while a long task is running, so the coordinator can tell a slow worker from a dead one.
If the connection drops, the worker reconnects (with a new heartbeat thread).

If the coordinator stays unreachable, the workers elect a new one from the succession
list the coordinator sent with every ACK (see networking/failover.py).
"""
import json
import socket
import threading
import time

import config
from compute.tasks import run_task
from monitoring.resource_monitor import get_status
from networking.protocol import recv_msg, send_msg, sha256_hex, verify_payload

RECONNECT_DELAY_S = 3


class RegistrationRefused(Exception):
    """The coordinator answered REGISTER with an ERROR (e.g. duplicate worker ID)."""


def default_worker_id():
    """This computer's name, so every laptop gets a different ID without typing one."""
    return socket.gethostname().split(".")[0] or "worker"


class WorkerSession:
    """One connection to the coordinator."""

    def __init__(self, sock, worker_id, status_fn=get_status, task_fn=run_task, replica=None):
        self.sock = sock
        self.worker_id = worker_id
        self.status_fn = status_fn
        self.task_fn = task_fn
        self.send_lock = threading.Lock()     # heartbeats and results share the socket
        self.stopped = threading.Event()
        self.successors = []                  # who takes over if the coordinator dies
        self.on_successors = None             # called with the new list (feeds the worker page)
        self.replica = replica if replica is not None else {}   # task_id -> task copy
        self.registered = False
        self.busy = False                     # running a task (not reading the socket)
        self.last_heard = time.monotonic()

    def _heard(self, header):
        self.last_heard = time.monotonic()
        if isinstance(header.get("successors"), list):
            self.successors = header["successors"]
            if self.on_successors:
                self.on_successors(self.successors)

    def send(self, header, payload=b""):
        with self.send_lock:
            send_msg(self.sock, header, payload)

    def register(self):
        self.send({"type": "REGISTER", "worker_id": self.worker_id,
                   "status": self.status_fn()})
        header, _ = recv_msg(self.sock)
        if header.get("type") != "ACK":
            raise RegistrationRefused(header.get("reason", header))
        self.registered = True
        self._heard(header)

    def coordinator_silent(self, silence_s):
        """No message for silence_s while we were reading: the coordinator (or its
        Wi-Fi) is gone. A dropped Wi-Fi does not close the socket, so we must notice."""
        if self.busy:
            return False                      # ACKs wait unread while a task runs
        return time.monotonic() - self.last_heard > silence_s

    def heartbeat_loop(self, interval, silence_s=None):
        silence_s = config.COORDINATOR_SILENCE_S if silence_s is None else silence_s
        while not self.stopped.wait(interval):
            if self.coordinator_silent(silence_s):
                print("[worker] coordinator silent; dropping the connection")
                try:
                    self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                break
            try:
                self.send({"type": "HEARTBEAT", "worker_id": self.worker_id,
                           "status": self.status_fn()})
            except OSError:
                break                             # the main loop sees the broken socket

    def handle_task(self, header, payload):
        task_id = header.get("task_id")
        if not verify_payload(header, payload):
            self.send({"type": "ERROR", "task_id": task_id,
                       "reason": "task data corrupted in transfer"})
            return False
        checkpoint = header.get("checkpoint")
        if checkpoint:
            print(f"[worker] resuming {task_id} from step {checkpoint.get('step')}/{checkpoint.get('total')}"
                  " (another worker did the first part)")
        last_sent = [0.0]

        def save(cp):
            # send progress at most every CHECKPOINT_EVERY_S, so the network is not flooded
            now = time.monotonic()
            if now - last_sent[0] < config.CHECKPOINT_EVERY_S:
                return
            last_sent[0] = now
            if len(json.dumps(cp)) > config.MAX_HEADER_BYTES // 2:
                return                            # too big for one message: skip this checkpoint
            try:
                self.send({"type": "PROGRESS", "task_id": task_id, "checkpoint": cp,
                           "step": cp["step"], "total": cp["total"]})
            except OSError:
                pass                              # the connection loss is handled elsewhere

        try:
            if getattr(self.task_fn, "supports_checkpoints", False):
                result, elapsed = self.task_fn(header["task_type"], header.get("params", {}), payload,
                                               checkpoint=checkpoint, on_checkpoint=save)
            else:
                result, elapsed = self.task_fn(header["task_type"], header.get("params", {}), payload)
        except Exception as exc:                  # report the failure instead of dying
            self.send({"type": "ERROR", "task_id": task_id,
                       "reason": "%s: %s" % (type(exc).__name__, exc)})
            return False
        self.send({"type": "RESULT", "task_id": task_id, "processing_s": elapsed,
                   "sha256": sha256_hex(result)}, result)
        return True

    def handle_replica(self, header, payload):
        """Keep the coordinator's unfinished tasks, to queue them again after a takeover."""
        op = header.get("op")
        if op == "reset":
            self.replica.clear()
        elif op == "add" and header.get("task_id") and verify_payload(header, payload):
            self.replica[header["task_id"]] = {
                "task_id": header["task_id"], "task_type": header.get("task_type"),
                "params": header.get("params", {}), "name": header.get("name"),
                "payload": payload}
        elif op == "done":
            for task_id in header.get("task_ids", []):
                self.replica.pop(task_id, None)

    def run(self, interval=config.HEARTBEAT_INTERVAL_S):
        """Register, then process tasks until the connection closes."""
        self.register()
        print(f"[worker] registered as {self.worker_id}")
        threading.Thread(target=self.heartbeat_loop, args=(interval,), daemon=True).start()
        try:
            while True:
                header, payload = recv_msg(self.sock)
                self._heard(header)
                msg_type = header.get("type")

                if msg_type == "TASK":
                    task_id = header.get("task_id")
                    print(f"[worker] processing task {task_id} ({header.get('task_type')}, "
                          f"{len(payload)} bytes)")
                    self.busy = True
                    try:
                        ok = self.handle_task(header, payload)
                    finally:
                        self.last_heard = time.monotonic()
                        self.busy = False
                    if ok:
                        print(f"[worker] completed task {task_id}")
                    else:
                        print(f"[worker] task {task_id} failed")

                elif msg_type == "REPLICA":
                    self.handle_replica(header, payload)

                elif msg_type == "ERROR":
                    print(f"[worker] coordinator error: {header.get('reason')}")

                # ACKs need no reply: heartbeats keep the worker known and pulling tasks.
        finally:
            self.stopped.set()


def worker_loop(host, port=config.COORDINATOR_PORT, worker_id=None, reconnect=True,
                failover=True, stop=None, web=False, web_port=config.WORKER_WEB_PORT, role=None):
    """Run tasks for the coordinator at host:port. With failover, take over or follow a
    new coordinator if this one stays unreachable for config.FAILOVER_AFTER_S."""
    from networking import failover as fo

    worker_id = worker_id or default_worker_id()
    from gui.worker_web import WorkerRole, start_worker_dashboard
    role = role or WorkerRole(worker_id, port)
    page = None
    if web:                                   # the "Worker" page; it follows failovers
        page, message = start_worker_dashboard(role, web_port)
        print(f"[worker] worker dashboard: {message}")
    successors = []
    replica = {}                              # coordinator's unfinished tasks, if we are next
    lost_since = None
    local = None                              # our own coordinator, after a takeover
    try:
        while stop is None or not stop.is_set():
            session = None
            try:
                with socket.create_connection((host, port), timeout=10) as sock:
                    sock.settimeout(None)
                    print(f"[worker] connected to {host}:{port}")
                    session = WorkerSession(sock, worker_id, replica=replica)
                    session.on_successors = role.set_successors
                    role.connected_to(host, port)
                    session.run()
            except RegistrationRefused as exc:
                print(f"[worker] registration refused: {exc}")
            except (OSError, ConnectionError, ValueError) as exc:
                print(f"[worker] connection lost: {exc}")

            role.disconnected()
            if session is not None and session.registered:
                successors = session.successors or successors
                lost_since = None
            if not reconnect or (stop is not None and stop.is_set()):
                return
            lost_since = lost_since or time.monotonic()

            if (failover and local is None and successors
                    and time.monotonic() - lost_since >= config.FAILOVER_AFTER_S):
                print("[worker] coordinator unreachable; choosing a new one")
                new_host, new_local = fo.elect(worker_id, successors, port,
                                               tasks=list(replica.values()))
                replica.clear()
                if new_host is not None:
                    host, local, lost_since = new_host, new_local, None
                    web_port = None
                    if new_local is not None and getattr(new_local, "web_server", None):
                        web_port = new_local.web_server.server_address[1]
                    if new_local is not None:
                        # We are the coordinator now: show its dashboard (a tab on the worker
                        # page jumps there by itself, so only open a tab if nobody is looking).
                        url = fo.open_dashboard(new_host, web_port,
                                                open_browser=not role.viewer_active())
                        role.promoted(url)
                    else:
                        # Another laptop took over: we stay a worker. Our worker page shows it.
                        name = next((e["worker_id"] for e in successors if e.get("host") == new_host), None)
                        role.following(new_host, name)
                        print(f"[failover] staying a worker of {name or new_host}")
                    continue
                print("[worker] no successor found; still trying the old coordinator")
                lost_since = time.monotonic()
            print(f"[worker] reconnecting in {RECONNECT_DELAY_S} seconds...")
            time.sleep(RECONNECT_DELAY_S)
    finally:
        if local is not None:
            local.close()
        if page is not None:
            page.shutdown()


if __name__ == "__main__":
    import sys

    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    worker_id = sys.argv[2] if len(sys.argv) > 2 else None
    worker_loop(host, worker_id=worker_id)
