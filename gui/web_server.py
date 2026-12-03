"""Web dashboard server (member D): http://<coordinator-ip>:8080 in any browser on the LAN.

Started by `python main.py coordinator` next to the TCP server, sharing the same
TaskCoordinator, so the page shows live backend state.

    GET  /                      the dashboard page (gui/web/index.html)
    GET  /graphs                live graphs (gui/web/graphs.html): CPU, RAM, throughput, speedup...
    GET  /api/state             coordinator.snapshot() + server info + web upload results (JSON)
    POST /api/submit?name=&size=  body = image bytes; queued through the normal SUBMIT path
    GET  /api/result/<task_id>  the resized image of a web upload
    POST /api/job?type=<a job in compute.jobs.JOB_TYPES>   run a demo job
    GET  /api/job/<job_id>.<ext> a job's output: .png (picture jobs) or .zip (photo batches)

Uploads go through networking.submit.submit_bytes() to the coordinator's own TCP port,
exactly like `python main.py submit`, so results are also saved in the output folder.
This is meant for a trusted LAN demo: there is no login.
"""
import json
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import config
from networking.discovery import local_ip
from networking.submit import DEFAULT_SIZE, submit_bytes

PAGE = Path(__file__).with_name("web") / "index.html"
GRAPHS_PAGE = Path(__file__).with_name("web") / "graphs.html"
MAX_SIZE_PX = 4096


class WebDashboard:
    """Shared state for the request handlers."""

    def __init__(self, coordinator, coordinator_port, out_dir=None):
        self.coordinator = coordinator
        self.coordinator_port = coordinator_port
        self.out_dir = Path(out_dir or config.OUTPUT_DIR).resolve()
        self.web_port = config.WEB_PORT       # set to the real port by start_web_dashboard
        self.uploads = {}                     # task_id -> submit report
        self.jobs = {}                        # job_id -> job summary (see networking/job.py)
        self.lock = threading.Lock()

    def state(self):
        snapshot = self.coordinator.snapshot()
        with self.lock:
            uploads = {task_id: {"name": r["image"], "ok": r["ok"], "done": r.get("done", False),
                                 "output": r["output"], "error": r["error"],
                                 "worker_id": r["worker_id"]}
                       for task_id, r in self.uploads.items()}
        successors_fn = getattr(self.coordinator, "successors_fn", None)
        snapshot.update(
            coordinator={"role": "coordinator", "address": local_ip(), "port": self.coordinator_port,
                         "web_port": self.web_port,
                         "successors": successors_fn() if successors_fn else [],
                         "output_dir": str(self.out_dir),
                         "heartbeat_interval_s": config.HEARTBEAT_INTERVAL_S,
                         "heartbeat_timeout_s": config.HEARTBEAT_TIMEOUT_S,
                         "retry_limit": config.TASK_RETRY_LIMIT},
            uploads=uploads,
            jobs=self.job_list(),
        )
        return snapshot

    def submit(self, data, name, size):
        task_id = "web-" + uuid.uuid4().hex[:8]
        with self.lock:
            self.uploads[task_id] = {"image": Path(name).name, "ok": False, "done": False,
                                     "output": None, "error": None, "worker_id": None}

        def work():
            report = submit_bytes(data, name, task_id, "127.0.0.1", self.coordinator_port,
                                  size, size, self.out_dir)
            report["done"] = True
            with self.lock:
                self.uploads[task_id] = report

        threading.Thread(target=work, daemon=True).start()
        return task_id

    def job_list(self):
        now = time.time()
        with self.lock:
            listed = []
            for job in self.jobs.values():
                item = {k: v for k, v in job.items() if k not in ("output", "started_at")}
                if job["state"] in ("running", "verifying"):
                    item["elapsed_s"] = round(now - job["started_at"], 1)
                listed.append(item)
            return listed

    def run_job(self, job_type, verify=True):
        from networking.job import run_job
        job_id = "job-" + uuid.uuid4().hex[:6]
        with self.lock:
            self.jobs[job_id] = {"id": job_id, "job": job_type, "state": "running",
                                 "done": 0, "tasks": None, "task_ids": [],
                                 "started_at": time.time()}

        def started(tasks):
            with self.lock:
                self.jobs[job_id].update(tasks=len(tasks), task_ids=[t["task_id"] for t in tasks])
            try:
                from compute.jobs import describe
                plan = describe(job_type, tasks)
            except Exception as exc:                  # a description must never break a job
                plan = {"input": job_type, "split": "%d tasks" % len(tasks), "error": str(exc)}
            with self.lock:
                self.jobs[job_id]["plan"] = plan

        def progress(done, total):
            with self.lock:
                job = self.jobs[job_id]
                job.update(done=done, tasks=total)
                if done == total and verify:       # merging, then re-running on one laptop
                    job["state"] = "verifying"

        started_at = time.time()

        def work():
            try:
                summary = run_job(job_type, "127.0.0.1", self.coordinator_port,
                                  verify=verify, on_progress=progress, on_start=started)
                summary["state"] = "failed" if summary["failed"] else "done"
                summary["elapsed_s"] = round(time.time() - started_at, 2)
            except Exception as exc:              # show the error on the page
                summary = {"state": "failed", "errors": ["%s: %s" % (type(exc).__name__, exc)]}
            with self.lock:
                from compute.jobs import output_ext
                self.jobs[job_id].update(summary, id=job_id, has_output=bool(summary.get("output")),
                                         output_ext=output_ext(job_type))

        threading.Thread(target=work, daemon=True).start()
        return job_id

    def job_output(self, job_id):
        """(output bytes, job type) of a finished job, or (None, None)."""
        with self.lock:
            job = self.jobs.get(job_id)
            return (job.get("output"), job.get("job")) if job else (None, None)

    def result_path(self, task_id):
        with self.lock:
            report = self.uploads.get(task_id)
        if report and report["ok"] and report["output"]:
            return Path(report["output"])
        return None


def make_handler(dashboard):
    class Handler(BaseHTTPRequestHandler):
        server_version = "EdgeShare"

        def log_message(self, *args):         # keep the coordinator console readable
            pass

        def _send(self, status, body, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, status, value):
            self._send(status, json.dumps(value).encode("utf-8"), "application/json")

        def do_GET(self):
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                self._send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
            elif path.startswith("/api/job/") and "." in path:
                job_id, ext = path[len("/api/job/"):].rsplit(".", 1)
                data, job_type = dashboard.job_output(job_id)
                from compute.jobs import output_ext
                if not data or output_ext(job_type) != ext:
                    self._json(404, {"error": "no output for that job"})
                    return
                if ext == "png":
                    self._send(200, data, "image/png")
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/zip" if ext == "zip" else "application/octet-stream")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Content-Disposition", 'attachment; filename="%s_%s.%s"'
                                 % (job_type, "".join(c for c in job_id if c.isalnum() or c == "-"), ext))
                self.end_headers()
                self.wfile.write(data)
            elif path in ("/graphs", "/graphs.html"):
                self._send(200, GRAPHS_PAGE.read_bytes(), "text/html; charset=utf-8")
            elif path == "/api/state":
                self._json(200, dashboard.state())
            elif path == "/api/role":
                self._json(200, {"role": "coordinator"})
            elif path == "/favicon.ico":
                self.send_response(204)
                self.end_headers()
            elif path.startswith("/api/result/"):
                result = dashboard.result_path(path.rsplit("/", 1)[-1])
                if result is None or not result.is_file():
                    self._json(404, {"error": "no result for that task"})
                    return
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(result.stat().st_size))
                safe_name = "".join(c for c in result.name if c.isprintable() and c not in '"\\')
                self.send_header("Content-Disposition", 'attachment; filename="%s"' % safe_name)
                self.end_headers()
                self.wfile.write(result.read_bytes())
            else:
                self._json(404, {"error": "not found"})

        def do_POST(self):
            url = urlparse(self.path)
            if url.path == "/api/job":
                from compute.jobs import JOB_TYPES
                job_type = parse_qs(url.query).get("type", [""])[0]
                if job_type not in JOB_TYPES:
                    self._json(400, {"error": "type must be one of " + ", ".join(JOB_TYPES)})
                    return
                self._json(202, {"job_id": dashboard.run_job(job_type)})
                return
            if url.path != "/api/submit":
                self._json(404, {"error": "not found"})
                return
            query = parse_qs(url.query)
            try:
                length = int(self.headers.get("Content-Length", "0"))
                size = int(query.get("size", [DEFAULT_SIZE])[0])
            except ValueError:
                self._json(400, {"error": "bad Content-Length or size"})
                return
            if not 0 < length <= config.MAX_PAYLOAD_BYTES:
                self._json(413, {"error": "image must be 1 byte to %d MB"
                                 % (config.MAX_PAYLOAD_BYTES // (1024 * 1024))})
                return
            if not 1 <= size <= MAX_SIZE_PX:
                self._json(400, {"error": "size must be 1 to %d pixels" % MAX_SIZE_PX})
                return
            data = self.rfile.read(length)
            if len(data) != length:
                self._json(400, {"error": "upload was cut off"})
                return
            name = query.get("name", ["image.png"])[0]
            self._json(202, {"task_id": dashboard.submit(data, name, size)})

    return Handler


def start_web_dashboard(coordinator, coordinator_port, port=config.WEB_PORT,
                        host="0.0.0.0", out_dir=None):
    """Serve the dashboard in a background thread. Returns (server, url) or (None, error)."""
    dashboard = WebDashboard(coordinator, coordinator_port, out_dir)
    try:
        server = ThreadingHTTPServer((host, port), make_handler(dashboard))
    except OSError as exc:
        return None, "web dashboard not started (port %d: %s)" % (port, exc)
    server.daemon_threads = True
    dashboard.web_port = server.server_address[1]
    server.dashboard = dashboard
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, "http://%s:%d" % (local_ip(), server.server_address[1])
