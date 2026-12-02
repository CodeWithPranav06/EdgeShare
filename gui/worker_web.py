"""Worker dashboard: a small page every worker laptop serves (default port 8081).

    http://<worker-ip>:8081     title "WORKER": who this laptop is and which coordinator it follows

When the coordinator dies and the workers elect a new one:
  - on the laptop that becomes the coordinator, this page jumps to that laptop's own
    coordinator dashboard (titled "COORDINATOR");
  - every other worker stays on this WORKER page, which switches to the new coordinator
    (name, address, link to its dashboard) and keeps the WORKER title.
The `WorkerRole` object is updated by networking/client.py; the page only polls it.
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import config
from networking.discovery import local_ip

VIEWER_RECENT_S = 5          # a browser polled /api/role this recently: a tab is open


class WorkerRole:
    """What this laptop is right now: a worker of some coordinator, or the coordinator."""

    def __init__(self, worker_id, port=config.COORDINATOR_PORT):
        self.worker_id = worker_id
        self.role = "worker"                  # "worker" or "coordinator"
        self.coordinator_host = None
        self.coordinator_port = port
        self.connected = False
        self.successors = []
        self.redirect_url = None              # only the promoted laptop: its coordinator dashboard
        self.notice = None                    # e.g. "Coordinator changed: W1 is now the coordinator"
        self.failovers = 0
        self.last_viewed = 0.0
        self.lock = threading.Lock()

    def connected_to(self, host, port):
        with self.lock:
            self.coordinator_host, self.coordinator_port, self.connected = host, port, True

    def set_successors(self, successors):
        with self.lock:
            self.successors = list(successors)

    def disconnected(self):
        with self.lock:
            self.connected = False

    def promoted(self, dashboard_url):
        """This laptop is now the coordinator."""
        with self.lock:
            self.role, self.redirect_url, self.connected = "coordinator", dashboard_url, True
            self.failovers += 1

    def following(self, host, name=None):
        """Another laptop is the new coordinator: follow it, but stay a worker."""
        with self.lock:
            self.role, self.redirect_url = "worker", None
            self.coordinator_host, self.failovers = host, self.failovers + 1
            self.notice = "Coordinator changed: %s is now the coordinator" % (name or host)

    def viewer_active(self):
        return time.monotonic() - self.last_viewed < VIEWER_RECENT_S

    def snapshot(self):
        with self.lock:
            return {"role": self.role, "worker_id": self.worker_id, "address": local_ip(),
                    "coordinator": self.coordinator_host, "coordinator_port": self.coordinator_port,
                    "connected": self.connected, "successors": self.successors,
                    "redirect_url": self.redirect_url, "failovers": self.failovers,
                    "notice": self.notice,
                    "dashboard_url": ("http://%s:%d" % (self.coordinator_host, config.WEB_PORT)
                                      if self.coordinator_host else None)}


PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>EdgeShare - Worker</title>
<style>
  body { margin: 0; min-height: 100vh; display: grid; place-items: center; background: #0b0d12;
         color: #e8ecf4; font: 15px/1.5 system-ui, sans-serif; }
  main { width: min(520px, 92vw); }
  .brand { letter-spacing: 5px; text-transform: uppercase; font-size: 13px; opacity: .7; }
  h1 { margin: 6px 0 4px; font-size: 44px; letter-spacing: 6px; }
  .badge { display: inline-block; padding: 3px 12px; border-radius: 99px; font-size: 12px;
           letter-spacing: 3px; background: #1d2a44; color: #8fb4ff; }
  .card { margin-top: 22px; padding: 18px 20px; border-radius: 12px; background: #141824; }
  dl { display: grid; grid-template-columns: 9em 1fr; gap: 6px 12px; margin: 0; }
  dt { opacity: .6; } dd { margin: 0; word-break: break-all; }
  a { color: #8fb4ff; } .ok { color: #46d97c; } .bad { color: #ff5a4f; }
</style></head><body><main>
  <div class="brand">EdgeShare</div>
  <h1 id="title">WORKER</h1>
  <span class="badge" id="badge">worker</span>
  <div class="card"><dl>
    <dt>This laptop</dt><dd id="me">-</dd>
    <dt>Coordinator</dt><dd id="coord">-</dd>
    <dt>Connection</dt><dd id="conn">-</dd>
    <dt>Next in line</dt><dd id="next">-</dd>
  </dl></div>
  <p id="note" style="opacity:.7"></p>
</main>
<script>
  const $ = id => document.getElementById(id);
  async function tick() {
    try {
      const r = await (await fetch('/api/role', { cache: 'no-store' })).json();
      document.title = 'EdgeShare - ' + r.role.charAt(0).toUpperCase() + r.role.slice(1);
      $('title').textContent = r.role.toUpperCase();
      $('badge').textContent = r.role;
      $('me').textContent = r.worker_id + ' (' + r.address + ')';
      $('coord').textContent = r.coordinator ? r.coordinator + ':' + r.coordinator_port : 'looking...';
      $('conn').innerHTML = r.connected ? '<span class="ok">connected</span>' : '<span class="bad">lost, retrying</span>';
      $('next').textContent = r.successors.length ? r.successors.map(s => s.worker_id).join(' > ') : '-';
      if (r.redirect_url) {                       // this laptop became the coordinator
        $('note').textContent = 'This laptop is now the coordinator. Opening ' + r.redirect_url + ' ...';
        window.location.href = r.redirect_url;
        return;
      }
      let note = r.notice ? r.notice + '. ' : '';
      if (r.dashboard_url) note += 'Coordinator dashboard: <a href="' + r.dashboard_url + '" target="_blank">' + r.dashboard_url + '</a>';
      $('note').innerHTML = note;
    } catch (e) { $('conn').innerHTML = '<span class="bad">this worker is not responding</span>'; }
    setTimeout(tick, 1000);
  }
  tick();
</script></body></html>
"""


def make_handler(role):
    class Handler(BaseHTTPRequestHandler):
        server_version = "EdgeShareWorker"

        def log_message(self, *args):
            pass

        def _send(self, body, content_type):
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?")[0]
            if path in ("/", "/index.html"):
                self._send(PAGE.encode("utf-8"), "text/html; charset=utf-8")
            elif path == "/api/role":
                role.last_viewed = time.monotonic()
                self._send(json.dumps(role.snapshot()).encode("utf-8"), "application/json")
            else:
                self.send_response(404)
                self.end_headers()

    return Handler


def start_worker_dashboard(role, port=config.WORKER_WEB_PORT, host="0.0.0.0"):
    """Serve the worker page in a background thread. Returns (server, url) or (None, message)."""
    try:
        server = ThreadingHTTPServer((host, port), make_handler(role))
    except OSError as exc:
        return None, "worker page not started (port %d: %s)" % (port, exc)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, "http://%s:%d" % (local_ip(), server.server_address[1])
