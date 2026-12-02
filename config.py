"""Shared settings. Owned by member A: change only through a pull request."""

COORDINATOR_HOST = "0.0.0.0"      # coordinator listens on all interfaces
COORDINATOR_PORT = 5000           # TCP port for tasks, data, results, heartbeats
DISCOVERY_PORT = 5001             # UDP port for worker announcements

HEARTBEAT_INTERVAL_S = 2          # worker sends a heartbeat this often
HEARTBEAT_TIMEOUT_S = 6           # 3 missed heartbeats = worker is dead
TASK_RETRY_LIMIT = 3              # give up on a task after this many failures
DISCOVERY_INTERVAL_S = 2          # coordinator announces itself on UDP this often

SCHEDULER = "resource_weighted"   # default strategy: "round_robin" or "resource_weighted"
MAX_TASKS_PER_WORKER = 1          # tasks in flight per worker (workers run one at a time)

# A worker is "unavailable" (skipped while another worker is eligible) when:
MAX_CPU_PERCENT = 95              # its CPU usage is at or above this
MIN_FREE_RAM_MB = 256             # it has less free RAM than this
LOW_BATTERY_PERCENT = 20          # it is on battery (not plugged in) and below this
# Missing battery information (desktops) never makes a worker unavailable.

MAX_HEADER_BYTES = 16 * 1024 * 1024   # reject larger JSON headers (corrupt stream); checkpoints ride in headers
MAX_PAYLOAD_BYTES = 200 * 1024 * 1024   # reject payloads larger than 200 MB

# Checkpoints: a long task sends its progress this often, so a replacement worker
# can continue from there instead of starting the task again.
CHECKPOINT_EVERY_S = 0.2

# Coordinator failover: if the coordinator is gone, the workers pick a new one.
COORDINATOR_SILENCE_S = 6         # worker treats the coordinator as dead after this much silence
FAILOVER_AFTER_S = 8              # keep retrying the old coordinator this long before taking over
FAILOVER_WAIT_S = 8               # how long to wait for each successor to come up before skipping it

OPEN_DASHBOARD_ON_FAILOVER = True   # after a takeover, open the new coordinator's dashboard in each survivor's browser
WORKER_WEB_PORT = 8081            # each worker serves a small "Worker" page here; it jumps to the new coordinator after a failover
WEB_PORT = 8080                   # web dashboard: http://<coordinator-ip>:8080

RESULTS_CSV = "storage/results/results.csv"
OUTPUT_DIR = "output"             # where submitted images' results are saved
