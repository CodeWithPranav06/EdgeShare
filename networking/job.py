"""Run a whole job on the workers: split it, submit every task, merge the answers.

    python main.py job enhance                          # auto-enhance 16 generated photos (heavy)
    python main.py job enhance --images my_photos/      # ... or your own folder of photos
    python main.py job resize --images my_photos/ --max-side 1920
    python main.py job denoise                          # remove noise from a 24 MP image (heavy)
    python main.py job blur --image big.jpg --radius 30
    python main.py job edges --image big.jpg
    python main.py job upscale --image photo.jpg        # 2x larger
    python main.py job sort --records 2000000           # TeraSort-style sort of 2 M records
    python main.py job matmul --n 800                   # C = A x B, rows shared out (checkpointed)
    python main.py job mergesort --count 4000000        # distributed merge sort of 4 M numbers
    python main.py job nqueens --board 14               # count the 14-Queens solutions (checkpointed)
    python main.py job collatz --limit 3000000          # longest Collatz chain below 3 M (checkpointed)
    python main.py job mandelbrot --width 2560 --height 1600 --iterations 1500
    python main.py job raytrace --width 1920 --height 1080 --samples 2
    python main.py job all                              # every job, one after another

Options: --host <coordinator-ip>  --port 5000  --chunks N  --out output  --no-verify

With verification (the default) the same tasks are also run on this laptop alone. That
checks the distributed answer is identical, and gives the real single-laptop time, so the
speedup printed at the end is measured, not estimated. For very big jobs, --no-verify
skips that second run.
"""
import argparse
import socket
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import config
from compute import jobs
from compute.tasks import run_task
from networking.protocol import recv_msg, send_msg, sha256_hex, verify_payload

PARALLEL = 16             # tasks in flight at once (the coordinator queues the rest)
TASK_TIMEOUT_S = 600


def submit_task(task, host="127.0.0.1", port=config.COORDINATOR_PORT, timeout=TASK_TIMEOUT_S):
    """Send one task and wait for its result. Returns a report dict; never raises."""
    report = {"task_id": task["task_id"], "ok": False, "result": None, "worker_id": None,
              "processing_s": None, "error": None}
    payload = task.get("payload", b"")
    try:
        with socket.create_connection((host, port), timeout=10) as sock:
            sock.settimeout(timeout)
            send_msg(sock, {"type": "SUBMIT", "task_id": task["task_id"],
                            "task_type": task["task_type"], "params": task.get("params", {}),
                            "name": task.get("name"), "sha256": sha256_hex(payload)}, payload)
            header, _ = recv_msg(sock)
            if header.get("type") != "ACK":
                raise RuntimeError(header.get("reason", "submission rejected"))
            header, result = recv_msg(sock)
            if header.get("type") != "RESULT":
                raise RuntimeError(header.get("reason", "task failed"))
            if not verify_payload(header, result):
                raise RuntimeError("result corrupted in transfer")
        report.update(ok=True, result=result, worker_id=header.get("worker_id"),
                      processing_s=header.get("processing_s"))
    except (OSError, ValueError, RuntimeError) as exc:
        report["error"] = "%s: %s" % (type(exc).__name__, exc)
    return report


def run_local(tasks):
    """Run every task on this laptop, one after another. Returns (results, seconds)."""
    start = time.perf_counter()
    results = {t["task_id"]: run_task(t["task_type"], t.get("params", {}), t.get("payload", b""))[0]
               for t in tasks}
    return results, time.perf_counter() - start


def run_job(job_type, host="127.0.0.1", port=config.COORDINATOR_PORT, verify=True,
            parallel=PARALLEL, on_progress=None, on_start=None, **options):
    """Split, run on the workers, merge, and (optionally) verify against one laptop.
    on_progress(done, total) is called after each task; on_start(tasks) once after the split.
    Returns a summary dict."""
    tasks = jobs.split(job_type, **options)
    if on_start:
        on_start(tasks)
    start = time.perf_counter()
    reports, done = {}, 0
    with ThreadPoolExecutor(max_workers=max(1, parallel)) as pool:
        futures = [pool.submit(submit_task, t, host, port) for t in tasks]
        for future in as_completed(futures):
            report = future.result()
            reports[report["task_id"]] = report
            done += 1
            if on_progress:
                on_progress(done, len(tasks))
    wall_s = time.perf_counter() - start

    failed = [r for r in reports.values() if not r["ok"]]
    by_worker = {}
    for r in reports.values():
        if r["ok"]:
            by_worker[r["worker_id"]] = by_worker.get(r["worker_id"], 0) + 1
    summary = {"job": job_type, "id": tasks[0]["task_id"].rsplit("-", 1)[0],
               "tasks": len(tasks), "failed": len(failed),
               "wall_s": round(wall_s, 3),
               "compute_s": round(sum(r["processing_s"] or 0 for r in reports.values()), 3),
               "by_worker": by_worker, "answer": None, "output": None,
               "errors": [r["error"] for r in failed][:5]}
    if failed:
        return summary

    answer, output = jobs.merge(job_type, tasks, {t: r["result"] for t, r in reports.items()})
    summary.update(answer=answer, output=output)
    if verify:
        local_results, local_s = run_local(tasks)
        local_answer, _ = jobs.merge(job_type, tasks, local_results)
        summary.update(single_laptop_s=round(local_s, 3), correct=local_answer == answer,
                       speedup=round(local_s / wall_s, 2) if wall_s else None)
    return summary


def print_summary(s):
    print("\n=== %s: %d tasks in %.2f s ===" % (s["job"], s["tasks"], s["wall_s"]))
    if s["failed"]:
        print("FAILED: %d task(s): %s" % (s["failed"], "; ".join(s["errors"])))
        return
    for key, value in s["answer"].items():
        print("  %-14s %s" % (key, value))
    print("  %-14s %s" % ("tasks/worker", ", ".join("%s=%d" % kv for kv in sorted(s["by_worker"].items()))))
    if "speedup" in s:
        print("  %-14s %.2f s   distributed: %.2f s   speedup: %.2fx   correct: %s"
              % ("one laptop", s["single_laptop_s"], s["wall_s"], s["speedup"],
                 "YES" if s["correct"] else "NO"))


def save_output(job_type, summary, out_dir):
    """Write a job's output into out_dir. Returns the path (a folder for photo batches)."""
    out_dir = Path(out_dir)
    data = summary["output"]
    ext = jobs.output_ext(job_type)
    if ext == "zip":                              # photo batch: unpack into its own folder
        import io
        import zipfile
        folder = out_dir / ("%s_%s" % (job_type, summary.get("id", "job")))
        folder.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            archive.extractall(folder)
        return folder
    path = out_dir / ("%s.%s" % ("records" if job_type == "sort" else job_type, ext))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def job_options(args):
    """Command-line arguments -> keyword options for jobs.split()."""
    photos = jobs.load_photos(args.images) if args.images else args.photos
    return {"chunks": args.chunks, "photos": photos, "max_side": args.max_side,
            "image": Path(args.image).read_bytes() if args.image else None,
            "radius": args.radius, "size": args.size, "records": args.records,
            "data": Path(args.data).read_bytes() if args.data else None,
            "n": args.n, "board": args.board, "count": args.count, "limit": args.limit, "width": args.width, "height": args.height,
            "max_iter": args.iterations, "samples": args.samples}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run a distributed job on the EdgeShare workers.")
    parser.add_argument("job", choices=jobs.JOB_TYPES + ("all",))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=config.COORDINATOR_PORT)
    parser.add_argument("--chunks", type=int, help="strip/sort jobs: number of tasks to split into")
    parser.add_argument("--images", help="resize/enhance: a photo or a folder of photos (default: generated)")
    parser.add_argument("--photos", type=int, help="resize/enhance: how many photos to generate (default 16)")
    parser.add_argument("--max-side", type=int, help="resize: longest side in pixels (default 1280)")
    parser.add_argument("--image", help="blur/denoise/edges/upscale: one image (default: generated)")
    parser.add_argument("--radius", type=float, help="blur: blur radius in pixels (default 20)")
    parser.add_argument("--size", type=int, choices=(3, 5, 7, 9), help="denoise: filter size (default 5)")
    parser.add_argument("--records", type=int, help="sort: number of 100-byte records (default 1,000,000)")
    parser.add_argument("--data", help="sort: a file of 100-byte records (default: generated)")
    parser.add_argument("--n", type=int, help="matmul: matrix size n x n (default 800)")
    parser.add_argument("--board", type=int, help="nqueens: board size (4 to 17, default 15)")
    parser.add_argument("--limit", type=int, help="collatz: starting numbers below this (default 5,000,000)")
    parser.add_argument("--count", type=int, help="mergesort: how many numbers (default 5,000,000)")
    parser.add_argument("--width", type=int, help="mandelbrot/raytrace: picture width")
    parser.add_argument("--height", type=int, help="mandelbrot/raytrace: picture height")
    parser.add_argument("--iterations", type=int, help="mandelbrot: max iterations per pixel (default 1000)")
    parser.add_argument("--samples", type=int, help="raytrace: rays per pixel = samples^2 (default 2)")
    parser.add_argument("--out", default=config.OUTPUT_DIR)
    parser.add_argument("--no-verify", action="store_true", help="skip the single-laptop check")
    args = parser.parse_args(argv)

    try:                                          # fail fast with a clear hint, not N refused tasks
        socket.create_connection((args.host, args.port), timeout=3).close()
    except OSError as exc:
        print("Cannot reach a coordinator at %s:%d (%s).\n"
              "  - Is the coordinator running? Start it with: python main.py coordinator\n"
              "  - Started with --port? Give the job the same --port.\n"
              "  - Did another laptop take over (failover)? Use --host <its IP>."
              % (args.host, args.port, exc))
        return 2
    options = job_options(args)
    ok = True
    for job_type in (jobs.JOB_TYPES if args.job == "all" else (args.job,)):
        print("Running %s on %s:%d ... (preparing the data)" % (job_type, args.host, args.port))
        s = run_job(job_type, args.host, args.port, verify=not args.no_verify,
                    on_progress=lambda d, t: print("\r  %d/%d tasks done" % (d, t), end="", flush=True),
                    **options)
        print_summary(s)
        if s["output"]:
            print("  %-14s %s" % ("saved", save_output(job_type, s, args.out).resolve()))
        ok = ok and not s["failed"] and s.get("correct", True)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
