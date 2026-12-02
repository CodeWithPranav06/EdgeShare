"""
baseline_benchmark.py - time the SINGLE-LAPTOP baseline for resize, enhance and sort.

This produces T_single for the speedup formula   Speedup = T_single / T_distributed.
Everything runs on this one machine: no network, no splitting.

Run from the repo root:

    python -m benchmark.baseline_benchmark --images-dir data/images

Options:
    --tasks resize enhance sort    which tasks to time (default: all three)
    --repeats 5                    timed runs per size (default 5)
    --out results/baseline.csv     one row per run; a *_summary.csv with mean/std is written too
    --quick                        tiny sizes and 2 repeats, just to check everything works
    --no-warmup                    skip the untimed warm-up run

What each task measures (sizes are in the units shown):
    resize  : N images -> 512x512 JPEG, saved to a temp folder (load + resize + save)
    enhance : N generated 1600x1200 photos auto-enhanced (denoise, contrast, colour,
              sharpen) - CPU heavy, the same code the workers run (compute/tasks.py)
    sort    : N thousand 100-byte records sorted by key - light work, lots of data

IMPORTANT: the distributed runs must use the SAME task code and the SAME sizes,
otherwise the speedup is meaningless.
"""

import argparse
import csv
import os
import platform
import shutil
import statistics
import sys
import tempfile
import time
import uuid
from datetime import datetime

import PIL
import psutil

from compute import image_processor as ip

DEFAULT_SIZES = {"resize": [50, 100, 200, 500], "enhance": [8, 16, 32, 64], "sort": [100, 200, 400, 800]}
QUICK_SIZES = {"resize": [10, 20], "enhance": [2, 4], "sort": [10, 20]}
UNITS = {"resize": "images", "enhance": "photos", "sort": "k records"}
ENHANCE_PHOTO_SIZE = (1600, 1200)         # 2 megapixels per generated photo

CSV_FIELDS = ["Experiment_ID", "Timestamp", "Task_Type", "Task_Size", "Unit", "Repeat",
              "Total_Time", "Throughput", "Result_Digest", "Machine", "CPU_Cores", "Python", "Pillow"]


# --------------------------------------------------------------------------
# The three tasks. Each has prepare(size) (not timed) and a run function (timed)
# that returns a digest of its result, so results can be compared later.
# --------------------------------------------------------------------------

class ResizeTask:
    def __init__(self, images_dir):
        self.images_dir = images_dir
        self.all_paths = ip.load_image_paths(images_dir)

    def available(self):
        return len(self.all_paths)

    def prepare(self, size):
        return self.all_paths[:size]

    def run(self, paths):
        output_dir = tempfile.mkdtemp(prefix="edgeshare_resize_")
        try:
            result = ip.process_batch(paths, output_dir, size=512)
            if result["failed"]:
                raise RuntimeError("%d image(s) failed, e.g. %s" % (len(result["failed"]), result["failed"][0]))
            return ip.hash_files(result["outputs"])
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)


class EnhanceTask:
    """Auto-enhance N generated photos (photo_100.jpg, photo_101.jpg, ... always the same)."""
    def available(self):
        return None

    def prepare(self, count):
        from compute.jobs import sample_photo
        return [sample_photo(*ENHANCE_PHOTO_SIZE, seed=100 + i) for i in range(count)]

    def run(self, photos):
        from benchmark.correctness_check import digest_image_outputs
        from compute.tasks import run_task
        return digest_image_outputs([run_task("enhance", {}, photo)[0] for photo in photos])


class SortTask:
    """Sort N thousand 100-byte records (TeraSort style; the key is the first 10 bytes)."""
    def available(self):
        return None

    def prepare(self, thousands):
        from compute.jobs import RECORD_SIZE, sample_records
        data = sample_records(thousands * 1000, seed=7)
        return [data[i:i + RECORD_SIZE] for i in range(0, len(data), RECORD_SIZE)]

    def run(self, records):
        from benchmark.correctness_check import digest_sorted_records
        return digest_sorted_records(sorted(records))


# --------------------------------------------------------------------------
# Benchmark loop
# --------------------------------------------------------------------------

def preflight_warnings():
    """Things that make timings unreliable."""
    warnings = []
    battery = psutil.sensors_battery() if hasattr(psutil, "sensors_battery") else None
    if battery is not None and not battery.power_plugged:
        warnings.append("laptop is on battery - plug in the charger (power saving slows the CPU)")
    load = psutil.cpu_percent(interval=1.0)
    if load > 20:
        warnings.append("CPU is %.0f%% busy - close browsers, videos and other apps first" % load)
    return warnings


def time_once(task, workload):
    start = time.perf_counter()
    digest = task.run(workload)
    return time.perf_counter() - start, digest


def run_benchmark(task_names, sizes, repeats, images_dir, warmup=True):
    tasks = {}
    if "resize" in task_names:
        tasks["resize"] = ResizeTask(images_dir)
    if "enhance" in task_names:
        tasks["enhance"] = EnhanceTask()
    if "sort" in task_names:
        tasks["sort"] = SortTask()

    machine = "%s (%s)" % (platform.node(), platform.system())
    rows = []
    for name, task in tasks.items():
        task_sizes = list(sizes[name])
        if name == "resize":
            cap = task.available()
            usable = [s for s in task_sizes if s <= cap]
            if cap not in usable and cap > (usable[-1] if usable else 0):
                usable.append(cap)              # also time the whole folder
            if not usable:
                sys.exit("error: only %d image(s) in the folder, need at least %d" % (cap, task_sizes[0]))
            task_sizes = usable

        for size in task_sizes:
            workload = task.prepare(size)
            if warmup:
                time_once(task, workload)
            print("\n[%s] size=%d %s" % (name, size, UNITS[name]))
            for repeat in range(1, repeats + 1):
                seconds, digest = time_once(task, workload)
                print("  run %d/%d: %.3fs" % (repeat, repeats, seconds))
                rows.append({
                    "Experiment_ID": uuid.uuid4().hex[:8],
                    "Timestamp": datetime.now().isoformat(timespec="seconds"),
                    "Task_Type": name, "Task_Size": size, "Unit": UNITS[name], "Repeat": repeat,
                    "Total_Time": round(seconds, 4), "Throughput": round(size / seconds, 3),
                    "Result_Digest": digest, "Machine": machine, "CPU_Cores": psutil.cpu_count(),
                    "Python": platform.python_version(), "Pillow": PIL.__version__,
                })
    return rows


def summarize(rows):
    """One summary row per (task, size): mean, std, min, max, throughput, determinism."""
    groups = {}
    for row in rows:
        groups.setdefault((row["Task_Type"], row["Task_Size"]), []).append(row)

    summary = []
    for (task, size), group in groups.items():
        times = [r["Total_Time"] for r in group]
        summary.append({
            "Task_Type": task, "Task_Size": size, "Unit": group[0]["Unit"], "Runs": len(times),
            "Mean_Time": round(statistics.mean(times), 4),
            "Std_Time": round(statistics.stdev(times), 4) if len(times) > 1 else 0.0,
            "Min_Time": min(times), "Max_Time": max(times),
            "Mean_Throughput": round(statistics.mean(r["Throughput"] for r in group), 3),
            "Deterministic": len({r["Result_Digest"] for r in group}) == 1,
            "Result_Digest": group[0]["Result_Digest"],
        })
    return summary


def write_csv(path, fieldnames, rows):
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    new_file = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if new_file:
            writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description="Single-laptop baseline timing for EdgeShare")
    parser.add_argument("--images-dir", default=None, help="folder of test images (needed for resize)")
    parser.add_argument("--tasks", nargs="+", choices=["resize", "enhance", "sort"],
                        default=["resize", "enhance", "sort"])
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--out", default="results/baseline.csv")
    parser.add_argument("--quick", action="store_true", help="tiny sizes, 2 repeats (smoke test)")
    parser.add_argument("--no-warmup", action="store_true")
    args = parser.parse_args()

    if "resize" in args.tasks and not args.images_dir:
        sys.exit("error: --images-dir is required for the resize task (or use --tasks enhance sort)")

    sizes = QUICK_SIZES if args.quick else DEFAULT_SIZES
    repeats = 2 if args.quick else args.repeats

    print("Machine: %s, %d cores, Python %s, Pillow %s" % (
        platform.node(), psutil.cpu_count(), platform.python_version(), PIL.__version__))
    for warning in preflight_warnings():
        print("WARNING:", warning)

    rows = run_benchmark(args.tasks, sizes, repeats, args.images_dir, warmup=not args.no_warmup)
    summary = summarize(rows)

    summary_path = args.out.rsplit(".", 1)[0] + "_summary.csv"
    write_csv(args.out, CSV_FIELDS, rows)
    write_csv(summary_path, list(summary[0].keys()), summary)

    print("\n%-8s %8s %6s %10s %9s %10s %s" % ("task", "size", "runs", "mean (s)", "std (s)", "per sec", "notes"))
    for s in summary:
        note = "" if s["Deterministic"] else "RESULT CHANGED BETWEEN RUNS!"
        print("%-8s %8d %6d %10.3f %9.3f %10.2f %s" % (
            s["Task_Type"], s["Task_Size"], s["Runs"], s["Mean_Time"], s["Std_Time"], s["Mean_Throughput"], note))
    print("\nSaved: %s (every run) and %s (mean/std per size)" % (args.out, summary_path))


if __name__ == "__main__":
    main()
