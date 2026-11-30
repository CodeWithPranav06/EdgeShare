"""Task functions run by workers (member C).

Interface: run_task(task_type, params, payload) -> (result_bytes, processing_seconds)
"""
import hashlib
import io
import json
import math
import random
import re
import time
from collections import Counter


def _resize(params, payload):
    from PIL import Image
    img = Image.open(io.BytesIO(payload))
    img = img.resize((params["width"], params["height"]))
    out = io.BytesIO()
    img.save(out, format="PNG")
    return out.getvalue()


def _hash(params, payload):
    return hashlib.sha256(payload).hexdigest().encode()


def _matmul(params, payload):
    """Multiply two n x n random matrices (pure Python, deliberately CPU heavy)."""
    n, rnd = params["n"], random.Random(params.get("seed", 0))
    a = [[rnd.random() for _ in range(n)] for _ in range(n)]
    b = [[rnd.random() for _ in range(n)] for _ in range(n)]
    c = [[sum(a[i][k] * b[k][j] for k in range(n)) for j in range(n)] for i in range(n)]
    return hashlib.sha256(repr(c).encode()).hexdigest().encode()


def _montecarlo(params, payload):
    """Throw `samples` random darts at a unit square; count those inside the circle.
    pi ~= 4 * inside / samples. Pure CPU, almost no data: ideal for distribution."""
    rnd, n = random.Random(params["seed"]), params["samples"]
    inside = 0
    for _ in range(n):
        x, y = rnd.random(), rnd.random()
        if x * x + y * y <= 1.0:
            inside += 1
    return json.dumps({"inside": inside, "samples": n}).encode()


def _primes(params, payload):
    """Count primes in [start, end) with a segmented sieve; also report the largest."""
    start, end = max(2, params["start"]), params["end"]
    if end <= start:
        return json.dumps({"count": 0, "largest": None}).encode()
    root = math.isqrt(end - 1)
    base = bytearray([1]) * (root + 1)
    base[0:2] = b"\0\0"
    for i in range(2, math.isqrt(root) + 1):
        if base[i]:
            base[i * i::i] = bytearray(len(base[i * i::i]))
    segment = bytearray([1]) * (end - start)
    for p in (i for i in range(2, root + 1) if base[i]):
        first = max(p * p, (start + p - 1) // p * p)
        segment[first - start::p] = bytearray(len(segment[first - start::p]))
    count = sum(segment)
    largest = next((start + i for i in range(len(segment) - 1, -1, -1) if segment[i]), None)
    return json.dumps({"count": count, "largest": largest}).encode()


def _matrices(n, seed):
    rnd = random.Random(seed)
    a = [[rnd.random() for _ in range(n)] for _ in range(n)]
    b = [[rnd.random() for _ in range(n)] for _ in range(n)]
    return a, b


def _matmul_rows(params, payload):
    """Rows [row_start, row_end) of C = A x B. A and B are rebuilt from the seed on the
    worker, so only the row numbers travel over the network."""
    n, r0, r1 = params["n"], params["row_start"], params["row_end"]
    a, b = _matrices(n, params.get("seed", 0))
    columns = list(zip(*b))
    rows = [[sum(x * y for x, y in zip(a[i], col)) for col in columns] for i in range(r0, r1)]
    return json.dumps(rows).encode()


FILTERS = ("blur", "edges", "sharpen", "emboss")


def _image_filter(params, payload):
    """Apply a filter to one strip of an image; the job glues the strips back together."""
    from PIL import Image, ImageFilter
    kinds = {"blur": ImageFilter.GaussianBlur(4), "edges": ImageFilter.FIND_EDGES,
             "sharpen": ImageFilter.SHARPEN, "emboss": ImageFilter.EMBOSS}
    img = Image.open(io.BytesIO(payload)).convert("RGB")
    if params["filter"] == "edges":
        img = img.convert("L").filter(kinds["edges"]).convert("RGB")
    else:
        img = img.filter(kinds[params["filter"]])
    out = io.BytesIO()
    img.save(out, format="PNG")
    return out.getvalue()


def _wordcount(params, payload):
    """Map step of a MapReduce word count: word frequencies of one text chunk."""
    words = re.findall(r"[a-z']+", payload.decode("utf-8", "replace").lower())
    return json.dumps(Counter(words)).encode()


TASKS = {"resize": _resize, "hash": _hash, "matmul": _matmul,
         "montecarlo": lambda p, d: run_stepped("montecarlo", p, d),
         "primes": lambda p, d: run_stepped("primes", p, d),
         "matmul_rows": lambda p, d: run_stepped("matmul_rows", p, d),
         "image_filter": _image_filter,
         "wordcount": lambda p, d: run_stepped("wordcount", p, d)}


# ------------------------------------------------------------- checkpoints
# Long tasks run in CHECKPOINT_STEPS fixed steps. After each step the worker sends its
# progress (a "checkpoint") to the coordinator. If the worker dies, the next worker
# gets the task WITH the checkpoint and continues from that step: only the leftover
# part is computed again. The steps are fixed, so the answer is identical whether the
# task ran in one go, or was interrupted and resumed on another laptop.
CHECKPOINT_STEPS = 20


def _bounds(total, k, steps):
    return total * k // steps, total * (k + 1) // steps


def _plan_montecarlo(params, payload):
    n = params["samples"]

    def step(k, acc):
        lo, hi = _bounds(n, k, CHECKPOINT_STEPS)
        rnd = random.Random("%s-%d" % (params["seed"], k))   # each step has its own stream
        inside = 0
        for _ in range(hi - lo):
            x, y = rnd.random(), rnd.random()
            if x * x + y * y <= 1.0:
                inside += 1
        return {"inside": acc["inside"] + inside}

    return CHECKPOINT_STEPS, {"inside": 0}, step, \
        lambda acc: json.dumps({"inside": acc["inside"], "samples": n}).encode()


def _plan_primes(params, payload):
    start, end = params["start"], params["end"]

    def step(k, acc):
        lo, hi = _bounds(end - start, k, CHECKPOINT_STEPS)
        part = json.loads(_primes({"start": start + lo, "end": start + hi}, b""))
        largest = part["largest"] if part["largest"] is not None else acc["largest"]
        return {"count": acc["count"] + part["count"], "largest": largest}

    return CHECKPOINT_STEPS, {"count": 0, "largest": None}, step, lambda acc: json.dumps(acc).encode()


def _plan_matmul_rows(params, payload):
    n, r0, r1 = params["n"], params["row_start"], params["row_end"]
    steps = max(1, min(CHECKPOINT_STEPS, r1 - r0))
    cache = {}

    def step(k, acc):
        if "ab" not in cache:                     # rebuilt once per worker, not per step
            a, b = _matrices(n, params.get("seed", 0))
            cache["ab"] = (a, list(zip(*b)))
        a, columns = cache["ab"]
        lo, hi = _bounds(r1 - r0, k, steps)
        rows = [[sum(x * y for x, y in zip(a[i], col)) for col in columns] for i in range(r0 + lo, r0 + hi)]
        return {"rows": acc["rows"] + rows}

    return steps, {"rows": []}, step, lambda acc: json.dumps(acc["rows"]).encode()


def _plan_wordcount(params, payload):
    lines = payload.splitlines(keepends=True)
    steps = max(1, min(CHECKPOINT_STEPS, len(lines)))

    def step(k, acc):
        lo, hi = _bounds(len(lines), k, steps)
        counts = Counter(acc["counts"])
        counts.update(re.findall(r"[a-z']+", b"".join(lines[lo:hi]).decode("utf-8", "replace").lower()))
        return {"counts": dict(counts)}

    return steps, {"counts": {}}, step, lambda acc: json.dumps(acc["counts"]).encode()


PLANS = {"montecarlo": _plan_montecarlo, "primes": _plan_primes,
         "matmul_rows": _plan_matmul_rows, "wordcount": _plan_wordcount}


def run_stepped(task_type, params, payload=b"", checkpoint=None, on_checkpoint=None):
    """Run a checkpointable task, starting from `checkpoint` ({"step", "total", "acc"})
    if given. on_checkpoint(checkpoint) is called after every step but the last."""
    total, acc, step, finish = PLANS[task_type](params, payload)
    k = 0
    if checkpoint and checkpoint.get("total") == total and 0 <= checkpoint.get("step", -1) <= total:
        k, acc = checkpoint["step"], checkpoint["acc"]
    while k < total:
        acc = step(k, acc)
        k += 1
        if on_checkpoint and k < total:
            on_checkpoint({"step": k, "total": total, "acc": acc})
    return finish(acc)


def run_task(task_type, params, payload=b"", checkpoint=None, on_checkpoint=None):
    start = time.perf_counter()
    if task_type in PLANS:
        result = run_stepped(task_type, params, payload, checkpoint, on_checkpoint)
    else:
        result = TASKS[task_type](params, payload)
    return result, time.perf_counter() - start


run_task.supports_checkpoints = True
