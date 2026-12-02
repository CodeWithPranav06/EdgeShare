"""Task functions run by workers (member C): image processing and sorting.

Interface: run_task(task_type, params, payload) -> (result_bytes, processing_seconds)

| task_type | payload            | what the worker does                                   | cost  |
|-----------|--------------------|--------------------------------------------------------|-------|
| resize    | one photo          | resize to width x height, or to fit max_side           | light |
| enhance   | one photo          | denoise + auto-contrast + colour + sharpen (photo edit) | heavy |
| filter    | one strip of image | blur / denoise / Sobel edges on a horizontal strip          | light (blur, edges) to heavy (denoise) |
| upscale   | one strip of image | enlarge 2x (Lanczos) and sharpen                       | medium |
| sort      | one key range of records | sort 100-byte records by their 10-byte key       | light, lots of data |
| matmul    | none (seed + rows) | rows [row_start, row_end) of C = A x B (n x n)         | heavy, checkpointed |
| mergesort | one chunk of integers | merge sort (written out, not sorted()) of a chunk  | heavy |
| nqueens   | none (board + slice) | count the N-Queens solutions of a slice of opening placements | heavy, checkpointed |
| collatz   | none (range)       | find the longest Collatz chain among the starting numbers [lo, hi) | heavy, checkpointed |
| mandelbrot| none (view + rows) | render a band of rows of the Mandelbrot fractal        | heavy |
| raytrace  | none (rows)        | ray-trace a band of rows of a 3D scene                 | very heavy |

Image results are PNG images (lossless), so a job's answer can be checked pixel for pixel
against the same job run on one laptop.

"Strip" tasks get a strip of a big image with a few extra rows above and below it
(the overlap). A filter needs neighbouring pixels, so without the overlap every strip
border would show a seam. The worker processes the strip with its overlap and cuts the
overlap off again, so the glued result is identical to filtering the whole image at once.
"""
import base64
import io
import json
import time
from array import array

from PIL import Image, ImageChops, ImageEnhance, ImageFilter, ImageOps

PNG_LEVEL = 1             # fast PNG compression: lossless, quick to encode on the worker

FILTERS = ("blur", "denoise", "edges")
UPSCALE_FACTOR = 2
EDGE_SMOOTH = 2           # blur radius applied before edge detection


def _open_rgb(payload):
    img = Image.open(io.BytesIO(payload))
    img = ImageOps.exif_transpose(img)            # phone photos: rotate upright
    if img.mode in ("RGBA", "LA", "P"):
        img = img.convert("RGBA")
        flat = Image.new("RGB", img.size, (255, 255, 255))
        flat.paste(img, mask=img.split()[-1])
        return flat
    return img.convert("RGB")


def _png(img):
    out = io.BytesIO()
    img.save(out, format="PNG", compress_level=PNG_LEVEL)
    return out.getvalue()


def strip_overlap(kind, radius=0, size=0):
    """Rows of context a strip needs on each side so the strips glue together without seams."""
    if kind == "blur":
        return 3 * int(radius) + 8               # Pillow's Gaussian blur = 3 box blurs
    if kind == "denoise":
        return int(size) // 2 + 2
    if kind == "edges":
        return 3 * EDGE_SMOOTH + 10                  # smoothing blur + 3x3 edge kernel
    if kind == "upscale":
        return 8                                 # Lanczos window (3 px) + sharpen radius
    raise ValueError("unknown filter: %s" % kind)


def _cut(img, params, scale=1):
    """Remove the overlap rows again: keep rows [top, bottom) of the full image."""
    keep_from = (params["top"] - params["y0"]) * scale
    keep_to = (params["bottom"] - params["y0"]) * scale
    return img.crop((0, keep_from, img.width, keep_to))


# --------------------------------------------------------------------- tasks

def _resize(params, payload):
    """Resize one photo. width/height = exact size; max_side = fit inside, keep aspect."""
    img = Image.open(io.BytesIO(payload))
    if "max_side" in params:
        img = _open_rgb(payload)
        scale = params["max_side"] / max(img.size)
        if scale < 1:
            size = (max(1, round(img.width * scale)), max(1, round(img.height * scale)))
            img = img.resize(size, Image.LANCZOS)
        return _png(img)
    img = img.resize((params["width"], params["height"]))
    out = io.BytesIO()
    img.save(out, format="PNG")
    return out.getvalue()


def _enhance(params, payload):
    """Automatic photo touch-up: remove noise, stretch contrast, boost colour, sharpen.
    The median-filter denoise makes this the heaviest task per photo."""
    img = _open_rgb(payload)
    img = img.filter(ImageFilter.MedianFilter(params.get("denoise", 3)))
    img = ImageOps.autocontrast(img, cutoff=1)
    img = ImageEnhance.Color(img).enhance(params.get("colour", 1.25))
    img = img.filter(ImageFilter.UnsharpMask(radius=2, percent=120, threshold=3))
    return _png(img)


def apply_filter(img, kind, radius=12, size=5):
    """The filter itself, on a whole image or a strip (the job's local check uses it too)."""
    if kind == "blur":
        return img.filter(ImageFilter.GaussianBlur(radius))
    if kind == "denoise":
        return img.filter(ImageFilter.MedianFilter(size))
    if kind == "edges":
        return sobel_edges(img)
    raise ValueError("unknown filter: %s (choose from %s)" % (kind, ", ".join(FILTERS)))


def sobel_edges(img, smooth=EDGE_SMOOTH, threshold=14, gain=8):
    """Sobel edge detection: smooth away sensor noise, measure how fast brightness changes
    left-right (gx) and up-down (gy), keep the strong changes as white lines on black."""
    grey = img.convert("L").filter(ImageFilter.GaussianBlur(smooth))
    gx = grey.filter(ImageFilter.Kernel((3, 3), [-1, 0, 1, -2, 0, 2, -1, 0, 1], scale=1, offset=128))
    gy = grey.filter(ImageFilter.Kernel((3, 3), [-1, -2, -1, 0, 0, 0, 1, 2, 1], scale=1, offset=128))
    middle = Image.new("L", grey.size, 128)
    strength = ImageChops.add(ImageChops.difference(gx, middle), ImageChops.difference(gy, middle))
    return strength.point(lambda v: 0 if v < threshold else min(255, (v - threshold) * gain)).convert("RGB")


def _filter(params, payload):
    """Filter one strip of a big image (with overlap) and return just the strip's own rows."""
    img = _open_rgb(payload)
    img = apply_filter(img, params["filter"], params.get("radius", 12), params.get("size", 5))
    return _png(_cut(img, params))


def upscale_image(img, factor=UPSCALE_FACTOR):
    big = img.resize((img.width * factor, img.height * factor), Image.LANCZOS)
    return big.filter(ImageFilter.UnsharpMask(radius=2, percent=80, threshold=2))


def _upscale(params, payload):
    """Enlarge one strip (with overlap) and return just the strip's own rows, enlarged."""
    img = _open_rgb(payload)
    factor = params.get("factor", UPSCALE_FACTOR)
    return _png(_cut(upscale_image(img, factor), params, scale=factor))


def _sort(params, payload):
    """Sort one bucket of fixed-size records (TeraSort style: the key is at the front of
    each record, so sorting whole records sorts by key, and ties are broken the same way
    on every laptop)."""
    size = params.get("record_size", 100)
    if len(payload) % size:
        raise ValueError("payload is not a whole number of %d-byte records" % size)
    records = [payload[i:i + size] for i in range(0, len(payload), size)]
    records.sort()
    return b"".join(records)


# ------------------------------------------------------ heavy compute tasks

def matrices(n, seed=0):
    """A and B (n x n, random numbers in [0, 1)), rebuilt from the seed on every laptop,
    so only the seed and the row numbers travel over the network."""
    import random
    rnd = random.Random(seed)
    a = [[rnd.random() for _ in range(n)] for _ in range(n)]
    b = [[rnd.random() for _ in range(n)] for _ in range(n)]
    return a, b


def _plan_matmul(params, payload):
    """Rows [row_start, row_end) of C = A x B, in steps of a few rows each. After every
    step the finished rows are a checkpoint: if this laptop dies, the next one continues."""
    n, r0, r1 = params["n"], params["row_start"], params["row_end"]
    steps = max(1, min(CHECKPOINT_STEPS, r1 - r0))
    cache = {}

    def step(k, acc):
        if "ab" not in cache:                     # rebuilt once per worker, not per step
            a, b = matrices(n, params.get("seed", 0))
            cache["ab"] = (a, list(zip(*b)))
        a, columns = cache["ab"]
        lo = r0 + (r1 - r0) * k // steps
        hi = r0 + (r1 - r0) * (k + 1) // steps
        done = array("d")
        done.frombytes(base64.b64decode(acc["rows"]))
        for i in range(lo, hi):
            done.extend(sum(x * y for x, y in zip(a[i], col)) for col in columns)
        # finished rows travel as packed doubles (exact, 8 bytes each) inside the checkpoint
        return {"rows": base64.b64encode(done.tobytes()).decode()}

    def finish(acc):
        done = array("d")
        done.frombytes(base64.b64decode(acc["rows"]))
        flat = done.tolist()
        return json.dumps([flat[i:i + n] for i in range(0, len(flat), n)]).encode()

    return steps, {"rows": ""}, step, finish


def merge_sort(values):
    """Bottom-up merge sort, written out in full (the algorithm, not Python's sorted()):
    merge runs of 1, then 2, 4, 8, ... until one sorted run is left."""
    n = len(values)
    src, dst = list(values), [0] * n
    width = 1
    while width < n:
        for lo in range(0, n, 2 * width):
            mid, hi = min(lo + width, n), min(lo + 2 * width, n)
            i, j, k = lo, mid, lo
            while i < mid and j < hi:
                if src[j] < src[i]:
                    dst[k] = src[j]
                    j += 1
                else:
                    dst[k] = src[i]
                    i += 1
                k += 1
            dst[k:hi] = src[i:mid] if i < mid else src[j:hi]
        src, dst = dst, src
        width *= 2
    return src


def _mergesort(params, payload):
    """Merge-sort one chunk of 64-bit integers (little-endian); return them sorted."""
    from array import array
    values = array("q")
    values.frombytes(payload)
    return array("q", merge_sort(values)).tobytes()


def _mandelbrot(params, payload):
    from compute.render import mandelbrot_rows
    p = params
    data = mandelbrot_rows(p["width"], p["height"], p["row_start"], p["row_end"], p.get("max_iter", 600),
                           p.get("cx", -0.743643887), p.get("cy", 0.131825904), p.get("span", 0.0051))
    return _png(Image.frombytes("RGB", (p["width"], p["row_end"] - p["row_start"]), data))


def _raytrace(params, payload):
    from compute.render import raytrace_rows
    p = params
    data = raytrace_rows(p["width"], p["height"], p["row_start"], p["row_end"], p.get("samples", 2))
    return _png(Image.frombytes("RGB", (p["width"], p["row_end"] - p["row_start"]), data))


TASKS = {"resize": _resize, "enhance": _enhance, "filter": _filter, "upscale": _upscale,
         "sort": _sort, "mergesort": _mergesort, "mandelbrot": _mandelbrot, "raytrace": _raytrace}


# ------------------------------------------------------------- checkpoints
# A long task can run in fixed steps and report progress (a "checkpoint") after each one;
# if its worker dies, the next worker continues from the last checkpoint instead of from
# zero. The networking side (PROGRESS messages, coordinator, dashboard) supports this.
# Matrix multiplication uses this (its acc = the rows finished so far). The image and
# sort tasks are short (one photo, strip or chunk), so they simply restart. A new long
# task registers a plan here:
#     PLANS[task_type] = lambda params, payload: (total_steps, initial_acc, step(k, acc), finish(acc))
# `acc` must be small JSON (it travels in a message header), never image data; a
# checkpoint too big for one header is simply not sent (networking/client.py).
CHECKPOINT_STEPS = 20
PLANS = {}


PLANS["matmul"] = _plan_matmul


# ---- N-Queens: how many ways can n queens share an n x n board without attacking?
# The first QUEENS_PREFIX_ROWS rows are fixed in every possible (legal) way, in a fixed
# order; a task owns a slice [start, end) of those opening placements and counts how many
# complete solutions each one leads to. The checkpoint is just the running count (an int).
QUEENS_PREFIX_ROWS = 3
QUEENS_KNOWN = {4: 2, 5: 10, 6: 4, 7: 40, 8: 92, 9: 352, 10: 724, 11: 2680, 12: 14200,
                13: 73712, 14: 365596, 15: 2279184, 16: 14772512, 17: 95815104}


def queens_prefixes(n):
    """Every legal placement of the first rows, in a fixed order: (columns, diagonals) bitmasks."""
    full, depth, found = (1 << n) - 1, min(QUEENS_PREFIX_ROWS, n), []

    def place(row, cols, left, right):
        if row == depth:
            found.append((cols, left, right))
            return
        free = full & ~(cols | left | right)
        while free:
            bit = free & -free
            free ^= bit
            place(row + 1, cols | bit, ((left | bit) << 1) & full, (right | bit) >> 1)

    place(0, 0, 0, 0)
    return found


def queens_completions(full, cols, left, right):
    """Number of ways to finish a board from this state (bitmask back-tracking)."""
    if cols == full:
        return 1
    count, free = 0, full & ~(cols | left | right)
    while free:
        bit = free & -free
        free ^= bit
        count += queens_completions(full, cols | bit, ((left | bit) << 1) & full, (right | bit) >> 1)
    return count


def _plan_nqueens(params, payload):
    n, start, end = params["n"], params["start"], params["end"]
    steps = max(1, min(CHECKPOINT_STEPS, end - start))
    full, cache = (1 << n) - 1, {}

    def step(k, acc):
        if "p" not in cache:                      # the opening list is rebuilt once per worker
            cache["p"] = queens_prefixes(n)
        lo = start + (end - start) * k // steps
        hi = start + (end - start) * (k + 1) // steps
        return {"solutions": acc["solutions"] + sum(
            queens_completions(full, *cache["p"][i]) for i in range(lo, hi))}

    return steps, {"solutions": 0}, step, lambda acc: json.dumps(acc).encode()


PLANS["nqueens"] = _plan_nqueens


# ---- Collatz: which starting number below a limit has the longest chain (3n+1 / n/2) to 1?
# The task's range is cut into CHECKPOINT_STEPS blocks. The checkpoint is the best number
# so far and its chain length: pure integer maths, so a resumed task always gives the same
# answer. Ties go to the smallest number, so the split into tasks does not matter.

def collatz_length(x):
    """Number of steps for x to reach 1."""
    steps = 0
    while x != 1:
        x = x >> 1 if not x & 1 else 3 * x + 1
        steps += 1
    return steps


def _plan_collatz(params, payload):
    lo, hi = params["lo"], params["hi"]
    steps = max(1, min(CHECKPOINT_STEPS, hi - lo))

    def step(k, acc):
        best, length = acc["best"], acc["length"]
        for x in range(lo + (hi - lo) * k // steps, lo + (hi - lo) * (k + 1) // steps):
            n = collatz_length(x)
            if n > length:
                best, length = x, n
        return {"best": best, "length": length}

    return steps, {"best": lo, "length": -1}, step, lambda acc: json.dumps(acc).encode()


PLANS["collatz"] = _plan_collatz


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
    elif task_type in TASKS:
        result = TASKS[task_type](params, payload)
    else:
        raise ValueError("unknown task type: %s (choose from %s)" % (task_type, ", ".join(TASKS)))
    return result, time.perf_counter() - start


run_task.supports_checkpoints = True
