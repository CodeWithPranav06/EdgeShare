"""Image jobs: split one big job into independent tasks, then merge the results (member C).

    split(job_type, **options) -> list of tasks {task_id, task_type, params, payload, name}
    merge(job_type, tasks, results) -> (summary dict, output bytes)

`results` maps task_id -> result bytes. Merging the same tasks always gives the same
summary whether the results came from the workers or from one laptop, so a job can be
checked by running it locally and comparing (networking/job.py does that). The summary's
"checksum" is a SHA-256 of the output PIXELS, so it does not depend on PNG compression.

Three kinds of job:

  batch jobs  - many photos, ONE TASK PER PHOTO. Output: a ZIP of the processed photos.
  strip jobs  - ONE BIG IMAGE cut into horizontal strips, one task per strip. The
                strips are glued back together. Output: one PNG.
  compute     - matmul, nqueens, collatz, mergesort, mandelbrot, raytrace: heavy
                pure-Python computing, little or no data per task (see below).

| job      | kind  | what one task does                                     | per-task work |
|----------|-------|--------------------------------------------------------|---------------|
| resize   | batch | resize one photo to fit max_side (Lanczos)             | light         |
| blur     | strip | Gaussian blur of one strip                             | light         |
| upscale  | strip | enlarge one strip 2x (Lanczos) and sharpen it          | medium        |
| matmul   | compute | rows of C = A x B (800 x 800), A and B rebuilt from a seed | heavy, checkpointed |
| nqueens  | compute | count N-Queens solutions for a slice of opening placements | heavy, checkpointed |
| collatz  | compute | longest Collatz chain among a range of starting numbers | heavy, checkpointed |
| mergesort| compute | merge sort one chunk of 5 M integers; chunks k-way merged | heavy          |
| mandelbrot| compute | render a band of rows of a 2400 x 1500 fractal         | heavy          |
| raytrace | compute | ray-trace a band of rows of a 3D scene (4 rays/pixel)  | very heavy     |

(The enhance and sort task types still exist in compute/tasks.py for the benchmark
experiments, but they are no longer dashboard / `main.py job` jobs.)

Without your own pictures, realistic test photos are generated (fixed seed, so the same
every time). The default sizes are chosen so the heavy jobs take tens of seconds on one
laptop: that is the point where sharing the work between laptops pays off.
"""
import functools
import hashlib
import io
import random
import uuid
import zipfile
from pathlib import Path

from PIL import Image, ImageDraw, ImageFilter

from compute.tasks import UPSCALE_FACTOR, strip_overlap

BATCH_JOBS = ("resize",)
STRIP_JOBS = ("blur", "upscale")
COMPUTE_JOBS = ("matmul", "nqueens", "collatz", "mergesort", "mandelbrot", "raytrace")
JOB_TYPES = BATCH_JOBS + STRIP_JOBS + COMPUTE_JOBS

RECORD_SIZE = 100                         # benchmark sort record: 10-byte key + 90-byte value

SAMPLE_PHOTO_SIZE = (3000, 2000)          # 6 megapixels, like a phone photo
SAMPLE_BIG_IMAGE_SIZE = (6000, 4000)      # 24 megapixels, for strip jobs
SAMPLE_UPSCALE_SIZE = (3000, 2000)        # becomes 6000 x 4000

DEFAULTS = {
    "resize": {"photos": 16, "max_side": 1280},
    "blur": {"radius": 20, "chunks": 16},
    "upscale": {"chunks": 16},
    "matmul": {"n": 800, "chunks": 16, "seed": 0},       # 50 rows/task: checkpoints stay under the header limit
    "nqueens": {"board": 15, "chunks": 4},     # 2,279,184 solutions; ~10 s per task, time to stop a worker mid-task
    "collatz": {"limit": 5_000_000, "chunks": 4},     # ~10 s per task
    "mergesort": {"count": 5_000_000, "chunks": 20},
    "mandelbrot": {"width": 2400, "height": 1500, "max_iter": 1000, "chunks": 50},
    "raytrace": {"width": 1280, "height": 800, "samples": 2, "chunks": 40},
}

DESCRIPTIONS = {
    "resize": "Resize a batch of photos",
    "blur": "Blur one big image",
    "upscale": "Upscale one image 2x",
    "matmul": "Multiply two 800 x 800 matrices",
    "nqueens": "Count the 15-Queens solutions",
    "collatz": "Longest Collatz chain below 5 million",
    "mergesort": "Merge sort 5 million numbers",
    "mandelbrot": "Render a Mandelbrot fractal",
    "raytrace": "Ray-trace a 3D scene",
}


def describe(job_type, tasks):
    """What a job starts from and how it was cut up, in words, for the dashboard:
    {"input": ..., "split": ..., "piece": what one task does}."""
    n = len(tasks)
    first = tasks[0]["params"] if tasks else {}
    data_mb = sum(len(t.get("payload") or b"") for t in tasks) / 1e6
    sent = ("%.1f MB of data sent to the workers" % data_mb) if data_mb >= 0.05 else "no data sent: each worker rebuilds its piece"
    if job_type == "resize":
        return {"input": "%d photos (%.0f MB)" % (n, data_mb),
                "split": "%d tasks: one photo each" % n,
                "piece": "shrink one photo so its longest side is %d px" % first.get("max_side", 0),
                "sent": sent}
    if job_type in ("blur", "upscale"):
        what = "Gaussian blur (radius %g)" % first.get("radius", 0) if job_type == "blur" else "enlarge 2x and sharpen"
        return {"input": "one %dx%d image" % (first.get("width", 0), first.get("height", 0)),
                "split": "%d horizontal strips, each with a few extra rows of overlap" % n,
                "piece": "%s on one strip; the strips are glued back together" % what,
                "sent": sent}
    if job_type == "matmul":
        size = first.get("n", 0)
        return {"input": "two %dx%d matrices A and B (from seed %s)" % (size, size, first.get("seed")),
                "split": "%d blocks of %d rows of C" % (n, first.get("row_end", 0) - first.get("row_start", 0)),
                "piece": "compute its rows of C = A x B, in 20 checkpointed steps",
                "sent": sent}
    if job_type == "nqueens":
        openings = tasks[-1]["params"]["end"] if tasks else 0
        return {"input": "a %dx%d chess board: %s legal ways to place the first 3 queens"
                         % (first.get("n", 0), first.get("n", 0), format(openings, ",")),
                "split": "%d slices of those openings" % n,
                "piece": "count every full solution its openings lead to, in 20 checkpointed steps",
                "sent": sent}
    if job_type == "collatz":
        top = tasks[-1]["params"]["hi"] - 1 if tasks else 0
        return {"input": "starting numbers 1 to %s" % format(top, ","),
                "split": "%d ranges of about %s numbers" % (n, format((top + n - 1) // max(1, n), ",")),
                "piece": "find the longest 3n+1 chain in its range, in 20 checkpointed steps",
                "sent": sent}
    if job_type == "mergesort":
        total = sum(t["params"].get("count", 0) for t in tasks)
        return {"input": "%s random 64-bit numbers" % format(total, ","),
                "split": "%d chunks of about %s numbers" % (n, format(total // max(1, n), ",")),
                "piece": "merge sort one chunk; the coordinator merges the sorted chunks",
                "sent": sent}
    if job_type in ("mandelbrot", "raytrace"):
        rows = first.get("row_end", 0) - first.get("row_start", 0)
        what = ("up to %s iterations per pixel" % first.get("max_iter") if job_type == "mandelbrot"
                else "%d rays per pixel, shadows and reflections" % (first.get("samples", 1) ** 2))
        return {"input": "a %dx%d picture (%s)" % (first.get("width", 0), first.get("height", 0), what),
                "split": "%d bands of about %d rows" % (n, rows),
                "piece": "render one band of rows; the bands are stacked into the picture",
                "sent": sent}
    return {"input": DESCRIPTIONS.get(job_type, job_type), "split": "%d tasks" % n, "piece": "", "sent": sent}


def output_ext(job_type):
    """File type of a job's output: a ZIP of photos, one PNG, or the sorted records."""
    if job_type in ("mergesort", "nqueens", "collatz"):
        return None                               # the answer is the summary, no file
    return "zip" if job_type in BATCH_JOBS else "png"


def _ids(prefix, count):
    batch = uuid.uuid4().hex[:6]
    return ["%s-%s-%03d" % (prefix, batch, i) for i in range(count)]


def _ranges(total, chunks):
    chunks = max(1, min(chunks, total))
    edges = [total * i // chunks for i in range(chunks + 1)]
    return [(edges[i], edges[i + 1]) for i in range(chunks) if edges[i] < edges[i + 1]]


# ------------------------------------------------------------ test pictures

@functools.lru_cache(maxsize=4)
def _sample_pixels(width, height, seed):
    """A photo-like picture: sky gradient, coloured shapes, soft focus and sensor noise."""
    rnd = random.Random(seed)
    top = tuple(rnd.randrange(60, 200) for _ in range(3))
    bottom = tuple(rnd.randrange(10, 90) for _ in range(3))
    gradient = Image.linear_gradient("L").resize((width, height))
    img = Image.composite(Image.new("RGB", (width, height), bottom),
                          Image.new("RGB", (width, height), top), gradient)
    draw = ImageDraw.Draw(img)
    for _ in range(max(40, width * height // 60000)):
        x, y = rnd.randrange(width), rnd.randrange(height)
        r = rnd.randrange(width // 80 + 4, width // 10 + 8)
        colour = tuple(rnd.randrange(30, 256) for _ in range(3))
        (draw.ellipse if rnd.random() < 0.6 else draw.rectangle)((x - r, y - r, x + r, y + r), fill=colour)
    img = img.filter(ImageFilter.GaussianBlur(2))
    noise = Image.frombytes("RGB", (width, height), rnd.randbytes(width * height * 3))
    return Image.blend(img, noise, 0.12).tobytes()


def sample_photo(width=SAMPLE_PHOTO_SIZE[0], height=SAMPLE_PHOTO_SIZE[1], seed=7, fmt="JPEG"):
    """A generated test photo as JPEG (like a camera file) or PNG bytes."""
    img = Image.frombytes("RGB", (width, height), _sample_pixels(width, height, seed))
    out = io.BytesIO()
    if fmt == "JPEG":
        img.save(out, format="JPEG", quality=92)
    else:
        img.save(out, format="PNG", compress_level=1)
    return out.getvalue()


def sample_image(width=SAMPLE_BIG_IMAGE_SIZE[0], height=SAMPLE_BIG_IMAGE_SIZE[1], seed=7):
    """A big generated test image (PNG bytes), for strip jobs without your own picture."""
    return sample_photo(width, height, seed, fmt="PNG")


def sample_photos(count, width=SAMPLE_PHOTO_SIZE[0], height=SAMPLE_PHOTO_SIZE[1]):
    """[(name, JPEG bytes)] of `count` different generated photos."""
    return [("photo_%03d.jpg" % i, sample_photo(width, height, seed=100 + i)) for i in range(count)]


def sample_records(count, seed=11):
    """`count` random 100-byte records as one bytes object (used by the benchmark sort task)."""
    return random.Random(seed).randbytes(count * RECORD_SIZE)


def load_photos(path):
    """[(name, bytes)] from one image file or every image in a folder (sorted by name)."""
    from networking.submit import find_images
    return [(p.name, p.read_bytes()) for p in find_images(path)]


# ------------------------------------------------------------------- split

def split(job_type, **options):
    """Cut a job into tasks.

    batch jobs : photos=[(name, bytes)] (default: generated), or photos=<count> generated;
                 resize also takes max_side.
    strip jobs : image=<bytes> (default: generated), chunks=<number of strips>;
                 blur takes radius.
    """
    if job_type not in DEFAULTS:
        raise ValueError("unknown job type: %s (choose from %s)" % (job_type, ", ".join(JOB_TYPES)))
    opts = dict(DEFAULTS[job_type], **{k: v for k, v in options.items() if v is not None})

    if job_type in BATCH_JOBS:
        photos = opts["photos"]
        if isinstance(photos, int):
            photos = sample_photos(photos)
        if not photos:
            raise ValueError("no photos to process")
        ids = _ids(job_type[:2], len(photos))
        params = {"max_side": int(opts["max_side"])} if job_type == "resize" else {}
        return [{"task_id": ids[i], "task_type": job_type, "payload": data, "name": name,
                 "params": dict(params)} for i, (name, data) in enumerate(photos)]

    if job_type in COMPUTE_JOBS:
        return _split_compute(job_type, opts)

    # strip jobs
    data = opts.get("image")
    if data is None:
        data = sample_image(*(SAMPLE_UPSCALE_SIZE if job_type == "upscale" else SAMPLE_BIG_IMAGE_SIZE))
    img = Image.open(io.BytesIO(data)).convert("RGB")
    width, height = img.size

    if job_type == "upscale":
        task_type, kind, extra = "upscale", "upscale", {"factor": UPSCALE_FACTOR}
    else:
        task_type, kind = "filter", job_type
        extra = {"filter": job_type}
        if job_type == "blur":
            extra["radius"] = float(opts["radius"])
    overlap = strip_overlap(kind, extra.get("radius", 0), extra.get("size", 0))

    parts = _ranges(height, int(opts["chunks"]))
    ids = _ids(job_type[:2], len(parts))
    tasks = []
    for i, (top, bottom) in enumerate(parts):
        y0, y1 = max(0, top - overlap), min(height, bottom + overlap)
        out = io.BytesIO()
        img.crop((0, y0, width, y1)).save(out, format="PNG", compress_level=1)
        tasks.append({"task_id": ids[i], "task_type": task_type, "payload": out.getvalue(),
                      "name": "%s strip %d/%d" % (job_type, i + 1, len(parts)),
                      "params": dict(extra, width=width, height=height, top=top, bottom=bottom, y0=y0)})
    return tasks


def sample_numbers(count, seed=13):
    """`count` random 64-bit integers (as an array) for the merge sort job."""
    from array import array
    rnd = random.Random(seed)
    return array("q", (rnd.randrange(-2 ** 62, 2 ** 62) for _ in range(count)))


def _split_compute(job_type, opts):
    chunks = int(opts["chunks"])
    if job_type == "mergesort":
        from array import array
        numbers = opts.get("numbers")
        numbers = array("q", numbers) if numbers is not None else sample_numbers(int(opts["count"]))
        if not numbers:
            raise ValueError("no numbers to sort")
        parts = _ranges(len(numbers), chunks)
        ids = _ids("ms", len(parts))
        return [{"task_id": ids[i], "task_type": "mergesort", "payload": numbers[lo:hi].tobytes(),
                 "name": "merge sort chunk %d/%d" % (i + 1, len(parts)), "params": {"count": hi - lo}}
                for i, (lo, hi) in enumerate(parts)]

    if job_type == "nqueens":
        from compute.tasks import queens_prefixes
        n = int(opts["board"])
        if not 4 <= n <= 17:
            raise ValueError("board size must be 4 to 17")
        parts = _ranges(len(queens_prefixes(n)), chunks)
        ids = _ids("nq", len(parts))
        return [{"task_id": ids[i], "task_type": "nqueens", "payload": b"",
                 "name": "%d-queens openings %d-%d" % (n, lo, hi - 1),
                 "params": {"n": n, "start": lo, "end": hi}} for i, (lo, hi) in enumerate(parts)]

    if job_type == "collatz":
        limit = int(opts["limit"])
        if limit < 2:
            raise ValueError("limit must be at least 2")
        parts = _ranges(limit - 1, chunks)        # starting numbers 1 .. limit-1
        ids = _ids("co", len(parts))
        return [{"task_id": ids[i], "task_type": "collatz", "payload": b"",
                 "name": "collatz %d-%d" % (lo + 1, hi),
                 "params": {"lo": lo + 1, "hi": hi + 1}} for i, (lo, hi) in enumerate(parts)]

    if job_type == "matmul":
        n = int(opts["n"])
        if n < 1:
            raise ValueError("matrix size must be at least 1")
        parts, common = _ranges(n, chunks), {"n": n, "seed": int(opts["seed"])}
        label = "rows"
    else:                                         # mandelbrot / raytrace: bands of image rows
        width, height = int(opts["width"]), int(opts["height"])
        if width < 1 or height < 1:
            raise ValueError("width and height must be at least 1")
        parts, common = _ranges(height, chunks), {"width": width, "height": height}
        if job_type == "mandelbrot":
            common["max_iter"] = int(opts["max_iter"])
        else:
            common["samples"] = int(opts["samples"])
        label = "rows"
    ids = _ids(job_type[:2], len(parts))
    return [{"task_id": ids[i], "task_type": job_type, "payload": b"",
             "name": "%s %s %d-%d" % (job_type, label, lo, hi - 1),
             "params": dict(common, row_start=lo, row_end=hi)} for i, (lo, hi) in enumerate(parts)]


def _heatmap(rows):
    """A picture of matrix C: every value coloured from low (dark blue) to high (orange)."""
    from compute.render import PALETTE
    low = min(min(r) for r in rows)
    high = max(max(r) for r in rows)
    spread = (high - low) or 1.0
    ramp = PALETTE[:200]
    data = bytearray()
    for row in rows:
        for value in row:
            data += bytes(ramp[min(199, int((value - low) / spread * 199))])
    n = len(rows)
    img = Image.frombytes("RGB", (n, n), bytes(data))
    scale = max(1, 720 // n)
    return img.resize((n * scale, n * scale), Image.NEAREST)


# ------------------------------------------------------------------- merge

def _pixels_digest(images):
    digest = hashlib.sha256()
    for img in images:
        digest.update(("%s %dx%d;" % (img.mode, img.width, img.height)).encode())
        digest.update(img.tobytes())
    return digest.hexdigest()[:16]


def merge(job_type, tasks, results):
    """Combine task results into (summary, output bytes). Every task must have a result."""
    if job_type not in DEFAULTS:
        raise ValueError("unknown job type: " + job_type)
    missing = [t["task_id"] for t in tasks if t["task_id"] not in results]
    if missing:
        raise ValueError("%d task(s) have no result" % len(missing))
    parts = [results[t["task_id"]] for t in tasks]

    if job_type == "mergesort":
        import heapq
        from array import array
        chunks = []
        for part in parts:
            values = array("q")
            values.frombytes(part)
            chunks.append(values)
        merged = array("q", heapq.merge(*chunks))  # the final merge step of merge sort
        in_order = all(merged[i] <= merged[i + 1] for i in range(len(merged) - 1))
        return {"numbers": len(merged), "sorted": in_order,
                # as text: 64-bit numbers lose digits in the browser's JavaScript numbers
                "smallest": str(merged[0]), "largest": str(merged[-1]), "median": str(merged[len(merged) // 2]),
                "checksum": hashlib.sha256(merged.tobytes()).hexdigest()[:16]}, None

    if job_type == "nqueens":
        import json
        from compute.tasks import QUEENS_KNOWN
        n = tasks[0]["params"]["n"]
        total = sum(json.loads(part)["solutions"] for part in parts)
        answer = {"board": "%dx%d" % (n, n), "solutions": total}
        if n in QUEENS_KNOWN:
            answer["matches_known_value"] = total == QUEENS_KNOWN[n]
        return answer, None

    if job_type == "collatz":
        import json
        found = [json.loads(part) for part in parts]
        # longest chain wins; on a tie the smallest starting number
        best = min(found, key=lambda f: (-f["length"], f["best"]))
        return {"limit": tasks[-1]["params"]["hi"], "start_number": best["best"],
                "chain_steps": best["length"]}, None

    if job_type == "matmul":
        import json
        rows = [row for part in parts for row in json.loads(part)]
        n = len(rows)
        out = io.BytesIO()
        _heatmap(rows).save(out, format="PNG")
        return {"n": n, "multiply_adds": n ** 3,
                "trace": round(sum(rows[i][i] for i in range(n)), 6),
                "checksum": hashlib.sha256(json.dumps(rows).encode()).hexdigest()[:16]}, out.getvalue()

    if job_type in ("mandelbrot", "raytrace"):
        first = tasks[0]["params"]
        canvas = Image.new("RGB", (first["width"], first["height"]))
        for task, part in zip(tasks, parts):
            canvas.paste(Image.open(io.BytesIO(part)).convert("RGB"), (0, task["params"]["row_start"]))
        out = io.BytesIO()
        canvas.save(out, format="PNG", compress_level=1)
        answer = {"size": "%dx%d" % canvas.size, "bands": len(tasks), "checksum": _pixels_digest([canvas])}
        if job_type == "mandelbrot":
            answer["max_iterations"] = first["max_iter"]
        else:
            answer["rays"] = first["width"] * first["height"] * first["samples"] ** 2
        return answer, out.getvalue()

    if job_type in BATCH_JOBS:
        images = [Image.open(io.BytesIO(p)) for p in parts]
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", zipfile.ZIP_STORED) as archive:
            for task, part in zip(tasks, parts):
                archive.writestr("%s_%s.png" % (Path(task["name"]).stem, job_type), part)
        megapixels = sum(img.width * img.height for img in images) / 1e6
        return {"photos": len(images), "megapixels": round(megapixels, 1),
                "checksum": _pixels_digest(images)}, out.getvalue()

    first = tasks[0]["params"]
    scale = first.get("factor", 1) if job_type == "upscale" else 1
    canvas = Image.new("RGB", (first["width"] * scale, first["height"] * scale))
    for task, part in zip(tasks, parts):
        canvas.paste(Image.open(io.BytesIO(part)).convert("RGB"), (0, task["params"]["top"] * scale))
    out = io.BytesIO()
    canvas.save(out, format="PNG", compress_level=1)
    answer = {"size": "%dx%d" % canvas.size, "strips": len(tasks), "checksum": _pixels_digest([canvas])}
    if job_type == "blur":
        answer["radius"] = first["radius"]
    if job_type == "upscale":
        answer["from"] = "%dx%d" % (first["width"], first["height"])
    return answer, out.getvalue()

