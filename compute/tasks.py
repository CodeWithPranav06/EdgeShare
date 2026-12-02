"""Task functions run by workers (member C): image processing and sorting.

Interface: run_task(task_type, params, payload) -> (result_bytes, processing_seconds)

| task_type | payload            | what the worker does                                   | cost  |
|-----------|--------------------|--------------------------------------------------------|-------|
| resize    | one photo          | resize to width x height, or to fit max_side           | light |
| enhance   | one photo          | denoise + auto-contrast + colour + sharpen (photo edit) | heavy |
| filter    | one strip of image | blur / denoise / Sobel edges on a horizontal strip          | light (blur, edges) to heavy (denoise) |
| upscale   | one strip of image | enlarge 2x (Lanczos) and sharpen                       | medium |
| sort      | one key range of records | sort 100-byte records by their 10-byte key       | light, lots of data |

Image results are PNG images (lossless), so a job's answer can be checked pixel for pixel
against the same job run on one laptop.

"Strip" tasks get a strip of a big image with a few extra rows above and below it
(the overlap). A filter needs neighbouring pixels, so without the overlap every strip
border would show a seam. The worker processes the strip with its overlap and cuts the
overlap off again, so the glued result is identical to filtering the whole image at once.
"""
import io
import time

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


TASKS = {"resize": _resize, "enhance": _enhance, "filter": _filter, "upscale": _upscale,
         "sort": _sort}


# ------------------------------------------------------------- checkpoints
# A long task can run in fixed steps and report progress (a "checkpoint") after each one;
# if its worker dies, the next worker continues from the last checkpoint instead of from
# zero. The networking side (PROGRESS messages, coordinator, dashboard) supports this.
# The image tasks above are short (one photo or one strip), so they simply restart; a
# future long task registers a plan here:
#     PLANS[task_type] = lambda params, payload: (total_steps, initial_acc, step(k, acc), finish(acc))
# `acc` must be small JSON (it travels in a message header), never image data.
PLANS = {}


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
