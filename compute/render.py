"""CPU-heavy renderers for the showcase jobs (member C): Mandelbrot fractal and a ray tracer.

Both are written in plain Python on purpose: every pixel is computed by the CPU one at a
time, so one laptop is slow and every extra laptop helps. Each task renders a band of
rows [row_start, row_end) of the picture; the job glues the bands together.

Only +, -, *, / and sqrt are used (no log, pow, sin...), and Python floats are IEEE 754
doubles on every laptop, so a band rendered on a Mac is bit-for-bit identical to the same
band rendered on Windows. That is what lets the job check its answer against one laptop.
"""
from math import sqrt

# ----------------------------------------------------------------- Mandelbrot

# A spiral region of the Mandelbrot set ("seahorse valley"), full of detail.
MANDELBROT_VIEW = {"cx": -0.743643887, "cy": 0.131825904, "span": 0.0051}


def _palette(size=256):
    """Smooth colour cycle: deep blue -> white -> orange -> black, built with integer math."""
    stops = [(0, (0, 7, 100)), (40, (32, 107, 203)), (100, (237, 255, 255)),
             (160, (255, 170, 0)), (210, (0, 2, 0)), (256, (0, 7, 100))]
    colours = []
    for (a, ca), (b, cb) in zip(stops, stops[1:]):
        for i in range(a, b):
            t_num, t_den = i - a, b - a
            colours.append(tuple(ca[k] + (cb[k] - ca[k]) * t_num // t_den for k in range(3)))
    return colours[:size]


PALETTE = _palette()


def mandelbrot_rows(width, height, row_start, row_end, max_iter=600,
                    cx=MANDELBROT_VIEW["cx"], cy=MANDELBROT_VIEW["cy"], span=MANDELBROT_VIEW["span"]):
    """RGB bytes of rows [row_start, row_end) of a width x height Mandelbrot picture.
    Points inside the set are black; outside, the colour comes from the escape count."""
    scale = span / width
    x0 = cx - span / 2
    y0 = cy - scale * height / 2
    out = bytearray()
    palette, plen = PALETTE, len(PALETTE)
    for py in range(row_start, row_end):
        ci = y0 + py * scale
        for px in range(width):
            cr = x0 + px * scale
            zr = zi = 0.0
            n = 0
            while n < max_iter:
                zr2, zi2 = zr * zr, zi * zi
                if zr2 + zi2 > 4.0:
                    break
                zi = 2.0 * zr * zi + ci
                zr = zr2 - zi2 + cr
                n += 1
            out += b"\0\0\0" if n == max_iter else bytes(palette[(n * 4) % plen])
    return bytes(out)


# ----------------------------------------------------------------- ray tracer

# Scene: (centre x, y, z), radius, colour (0..1), reflectivity
SPHERES = [
    ((0.0, 1.0, 6.0), 1.0, (0.9, 0.2, 0.2), 0.25),
    ((-2.2, 0.8, 7.5), 0.8, (0.2, 0.6, 0.95), 0.3),
    ((2.1, 0.7, 5.2), 0.7, (0.95, 0.8, 0.2), 0.2),
    ((0.9, 2.3, 9.5), 1.4, (0.92, 0.92, 0.95), 0.8),     # mirror ball
    ((-0.9, 0.35, 4.2), 0.35, (0.3, 0.9, 0.4), 0.1),
]
LIGHT = (-4.0, 8.0, -2.0)
SKY_TOP, SKY_BOTTOM = (0.25, 0.45, 0.85), (0.85, 0.9, 1.0)
MAX_DEPTH = 3


def _norm(x, y, z):
    length = sqrt(x * x + y * y + z * z)
    return x / length, y / length, z / length


def _hit(ox, oy, oz, dx, dy, dz):
    """Nearest hit of a ray: (distance, sphere index or -1 for the floor) or None."""
    best, what = 1e30, None
    for index, ((sx, sy, sz), r, _, _) in enumerate(SPHERES):
        lx, ly, lz = ox - sx, oy - sy, oz - sz
        b = lx * dx + ly * dy + lz * dz
        c = lx * lx + ly * ly + lz * lz - r * r
        disc = b * b - c
        if disc > 0:
            t = -b - sqrt(disc)
            if 1e-4 < t < best:
                best, what = t, index
    if dy < -1e-9:                                         # the floor is the plane y = 0
        t = -oy / dy
        if 1e-4 < t < best:
            best, what = t, -1
    return None if what is None else (best, what)


def _trace(ox, oy, oz, dx, dy, dz, depth):
    found = _hit(ox, oy, oz, dx, dy, dz)
    if found is None:                                      # sky gradient
        t = 0.5 * (dy + 1.0)
        return tuple(SKY_BOTTOM[k] * (1 - t) + SKY_TOP[k] * t for k in range(3))
    t, what = found
    px, py, pz = ox + dx * t, oy + dy * t, oz + dz * t
    if what == -1:                                         # checkered floor
        nx, ny, nz = 0.0, 1.0, 0.0
        tile = (int(px + 1000) + int(pz + 1000)) % 2
        colour, reflect = ((0.9, 0.9, 0.9) if tile else (0.15, 0.15, 0.18)), 0.15
    else:
        (sx, sy, sz), r, colour, reflect = SPHERES[what]
        nx, ny, nz = (px - sx) / r, (py - sy) / r, (pz - sz) / r

    lx, ly, lz = _norm(LIGHT[0] - px, LIGHT[1] - py, LIGHT[2] - pz)
    shadow = _hit(px + nx * 1e-3, py + ny * 1e-3, pz + nz * 1e-3, lx, ly, lz)
    light_dist = sqrt((LIGHT[0] - px) ** 2 + (LIGHT[1] - py) ** 2 + (LIGHT[2] - pz) ** 2)
    lit = shadow is None or shadow[0] > light_dist
    diffuse = max(0.0, nx * lx + ny * ly + nz * lz) if lit else 0.0

    # Blinn-Phong highlight: (n . h)^64 by repeated squaring, no pow()
    hx, hy, hz = _norm(lx - dx, ly - dy, lz - dz)
    spec = max(0.0, nx * hx + ny * hy + nz * hz) if lit else 0.0
    for _ in range(6):
        spec *= spec

    base = tuple(colour[k] * (0.12 + 0.88 * diffuse) + spec * 0.6 for k in range(3))
    if depth >= MAX_DEPTH or reflect <= 0:
        return base
    dot = dx * nx + dy * ny + dz * nz                     # mirror the ray around the normal
    rx, ry, rz = dx - 2 * dot * nx, dy - 2 * dot * ny, dz - 2 * dot * nz
    bounce = _trace(px + nx * 1e-3, py + ny * 1e-3, pz + nz * 1e-3, rx, ry, rz, depth + 1)
    return tuple(base[k] * (1 - reflect) + bounce[k] * reflect for k in range(3))


def raytrace_rows(width, height, row_start, row_end, samples=2):
    """RGB bytes of rows [row_start, row_end) of the ray-traced scene.
    samples x samples rays per pixel (anti-aliasing): 2 -> 4 rays per pixel."""
    aspect = width / height
    out = bytearray()
    inv = 1.0 / (samples * samples)
    for py in range(row_start, row_end):
        for px in range(width):
            r = g = b = 0.0
            for sy in range(samples):
                for sx in range(samples):
                    u = (2 * (px + (sx + 0.5) / samples) / width - 1) * aspect
                    v = 1 - 2 * (py + (sy + 0.5) / samples) / height
                    dx, dy, dz = _norm(u * 0.75, v * 0.75 - 0.22, 1.0)
                    cr, cg, cb = _trace(0.0, 2.0, 1.2, dx, dy, dz, 0)
                    r, g, b = r + cr, g + cg, b + cb
            out += bytes(min(255, int(255 * c * inv)) for c in (r, g, b))
    return bytes(out)
