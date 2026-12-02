# EdgeShare

Resource-aware distributed task processing on a local edge network (3rd sem EL project, Edge Computing theme).

One **coordinator** laptop splits big jobs (3D ray tracing, Mandelbrot fractals, matrix multiplication, merge sort, photo enhancement, image denoising, blurring, resizing, upscaling, sorting) into independent tasks and sends them to **worker** laptops on the same LAN. We measure when distributed execution beats a single laptop (speedup, efficiency, break-even task size), compare schedulers, and test recovery when a worker drops.

## Quick start

```bash
git clone <repo-url>
cd EdgeShare
python -m venv .venv
.venv\Scripts\activate          # Windows   (Linux/Mac: source .venv/bin/activate)
pip install -r requirements.txt
python -m pytest                # should pass before you change anything
```

## Running on several laptops

All laptops must be on the **same Wi-Fi/LAN** and use the same code version (`git pull`).

**1. Coordinator (Windows)**

```bat
cd "D:\SEM 3\EL\EdgeShare-repo"
.venv\Scripts\activate
python main.py coordinator --gui                 # dashboard window
python main.py coordinator                       # or: terminal only
python main.py coordinator --scheduler round_robin
```

It prints the command for the workers, e.g. `python main.py worker 192.168.1.20`, and the
**web dashboard** address, e.g. `http://192.168.1.20:8080`. You can also find the IP with
`ipconfig` (IPv4 address of the Wi-Fi adapter).

**Web dashboard:** anyone on the same Wi-Fi opens `http://<coordinator-ip>:8080` in a browser
(laptop or phone, nothing to install). It shows a 3D CPU chip whose lid is a live seismograph of
the workers' heartbeats, plus live Workers, Heartbeat, and Tasks screens; scroll or use the menu.
**Submit images** (or drag images onto the page) sends them to the workers, and finished images can
be downloaded from the Tasks screen. Direct links: `/#workers`, `/#heartbeat`, `/#tasks`.
The 3D view needs internet once to load Three.js; without it the live panels still work.
Use `--web-port 8090` for another port or `--no-web` to turn it off. There is no login, so use it
on your own network only.

**Windows Firewall:** the first start shows "Allow Python on networks?". Tick **Private networks** and
allow. If you missed it: Windows Security > Firewall & network protection > Allow an app through
firewall > Python > Private. The Wi-Fi network itself must be set to **Private**
(Settings > Network & internet > Wi-Fi > your network). Needed ports: TCP 5000 (tasks), TCP 8080
(web dashboard), and UDP 5001 (discovery).

**2. Mac worker**

```bash
cd EdgeShare
source .venv/bin/activate
python3 main.py worker 192.168.1.20               # the coordinator's IP; ID = this Mac's name
python3 main.py worker 192.168.1.20 mac-pavan     # or choose the ID yourself
```

**3. More workers** (any mix of Windows and Mac): run the same command on each laptop. Every worker
needs a **different ID**; by default the computer name is used. A duplicate ID is refused with a
clear message. Workers can join, leave, and reconnect at any time; a worker that loses the
connection retries every 3 seconds.

Automatic discovery (optional): `python main.py worker --discover` waits for the coordinator's UDP
announcement. Campus or hotspot Wi-Fi often blocks this; then pass the IP as above.

**Mac as coordinator:** macOS uses port 5000 for AirPlay Receiver. Turn it off (System Settings >
General > AirDrop & Handoff > AirPlay Receiver) or add `--port 5050` to the coordinator **and**
every worker (`python3 main.py worker <ip> --port 5050`).

**4. Resize a batch of images**

- In the dashboard: **Submit images...** or **Submit folder...**, pick the size, watch the Tasks table.
  Results go to the `output/` folder (**Open output folder**).
- Or from a terminal on the coordinator (or any laptop with `--host <coordinator-ip>`):

```bash
python main.py submit test_images --size 512
python main.py submit photo.jpg --host 192.168.1.20 --out results
```

Each result is `output/<name>_resized.png`. The summary lists which worker resized each image.

## Jobs: big image and sorting work shared between laptops

Scroll to the fifth screen of the dashboard, **Live Graphs** (or open `http://<coordinator-ip>:8080/#graphs`),
for 3D charts you can drag to rotate: a ribbon per laptop over the last two minutes (CPU, RAM, battery,
throughput, live speedup or queue), and 3D bars of the tasks each laptop finished (glow = average task time).

**Run a job** (buttons on the dashboard's **Tasks** screen, or from a terminal) splits one big job into
tasks for the workers, merges the results, re-runs it on one laptop to check the answer is identical (pixel
for pixel, or byte for byte for sorting), and prints the measured speedup. Each job gets a card with live
progress, the full result, a preview or download of the output, and the single-laptop check; the output
is also saved in `output/` when run from a terminal.

| Job | How it is split | One task | Heavy? | Output |
|---|---|---|---|---|
| `enhance` | one task per photo (16 generated 6 MP photos, or your folder) | denoise + auto-contrast + colour + sharpen one photo | **heavy** (~60 s on one laptop) | ZIP of photos |
| `denoise` | one 24 MP image cut into 24 strips | median-filter noise removal on one strip | **heavy** (~35 s) | PNG |
| `resize` | one task per photo | resize one photo to fit 1280 px | light | ZIP of photos |
| `blur` | one 24 MP image cut into 16 strips | Gaussian blur (radius 20) of one strip | light | PNG |
| `edges` | one 24 MP image cut into 16 strips | edge detection on one strip | light | PNG |
| `upscale` | one 6 MP image cut into 16 strips | enlarge one strip 2× (Lanczos) and sharpen | medium | PNG (24 MP) |
| `sort` | 1 million 100-byte records cut into 24 key ranges (TeraSort) | sort the records of one key range | light, 100 MB of data | sorted file |
| `raytrace` | a 1280×800 3D scene cut into 40 bands of rows | ray-trace one band: spheres, checkered floor, shadows, mirror reflections, 4 rays per pixel | **very heavy** (~32 s), no data sent | PNG |
| `mandelbrot` | a 2400×1500 fractal cut into 50 bands | compute up to 1000 iterations per pixel for one band | **heavy** (~26 s), no data sent | PNG |
| `matmul` | C = A × B for 800×800 matrices, 16 blocks of 50 rows | compute 50 rows of C (A and B are rebuilt from a seed, so nothing is sent); **checkpointed** | **heavy** (~27 s) | heatmap PNG of C |
| `nqueens` | the 15-Queens puzzle: all legal openings of the first 3 rows cut into 4 slices (~10 s each, so you can stop a worker mid-task) | count the solutions each opening leads to; no data sent; **checkpointed** | **heavy** (~42 s) | summary (2,279,184 solutions, checked against the known value) |
| `collatz` | starting numbers 1 to 5 million cut into 4 ranges (~10 s each) | find the number with the longest 3n+1 chain in one range; no data sent; **checkpointed** | **heavy** (~41 s) | summary (start 3,732,423, 596 steps) |
| `mergesort` | 5 million numbers cut into 20 chunks | merge sort one chunk (the algorithm written out); the coordinator k-way merges the sorted chunks | **heavy** (~11 s), 40 MB of data | summary |

Timings are from a 2-core laptop; yours will differ. Strip jobs send each strip with a few extra rows
above and below (the overlap), so the glued image has no seams: it is identical to filtering the whole
image on one laptop. The sort job samples the keys and cuts the key space into ranges, so every key in
task *i* is below every key in task *i+1*: the sorted ranges only need to be joined in order.

```bash
python main.py job enhance                              # 16 generated photos
python main.py job enhance --images my_photos/          # or your own photos
python main.py job resize --images my_photos/ --max-side 1920
python main.py job denoise --image big.jpg --size 7     # filter size 3, 5, 7 or 9
python main.py job blur --image big.jpg --radius 30 --chunks 24
python main.py job edges --host 192.168.1.20
python main.py job upscale --image photo.jpg
python main.py job sort --records 2000000
python main.py job raytrace --width 1920 --height 1080   # bigger = slower on one laptop
python main.py job mandelbrot --iterations 2000
python main.py job matmul --n 1000
python main.py job mergesort --count 10000000
python main.py job nqueens --board 14             # smaller or bigger board: 4 to 17
python main.py job collatz --limit 3000000
python main.py job all                                  # every job, one after another
python main.py job enhance --photos 40 --no-verify      # bigger, and skip the one-laptop re-run
```

**Which jobs get faster with more laptops?** Heavy work per byte sent (raytrace, mandelbrot, matmul,
enhance, denoise, mergesort) gets faster with every laptop you add. Raytrace, Mandelbrot and matmul send
almost nothing (a seed and row numbers), so they are the clearest speedup demos. The Mandelbrot bands
also differ a lot in cost (bands crossing the fractal's edge are slow), which shows the scheduler handing
the next band to whichever laptop is free. Light work on a lot of data (resize, blur, edges, sort) can get *slower* over Wi-Fi,
because sending the pixels or records costs more than processing them. That break-even point is one of
the project's results: compare the speedup column of a heavy and a light job.

**Checkpoints.** If a worker dies, its unfinished task goes to another worker. Matrix multiplication
tasks send their finished rows to the coordinator about once a second, so the next worker **continues
from the last checkpoint** instead of starting again (the Tasks screen shows `↻ from 50%`). Try it with long
tasks: `python main.py job matmul --n 1500 --chunks 6 --no-verify` (each task takes tens of seconds), and
close a worker's window while it is busy. The other tasks are short (one photo,
strip, band or chunk) and simply restart. See `PLANS` in `compute/tasks.py` and `tests/test_checkpoints.py`.

All rendering and maths uses only +, −, ×, ÷ and square roots on IEEE doubles, so every laptop (Windows or
Mac) computes bit-identical results, and the job can prove the shared answer equals the one-laptop answer.

## Demo checklist (for the mentor)

1. `python -m pytest` on the coordinator: all tests pass.
2. Start `python main.py coordinator --gui --scheduler round_robin`; point out the IP and scheduler.
   Open `http://<coordinator-ip>:8080` on a projector or phone: the 3D chip and its seismograph.
3. Start 3 workers on 3 laptops; they appear as **idle** with CPU, RAM, battery, and charging,
   and get one seismograph trace each on the chip.
4. Submit a folder of ~20 images. Tasks go W1, W2, W3, W1, ... (Round-Robin); workers show **busy**.
5. While it runs, close one worker's terminal (or turn off its Wi-Fi). The dashboard shows it as
   **failed**, the event log shows its task **requeued**, and the batch still completes.
   (Closing the window is detected at once; Wi-Fi off is detected after the 6 s heartbeat timeout.)
6. Restart that worker: it registers again and gets work.
6b. **Coordinator failover:** close the coordinator's terminal. About 10 s later the worker that joined
   first prints `this laptop is now the coordinator`, the other workers reconnect to it, and its web
   dashboard runs at `http://<that-laptop-ip>:8080`. Unfinished images are not lost: the new coordinator
   finishes them and saves them in its `output/recovered/` folder.
   **Titles follow the role:** every worker serves a small page at `http://<worker-ip>:8081` titled
   **WORKER**; the coordinator's dashboard carries a **COORDINATOR** badge. When the coordinator dies, only
   the promoted laptop changes: its page becomes **COORDINATOR** and jumps to its dashboard. Every other
   worker stays on its **WORKER** page, which now shows the new coordinator and a link to its dashboard.
   A browser left open on the dead coordinator's dashboard goes to the worker page on that laptop, or to the
   new coordinator if the laptop runs no worker. Turn the worker page off with `--no-web`.
7. Unplug a laptop below 20% battery (or lower `LOW_BATTERY_PERCENT` for the demo): it becomes
   **unavailable** and is skipped while others are free.
8. Restart with `--scheduler resource_weighted` and repeat: the stronger laptop gets more tasks.
9. Open `output/`: every image is there, 512×512.

## Layout

| Folder | Owner | Purpose |
|---|---|---|
| `networking/` | A | protocol, server, client, UDP discovery, batch submit |
| `compute/` | B (scheduler, recovery), C (tasks) | tasks, schedulers, failure handling |
| `monitoring/` | D | psutil resource reporting |
| `benchmark/` | C (runner), D (plots) | experiments E1-E6 on resize, enhance and sort, and charts (`python -m benchmark.experiment_runner --list`) |
| `gui/` | D | Tkinter dashboard (`dashboard.py`), web dashboard (`web_server.py`, `web/index.html`) |
| `tests/` | everyone | unit and smoke tests |
| `docs/` | D | report, literature review |

Interfaces between modules, and how scheduling and recovery work, are in `INTERFACES.md`.
Workflow rules are in `CONTRIBUTING.md`.
