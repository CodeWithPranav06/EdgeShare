"""Jobs: split -> run each task -> merge gives exactly the same answer as doing it in one go."""
import io
import zipfile

import pytest
from PIL import Image, ImageFilter

from compute import jobs
from compute.tasks import apply_filter, run_task, upscale_image
from networking.job import run_local


def run(job_type, **options):
    tasks = jobs.split(job_type, **options)
    results, _ = run_local(tasks)
    return tasks, jobs.merge(job_type, tasks, results)


def small_image(width=320, height=241):
    return jobs.sample_photo(width, height, seed=5, fmt="PNG")


@pytest.mark.parametrize("job_type,options,whole", [
    ("blur", {"radius": 6}, lambda img: apply_filter(img, "blur", radius=6)),
    ("blur", {"radius": 25}, lambda img: apply_filter(img, "blur", radius=25)),
    ("denoise", {"size": 5}, lambda img: apply_filter(img, "denoise", size=5)),
    ("edges", {}, lambda img: apply_filter(img, "edges")),
    ("upscale", {}, upscale_image),
])
def test_strip_jobs_have_no_seams(job_type, options, whole):
    """Strips with overlap, glued back together = the filter applied to the whole image."""
    image = small_image()
    _, (answer, output) = run(job_type, image=image, chunks=7, **options)
    expected = whole(Image.open(io.BytesIO(image)).convert("RGB"))
    assert Image.open(io.BytesIO(output)).convert("RGB").tobytes() == expected.tobytes()
    assert answer["size"] == "%dx%d" % expected.size and answer["strips"] == 7


def test_blur_is_a_real_gaussian_blur():
    image = small_image()
    _, (_, output) = run("blur", image=image, radius=4, chunks=3)
    expected = Image.open(io.BytesIO(image)).convert("RGB").filter(ImageFilter.GaussianBlur(4))
    assert Image.open(io.BytesIO(output)).tobytes() == expected.tobytes()


def test_upscale_doubles_the_size():
    _, (answer, _) = run("upscale", image=small_image(200, 150), chunks=4)
    assert answer["from"] == "200x150" and answer["size"] == "400x300"


def test_resize_batch_one_task_per_photo_and_zip_output():
    photos = [("a.jpg", jobs.sample_photo(800, 600, seed=1)), ("b.jpg", jobs.sample_photo(600, 900, seed=2))]
    tasks, (answer, output) = run("resize", photos=photos, max_side=300)
    assert len(tasks) == 2 and answer["photos"] == 2
    with zipfile.ZipFile(io.BytesIO(output)) as archive:
        assert archive.namelist() == ["a_resize.png", "b_resize.png"]
        sizes = [Image.open(io.BytesIO(archive.read(n))).size for n in archive.namelist()]
    assert sizes == [(300, 225), (200, 300)]                      # aspect ratio kept


def test_enhance_batch_matches_the_single_photo_task():
    photos = [("p%d.jpg" % i, jobs.sample_photo(400, 300, seed=i)) for i in range(3)]
    tasks, (answer, output) = run("enhance", photos=photos)
    with zipfile.ZipFile(io.BytesIO(output)) as archive:
        first = archive.read("p0_enhance.png")
    assert first == run_task("enhance", {}, photos[0][1])[0]
    assert answer["photos"] == 3 and len(answer["checksum"]) == 16


def test_generated_photos_by_count():
    tasks = jobs.split("resize", photos=3)
    assert [t["name"] for t in tasks] == ["photo_000.jpg", "photo_001.jpg", "photo_002.jpg"]


def test_sort_job_sorts_every_record():
    data = jobs.sample_records(20_000)
    tasks, (answer, output) = run("sort", data=data, chunks=6)
    size = jobs.RECORD_SIZE
    expected = sorted(data[i:i + size] for i in range(0, len(data), size))
    assert output == b"".join(expected)
    assert answer["records"] == 20_000 and answer["sorted"] is True
    # range partitioning: every key in one task is below every key in the next task
    for left, right in zip(tasks, tasks[1:]):
        assert max(left["payload"][i:i + 10] for i in range(0, len(left["payload"]), size)) < \
            min(right["payload"][i:i + 10] for i in range(0, len(right["payload"]), size))


def test_distributed_answer_equals_one_laptop_answer():
    """networking/job.py compares these two summaries to print 'correct: YES'."""
    tasks = jobs.split("denoise", image=small_image(), size=3, chunks=5)
    results, _ = run_local(tasks)
    shuffled = dict(reversed(list(results.items())))              # results arrive in any order
    assert jobs.merge("denoise", tasks, shuffled)[0] == jobs.merge("denoise", tasks, results)[0]


def test_merge_refuses_missing_results():
    tasks = jobs.split("sort", records=1000, chunks=4)
    with pytest.raises(ValueError):
        jobs.merge("sort", tasks, {})


def test_bad_options_rejected():
    with pytest.raises(ValueError):
        jobs.split("nope")
    with pytest.raises(ValueError):
        jobs.split("denoise", image=small_image(), size=4)
    with pytest.raises(ValueError):
        jobs.split("sort", data=b"not whole records")
    with pytest.raises(ValueError):
        run_task("primes", {}, b"")                               # old task types are gone


def test_output_types():
    assert jobs.output_ext("enhance") == "zip" and jobs.output_ext("blur") == "png"
    assert jobs.output_ext("sort") == "sorted"


# ---- heavy compute jobs ----------------------------------------------------------

def test_matmul_rows_equal_the_whole_product():
    from compute.tasks import matrices
    _, (answer, heatmap) = run("matmul", n=24, chunks=5, seed=3)
    _, (whole, _) = run("matmul", n=24, chunks=1, seed=3)
    assert answer == whole and answer["n"] == 24
    a, b = matrices(24, 3)
    expected = sum(sum(a[i][k] * b[k][i] for k in range(24)) for i in range(24))
    assert abs(answer["trace"] - expected) < 1e-6
    assert Image.open(io.BytesIO(heatmap)).size[0] >= 24


def test_merge_sort_algorithm_and_job():
    import random
    from compute.tasks import merge_sort
    values = [random.Random(4).randint(-1000, 1000) for _ in range(5001)]
    assert merge_sort(values) == sorted(values) and merge_sort([]) == []
    tasks, (answer, output) = run("mergesort", count=30_000, chunks=7)
    numbers = sorted(jobs.sample_numbers(30_000))
    assert answer["sorted"] is True and answer["numbers"] == 30_000
    assert answer["smallest"] == str(numbers[0]) and answer["largest"] == str(numbers[-1])
    assert output is None and len(tasks) == 7


@pytest.mark.parametrize("board", [4, 5, 6, 8, 9, 10])
def test_nqueens_counts_the_known_number_of_solutions(board):
    from compute.tasks import QUEENS_KNOWN
    tasks, (answer, output) = run("nqueens", board=board, chunks=7)
    assert answer["solutions"] == QUEENS_KNOWN[board] and answer["matches_known_value"] is True
    assert output is None and jobs.output_ext("nqueens") is None
    _, (whole, _) = run("nqueens", board=board, chunks=1)
    assert whole == answer                              # the split does not change the answer


def test_nqueens_rejects_bad_board_sizes():
    for board in (3, 18):
        with pytest.raises(ValueError):
            jobs.split("nqueens", board=board)


def test_collatz_finds_the_longest_chain_whatever_the_split():
    from compute.tasks import collatz_length
    assert collatz_length(1) == 0 and collatz_length(27) == 111
    _, (answer, output) = run("collatz", limit=100_000, chunks=9)
    _, (whole, _) = run("collatz", limit=100_000, chunks=1)
    assert answer == whole and output is None
    assert answer["start_number"] == 77031 and answer["chain_steps"] == 350   # known for < 100,000
    assert answer["limit"] == 100_000


def test_collatz_tie_goes_to_the_smallest_start():
    # 2^k and others tie nowhere below 3, but starts 1..2 must give 2 (1 step), not 1 (0 steps)
    _, (answer, _) = run("collatz", limit=3, chunks=2)
    assert (answer["start_number"], answer["chain_steps"]) == (2, 1)


@pytest.mark.parametrize("job_type,options", [
    ("mandelbrot", {"width": 120, "height": 70, "max_iter": 150}),
    ("raytrace", {"width": 60, "height": 40, "samples": 1}),
])
def test_rendered_bands_glue_into_the_whole_picture(job_type, options):
    _, (banded, output) = run(job_type, chunks=6, **options)
    _, (whole, _) = run(job_type, chunks=1, **options)
    assert banded["checksum"] == whole["checksum"]
    assert Image.open(io.BytesIO(output)).size == (options["width"], options["height"])
