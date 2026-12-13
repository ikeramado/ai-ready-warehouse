"""The README's three receipts are what docs/receipts/draw.py draws from the results files."""

import copy
import importlib.util
import json
import re
from pathlib import Path
from xml.etree import ElementTree

import pytest
import test_sample_audit
from test_readme import (
    CLIENT_FIGURES,
    README,
    RECEIPTS,
    RESULTS,
    check,
    client_check,
    load_source,
)
from test_readme import FIGURES as RESULTS_FIGURES

ROOT = Path(__file__).resolve().parents[1]
SVG = "{http://www.w3.org/2000/svg}"
NAMES = ["question", "cost", "migration"]
PLACES = [
    "By Iker Amado · December 2026",
    "## The same answers, reading far less",
    "## A migration you can check",
]


def load_draw():
    spec = importlib.util.spec_from_file_location("draw", ROOT / "docs/receipts/draw.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


draw = load_draw()


@pytest.fixture(scope="module")
def sources() -> dict:
    return {name: json.loads((ROOT / path).read_text()) for name, path in draw.SOURCES.items()}


def committed(name: str) -> str:
    return (ROOT / f"docs/receipts/{name}.svg").read_text()


# Criterion 2


def test_each_committed_figure_is_drawn_from_todays_sources(sources):
    assert list(draw.FIGURES) == NAMES
    for name, figure in draw.FIGURES.items():
        assert (ROOT / f"docs/receipts/{name}.svg").read_bytes() == figure(sources).encode(), name


# Criterion 3


def lyft_reading(data: dict) -> dict:
    return next(r for r in data["definitions"]["readings"] if r["id"] == "lyft_miles_in_city")


def lyft_counts(data: dict) -> dict:
    return data["definitions"]["counts"]["lyft"]


def one_day(name: str):
    def find(data: dict) -> dict:
        return next(q for q in data[name]["questions"] if q["id"] == "uber_driver_pay_july_15")

    return find


@pytest.mark.parametrize(
    ("figure", "holder", "key"),
    [
        ("question", lyft_reading, "other"),
        ("question", lyft_counts, "outside_city"),
        ("cost", one_day("before"), "bytes_read"),
        ("cost", one_day("parquet"), "bytes_read"),
    ],
)
def test_an_altered_source_changes_its_figure(sources, figure, holder, key):
    altered = copy.deepcopy(sources)
    value = holder(altered)[key]
    assert value > 0
    holder(altered)[key] = value * 2
    assert draw.FIGURES[figure](altered) != draw.FIGURES[figure](sources)


def days(data: dict) -> list[dict]:
    return data["diff"]["tables"]["trips"]["partitions"]


@pytest.mark.parametrize("key", ["rows_duckdb", "checksum_duckdb", "only_in_pg", "only_in_duckdb"])
def test_a_day_that_differs_is_not_drawn(sources, key):
    altered = copy.deepcopy(sources)
    day = days(altered)[3]
    value = day[key]
    day[key] = value + ("x" if isinstance(value, str) else 1)
    assert day[key] != value
    with pytest.raises(ValueError, match=f"{day['key']} differs"):
        draw.migration(altered)


def test_a_month_with_a_day_missing_is_not_drawn(sources):
    altered = copy.deepcopy(sources)
    assert len(days(altered)) == 31
    del days(altered)[3]
    with pytest.raises(ValueError, match="30 days"):
        draw.migration(altered)


# Criterion 4


def paper_heights(figure: str) -> list[float]:
    paths = re.findall(rf'<path d="M0 -20H390V([\d.]+)[^"]*" fill="{draw.PAPER}"/>', figure)
    return [float(height) for height in paths]


def test_the_cost_receipts_are_to_scale(sources):
    heights = paper_heights(committed("cost"))
    assert len(heights) == 2
    before, after = (one_day(name)(sources)["bytes_read"] for name in ("before", "parquet"))
    assert heights[0] / heights[1] == pytest.approx(before / after, rel=0.001)


# Criterion 5


def figure_problems(figure: str) -> list[str]:
    try:
        root = ElementTree.fromstring(figure)
    except ElementTree.ParseError:
        return ["not XML"]
    problems = [f"no {tag}" for tag in ("title", "desc") if not root.findtext(f"{SVG}{tag}")]
    if "prefers-reduced-motion:reduce" not in figure:
        problems.append("motion cannot be turned off")
    rest = figure.replace('xmlns="http://www.w3.org/2000/svg"', "")
    problems += [f"holds {word}" for word in ("<script", "<image", "href", "http") if word in rest]
    if len(figure.encode()) >= 60_000:
        problems.append("too large")
    return problems


def without(tag: str):
    return lambda figure: re.sub(rf"<{tag} [^>]*>.*?</{tag}>", "", figure)


def adding(text: str):
    return lambda figure: figure.replace("</svg>", f"{text}</svg>")


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize(
    ("break_it", "problem"),
    [
        (adding("<g>"), "not XML"),
        (without("title"), "no title"),
        (without("desc"), "no desc"),
        (lambda f: f.replace("reduced-motion:reduce", "x"), "motion cannot be turned off"),
        (adding("<script/>"), "holds <script"),
        (adding("<image/>"), "holds <image"),
        (adding('<a href="#t"/>'), "holds href"),
        (adding("<!--http://example.com-->"), "holds http"),
        (adding(f"<!--{'x' * 60_000}-->"), "too large"),
    ],
)
def test_a_figure_is_one_safe_still_capable_picture(name, break_it, problem):
    figure = committed(name)
    assert figure_problems(figure) == []
    assert problem in figure_problems(break_it(figure))


# Criterion 7


def image_lines(readme: str) -> list[str]:
    return [line for line in readme.splitlines() if line.startswith("<img ")]


@pytest.fixture(scope="module")
def readme() -> str:
    return README.read_text()


@pytest.fixture(scope="module")
def client_sources() -> dict:
    return {path: load_source(path) for figure in CLIENT_FIGURES for path in figure.sources}


def reported(line: str) -> str:
    return f"number without a source in: {line}"


@pytest.mark.parametrize("index", range(3))
def test_a_changed_digit_in_an_alt_is_reported(readme, client_sources, index):
    line = image_lines(readme)[index]
    digit = re.search(r'alt="[^"]*?(\d)', line)
    assert digit
    at = digit.start(1)
    wrong = f"{line[:at]}{(int(line[at]) + 1) % 10}{line[at + 1 :]}"
    assert client_check(readme, client_sources) == []
    assert client_check(readme.replace(line, wrong), client_sources) == [reported(wrong)]


@pytest.mark.parametrize("index", range(3))
def test_another_src_is_reported(readme, client_sources, index):
    line = image_lines(readme)[index]
    wrong = line.replace(RECEIPTS[index], "docs/receipts/other.svg")
    assert wrong != line
    assert client_check(readme.replace(line, wrong), client_sources) == [reported(wrong)]


@pytest.mark.parametrize("index", range(3))
def test_a_number_added_after_an_image_is_reported(readme, client_sources, index):
    line = image_lines(readme)[index]
    added = readme.replace(line, f"{line}\nIt is 40 times faster.")
    assert added != readme
    assert client_check(added, client_sources) == [reported(f"{line} It is 40 times faster.")]


def test_the_results_document_leaves_no_image_out(readme):
    line = image_lines(readme)[0]
    sources = {path: load_source(path) for f in RESULTS_FIGURES for path in f.sources}
    added = f"{RESULTS.read_text()}\n{line}\n"
    assert reported(line) in check(added, sources, base="docs")


def test_the_sample_audit_leaves_no_image_out(readme):
    line = image_lines(readme)[0]
    figures = test_sample_audit.FIGURES
    sources = {path: load_source(path) for f in figures for path in f.sources}
    added = f"{test_sample_audit.DOC.read_text()}\n{line}\n"
    assert reported(line) in test_sample_audit.problems(added, sources)


# Criterion 8


def image_problems(readme: str) -> list[str]:
    found = re.findall(r'^(.*)\n\n<img src="([^"]*)"[^\n]*\n\n', readme, re.M)
    expected = list(zip(PLACES, RECEIPTS, strict=True))
    problems = [] if found == expected else [f"images out of place: {found}"]
    if readme.count("<img") != len(expected):
        problems.append(f"{readme.count('<img')} images, not {len(expected)}")
    return problems + [f"no such file: {src}" for _, src in found if not (ROOT / src).is_file()]


def test_the_readme_has_the_three_images_in_their_places(readme):
    assert image_problems(readme) == []
    lines = image_lines(readme)
    assert len(lines) == 3
    for line in lines:
        assert image_problems(readme.replace(f"{line}\n\n", "")), line
    for a, b in [(0, 1), (0, 2), (1, 2)]:
        swapped = readme.replace(lines[a], "@").replace(lines[b], lines[a]).replace("@", lines[b])
        assert swapped != readme
        assert image_problems(swapped), (a, b)
    assert image_problems(readme.replace("question.svg", "other.svg"))
