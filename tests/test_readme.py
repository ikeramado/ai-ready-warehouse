"""Every number in README.md and docs/results.md is recomputed from the file linked beside it."""

import copy
import html
import json
import posixpath
import re
import unicodedata
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple
from xml.etree import ElementTree

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"
RESULTS = ROOT / "docs/results.md"

QUALITY = "results/quality/quality.json"
BEFORE = "results/cost/before.json"
SORTED = "results/cost/sorted.json"
PARQUET = "results/cost/parquet.json"
ESTIMATE = "results/cost/estimate.json"
DIFF = "results/migration/diff.json"
ANSWERS = "results/migration/answers.json"
MIGRATION_COST = "results/migration/cost.json"
DIALECTS = "results/dialects/dialects.json"
SCORECARD = "results/scorecard/scorecard.json"
CONTRACTS = "dbt/models/tlc/tlc.yml"
TESTS = "dbt/tests/"
FIXTURES = "tests/fixtures/SOURCES.json"
DEFINITIONS = "results/definitions/definitions.json"
SNOWFLAKE = "baseline/safe-data-agent/evals/results/2026-12-05-snowflake/sf_compare.json"

SECTIONS = [
    "Results",
    "Quality",
    "Cost",
    "Migration",
    "Scorecard",
    "What this does not show",
    "Reproduce",
    "Licence",
]


class Figure(NamedTuple):
    section: str
    fact: str
    fragment: str  # with one {} where the number goes
    sources: tuple[str, ...]
    value: Callable[..., str]  # takes the loaded sources, in the order of `sources`


def whole(number: int) -> str:
    return f"{number:,}"


def less(before: dict, after: dict) -> str:
    return f"{100 * (1 - after['totals']['bytes_read'] / before['totals']['bytes_read']):.1f}%"


def per_1000(layout: str) -> Callable[[dict], str]:
    return lambda estimate: f"{estimate['per_1000_runs_usd'][layout]:.2f}"


def partitions(diff: dict) -> list[dict]:
    return [p for table in diff["tables"].values() for p in table["partitions"]]


def differs(partition: dict) -> bool:
    rows = partition["rows_pg"] != partition["rows_duckdb"]
    checksums = partition["checksum_pg"] != partition["checksum_duckdb"]
    return rows or checksums or (partition["only_in_pg"], partition["only_in_duckdb"]) != (0, 0)


def rows_different(diff: dict) -> str:
    """A partition that differs counts at least one row, whichever field shows it."""
    return whole(
        sum(
            max(
                p["only_in_pg"] + p["only_in_duckdb"],
                abs(p["rows_pg"] - p["rows_duckdb"]),
                differs(p),
            )
            for p in partitions(diff)
        )
    )


def largest_difference(answers: dict) -> str:
    """The words hold only for a difference above zero and below the bound they name."""
    largest = max(q["difference_pct"] for q in answers["questions"])
    if 0 < largest < 1e-9:
        return "less than a billionth of one percent"
    return f"{largest:.2g}%"


def of_kind(kind: str) -> Callable[[dict], str]:
    return lambda answers: str(sum(q["kind"] == kind for q in answers["questions"]))


def translated(kind: str) -> Callable[[dict], str]:
    """The nodes of one kind that translate and read back in every dialect."""

    def count(dialects: dict) -> str:
        nodes = [n for name, n in dialects["nodes"].items() if name.startswith(f"{kind}.")]
        return str(
            sum(
                all(
                    n["translations"][d]["read_back"] is True
                    and isinstance(n["translations"][d]["round_trip_sql"], str)
                    for d in dialects["dialects"]
                )
                for n in nodes
            )
        )

    return count


def contracted(schema: dict) -> str:
    return str(sum(m["config"]["contract"]["enforced"] is True for m in schema["models"]))


def score(dimension: str) -> Callable[[dict], str]:
    return lambda card: f"{card['scores'][dimension]['score']:.2f}"


def questions_count(data: dict) -> str:
    return str(len(data["questions"]))


FIGURES = [
    Figure("", "raw trips", "{} real trips", (QUALITY,), lambda q: whole(q["rows_raw"])),
    Figure("", "less parquet", "{} fewer bytes", (BEFORE, PARQUET), less),
    Figure("", "rows different", "{} rows different", (DIFF,), rows_different),
    Figure("Results", "raw trips", "Of {} raw trips", (QUALITY,), lambda q: whole(q["rows_raw"])),
    Figure(
        "Results",
        "rows quarantined",
        "{} rows were quarantined",
        (QUALITY,),
        lambda q: whole(q["rows_quarantined"]),
    ),
    Figure(
        "Results",
        "answers changed",
        "{} of the agent's answers changed beyond tolerance",
        (QUALITY,),
        lambda q: str(q["questions_changed"]),
    ),
    Figure(
        "Results",
        "less sorted",
        "{} fewer bytes read with the table sorted",
        (BEFORE, SORTED),
        less,
    ),
    Figure("Results", "less parquet", "{} fewer as Parquet", (BEFORE, PARQUET), less),
    Figure(
        "Results",
        "rows compared",
        "{} trips compared",
        (DIFF,),
        lambda d: whole(d["tables"]["trips"]["rows_pg"]),
    ),
    Figure(
        "Results",
        "partitions differ",
        "{} partitions differ",
        (DIFF,),
        lambda d: str(sum(map(differs, partitions(d)))),
    ),
    Figure(
        "Results",
        "answers identical",
        "{} answers identical",
        (ANSWERS,),
        lambda a: str(sum(q["equal"] is True for q in a["questions"])),
    ),
    Figure(
        "Results",
        "answers differ",
        "{} differing only in the last digits",
        (ANSWERS,),
        lambda a: str(sum(q["equal"] is False for q in a["questions"])),
    ),
    Figure("Quality", "raw trips", "{} raw trips", (QUALITY,), lambda q: whole(q["rows_raw"])),
    Figure(
        "Quality",
        "rows quarantined",
        "{} rows quarantined",
        (QUALITY,),
        lambda q: whole(q["rows_quarantined"]),
    ),
    Figure(
        "Quality",
        "rows suspect",
        "{} rows kept but flagged as doubtful",
        (QUALITY,),
        lambda q: whole(q["rows_suspect"]),
    ),
    Figure("Quality", "data tests", "{} data tests", (TESTS,), lambda names: str(len(names))),
    Figure("Quality", "contracts", "{} models under contract", (CONTRACTS,), contracted),
    Figure("Quality", "questions", "the agent's {} questions", (QUALITY,), questions_count),
    Figure(
        "Quality",
        "answers changed",
        "{} of them changed beyond their tolerance",
        (QUALITY,),
        lambda q: str(q["questions_changed"]),
    ),
    Figure(
        "Quality",
        "largest change",
        "the largest change on clean data was {}",
        (QUALITY,),
        lambda q: f"{max(x['change_pct'] for x in q['questions']):.2g}%",
    ),
    Figure("Cost", "questions", "the agent's {} questions", (BEFORE,), questions_count),
    Figure(
        "Cost",
        "bytes before",
        "Before: {} bytes",
        (BEFORE,),
        lambda r: whole(r["totals"]["bytes_read"]),
    ),
    Figure(
        "Cost",
        "bytes sorted",
        "Sorted: {} bytes",
        (SORTED,),
        lambda r: whole(r["totals"]["bytes_read"]),
    ),
    Figure("Cost", "less sorted", "{} less than before when sorted", (BEFORE, SORTED), less),
    Figure(
        "Cost",
        "bytes parquet",
        "Parquet: {} bytes",
        (PARQUET,),
        lambda r: whole(r["totals"]["bytes_read"]),
    ),
    Figure("Cost", "less parquet", "{} less than before as Parquet", (BEFORE, PARQUET), less),
    Figure(
        "Cost",
        "usd before",
        "Before: an estimated USD {} per 1000 runs",
        (ESTIMATE,),
        per_1000(BEFORE),
    ),
    Figure(
        "Cost",
        "usd sorted",
        "Sorted: an estimated USD {} per 1000 runs",
        (ESTIMATE,),
        per_1000(SORTED),
    ),
    Figure(
        "Cost",
        "usd parquet",
        "Parquet: an estimated USD {} per 1000 runs",
        (ESTIMATE,),
        per_1000(PARQUET),
    ),
    Figure("Cost", "price date", "read on {}", (ESTIMATE,), lambda e: e["price"]["read_on"]),
    Figure(
        "Migration",
        "trips compared",
        "{} trips",
        (DIFF,),
        lambda d: whole(d["tables"]["trips"]["rows_pg"]),
    ),
    Figure(
        "Migration",
        "zones compared",
        "{} zones",
        (DIFF,),
        lambda d: whole(d["tables"]["zones"]["rows_pg"]),
    ),
    Figure(
        "Migration",
        "partitions compared",
        "{} partitions compared",
        (DIFF,),
        lambda d: str(len(partitions(d))),
    ),
    Figure(
        "Migration",
        "partitions differ",
        "{} partitions differ",
        (DIFF,),
        lambda d: str(sum(map(differs, partitions(d)))),
    ),
    Figure(
        "Migration",
        "agent rows",
        "holds {} rows",
        (DIFF,),
        lambda d: whole(d["agent_table"]["rows"]),
    ),
    Figure(
        "Migration",
        "agent quarantined",
        "without the {} quarantined rows",
        (DIFF,),
        lambda d: whole(d["split"]["rows_quarantined"]),
    ),
    Figure(
        "Migration",
        "only in agent table",
        "{} rows are only in the agent's table",
        (DIFF,),
        lambda d: whole(d["agent_table"]["only_in_agent_table"]),
    ),
    Figure(
        "Migration",
        "only in copy",
        "{} only in the checked copy",
        (DIFF,),
        lambda d: whole(d["agent_table"]["only_in_copy"]),
    ),
    Figure("Migration", "questions", "Of the {} answers", (ANSWERS,), questions_count),
    Figure(
        "Migration",
        "answers identical",
        "{} are identical",
        (ANSWERS,),
        lambda a: str(sum(q["equal"] is True for q in a["questions"])),
    ),
    Figure(
        "Migration",
        "answers differ",
        "{} differ",
        (ANSWERS,),
        lambda a: str(sum(q["equal"] is False for q in a["questions"])),
    ),
    Figure(
        "Migration",
        "largest difference",
        "the largest difference is {}",
        (ANSWERS,),
        largest_difference,
    ),
    Figure(
        "Migration",
        "rounding",
        "{} come from the order of floating-point sums",
        (ANSWERS,),
        of_kind("rounding"),
    ),
    Figure(
        "Migration",
        "type",
        "{} from `numeric` against `DOUBLE`",
        (ANSWERS,),
        of_kind("type"),
    ),
    Figure(
        "Migration",
        "time postgres",
        "{} seconds in PostgreSQL",
        (MIGRATION_COST,),
        lambda c: f"{c['totals']['pg']['time_ms'] / 1000:.1f}",
    ),
    Figure(
        "Migration",
        "time duckdb",
        "{} seconds in DuckDB",
        (MIGRATION_COST,),
        lambda c: f"{c['totals']['duckdb']['time_ms'] / 1000:.2f}",
    ),
    Figure("Migration", "models translated", "{} models", (DIALECTS,), translated("model")),
    Figure("Migration", "tests translated", "{} data tests", (DIALECTS,), translated("test")),
    Figure(
        "Migration", "questions translated", "{} questions", (DIALECTS,), translated("question")
    ),
    Figure(
        "Scorecard",
        "completeness",
        "| completeness | {} |",
        (SCORECARD,),
        score("completeness"),
    ),
    Figure("Scorecard", "freshness", "| freshness | {} |", (SCORECARD,), score("freshness")),
    Figure("Scorecard", "consistency", "| consistency | {} |", (SCORECARD,), score("consistency")),
    Figure("Scorecard", "governance", "| governance | {} |", (SCORECARD,), score("governance")),
    Figure(
        "Reproduce",
        "download size",
        "{} MB",
        (FIXTURES,),
        # The slice's entry records the full trips file's size, the zones' entry its own.
        lambda s: str(round(sum(f["source_size_bytes"] for f in s["files"]) / 10**6)),
    ),
]

# The facts the README has to state with a number, by section: one entry of FIGURES each.
REQUIRED = {
    "": ["raw trips", "less parquet", "rows different"],
    "Results": [
        "raw trips",
        "rows quarantined",
        "answers changed",
        "less sorted",
        "less parquet",
        "rows compared",
        "partitions differ",
        "answers identical",
        "answers differ",
    ],
    "Quality": [
        "raw trips",
        "rows quarantined",
        "rows suspect",
        "data tests",
        "contracts",
        "questions",
        "answers changed",
        "largest change",
    ],
    "Cost": [
        "questions",
        "bytes before",
        "bytes sorted",
        "bytes parquet",
        "less sorted",
        "less parquet",
        "usd before",
        "usd sorted",
        "usd parquet",
        "price date",
    ],
    "Migration": [
        "trips compared",
        "zones compared",
        "partitions compared",
        "partitions differ",
        "agent rows",
        "agent quarantined",
        "only in agent table",
        "only in copy",
        "questions",
        "answers identical",
        "answers differ",
        "largest difference",
        "rounding",
        "type",
        "time postgres",
        "time duckdb",
        "models translated",
        "tests translated",
        "questions translated",
    ],
    "Scorecard": ["completeness", "freshness", "consistency", "governance"],
    "Reproduce": ["download size"],
}

ALLOWED_PHRASES = ["July 2026", "PolyForm Noncommercial 1.0.0"]
NUMBER = re.compile(
    r"\d|\b(?:two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|half|twice|double)\b",
    re.IGNORECASE,
)
NOT_PROSE = re.compile(r"`[^`]*`|\]\([^)]*\)|<https?://[^>]*>")
LINK = re.compile(r"\]\(([^)\s]+)\)")
LIMITATIONS = [
    ["already almost clean"],
    ["Nothing ran on Snowflake, BigQuery or Databricks", "may still differ"],
    ["not a bill", "Snowflake is not priced"],
    ["different measures"],
    ["one machine"],
    ["was not run again"],
]


class Block(NamedTuple):
    section: str  # "" before the first `## ` heading
    text: str  # its lines joined with a space
    links: str  # the text whose links stand beside it


def blocks(readme: str) -> list[Block]:
    """Paragraphs, list items, headings and table rows; code fences are left out."""
    found: list[list] = []  # [section, lines, links-or-None]
    section, open_block, fenced, table_links, in_table = "", None, False, None, False
    for line in readme.splitlines():
        stripped = line.strip()
        if stripped.startswith("```"):
            fenced, open_block, in_table = not fenced, None, False
        elif fenced:
            continue
        elif not stripped:
            open_block, in_table = None, False
        elif stripped.startswith("|"):
            if not in_table:
                in_table = True
                cells = [c.strip() for c in stripped.strip("|").split("|")]
                before = " ".join(found[-1][1]) if found else ""
                table_links = None if "Source" in cells else before
            beside = None if table_links is None else f"{table_links} {stripped}"
            found.append([section, [stripped], beside])
            open_block = None
        else:
            in_table = False
            if stripped.startswith("#"):
                if stripped.startswith("## "):
                    section = stripped[3:]
                found.append([section, [stripped], None])
                open_block = None
            elif stripped.startswith("- ") or open_block is None:
                open_block = [section, [stripped], None]
                found.append(open_block)
            else:
                open_block[1].append(stripped)
    return [
        Block(s, " ".join(lines), " ".join(lines) if links is None else links)
        for s, lines, links in found
    ]


def section_of(readme: str, name: str) -> str:
    """The text of one `## ` section, heading excluded; empty when it is missing."""
    match = re.search(rf"^## {re.escape(name)}$(.*?)(?=^## |\Z)", readme, re.M | re.S)
    return match.group(1) if match else ""


def load_source(path: str):
    file = ROOT / path
    if path.endswith("/"):
        names = sorted(p.name for p in file.glob("*.sql"))
        assert names, f"no data test in {path}"
        return names
    text = file.read_text()
    return yaml.safe_load(text) if path.endswith(".yml") else json.loads(text)


@pytest.fixture(scope="module")
def sources() -> dict:
    return {path: load_source(path) for figure in FIGURES for path in figure.sources}


@pytest.fixture(scope="module")
def results() -> str:
    return RESULTS.read_text()


def resolved(text: str) -> list[str]:
    """The relative links of a document in docs/, as paths from the root."""
    return [posixpath.normpath(posixpath.join("docs", link)) for link in LINK.findall(text)]


IMAGE = re.compile(r'<img src="([^"<>]*)" width="100%" alt="([^"<>]*)">')
RECEIPTS = [f"docs/receipts/{name}.svg" for name in ("question", "cost", "migration")]


def receipt_images() -> dict[str, str]:
    """Each receipt's `desc`, which is what its `alt` in the README has to say."""
    return {
        path: ElementTree.parse(ROOT / path).findtext("{http://www.w3.org/2000/svg}desc")
        for path in RECEIPTS
    }


def allowed_image(text: str, images: dict[str, str]) -> bool:
    """Whether the whole block is one `<img>` of a receipt, with the receipt's own words."""
    tag = IMAGE.fullmatch(text)
    return bool(tag) and tag[1] in images and html.unescape(tag[2]) == images[tag[1]]


def check(
    readme: str,
    sources: dict,
    figures: list[Figure] = FIGURES,
    phrases: list[str] = ALLOWED_PHRASES,
    base: str = "",  # the document's folder, where its relative links start
    markers: dict[str, re.Pattern] | None = None,  # by section, allowed at a block's start
    images: dict[str, str] | None = None,  # by src, the alt of an image left out; none by default
) -> list[str]:
    problems, rendered = [], []
    for figure in figures:
        try:
            value = figure.value(*(sources[path] for path in figure.sources))
        except KeyError as e:
            problems.append(f"{figure.fact}: missing key {e} in {', '.join(figure.sources)}")
            continue
        text = figure.fragment.replace("{}", value)
        # No digit, or separator followed by a digit, may touch either end.
        pattern = re.compile(rf"(?<!\d)(?<!\d[.,:/'-]){re.escape(text)}(?![.,:/'-]?\d)")
        rendered.append((figure, text, pattern))
    found = set()
    for block in blocks(readme):
        if allowed_image(block.text, images or {}):
            continue
        covered = [m.span() for m in NOT_PROSE.finditer(block.text)]
        marker = markers.get(block.section) if markers else None
        if marker and (start := marker.match(block.text)):
            covered.append(start.span())
        for phrase in phrases:
            covered += [m.span() for m in re.finditer(re.escape(phrase), block.text)]
        for index, (figure, text, pattern) in enumerate(rendered):
            if figure.section != block.section:
                continue
            for match in pattern.finditer(block.text):
                found.add(index)
                covered.append(match.span())
                linked = LINK.findall(block.links)
                if base:
                    linked = [posixpath.normpath(posixpath.join(base, link)) for link in linked]
                problems += [
                    f"{path} is not linked beside: {text}"
                    for path in figure.sources
                    if (posixpath.normpath(path) if base else path) not in linked
                ]
        left = list(block.text)
        for start, end in covered:
            left[start:end] = " " * (end - start)
        if NUMBER.search("".join(left)):
            problems.append(f"number without a source in: {block.text}")
    problems += [
        f"missing in {figure.section or 'the opening'}: {text}"
        for index, (figure, text, _) in enumerate(rendered)
        if index not in found
    ]
    return problems


def unlisted(figures: list[Figure], by_section: dict[str, list[str]] = REQUIRED) -> list[str]:
    listed = sorted((f.section, f.fact) for f in figures)
    required = sorted((section, fact) for section, facts in by_section.items() for fact in facts)
    return [] if listed == required else sorted(map(str, set(listed) ^ set(required)))


# Criterion 1


def headings(results: str) -> list[str]:
    fenceless = re.sub(r"^```.*?^```$", "", results, flags=re.M | re.S)
    return re.findall(r"^#{1,6} .*$", fenceless, re.M)


def test_title_opening_and_sections(results):
    assert headings(results) == [
        "# AI-Ready Warehouse: the results in detail",
        *(f"## {name}" for name in SECTIONS),
    ]
    opening = (
        results.split("\n## ")[0]
        .removeprefix("# AI-Ready Warehouse: the results in detail")
        .strip()
    )
    assert len(opening) > 100


OPENING = (
    "An AI agent is only as reliable as the warehouse it reads. This one holds 20,921,249 real "
    "trips published by New York City's Taxi and Limousine Commission (TLC), the high-volume "
    "for-hire trips of July 2026. Every row was checked, the agent's questions read up to 87.8% "
    "fewer bytes, and moving from PostgreSQL to DuckDB left 0 rows different. The load is the "
    "agent's own questions, taken from the sister project safe-data-agent."
)


def test_opening_text(results):
    opening = (
        results.split("\n## ")[0]
        .removeprefix("# AI-Ready Warehouse: the results in detail")
        .strip()
    )
    assert " ".join(re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", opening).split()) == OPENING


@pytest.mark.parametrize(
    ("source", "change", "fragment"),
    [
        (QUALITY, lambda q: q.update(rows_raw=q["rows_raw"] + 1), "real trips"),
        (BEFORE, lambda b: b["totals"].update(bytes_read=10**10), "fewer bytes"),
        (PARQUET, lambda p: p["totals"].update(bytes_read=1), "fewer bytes"),
        (DIFF, lambda d: d["tables"]["trips"]["partitions"][0].update(only_in_pg=1), "rows diff"),
    ],
)
def test_reports_a_wrong_opening_number(results, sources, source, change, fragment):
    altered = copy.deepcopy(sources)
    change(altered[source])
    problems = check(results, altered, base="docs")
    assert any(p.startswith("missing in the opening:") and fragment in p for p in problems)


@pytest.mark.parametrize(
    ("field", "added", "given"),
    [("checksum_duckdb", "x", "1"), ("rows_duckdb", 3, "3")],
)
def test_reports_a_content_only_difference(results, sources, field, added, given):
    altered = copy.deepcopy(sources)
    partition = altered[DIFF]["tables"]["trips"]["partitions"][0]
    partition[field] += added
    assert (partition["only_in_pg"], partition["only_in_duckdb"]) == (0, 0)
    assert f"missing in the opening: {given} rows different" in check(results, altered, base="docs")


# Criterion 2


def test_results_table(results):
    rows = [line for line in section_of(results, "Results").splitlines() if line.startswith("|")]
    assert rows[0] == "| Question | Result | Source |"
    assert len(rows) == 5
    for row, folder in zip(rows[2:], ["quality", "cost", "migration"], strict=True):
        source = row.strip("|").split("|")[-1]
        links = resolved(source)
        assert links and all(link.startswith(f"results/{folder}/") for link in links), row


# Criterion 3


def test_every_required_fact_has_its_figure():
    assert unlisted(FIGURES) == []
    for index in range(len(FIGURES)):
        assert unlisted(FIGURES[:index] + FIGURES[index + 1 :]), FIGURES[index].fact


def test_scorecard_names_the_five_dimensions(results, sources):
    scores = sources[SCORECARD]["scores"]
    section = section_of(results, "Scorecard")
    assert len(scores) == 5
    for dimension in scores:
        assert f"| {dimension} |" in section
    assert "| access | not rated |" in section
    assert scores["access"]["score"] is None
    # The results file calls this project by its planning code, which the README never defines.
    reason = scores["access"]["reason"]
    assert reason.startswith("T ")
    assert f"This warehouse {reason.removeprefix('T ')}" in " ".join(section.split())


def cost_speed_claims(section: str) -> list[str]:
    pattern = r"faster|slower|speed|\d[\s-]*(?:ms\b|milliseconds?\b|seconds?\b)"
    return re.findall(pattern, section, re.IGNORECASE)


def test_cost_is_about_bytes_not_time(results):
    section = section_of(results, "Cost")
    assert "docs/cost.md" in resolved(section)
    assert cost_speed_claims(section) == []
    for added in ["It is faster.", "It is slower.", "More speed.", "In 86 ms.", "In 2 seconds."]:
        assert cost_speed_claims(f"{section}\n{added}"), added


# Criterion 4


def limitation_problems(results: str, limitations: list[list[str]] = LIMITATIONS) -> list[str]:
    items = [
        b.text
        for b in blocks(results)
        if b.section == "What this does not show" and b.text.startswith("- ")
    ]
    problems = [] if len(items) == len(limitations) else [f"{len(items)} items"]
    for number, words in enumerate(limitations):
        item = items[number] if number < len(items) else ""
        problems += [f"item {number + 1} lacks: {word}" for word in words if word not in item]
    return problems


def test_limitations(results):
    assert limitation_problems(results) == []


def test_limitations_report_a_missing_item(results):
    section = section_of(results, "What this does not show")
    items = re.findall(r"^- .*(?:\n  .*)*\n?", section, re.M)
    assert len(items) == 6
    for item in items:
        assert item in results
        assert limitation_problems(results.replace(item, "")), item


# Criteria 5 and 6


def test_every_number_has_its_source(results, sources):
    assert FIGURES
    assert check(results, sources, base="docs") == []


def test_reports_a_changed_digit(results, sources):
    raw = whole(sources[QUALITY]["rows_raw"])
    wrong = raw[:-1] + str((int(raw[-1]) + 1) % 10)
    assert raw in results
    assert check(results.replace(raw, wrong, 1), sources, base="docs")


def test_reports_a_changed_source(results, sources):
    altered = copy.deepcopy(sources)
    altered[QUALITY]["rows_quarantined"] += 1
    assert altered[QUALITY]["rows_quarantined"] != sources[QUALITY]["rows_quarantined"]
    assert any("rows quarantined" in problem for problem in check(results, altered, base="docs"))


def test_reports_a_missing_key(results, sources):
    altered = copy.deepcopy(sources)
    del altered[QUALITY]["rows_suspect"]
    assert f"rows suspect: missing key 'rows_suspect' in {QUALITY}" in check(
        results, altered, base="docs"
    )


@pytest.mark.parametrize(("difference", "given"), [(2e-9, "2e-09%"), (1e-9, "1e-09%")])
def test_reports_a_larger_difference(results, sources, difference, given):
    altered = copy.deepcopy(sources)
    altered[ANSWERS]["questions"][0]["difference_pct"] = difference
    assert f"missing in Migration: the largest difference is {given}" in check(
        results, altered, base="docs"
    )


def test_no_difference_is_given_as_a_number(results, sources):
    altered = copy.deepcopy(sources)
    for question in altered[ANSWERS]["questions"]:
        question["difference_pct"] = 0.0
    assert "missing in Migration: the largest difference is 0%" in check(
        results, altered, base="docs"
    )


def test_exact_differences_are_linked(results):
    words = "less than a billionth of one percent"
    items = [b.text for b in blocks(results) if b.section == "Migration" and words in b.text]
    assert len(items) == 1
    assert "docs/migration.md" in resolved(items[0])


@pytest.mark.parametrize("sentence", ["It is 40 times faster.", "It is twice as fast."])
def test_reports_an_added_number(results, sources, sentence):
    added = results.replace("\n## Results", f"\n{sentence}\n\n## Results")
    assert sentence in added
    assert check(added, sources, base="docs") == [f"number without a source in: {sentence}"]


def test_reports_a_removed_link(results, sources):
    link = f"](../{QUALITY})"
    quality = section_of(results, "Quality")
    assert link in quality
    altered = results.replace(quality, quality.replace(link, "]", 1))
    assert any(
        p.startswith(f"{QUALITY} is not linked") for p in check(altered, sources, base="docs")
    )


def test_reports_a_number_touching_a_fragment(results, sources):
    fragment = f"{whole(sources[QUALITY]['rows_raw'])} raw trips"
    assert fragment in results
    assert check(results.replace(fragment, f"9,{fragment}"), sources, base="docs")


# Criterion 7


def emoji(text: str) -> list[str]:
    return [
        c
        for c in text
        if unicodedata.category(c) in ("So", "Cs")
        or unicodedata.name(c, "").startswith("VARIATION")
    ]


def banned_words(text: str) -> list[str]:
    return re.findall(r"\b(?:factory|job postings?|job ads?|hiring|ride)\b", text, re.IGNORECASE)


def bill_claims(text: str) -> list[str]:
    sentences = [s for b in blocks(text) for s in re.split(r"(?<=[.!?])\s+", b.text)]
    return [
        s
        for s in sentences
        if "bill" in s.lower() and re.search(r"\b(?:reduc|cut|lower|sav|cheap)", s, re.IGNORECASE)
    ]


def money_without_estimate(results: str) -> list[str]:
    return [
        b.text for b in blocks(results) if re.search(r"\$|USD", b.text) and "estimate" not in b.text
    ]


def test_no_emoji(results):
    assert emoji(results) == []
    for added in ["✅", "\U0001f680", "❤️"]:
        assert emoji(results + added)


def test_banned_words(results):
    assert banned_words(results) == []
    for word in ["Factory", "job posting", "job ad", "Hiring", "ride"]:
        assert banned_words(f"{results}\nThe {word} is here."), word


def test_no_reduced_bill_claim(results):
    assert bill_claims(results) == []
    for word in ["reduced", "cut", "lower", "saved", "cheaper"]:
        assert bill_claims(f"{results}\n\nThe BigQuery bill is {word}."), word


def test_money_is_an_estimate(results, sources):
    assert any("USD" in b.text for b in blocks(results))
    assert money_without_estimate(results) == []
    assert money_without_estimate(f"{results}\n\nA run is $5.")
    assert money_without_estimate(f"{results}\n\nA run is USD five.")


def price_missing(results: str, estimate: dict) -> list[str]:
    section = section_of(results, "Cost")
    return [key for key in ("url", "read_on") if estimate["price"][key] not in section]


def test_cost_names_the_price_list(results, sources):
    estimate = sources[ESTIMATE]
    assert price_missing(results, estimate) == []
    for key in ("url", "read_on"):
        value = estimate["price"][key]
        assert value in results
        assert price_missing(results.replace(value, ""), estimate) == [key]


# Criterion 8


def readme_commands(text: str) -> list[str]:
    fences = re.findall(r"^```sh\n(.*?)^```$", text, re.M | re.S)
    joined = "".join(fences).replace("\\\n", " ")
    return [line.strip() for line in joined.splitlines() if line.strip()]


def docs_commands(folder: Path = ROOT / "docs") -> list[str]:
    lines = []
    for doc in sorted(folder.glob("*.md")):
        if doc.name == "results.md":  # its commands are the ones compared
            continue
        fenced = False
        for line in doc.read_text().replace("\\\n", " ").splitlines():
            if line.strip().startswith("```"):
                fenced = not fenced
            elif fenced or line.startswith("    "):
                lines.append(line.strip())
    return lines


def module_arguments(command: str) -> tuple[list[str], str | None] | None:
    """The arguments from `-m` on without `--out`'s value, and that value."""
    words = command.split()
    if "-m" not in words or not words[words.index("-m") + 1].startswith("sano."):
        return None
    words = words[words.index("-m") :]
    out = None
    if "--out" in words:
        out = words.pop(words.index("--out") + 1)
    return words, out


def undocumented(text: str, folder: Path = ROOT / "docs") -> list[list[str]]:
    documented = [c[0] for c in map(module_arguments, docs_commands(folder)) if c]
    mine = [c for c in map(module_arguments, readme_commands(text)) if c]
    return [arguments for arguments, _ in mine if arguments not in documented]


def test_commands_are_those_of_the_docs(results):
    mine = [c for c in map(module_arguments, readme_commands(results)) if c]
    assert len(mine) >= 10
    assert undocumented(results) == []
    assert all(out != BEFORE for _, out in mine)


def test_a_command_only_in_the_results_is_reported(tmp_path):
    text = "```sh\npython -m sano.only_here\n```\n"
    (tmp_path / "results.md").write_text(text)
    (tmp_path / "other.md").write_text("```sh\npython -m sano.other\n```\n")
    assert undocumented(text, tmp_path) == [["-m", "sano.only_here"]]


def test_reproduce_gives_the_commands_in_order(results):
    commands = readme_commands(section_of(results, "Reproduce").strip() + "\n")
    steps = [
        "uv sync",
        "scripts/duckdb_extensions.sh",
        "-m sano.tlc fetch",
        "-m sano.quality",
        "--layout table",
        "-m sano.cost export",
        "--layout parquet",
        "-m sano.migrate diff",
        "-m sano.migrate answers",
        "-m sano.migrate cost",
        "-m sano.dialects",
        "-m sano.cost estimate",
        "-m sano.scorecard",
        ".venv/bin/pytest",
    ]
    assert len(commands) >= len(steps)
    positions = [next(i for i, c in enumerate(commands) if step in c) for step in steps]
    assert positions == sorted(positions)
    section = section_of(results, "Reproduce")
    assert "Linux" in section
    assert f"`{BEFORE}` cannot be made again" in " ".join(section.split())


# Criterion 9


def anchor(heading: str) -> str:
    """The name a `#` link gives a heading, as GitHub writes it."""
    title = heading.lstrip("#").strip().lower()
    return re.sub(r"[^\w\- ]", "", title).replace(" ", "-")


def link_problems(text: str, allowed: set[str], base: str = "") -> list[str]:
    targets = LINK.findall(text) + re.findall(r"<(https?://[^>]+)>", text)
    absolute = set(re.findall(r"https?://[^\s)>\]]+", text))
    relative = [t for t in targets if not t.startswith(("http://", "https://"))]
    problems = [f"absolute link: {url}" for url in sorted(absolute - allowed)]
    anchors = {f"#{anchor(line)}" for line in headings(text)}
    problems += [f"no such heading: {t}" for t in relative if t[0] == "#" and t not in anchors]
    problems += [
        f"no such file: {t}" for t in relative if t[0] != "#" and not (ROOT / base / t).exists()
    ]
    return problems if relative else [*problems, "no relative link found"]


def results_links(sources: dict) -> set[str]:
    files = sources[FIXTURES]["files"]
    allowed = {sources[ESTIMATE]["price"]["url"]}
    return allowed | {f[key] for f in files for key in ("source_url", "license_url")}


def test_links(results, sources):
    allowed = results_links(sources)
    assert LINK.findall(results)
    assert link_problems(results, allowed, "docs") == []
    assert link_problems(f"{results}\n[x](nothing.md)", allowed, "docs")
    assert link_problems(f"{results}\nhttps://example.com/x", allowed, "docs")


def names_the_sister_project(results: str) -> bool:
    words = ("safe-data-agent", "sister project", "](../baseline/safe-data-agent/PROVENANCE.md)")
    return any(all(word in b.text for word in words) for b in blocks(results))


def test_sister_project(results):
    assert names_the_sister_project(results)
    link = "](../baseline/safe-data-agent/PROVENANCE.md)"
    for part in ("safe-data-agent", "sister project", link):
        assert part in results
        assert not names_the_sister_project(results.replace(part, ""))


# Criterion 10

LICENCE = ["PolyForm Noncommercial 1.0.0", "](../LICENSE.md)", "NYC Open Data Law"]


def licence_missing(results: str) -> list[str]:
    section = " ".join(section_of(results, "Licence").split())
    return [part for part in LICENCE if part not in section]


def test_licence(results):
    assert licence_missing(results) == []
    section = section_of(results, "Licence")
    for part in LICENCE:
        assert part in section
        assert licence_missing(results.replace(section, section.replace(part, ""))) == [part]


# The client's page: README.md. FIGURES above are those of docs/results.md.


def moved_questions(definitions: dict) -> str:
    return str(len({r["question"] for r in definitions["readings"] if r["changed"]}))


def open_questions(definitions: dict) -> str:
    readings = definitions["readings"]
    return str(len({r["question"] for r in readings if r["changed"] and r["settled_by"] is None}))


def shared_tolerance(definitions: dict) -> str:
    """One figure only when every reading has it."""
    found = {r["tolerance_pct"] for r in definitions["readings"]}
    return f"{found.pop():g}%" if len(found) == 1 else "no single tolerance"


def by_id(items: list[dict], name: str) -> dict:
    return next(item for item in items if item["id"] == name)


def reading(name: str, side: str, form: str) -> Callable[[dict], str]:
    return lambda definitions: format(by_id(definitions["readings"], name)[side], form)


def megabytes(number: int, places: int = 0) -> str:
    return f"{number / 10**6:,.{places}f} MB"


def total_read(run: dict) -> str:
    return megabytes(run["totals"]["bytes_read"])


def ran_on_snowflake(compare: dict) -> str:
    return str(sum(q["trips"]["passed"] is True for q in compare["questions"]))


GLANCE = "The problems at a glance"
TWO = "Clean data, two answers"
LESS = "The same answers, reading far less"
MOVE = "A migration you can check"
CAUGHT = "What I caught"
NOT_SHOWN = "What this does not show"

CLIENT_FIGURES = [
    Figure("", "moved", "{} of an AI agent's", (DEFINITIONS,), moved_questions),
    Figure("", "questions", "agent's {} answers", (QUALITY,), questions_count),
    Figure("", "tolerance", "moved by more than {}", (DEFINITIONS,), shared_tolerance),
    Figure(
        "",
        "raw trips",
        "{} real trips",
        (QUALITY,),
        lambda q: f"{q['rows_raw'] / 10**6:.1f} million",
    ),
    Figure("", "less parquet", "{} less", (BEFORE, PARQUET), less),
    Figure("", "rows different", "{} rows different", (DIFF,), rows_different),
    Figure(
        GLANCE,
        "rows quarantined",
        "{} impossible rows",
        (QUALITY,),
        lambda q: whole(q["rows_quarantined"]),
    ),
    Figure(GLANCE, "raw trips", "rows in {}", (QUALITY,), lambda q: whole(q["rows_raw"])),
    Figure(GLANCE, "answers changed", "{} of", (QUALITY,), lambda q: str(q["questions_changed"])),
    Figure(GLANCE, "questions checked", "of {} answers changed", (QUALITY,), questions_count),
    Figure(GLANCE, "moved", "[{}](", (DEFINITIONS,), moved_questions),
    Figure(GLANCE, "questions", "of [{} answers", (QUALITY,), questions_count),
    Figure(GLANCE, "left open", "in {}, the question", (DEFINITIONS,), open_questions),
    Figure(GLANCE, "less parquet", "{} less read", (BEFORE, PARQUET), less),
    Figure(GLANCE, "rows different", "{} rows different", (DIFF,), rows_different),
    Figure(GLANCE, "largest difference", "answers equal to [{}]", (ANSWERS,), largest_difference),
    Figure(
        TWO,
        "miles all",
        "[{} miles",
        (DEFINITIONS,),
        reading("lyft_miles_in_city", "base", ".2f"),
    ),
    Figure(
        TWO,
        "miles in city",
        "or {}]",
        (DEFINITIONS,),
        reading("lyft_miles_in_city", "other", ".2f"),
    ),
    Figure(
        TWO,
        "shared matched",
        "{} were matched",
        (DEFINITIONS,),
        reading("uber_shared", "base", ","),
    ),
    Figure(
        TWO,
        "shared asked",
        "{} asked to be",
        (DEFINITIONS,),
        reading("uber_shared", "other", ","),
    ),
    Figure(
        LESS,
        "one day before",
        "read [{}]",
        (BEFORE,),
        lambda r: megabytes(by_id(r["questions"], "uber_driver_pay_july_15")["bytes_read"]),
    ),
    Figure(
        LESS,
        "one day parquet",
        "read [{}]",
        (PARQUET,),
        lambda r: megabytes(by_id(r["questions"], "uber_driver_pay_july_15")["bytes_read"], 1),
    ),
    Figure(LESS, "questions", "All {} questions", (BEFORE,), questions_count),
    Figure(LESS, "total before", "from [{}]", (BEFORE,), total_read),
    Figure(LESS, "total parquet", "to [{}]", (PARQUET,), total_read),
    Figure(LESS, "less parquet", "which is {} less", (BEFORE, PARQUET), less),
    Figure(
        MOVE,
        "trips compared",
        "all {} trips",
        (DIFF,),
        lambda d: whole(d["tables"]["trips"]["rows_pg"]),
    ),
    Figure(MOVE, "rows different", "{} rows different", (DIFF,), rows_different),
    Figure(MOVE, "questions", "[{} answers]", (ANSWERS,), questions_count),
    Figure(
        MOVE,
        "answers identical",
        "{} are identical",
        (ANSWERS,),
        lambda a: str(sum(q["equal"] is True for q in a["questions"])),
    ),
    Figure(
        MOVE,
        "answers differ",
        "{} differ only",
        (ANSWERS,),
        lambda a: str(sum(q["equal"] is False for q in a["questions"])),
    ),
    Figure(
        CAUGHT,
        "meter zero",
        "reported [{}]",
        (BEFORE,),
        lambda r: f"{by_id(r['questions'], 'uber_trips')['duckdb_bytes_read']:,} bytes",
    ),
    Figure(
        CAUGHT,
        "meter read",
        "read [{}]",
        (BEFORE,),
        lambda r: megabytes(by_id(r["questions"], "uber_trips")["bytes_read"]),
    ),
    Figure(
        CAUGHT,
        "answers changed",
        "[{} of the",
        (QUALITY,),
        lambda q: str(q["questions_changed"]),
    ),
    Figure(CAUGHT, "questions", "the {} answers", (QUALITY,), questions_count),
    Figure(NOT_SHOWN, "snowflake", "all {} gave", (SNOWFLAKE,), ran_on_snowflake),
]

CLIENT_REQUIRED = {
    "": ["moved", "questions", "tolerance", "raw trips", "less parquet", "rows different"],
    GLANCE: [
        "rows quarantined",
        "raw trips",
        "answers changed",
        "questions checked",
        "moved",
        "questions",
        "left open",
        "less parquet",
        "rows different",
        "largest difference",
    ],
    TWO: ["miles all", "miles in city", "shared matched", "shared asked"],
    LESS: [
        "one day before",
        "one day parquet",
        "questions",
        "total before",
        "total parquet",
        "less parquet",
    ],
    MOVE: [
        "trips compared",
        "rows different",
        "questions",
        "answers identical",
        "answers differ",
    ],
    CAUGHT: ["meter zero", "meter read", "answers changed", "questions"],
    NOT_SHOWN: ["snowflake"],
}

CLIENT_PHRASES = ["December 2026", "two answers", "Two teams, two numbers", "two databases"]
CLIENT_MARKERS = {"Services": re.compile(r"[1-3]\. ")}
CLIENT_HEADINGS = [
    "# AI-Ready Warehouse",
    f"## {GLANCE}",
    f"## {TWO}",
    f"## {LESS}",
    f"## {MOVE}",
    f"## {CAUGHT}",
    f"## {NOT_SHOWN}",
    "## Services",
    "## For engineers",
    "## Licence",
]
CLIENT_LINKS = {
    "https://www.upwork.com/freelancers/~018a26d02cfcd93639",
    "https://github.com/ikeramado/safe-data-agent",
}


@pytest.fixture(scope="module")
def client() -> str:
    return README.read_text()


@pytest.fixture(scope="module")
def client_sources() -> dict:
    return {path: load_source(path) for figure in CLIENT_FIGURES for path in figure.sources}


def client_check(text: str, sources: dict) -> list[str]:
    return check(
        text,
        sources,
        CLIENT_FIGURES,
        CLIENT_PHRASES,
        markers=CLIENT_MARKERS,
        images=receipt_images(),
    )


def test_client_title_and_headings(client):
    assert headings(client) == CLIENT_HEADINGS


def test_client_numbers_have_their_sources(client, client_sources):
    assert client_check(client, client_sources) == []


def test_client_every_required_fact_has_its_figure():
    assert unlisted(CLIENT_FIGURES, CLIENT_REQUIRED) == []
    assert CLIENT_FIGURES
    for index, figure in enumerate(CLIENT_FIGURES):
        rest = CLIENT_FIGURES[:index] + CLIENT_FIGURES[index + 1 :]
        assert unlisted(rest, CLIENT_REQUIRED), figure.fact


def test_every_question_ran_on_snowflake(client_sources):
    questions = client_sources[SNOWFLAKE]["questions"]
    assert len(questions) == len(client_sources[QUALITY]["questions"])
    assert all(q["trips"]["passed"] is True for q in questions)


@pytest.mark.parametrize(
    ("source", "change", "expected"),
    [
        (
            ANSWERS,
            lambda a: a["questions"][0].update(difference_pct=2e-9),
            f"missing in {GLANCE}: answers equal to [2e-09%]",
        ),
        (
            DEFINITIONS,
            lambda d: d["readings"][0].update(tolerance_pct=2.0),
            "missing in the opening: moved by more than no single tolerance",
        ),
        (
            SNOWFLAKE,
            lambda s: s["questions"][0]["trips"].update(passed=False),
            f"missing in {NOT_SHOWN}: all 11 gave",
        ),
    ],
)
def test_client_reports_a_changed_source(client, client_sources, source, change, expected):
    altered = copy.deepcopy(client_sources)
    change(altered[source])
    assert expected in client_check(client, altered)


@pytest.mark.parametrize("sentence", ["It is 40 times faster.", "It takes two days."])
def test_client_reports_an_added_number(client, client_sources, sentence):
    added = client.replace(f"\n## {GLANCE}", f"\n{sentence}\n\n## {GLANCE}")
    assert sentence in added
    assert client_check(added, client_sources) == [f"number without a source in: {sentence}"]


def test_client_markers_are_of_services_only(client, client_sources):
    added = client.replace(f"\n## {GLANCE}", f"\n1. An item.\n\n## {GLANCE}")
    assert client_check(added, client_sources) == ["number without a source in: 1. An item."]


def in_row(client: str, start: str, old: str, new: str) -> str:
    rows = [line for line in client.splitlines() if line.startswith(f"| {start}")]
    assert len(rows) == 1 and old in rows[0]
    return client.replace(rows[0], rows[0].replace(old, new, 1))


def test_client_table_row_is_checked(client, client_sources):
    assert client_check(client, client_sources) == []
    row = "Nobody knows"
    unlinked = in_row(client, row, f"]({QUALITY})", "]")
    assert any(
        p.startswith(f"{QUALITY} is not linked beside: 30 impossible")
        for p in client_check(unlinked, client_sources)
    )
    wrong = in_row(client, row, "30 impossible", "31 impossible")
    assert f"missing in {GLANCE}: 30 impossible rows" in client_check(wrong, client_sources)
    altered = copy.deepcopy(client_sources)
    altered[QUALITY]["rows_quarantined"] += 1
    assert f"missing in {GLANCE}: 31 impossible rows" in client_check(client, altered)


def client_link_problems(text: str) -> list[str]:
    return link_problems(text, CLIENT_LINKS)


def test_client_links(client, sources):
    assert client_link_problems(client) == []
    assert set(re.findall(r"https?://[^\s)>\]]+", client)) == CLIENT_LINKS
    assert "#services" in LINK.findall(client)
    assert "docs/sample-audit.md" in LINK.findall(client)
    for added in ["[x](#nothing)", "See https://example.com/x now.", "[x](docs/nothing.md)"]:
        assert client_link_problems(f"{client}\n{added}\n"), added
    assert client_link_problems(f"{client}\n[x](#nothing)\n") == ["no such heading: #nothing"]
    audit = (ROOT / "docs/sample-audit.md").read_text()
    for url in sorted(CLIENT_LINKS):
        for doc in (RESULTS.read_text(), audit):
            added = f"{doc}\n{url}\n"
            assert f"absolute link: {url}" in link_problems(added, results_links(sources), "docs")


def client_rule_problems(text: str) -> list[str]:
    money_signs = re.findall(r"\$|USD", text)
    return emoji(text) + banned_words(text) + bill_claims(text) + money_signs


def test_client_document_rules(client):
    assert client_rule_problems(client) == []
    for added in ["Done \u2705.", "A shared ride.", "The bill is lower.", "A $ sign.", "In USD."]:
        assert client_rule_problems(f"{client}\n\n{added}\n"), added


CLIENT_LIMITATIONS = [
    ["not a client's"],
    ["did not run on Snowflake, BigQuery or Databricks"],
    ["not a smaller bill"],
]


def test_client_limitations(client):
    assert limitation_problems(client, CLIENT_LIMITATIONS) == []
    items = re.findall(r"^- .*(?:\n  .*)*\n?", section_of(client, NOT_SHOWN), re.M)
    assert len(items) == 3
    for item in items:
        assert limitation_problems(client.replace(item, ""), CLIENT_LIMITATIONS), item
