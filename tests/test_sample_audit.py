"""Every number in docs/sample-audit.md is recomputed from the results file linked beside it."""

import copy
import re

import pytest
from test_readme import (
    BEFORE,
    ESTIMATE,
    FIXTURES,
    LINK,
    PARQUET,
    QUALITY,
    ROOT,
    SORTED,
    Figure,
    banned_words,
    bill_claims,
    check,
    emoji,
    headings,
    less,
    link_problems,
    load_source,
    section_of,
    unlisted,
    whole,
)

from sano.cost import same_answers

DOC = ROOT / "docs/sample-audit.md"
DEFINITIONS = "results/definitions/definitions.json"

NAMES = [f"F{n}" for n in range(1, 7)]
TITLES = [
    "F1 Trips outside the city are inside the averages",
    "F2 Lyft's trip time is not its clock",
    "F3 Two flags can mean a shared trip",
    "F4 Every question reads far more than it needs",
    "F5 Impossible rows reach the agent",
    "F6 Doubtful rows are not marked",
]
SEVERITIES = ["High", "High", "High", "Medium", "Low", "Low"]
STATUSES = ["Open", "Open", "Open", "Fixed here", "Fixed here", "Fixed here"]
ITEMS = ["Evidence:", "Why it matters:", "Fix:", "Status:"]
UNKNOWN = "Which of the two fields is wrong is not known"
FIRST = (
    "Not yet: the rows are almost clean, but some averages depend on a definition nobody has "
    "written down."
)


def percent(value: float) -> str:
    """One decimal; what would round to zero and is not zero is said to be under 0.1%."""
    text = f"{value:.1f}"
    return "less than 0.1%" if value != 0 and float(text) == 0 else f"{text}%"


def reading(data: dict, name: str) -> dict:
    return {r["id"]: r for r in data["readings"]}[name]


def two_decimals(value: float) -> str:
    return f"{value:.2f}"


def dollars(value: float) -> str:
    return f"{value:,.0f} dollars"


def movement(name: str, show=two_decimals, ending: str = ""):
    """Direction, value before and after, and percentage; `ending` is "s" for a singular."""

    def value(d: dict) -> str:
        r = reading(d, name)
        share = percent(r["change_pct"])
        if show(r["base"]) == show(r["other"]):
            return f"stay{ending} at {show(r['base'])} ({share})"
        word = "fall" if r["other"] < r["base"] else "rise"
        return f"{word}{ending} from {show(r['base'])} to {show(r['other'])} ({share})"

    return value


def value_of(name: str, key: str):
    return lambda d: whole(reading(d, name)[key])


def count(company: str, key: str):
    return lambda d: whole(d["counts"][company][key])


def changed_questions(data: dict) -> str:
    return str(len({r["question"] for r in data["readings"] if r["changed"]}))


def open_questions(data: dict) -> str:
    readings = data["readings"]
    return str(len({r["question"] for r in readings if r["changed"] and r["settled_by"] is None}))


def total(results: dict) -> str:
    return whole(results["totals"]["bytes_read"])


def reason(name: str):
    return lambda q: whole(q["by_reason"][name])


def questions(q: dict) -> str:
    return str(len(q["questions"]))


def anchored(q: dict) -> str:
    return str(sum(x["kind"] == "anchored" and x["raw"] == x["expected"] for x in q["questions"]))


def pay_changed(d: dict) -> str:
    return str(sum(reading(d, f"{c}_pay_by_dropoff_day")["changed"] for c in ("uber", "lyft")))


def tolerance(q: dict) -> str:
    return " or ".join(sorted({f"{x['tolerance_pct']:g}%" for x in q["questions"]}))


def field(key: str):
    return lambda q: whole(q[key])


def figures(section: str, source: tuple[str, ...], *entries) -> list[Figure]:
    return [Figure(section, fact, fragment, source, value) for fact, fragment, value in entries]


FIGURES = [
    *figures(
        "Summary",
        (QUALITY,),
        ("questions", "agent's {} questions", questions),
        ("answers changed", "{} of them changed beyond tolerance", field("questions_changed")),
    ),
    *figures(
        "Summary",
        (DEFINITIONS,),
        ("other reading", "{} change under another reading", changed_questions),
        ("open reading", "{} of those have a reading", open_questions),
    ),
    *figures(
        "What was audited",
        (QUALITY,),
        ("raw rows", "{} raw rows", field("rows_raw")),
        ("questions", "{} answerable questions", questions),
    ),
    *figures("What was audited", (BEFORE,), ("layout questions", "by the {} questions", questions)),
    *figures(
        "Findings",
        (DEFINITIONS,),
        ("uber outside", "Uber has {} such trips", count("uber", "outside_city")),
        ("lyft outside", "Lyft has {} such trips", count("lyft", "outside_city")),
        (
            "uber miles",
            "Without them, Uber's average miles {}",
            movement("uber_miles_in_city"),
        ),
        ("lyft miles", "and Lyft's average miles {}", movement("lyft_miles_in_city")),
        (
            "uber minutes",
            "Without them, Uber's average minutes {}",
            movement("uber_minutes_in_city"),
        ),
        ("lyft minutes", "and Lyft's average minutes {}", movement("lyft_minutes_in_city")),
        ("uber clock trips", "in {} Uber trips", count("uber", "clock_differs")),
        ("lyft clock trips", "and in {} Lyft trips", count("lyft", "clock_differs")),
        (
            "uber by clock",
            "By the clock, Uber's average minutes {}",
            movement("uber_minutes_by_clock"),
        ),
        ("lyft by clock", "and Lyft's average minutes {}", movement("lyft_minutes_by_clock")),
        ("uber matched", "Uber counts {} trips by the match flag", value_of("uber_shared", "base")),
        ("uber requested", "and {} by the request flag", value_of("uber_shared", "other")),
        (
            "lyft requested",
            "Lyft counts {} trips by the request flag",
            value_of("lyft_shared", "base"),
        ),
        ("lyft matched", "and {} by the match flag", value_of("lyft_shared", "other")),
        (
            "lyft not requested",
            "{} Lyft trips have the match flag",
            count("lyft", "matched_not_requested"),
        ),
    ),
    *figures("Findings", (BEFORE,), ("bytes before", "{} bytes before", total)),
    *figures("Findings", (SORTED,), ("bytes sorted", "{} bytes sorted", total)),
    *figures("Findings", (PARQUET,), ("bytes parquet", "{} bytes as Parquet", total)),
    *figures("Findings", (BEFORE, SORTED), ("less sorted", "{} less when sorted", less)),
    *figures("Findings", (BEFORE, PARQUET), ("less parquet", "{} less as Parquet", less)),
    *figures(
        "Findings",
        (QUALITY,),
        ("rows quarantined", "stop {} rows", field("rows_quarantined")),
        ("no positive time", "{} with no positive trip time", reason("non_positive_time")),
        ("drop-off first", "{} with a drop-off before", reason("dropoff_before_pickup")),
        ("answers changed", "changes {} of the agent's answers", field("questions_changed")),
        ("rows suspect", "{} doubtful rows", field("rows_suspect")),
        (
            "strict changed",
            "changes {} answers beyond tolerance",
            field("questions_strict_changed"),
        ),
    ),
    *figures(
        "What was sound",
        (QUALITY,),
        ("unknown zones", "{} trips name a zone", reason("unknown_zone")),
        ("repeated rows", "{} rows are repeated", reason("duplicate_row")),
        ("missing values", "{} rows miss a required value", reason("missing_required")),
        ("outside month", "{} pickups fall outside", reason("pickup_outside_month")),
        ("anchored", "{} anchored questions equal", anchored),
    ),
    *figures(
        "What was sound",
        (DEFINITIONS,),
        ("pay changed", "{} pay answers change beyond", pay_changed),
        ("uber pay", "Uber's pay {}", movement("uber_pay_by_dropoff_day", dollars, "s")),
        ("lyft pay", "and Lyft's pay {}", movement("lyft_pay_by_dropoff_day", dollars, "s")),
    ),
    *figures(
        "What this audit does not cover",
        (QUALITY,),
        ("tolerance", "The {} tolerance", tolerance),
    ),
]
# The numbers the document has to state, by section: one entry of FIGURES each.
REQUIRED = {
    "Summary": ["questions", "answers changed", "other reading", "open reading"],
    "What was audited": ["raw rows", "questions", "layout questions"],
    "Findings": [
        # F1
        "uber outside",
        "lyft outside",
        "uber miles",
        "lyft miles",
        "uber minutes",
        "lyft minutes",
        # F2
        "uber clock trips",
        "lyft clock trips",
        "uber by clock",
        "lyft by clock",
        # F3
        "uber matched",
        "uber requested",
        "lyft requested",
        "lyft matched",
        "lyft not requested",
        # F4
        "bytes before",
        "bytes sorted",
        "bytes parquet",
        "less sorted",
        "less parquet",
        # F5
        "rows quarantined",
        "no positive time",
        "drop-off first",
        "answers changed",
        # F6
        "rows suspect",
        "strict changed",
    ],
    "What was sound": [
        "unknown zones",
        "repeated rows",
        "missing values",
        "outside month",
        "anchored",
        "pay changed",
        "uber pay",
        "lyft pay",
    ],
    "What this audit does not cover": ["tolerance"],
}
PHRASES = ["July 2026", UNKNOWN, TITLES[2], *NAMES]  # F3's title says "Two flags"
MARKERS = {"What to do first": re.compile(r"[123]\. ")}


def problems(doc: str, sources: dict) -> list[str]:
    return check(doc, sources, FIGURES, PHRASES, base="docs", markers=MARKERS)


@pytest.fixture(scope="module")
def sources() -> dict:
    paths = {path for figure in FIGURES for path in figure.sources}
    return {path: load_source(path) for path in sorted(paths)}


@pytest.fixture(scope="module")
def doc() -> str:
    return DOC.read_text()


def flat(text: str) -> str:
    return " ".join(text.split())


def list_items(section: str, marker: str = r"- ") -> list[str]:
    """Each item of a list with its continuation lines, as written."""
    return re.findall(rf"^{marker}.*\n?(?:  .*\n?)*", section, re.M)


def within(doc: str, name: str, old: str, new: str) -> str:
    """The document with `old` replaced in one section, after asserting it is there."""
    section = section_of(doc, name)
    assert old in section, old
    return doc.replace(section, section.replace(old, new, 1))


# Criterion 1


def test_title_and_sections(doc):
    assert headings(doc) == [
        "# Sample audit: can an AI agent trust this warehouse?",
        "## Summary",
        "## What was audited",
        "## Findings",
        *(f"### {title}" for title in TITLES),
        "## What was sound",
        "## What to do first",
        "## What this audit does not cover",
    ]


# Criterion 2

SUMMARY_PHRASES = ["sample", "public data", "not a client"]


def summary_problems(doc: str) -> list[str]:
    section = flat(section_of(doc, "Summary"))
    found = [] if section.startswith(FIRST) else ["the first sentence"]
    return found + [p for p in SUMMARY_PHRASES if p not in section]


def test_summary(doc):
    assert summary_problems(doc) == []
    for phrase in SUMMARY_PHRASES:
        assert summary_problems(within(doc, "Summary", phrase, "")) == [phrase]
    assert summary_problems(within(doc, "Summary", FIRST, "")) == ["the first sentence"]
    assert summary_problems(within(doc, "Summary", FIRST, f"Yes. {FIRST}")) == [
        "the first sentence"
    ]


# Criterion 3

AUDITED = [
    "July 2026",
    "raw rows",
    "safe-data-agent",
    "sister project",
    "before it was sorted",
    "](../baseline/safe-data-agent/PROVENANCE.md)",
    "](../results/cost/before.json)",
]
RULE = [
    ("High", "beyond its own tolerance"),
    ("Medium", "lower in at least one other layout"),
    ("Low", "neither"),
]


def audited_problems(doc: str) -> list[str]:
    section = section_of(doc, "What was audited")
    found = [part for part in AUDITED if part not in flat(section)]
    items = [flat(item) for item in list_items(section)]
    if len(items) != len(RULE):
        return [*found, f"{len(items)} severity items"]
    for item, (name, words) in zip(items, RULE, strict=True):
        if not item.startswith(f"- `{name}`"):
            found.append(f"no item for {name}")
        if words not in item:
            found.append(words)
    return found


def test_what_was_audited(doc):
    assert audited_problems(doc) == []
    section = section_of(doc, "What was audited")
    for part in [*AUDITED, *(words for _, words in RULE)]:
        assert part in section, part
        altered = doc.replace(section, section.replace(part, ""))
        assert part in audited_problems(altered), part
    for name, _ in RULE:
        altered = within(doc, "What was audited", f"`{name}`", "")
        assert audited_problems(altered) == [f"no item for {name}"]


# Criterion 4


def table_rows(doc: str) -> list[list[str]]:
    lines = section_of(doc, "Findings").split("\n### ")[0].strip().splitlines()
    return [[c.strip() for c in line.strip("|").split("|")] for line in lines]


def parts(doc: str) -> dict[str, str]:
    chunks = re.split(r"^### ", section_of(doc, "Findings"), flags=re.M)[1:]
    return {chunk.split(" ", 1)[0]: chunk for chunk in chunks}


def part_items(part: str) -> dict[str, str]:
    """The text after each item's name; a name that is not expected is kept whole."""
    found = {}
    for item in list_items(part):
        text = flat(item).removeprefix("- ")
        name = next((n for n in ITEMS if text.startswith(n)), text)
        found[name] = text.removeprefix(name).strip()
    return found


def finding_problems(doc: str) -> list[str]:
    found = []
    rows = table_rows(doc)
    if rows[:1] != [["Finding", "Severity", "Status", "Source"]]:
        found.append("table header")
    given = [(row[0], row[2]) for row in rows[2:]]
    if given != list(zip(TITLES, STATUSES, strict=True)):
        found.append(f"table findings or status: {given}")
    sections = parts(doc)
    if list(sections) != NAMES:
        return [*found, f"parts: {list(sections)}"]
    for name, status in zip(NAMES, STATUSES, strict=True):
        part = sections[name]
        items = part_items(part)
        if list(items) != ITEMS or len(list_items(part)) != len(ITEMS) or not all(items.values()):
            found.append(f"{name}: items {list(items)}")
        if items.get("Status:") != status:
            found.append(f"{name}: status")
        if name in ("F1", "F2", "F3"):
            for sentence in ("The data's owner chooses", "the column's description"):
                if sentence not in items.get("Fix:", ""):
                    found.append(f"{name}: {sentence}")
            if "no reading is called the right one" not in flat(part).lower():
                found.append(f"{name}: no reading is called the right one")
        for owner, sentence in (
            ("F2", UNKNOWN),
            ("F3", "The agent's own questions say which flag they mean"),
        ):
            if name == owner and sentence not in flat(part):
                found.append(f"{name}: {sentence}")
    return found


def in_part(doc: str, name: str, pattern: str, new: str) -> str:
    """The document with one match of `pattern` replaced in one finding's part."""
    part = parts(doc)[name]
    altered, number = re.subn(pattern, new, part, count=1)
    assert number == 1, pattern
    return doc.replace(part, altered)


def words(sentence: str) -> str:
    """A pattern for the sentence however its lines are wrapped."""
    return r"\s+".join(map(re.escape, sentence.split()))


def test_findings_table_and_parts(doc):
    assert finding_problems(doc) == []
    row = f"| {TITLES[0]} | High | Open |"
    assert row in doc
    assert finding_problems(doc.replace(row, f"| {TITLES[0]} | High | Fixed here |"))
    assert "F1: status" in finding_problems(
        in_part(doc, "F1", "Status: Open", "Status: Fixed here")
    )
    swapped = f"| {TITLES[1]} |"
    assert swapped in doc
    assert finding_problems(doc.replace(swapped, f"| {TITLES[2]} |"))
    for name in ("Why it matters:", "Fix:"):
        altered = in_part(doc, "F1", rf"(?m)^- {name}.*\n(?:  .*\n)*", "")
        assert any(p.startswith("F1: items") for p in finding_problems(altered)), name
    altered = in_part(
        doc,
        "F1",
        r"(?ms)^(- Why it matters:.*?)^(- Fix:.*?)^(?=- Status:)",
        r"\2\1",
    )
    assert any(p.startswith("F1: items") for p in finding_problems(altered))


@pytest.mark.parametrize(
    ("name", "sentence"),
    [
        *((n, "The data's owner chooses") for n in ("F1", "F2", "F3")),
        *((n, "the column's description") for n in ("F1", "F2", "F3")),
        *((n, "no reading is called the right one") for n in ("F1", "F2", "F3")),
        ("F2", UNKNOWN),
        ("F3", "The agent's own questions say which flag they mean"),
    ],
)
def test_reports_a_missing_sentence(doc, name, sentence):
    altered = in_part(doc, name, words(sentence), "")
    assert f"{name}: {sentence}" in finding_problems(altered)


def test_outside_city_leaves_newark_in(doc):
    """`outside_city` does not count every trip that leaves the city, and F1 says so."""
    evidence = part_items(parts(doc)["F1"])["Evidence:"]
    assert "trips to or from it are counted as in the city here" in evidence
    assert "Newark Airport" in evidence
    assert "definitions.md" in LINK.findall(evidence)


# Criterion 5

FINDING_READINGS = {
    "F1": [f"{c}_{m}_in_city" for c in ("uber", "lyft") for m in ("miles", "minutes")],
    "F2": ["uber_minutes_by_clock", "lyft_minutes_by_clock"],
    "F3": ["uber_shared", "lyft_shared"],
}


def severities(sources: dict) -> list[str]:
    definitions, before = sources[DEFINITIONS], sources[BEFORE]
    changed = [
        any(reading(definitions, i)["changed"] for i in FINDING_READINGS[name])
        for name in ("F1", "F2", "F3")
    ]
    lower = any(
        not same_answers(before, layout)
        and layout["totals"]["bytes_read"] < before["totals"]["bytes_read"]
        for layout in (sources[SORTED], sources[PARQUET])
    )
    return [
        *("High" if c else "Low" for c in changed),
        "Medium" if lower else "Low",
        "High" if sources[QUALITY]["questions_changed"] else "Low",
        "High" if sources[QUALITY]["questions_strict_changed"] else "Low",
    ]


def severity_problems(doc: str, sources: dict) -> list[str]:
    computed = severities(sources)
    table = [row[1] for row in table_rows(doc)[2:]]
    found = [] if table == computed else [f"table: {table}, computed: {computed}"]
    for name, severity in zip(NAMES, computed, strict=True):
        given = re.findall(r"^Severity: `(\w+)`\.$", parts(doc)[name], re.M)
        if given != [severity]:
            found.append(f"{name}: {given}, computed {severity}")
    return found


def test_severities_follow_the_rule(doc, sources):
    assert severities(sources) == SEVERITIES
    assert severity_problems(doc, sources) == []
    row = f"| {TITLES[3]} | Medium |"
    assert row in doc
    assert severity_problems(doc.replace(row, f"| {TITLES[3]} | High |"), sources)
    altered = in_part(doc, "F5", "Severity: `Low`", "Severity: `High`")
    assert severity_problems(altered, sources) == ["F5: ['High'], computed Low"]


def test_severities_move_with_the_sources(sources):
    altered = copy.deepcopy(sources)
    altered[QUALITY]["questions_changed"] = 1
    assert severities(altered)[4] == "High"
    altered = copy.deepcopy(sources)
    for name in FINDING_READINGS["F1"]:
        reading(altered[DEFINITIONS], name)["changed"] = False
    assert severities(altered)[0] == "Low"


def test_bytes_severity_uses_the_totals(sources):
    before = sources[BEFORE]["totals"]["bytes_read"]
    for equal, expected in [
        ((SORTED, PARQUET), "Low"),
        ((SORTED,), "Medium"),
        ((PARQUET,), "Medium"),
    ]:
        altered = copy.deepcopy(sources)
        for path in equal:
            assert altered[path]["totals"]["bytes_read"] < before
            altered[path]["totals"]["bytes_read"] = before
        assert severities(altered)[3] == expected, equal
    altered = copy.deepcopy(sources)
    for path in (SORTED, PARQUET):
        for question in altered[path]["questions"]:
            question["bytes_read"] = 10**12
    assert severities(altered)[3] == "Medium"


def test_bytes_severity_ignores_a_layout_with_other_answers(sources):
    altered = copy.deepcopy(sources)
    for path in (SORTED, PARQUET):
        altered[path]["questions"][0]["value"] = -1
    assert severities(altered)[3] == "Low"


# Criterion 6


def test_what_was_sound(doc, sources):
    section = flat(section_of(doc, "What was sound"))
    mine = [f for f in FIGURES if f.section == "What was sound"]
    assert len(mine) == 8
    for figure in mine:
        text = figure.fragment.replace("{}", figure.value(*(sources[p] for p in figure.sources)))
        assert text in section, figure.fact
    assert [p for p in problems(doc, sources) if "What was sound" in p] == []
    altered = copy.deepcopy(sources)
    altered[DEFINITIONS]["readings"][-1]["changed"] = True
    assert "missing in What was sound: 1 pay answers change beyond" in problems(doc, altered)


# Criterion 7

STEPS = [
    (["F1", "F2", "F3"], ["definitions"]),
    (["F4"], ["in order", "Parquet"]),
    (["F5", "F6"], ["each load"]),
]
PRICED = r"day's work|\bdays\b|\bhours\b|\bweeks\b|\bprice|\bcost of\b"


def step_problems(doc: str) -> list[str]:
    section = section_of(doc, "What to do first")
    items = [flat(item) for item in list_items(section, r"\d\. ")]
    found = re.findall(PRICED, section, re.IGNORECASE)
    if [item[:3] for item in items] != ["1. ", "2. ", "3. "]:
        return [*found, f"items: {items}"]
    for number, (item, (names, phrases)) in enumerate(zip(items, STEPS, strict=True), 1):
        if re.findall(r"\bF\d+\b", item) != names:
            found.append(f"item {number}: findings")
        found += [f"item {number}: {p}" for p in phrases if p not in item]
    return found


def test_what_to_do_first(doc):
    assert step_problems(doc) == []
    section = section_of(doc, "What to do first")
    items = list_items(section, r"\d\. ")
    assert len(items) == 3
    for item in items:
        assert step_problems(doc.replace(item, "")), item
    first, second = (items[0][3:], items[1][3:])
    swapped = section.replace(items[0], f"1. {second}").replace(items[1], f"2. {first}")
    assert "item 1: findings" in step_problems(doc.replace(section, swapped))
    moved = within(doc, "What to do first", " (F4)", "")
    moved = within(moved, "What to do first", "(F1, F2, F3)", "(F1, F2, F3, F4)")
    assert "item 1: findings" in step_problems(moved)
    added = within(doc, "What to do first", "(F4).", "(F4). It takes 3 days.")
    assert step_problems(added) == ["days"]


# Criterion 8

LIMITS = [
    "One month",
    "access",
    "Nothing ran on Snowflake, BigQuery or Databricks",
    "was not run again",
    "tolerance",
]


def limit_problems(doc: str) -> list[str]:
    items = [flat(i) for i in list_items(section_of(doc, "What this audit does not cover"))]
    found = [] if len(items) == len(LIMITS) else [f"{len(items)} items, not five"]
    for number, phrase in enumerate(LIMITS):
        if number >= len(items) or phrase not in items[number]:
            found.append(f"item {number + 1} lacks: {phrase}")
    return found


def test_what_is_not_covered(doc):
    assert limit_problems(doc) == []
    items = list_items(section_of(doc, "What this audit does not cover"))
    assert len(items) == 5
    for item in items:
        assert limit_problems(doc.replace(item, "")), item
    section = section_of(doc, "What this audit does not cover")
    for number, phrase in enumerate(LIMITS, 1):
        assert phrase in section, phrase
        altered = doc.replace(section, section.replace(phrase, ""))
        assert limit_problems(altered) == [f"item {number} lacks: {phrase}"]


# Criteria 9 and 10


def test_every_number_has_its_source(doc, sources):
    assert FIGURES
    assert problems(doc, sources) == []


def test_every_required_fact_has_its_figure():
    assert unlisted(FIGURES, REQUIRED) == []
    for index in range(len(FIGURES)):
        rest = FIGURES[:index] + FIGURES[index + 1 :]
        assert unlisted(rest, REQUIRED), FIGURES[index].fact


@pytest.mark.parametrize(
    ("value", "text"),
    [(0.0, "0.0%"), (0.0002, "less than 0.1%"), (0.049, "less than 0.1%"), (0.06, "0.1%")],
)
def test_percentages(value, text):
    assert percent(value) == text


@pytest.mark.parametrize(
    "sentence", ["It is 40 times faster.", "F1 is 40 times.", "F10 is here.", "4. A step."]
)
def test_reports_an_added_number(doc, sources, sentence):
    added = within(doc, "Findings", "\n### F1", f"\n{sentence}\n\n### F1")
    assert sentence in added
    assert problems(added, sources) == [f"number without a source in: {sentence}"]


def test_reports_a_changed_digit(doc, sources):
    altered = within(doc, "Findings", "693,826", "693,827")
    assert any("Uber has 693,826 such trips" in p for p in problems(altered, sources))
    assert any(p.startswith("number without a source") for p in problems(altered, sources))


def test_reports_a_changed_source(doc, sources):
    altered = copy.deepcopy(sources)
    altered[DEFINITIONS]["counts"]["uber"]["outside_city"] += 1
    assert "missing in Findings: Uber has 693,827 such trips" in problems(doc, altered)


MILES = "missing in Findings: Without them, Uber's average miles "


def altered_reading(sources: dict, name: str, **values) -> dict:
    altered = copy.deepcopy(sources)
    reading(altered[DEFINITIONS], name).update(values)
    return altered


def test_reports_swapped_values_by_their_direction(doc, sources):
    r = reading(sources[DEFINITIONS], "uber_miles_in_city")
    assert (two_decimals(r["base"]), two_decimals(r["other"])) == ("5.03", "4.46")
    assert problems(doc, sources) == []
    altered = altered_reading(sources, "uber_miles_in_city", base=r["other"], other=r["base"])
    assert f"{MILES}rise from 4.46 to 5.03 (11.4%)" in problems(doc, altered)


@pytest.mark.parametrize(
    ("key", "value", "text"),
    [
        ("base", 5.5, "fall from 5.50 to 4.46 (11.4%)"),
        ("other", 4.0, "fall from 5.03 to 4.00 (11.4%)"),
    ],
)
def test_reports_a_changed_value(doc, sources, key, value, text):
    r = reading(sources[DEFINITIONS], "uber_miles_in_city")
    assert (two_decimals(r["base"]), two_decimals(r["other"])) == ("5.03", "4.46")
    assert problems(doc, sources) == []
    altered = altered_reading(sources, "uber_miles_in_city", **{key: value})
    assert MILES + text in problems(doc, altered)


@pytest.mark.parametrize(
    ("name", "section", "base", "other"),
    [
        ("uber_miles_in_city", "Findings", "5.03", "4.46"),
        ("uber_minutes_in_city", "Findings", "19.76", "18.86"),
        ("lyft_miles_in_city", "Findings", "4.74", "4.10"),
        ("lyft_minutes_in_city", "Findings", "18.79", "17.77"),
        ("uber_minutes_by_clock", "Findings", "19.76", "19.76"),
        ("lyft_minutes_by_clock", "Findings", "18.79", "18.44"),
        ("uber_pay_by_dropoff_day", "What was sound", "11,198,393 dollars", "11,141,948 dollars"),
        ("lyft_pay_by_dropoff_day", "What was sound", "3,346,701 dollars", "3,321,259 dollars"),
    ],
)
@pytest.mark.parametrize("key", ["base", "other"])
def test_every_change_states_both_values(doc, sources, name, section, base, other, key):
    r = reading(sources[DEFINITIONS], name)
    show = dollars if section == "What was sound" else two_decimals
    assert (show(r["base"]), show(r["other"])) == (base, other)
    assert problems(doc, sources) == []
    altered = altered_reading(sources, name, **{key: r[key] + 1})
    assert any(p.startswith(f"missing in {section}: ") for p in problems(doc, altered))


def test_equal_values_stay(doc, sources):
    r = reading(sources[DEFINITIONS], "uber_minutes_by_clock")
    assert r["base"] != r["other"]
    assert two_decimals(r["base"]) == two_decimals(r["other"]) == "19.76"
    assert "Uber's average minutes stay at 19.76 (less than 0.1%)" in flat(doc)
    altered = altered_reading(sources, "uber_minutes_by_clock", other=r["base"] + 1)
    expected = "By the clock, Uber's average minutes rise from 19.76 to 20.76 (less than 0.1%)"
    assert f"missing in Findings: {expected}" in problems(doc, altered)


def test_pay_equal_in_whole_dollars_stays(doc, sources):
    r = reading(sources[DEFINITIONS], "uber_pay_by_dropoff_day")
    assert (dollars(r["base"]), dollars(r["other"])) == ("11,198,393 dollars", "11,141,948 dollars")
    assert problems(doc, sources) == []
    base, other = 11198393.2, 11198392.8
    assert two_decimals(base) != two_decimals(other)
    altered = altered_reading(sources, "uber_pay_by_dropoff_day", base=base, other=other)
    expected = "Uber's pay stays at 11,198,393 dollars (0.5%)"
    assert f"missing in What was sound: {expected}" in problems(doc, altered)


def test_reports_a_missing_key(doc, sources):
    altered = copy.deepcopy(sources)
    del altered[QUALITY]["rows_suspect"]
    assert f"rows suspect: missing key 'rows_suspect' in {QUALITY}" in problems(doc, altered)


@pytest.mark.parametrize(
    "link", ["](../results/definitions/definitions.json)", "](../results/cost/sorted.json)"]
)
def test_reports_a_removed_link(doc, sources, link):
    altered = in_part(doc, "F1" if "definitions" in link else "F4", re.escape(link), "]")
    path = link[len("](../") : -1]
    assert any(p.startswith(f"{path} is not linked") for p in problems(altered, sources))


# Criterion 11


def money(doc: str) -> list[str]:
    return re.findall(r"\$|USD", doc)


def allowed_links() -> set[str]:
    """Those the README's link test allows."""
    files = load_source(FIXTURES)["files"]
    allowed = {load_source(ESTIMATE)["price"]["url"]}
    return allowed | {f[key] for f in files for key in ("source_url", "license_url")}


def test_document_rules(doc):
    allowed = allowed_links()
    assert LINK.findall(doc)
    assert emoji(doc) == banned_words(doc) == bill_claims(doc) == money(doc) == []
    assert link_problems(doc, allowed, "docs") == []
    for rule, added in [
        (emoji, "Done ✅."),
        (banned_words, "A shared ride."),
        (bill_claims, "The bill is lower."),
        (money, "It is $ only."),
        (money, "Paid in USD."),
    ]:
        assert rule(f"{doc}\n\n{added}\n"), added
    for added in [
        "[x](results/quality/quality.json)",
        "[x](../docs/nothing.md)",
        "See https://example.com/x now.",
    ]:
        assert link_problems(f"{doc}\n\n{added}\n", allowed, "docs"), added


# Criterion 12


def test_readme_links_the_audit():
    assert "docs/sample-audit.md" in LINK.findall((ROOT / "README.md").read_text())
    section = section_of((ROOT / "docs/results.md").read_text(), "Results")
    after = flat(section.rsplit("|", 1)[1])
    assert "](sample-audit.md)" in after
    assert "sample audit of this warehouse as first loaded" in after
    assert not re.search(r"\d", after)
