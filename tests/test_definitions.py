"""How far an answer moves with its definition: the measure, command, results and document."""

import copy
import json
import math
import re
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest
import yaml

from sano import dbt, definitions, pg, tlc
from sano.quality import change

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
SLICE = FIXTURES / tlc.SLICE_NAME
ZONES = FIXTURES / tlc.ZONES_NAME
MANIFEST = FIXTURES / tlc.MANIFEST_NAME
RESULTS = ROOT / "results" / "definitions" / "definitions.json"
QUALITY = ROOT / "results" / "quality" / "quality.json"
DOC = ROOT / "docs" / "definitions.md"
DICTIONARY = ROOT / "baseline" / "safe-data-agent" / "docs" / "data.md"
ASKED = {
    q["id"]: q
    for q in yaml.safe_load(
        (ROOT / "baseline" / "safe-data-agent" / "evals" / "questions.yaml").read_text()
    )
}

LICENCES = {"uber": "HV0003", "lyft": "HV0005"}
IDS = [
    f"{company}_{name}"
    for name in (
        "shared",
        "miles_in_city",
        "minutes_in_city",
        "minutes_by_clock",
        "pay_by_dropoff_day",
    )
    for company in ("uber", "lyft")
]
SUFFIXES = {
    "shared": "shared_trips",
    "miles_in_city": "avg_trip_miles",
    "minutes_in_city": "avg_trip_minutes",
    "minutes_by_clock": "avg_trip_minutes",
    "pay_by_dropoff_day": "driver_pay_july_15",
}
KEYS = {
    "id",
    "question",
    "tolerance_pct",
    "base_sql",
    "base",
    "other_sql",
    "other",
    "change_pct",
    "changed",
    "settled_by",
}
SETTLED = {
    "uber_shared": "matched with another passenger",
    "lyft_shared": "requested a shared ride",
    "uber_pay_by_dropoff_day": "picked up on 15 July",
    "lyft_pay_by_dropoff_day": "picked up on 15 July",
}
JULY_15 = date(2026, 7, 15)


# The slice's rows, and the same measures computed from them in Python.


def slice_table() -> pa.Table:
    return pq.read_table(SLICE)


def outside_ids() -> set[int]:
    zones = pacsv.read_csv(ZONES).to_pylist()
    return {
        z["LocationID"] for z in zones if z["Borough"] == "Unknown" or z["Zone"] == "Outside of NYC"
    }


def is_outside(row: dict) -> bool:
    ids = outside_ids()
    return row["PULocationID"] in ids or row["DOLocationID"] in ids


def clock_seconds(row: dict) -> float:
    return (row["dropoff_datetime"] - row["pickup_datetime"]).total_seconds()


def mean(values: list) -> float | None:
    return math.fsum(values) / len(values) if values else None


def expected(rows: list[dict]) -> tuple[dict, dict]:
    """Each reading's `other` and each company's counts."""
    others, counts = {}, {}
    for company, licence in LICENCES.items():
        mine = [r for r in rows if r["hvfhs_license_num"] == licence]
        city = [r for r in mine if not is_outside(r)]
        flag = "shared_request_flag" if company == "uber" else "shared_match_flag"
        pay = [r["driver_pay"] for r in mine if r["dropoff_datetime"].date() == JULY_15]
        others[f"{company}_shared"] = sum(r[flag] == "Y" for r in mine)
        others[f"{company}_miles_in_city"] = mean([r["trip_miles"] for r in city])
        others[f"{company}_minutes_in_city"] = mean([r["trip_time"] / 60 for r in city])
        others[f"{company}_minutes_by_clock"] = mean([clock_seconds(r) / 60 for r in mine])
        others[f"{company}_pay_by_dropoff_day"] = math.fsum(pay) if pay else None
        counts[company] = {
            "trips": len(mine),
            "outside_city": sum(is_outside(r) for r in mine),
            "matched_not_requested": sum(
                r["shared_match_flag"] == "Y" and r["shared_request_flag"] != "Y" for r in mine
            ),
            "clock_differs": sum(abs(r["trip_time"] - clock_seconds(r)) > 60 for r in mine),
        }
    return others, counts


def same(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=1e-9)


def measured(path: Path) -> dict:
    con = definitions.connect(path, ZONES)
    try:
        return definitions.measure(con)
    finally:
        con.close()


def by_id(results: dict) -> dict:
    return {r["id"]: r for r in results["readings"]}


def check_against_python(results: dict, rows: list[dict]) -> None:
    others, counts = expected(rows)
    found = by_id(results)
    assert list(found) == IDS
    for name in IDS:
        assert same(found[name]["other"], others[name]), name
    assert results["counts"] == counts
    assert results["rows_raw"] == len(rows)


@pytest.fixture(scope="module")
def on_slice() -> dict:
    return measured(SLICE)


# A copy of the slice with one real row altered.


def position(licence: str, where=lambda row: True) -> int:
    """The first row of the licence, inside the city, that satisfies `where`."""
    for i, row in enumerate(slice_table().to_pylist()):
        if row["hvfhs_license_num"] == licence and not is_outside(row) and where(row):
            return i
    raise AssertionError("no such row in the slice")


def altered(tmp_path: Path, at: int, values: dict) -> tuple[dict, list[dict]]:
    """The measure and the rows of the slice with `values` set in row `at`."""
    table = slice_table()
    rows = table.to_pylist()
    rows[at] = {**rows[at], **values}
    path = tmp_path / "altered.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
    assert pq.read_table(path).slice(at, 1).to_pylist() == [rows[at]]
    results = measured(path)
    check_against_python(results, rows)
    return results, rows


def row_at(at: int) -> dict:
    return slice_table().slice(at, 1).to_pylist()[0]


def test_readings_follow_the_card(on_slice):
    assert set(on_slice) == {"rows_raw", "readings", "counts"}
    assert [r["id"] for r in on_slice["readings"]] == IDS
    for reading in on_slice["readings"]:
        company, name = reading["id"].split("_", 1)
        question = ASKED[f"{company}_{SUFFIXES[name]}"]
        assert set(reading) == KEYS
        assert reading["question"] == question["id"]
        assert reading["base_sql"] == question["sql"]
        assert reading["tolerance_pct"] == question["tolerance_pct"]
        assert (reading["change_pct"], reading["changed"]) == change(
            reading["base"], reading["other"], reading["tolerance_pct"]
        )


def unfounded(readings: list[dict]) -> list[str]:
    """The ids whose `settled_by` words are not in their question."""
    return [
        r["id"]
        for r in readings
        if r["settled_by"] is not None
        and r["settled_by"] not in " ".join(ASKED[r["question"]]["question"].split())
    ]


def test_settled_by_is_words_of_the_question(on_slice):
    readings = on_slice["readings"]
    assert {r["id"]: r["settled_by"] for r in readings if r["settled_by"] is not None} == SETTLED
    assert [r["id"] for r in readings if r["settled_by"] is None] == [
        name for name in IDS if name not in SETTLED
    ]
    assert unfounded(readings) == []
    wrong = copy.deepcopy(readings)
    wrong[0]["settled_by"] = "requested a shared ride"
    assert unfounded(wrong) == ["uber_shared"]


def test_slice_others_and_counts_equal_python(on_slice):
    rows = slice_table().to_pylist()
    _, counts = expected(rows)
    assert (counts["uber"]["outside_city"], counts["lyft"]["outside_city"]) == (25, 18)
    uber = [r for r in rows if r["hvfhs_license_num"] == "HV0003"]
    assert sum(r["shared_request_flag"] == "Y" for r in uber) == 25
    assert sum(r["shared_match_flag"] == "Y" for r in uber) == 17
    lyft = [r for r in rows if r["hvfhs_license_num"] == "HV0005"]
    assert not any("Y" in (r["shared_request_flag"], r["shared_match_flag"]) for r in lyft)
    assert not any(
        JULY_15 in (r["pickup_datetime"].date(), r["dropoff_datetime"].date()) for r in rows
    )
    assert [counts[c]["matched_not_requested"] for c in counts] == [0, 0]
    # The slice does hold such rows: 20 of Uber's 21 are `trip_time = 0` rows.
    assert [counts[c]["clock_differs"] for c in counts] == [21, 48]
    check_against_python(on_slice, rows)
    for name in ("uber_pay_by_dropoff_day", "lyft_pay_by_dropoff_day"):
        reading = by_id(on_slice)[name]
        assert (reading["base"], reading["other"]) == (None, None)
        assert (reading["change_pct"], reading["changed"]) == (None, False)


@pytest.mark.parametrize(("moved", "counted"), [(60, 0), (-60, 0), (61, 1), (-61, 1)])
def test_clock_differs_beyond_sixty_seconds(tmp_path, moved, counted):
    at = position("HV0003", lambda r: clock_seconds(r) == r["trip_time"])
    row = row_at(at)
    assert clock_seconds(row) == row["trip_time"]
    dropoff = row["dropoff_datetime"] + timedelta(seconds=moved)
    results, rows = altered(tmp_path, at, {"dropoff_datetime": dropoff})
    assert clock_seconds(rows[at]) - rows[at]["trip_time"] == moved
    # The slice's own 21, plus the altered row when it is beyond 60 seconds.
    assert results["counts"]["uber"]["clock_differs"] == 21 + counted


@pytest.mark.parametrize("request_flag", ["N", None])
def test_matched_not_requested(tmp_path, request_flag):
    at = position(
        "HV0003",
        lambda r: r["shared_match_flag"] == "N" and r["shared_request_flag"] == "N",
    )
    assert (row_at(at)["shared_match_flag"], row_at(at)["shared_request_flag"]) == ("N", "N")
    values = {"shared_match_flag": "Y", "shared_request_flag": request_flag}
    results, rows = altered(tmp_path, at, values)
    assert (rows[at]["shared_match_flag"], rows[at]["shared_request_flag"]) == ("Y", request_flag)
    assert results["counts"]["uber"]["matched_not_requested"] == 1


def test_a_lyft_match_flag(tmp_path):
    at = position("HV0005")
    assert row_at(at)["shared_match_flag"] == "N"
    results, rows = altered(tmp_path, at, {"shared_match_flag": "Y"})
    assert rows[at]["shared_match_flag"] == "Y"
    assert by_id(results)["lyft_shared"]["other"] == 1
    assert by_id(results)["lyft_shared"]["base"] == 0
    assert results["counts"]["lyft"]["matched_not_requested"] == 1


def test_only_the_dropoff_day_reading_counts_an_overnight_trip(tmp_path):
    at = position("HV0003")
    before = row_at(at)
    assert JULY_15 not in (before["pickup_datetime"].date(), before["dropoff_datetime"].date())
    values = {
        "pickup_datetime": datetime(2026, 7, 14, 23, 50),
        "dropoff_datetime": datetime(2026, 7, 15, 0, 10),
    }
    results, rows = altered(tmp_path, at, values)
    assert rows[at]["dropoff_datetime"] == values["dropoff_datetime"]
    reading = by_id(results)["uber_pay_by_dropoff_day"]
    assert reading["base"] is None
    assert math.isclose(reading["other"], before["driver_pay"], rel_tol=1e-9)


@pytest.mark.parametrize("column", ["PULocationID", "DOLocationID"])
@pytest.mark.parametrize("zone", [264, 265])
def test_a_zone_outside_the_city(tmp_path, on_slice, column, zone):
    at = position("HV0003")
    assert row_at(at)[column] not in (264, 265)
    results, rows = altered(tmp_path, at, {column: zone})
    assert rows[at][column] == zone
    assert results["counts"]["uber"]["outside_city"] == 26
    for name in ("uber_miles_in_city", "uber_minutes_in_city"):
        assert by_id(results)[name]["other"] != by_id(on_slice)[name]["other"]


def test_a_trip_with_both_ends_outside_counts_once(tmp_path):
    at = position("HV0003")
    assert not is_outside(row_at(at))
    results, rows = altered(tmp_path, at, {"PULocationID": 264, "DOLocationID": 265})
    assert (rows[at]["PULocationID"], rows[at]["DOLocationID"]) == (264, 265)
    assert results["counts"]["uber"]["outside_city"] == 26


# The command.


def command(trips: Path, zones: Path, out: Path) -> subprocess.CompletedProcess:
    args = ["--trips", trips, "--zones", zones, "--manifest", MANIFEST, "--out", out]
    return subprocess.run(
        [sys.executable, "-m", "sano.definitions", *map(str, args)],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )


def test_command_writes_the_results(tmp_path, on_slice):
    out = tmp_path / "out" / "definitions.json"
    before = date.today().isoformat()
    done = command(SLICE, ZONES, out)
    assert done.returncode == 0, done.stderr
    results = json.loads(out.read_text())
    assert set(results) == {"measured_at", "source", "rows_raw", "readings", "counts"}
    assert before <= results["measured_at"] <= date.today().isoformat()
    assert results["source"] == {
        key: {"file": path.name, "sha256": tlc.sha256_file(path)}
        for key, path in (("trips", SLICE), ("zones", ZONES))
    }
    assert results["counts"] == on_slice["counts"]
    assert [r["id"] for r in results["readings"]] == IDS


@pytest.mark.parametrize("fault", ["altered", "missing"])
@pytest.mark.parametrize("which", ["trips", "zones"])
def test_command_refuses_a_file(tmp_path, which, fault):
    paths = {"trips": SLICE, "zones": ZONES}
    bad = tmp_path / paths[which].name
    if fault == "altered":
        bad.write_bytes(paths[which].read_bytes() + b"\n")
    paths[which] = bad
    out = tmp_path / "definitions.json"
    for earlier in (None, b"an earlier result\n"):
        if earlier is not None:
            out.write_bytes(earlier)
        done = command(paths["trips"], paths["zones"], out)
        assert done.returncode == 1
        [line] = done.stderr.splitlines()
        assert line.startswith("error: ") and bad.name in line
        assert (out.read_bytes() if out.exists() else None) == earlier
        assert not out.with_name(out.name + ".part").exists()


def test_command_starts_no_postgresql_and_no_dbt(tmp_path, monkeypatch):
    started = []
    monkeypatch.setattr(pg, "start", lambda *args: started.append("pg.start"))
    monkeypatch.setattr(dbt, "run_dbt", lambda *args: started.append("dbt.run_dbt"))
    out = tmp_path / "definitions.json"
    args = ["--trips", SLICE, "--zones", ZONES, "--manifest", MANIFEST, "--out", out]
    assert definitions.main([str(a) for a in args]) == 0
    assert out.exists()
    assert started == []


def test_command_defaults(monkeypatch):
    calls = []
    monkeypatch.setattr(definitions, "run", lambda *args: calls.append(args))
    assert definitions.main([]) == 0
    assert calls == [
        (
            Path("data/tlc") / tlc.TRIPS_NAME,
            Path("data/tlc") / tlc.ZONES_NAME,
            Path("tests/fixtures") / tlc.MANIFEST_NAME,
            Path("results/definitions/definitions.json"),
        )
    ]


# The committed results.


def problems(results: dict) -> list[str]:
    """What in a results file of the full month does not agree with its sources."""
    found = []
    entries = json.loads(MANIFEST.read_text())["files"]
    manifest = {e["source_url"].rsplit("/", 1)[-1]: e for e in entries}
    for key, name in (("trips", tlc.TRIPS_NAME), ("zones", tlc.ZONES_NAME)):
        if results["source"][key] != {"file": name, "sha256": manifest[name]["source_sha256"]}:
            found.append(f"source {key}")
    quality = json.loads(QUALITY.read_text())
    raw = {q["id"]: q["raw"] for q in quality["questions"]}
    if results["rows_raw"] != quality["rows_raw"]:
        found.append("rows_raw")
    for r in results["readings"]:
        if not same(r["base"], raw[r["question"]]):
            found.append(f"{r['id']} base")
        pct, changed = change(r["base"], r["other"], r["tolerance_pct"])
        if not same(r["change_pct"], pct):
            found.append(f"{r['id']} change_pct")
        if r["changed"] is not changed:
            found.append(f"{r['id']} changed")
    if sum(c["trips"] for c in results["counts"].values()) > results["rows_raw"]:
        found.append("trips")
    return found


def committed() -> dict:
    return json.loads(RESULTS.read_text())


def test_committed_results_agree_with_their_sources():
    results = committed()
    assert [r["id"] for r in results["readings"]] == IDS
    assert problems(results) == []

    wrong = copy.deepcopy(results)
    wrong["readings"][0]["base"] += 1
    assert "uber_shared base" in problems(wrong)
    wrong = copy.deepcopy(results)
    wrong["readings"][0]["other"] += 1
    assert "uber_shared change_pct" in problems(wrong)
    wrong = copy.deepcopy(results)
    wrong["readings"][0]["changed"] = False
    assert problems(wrong) == ["uber_shared changed"]
    for key in ("trips", "zones"):
        wrong = copy.deepcopy(results)
        wrong["source"][key]["sha256"] = "0" * 64
        assert problems(wrong) == [f"source {key}"]


# An independent check: these values were measured on 2026-12-12 while planning, from the same
# file, with other SQL than the command's.
PLANNED_OTHERS = {
    "uber_shared": 286905,
    "lyft_shared": 2340,
    "uber_miles_in_city": 4.460790861277303,
    "lyft_miles_in_city": 4.1035096562107904,
    "uber_minutes_in_city": 18.855451505583364,
    "lyft_minutes_in_city": 17.767908772024526,
    "uber_minutes_by_clock": 19.755351135879003,
    "lyft_minutes_by_clock": 18.439104268261552,
    "uber_pay_by_dropoff_day": 11141948.32000052,
    "lyft_pay_by_dropoff_day": 3321258.610000005,
}
PLANNED_COUNTS = {
    "uber": {
        "trips": 15215374,
        "outside_city": 693826,
        "matched_not_requested": 0,
        "clock_differs": 553,
    },
    "lyft": {
        "trips": 5705875,
        "outside_city": 285374,
        "matched_not_requested": 2255,
        "clock_differs": 621708,
    },
}
PLANNED_CHANGED = {
    "uber_shared",
    "lyft_shared",
    "uber_miles_in_city",
    "lyft_miles_in_city",
    "uber_minutes_in_city",
    "lyft_minutes_in_city",
    "lyft_minutes_by_clock",
}


def differences(results: dict) -> list[str]:
    """What in a results file is not what planning measured."""
    readings = by_id(results)
    found = [n for n, v in PLANNED_OTHERS.items() if not same(readings[n]["other"], v)]
    found += [
        f"{company} {name}"
        for company, counts in PLANNED_COUNTS.items()
        for name, value in counts.items()
        if results["counts"][company][name] != value
    ]
    if {n for n, r in readings.items() if r["changed"]} != PLANNED_CHANGED:
        found.append("changed")
    return found


def test_committed_results_equal_the_planned_values():
    results = committed()
    assert differences(results) == []
    for name in IDS:
        wrong = copy.deepcopy(results)
        reading = by_id(wrong)[name]
        reading["other"] += 1
        assert name in differences(wrong)
        reading["change_pct"], reading["changed"] = change(
            reading["base"], reading["other"], reading["tolerance_pct"]
        )
        assert name in differences(wrong)
    for company, counts in PLANNED_COUNTS.items():
        for count in counts:
            wrong = copy.deepcopy(results)
            wrong["counts"][company][count] += 1
            assert differences(wrong) == [f"{company} {count}"]


# The document.

SECTIONS = [
    "Why definitions are measured apart",
    "The readings",
    "Settled by the question",
    "Results",
    "Counts",
    "Reproduce",
]


def decimals(name: str) -> int:
    if name.endswith("_shared"):
        return 0
    return 2 if name.endswith("_pay_by_dropoff_day") else 4


def tables(results: dict) -> dict[str, str]:
    """Both tables as the document's stated rounding writes them."""
    lines = [
        "| id | base | other | change in percent | changed | settled by |",
        "|---|---|---|---|---|---|",
    ]
    for r in results["readings"]:
        places = decimals(r["id"])
        lines.append(
            f"| `{r['id']}` | {r['base']:.{places}f} | {r['other']:.{places}f} "
            f"| {r['change_pct']:.2f} | {'yes' if r['changed'] else 'no'} "
            f"| {r['settled_by'] or 'null'} |"
        )
    counts = ["| count | uber | lyft |", "|---|---|---|"]
    for name, value in results["counts"]["uber"].items():
        counts.append(f"| `{name}` | {value} | {results['counts']['lyft'][name]} |")
    return {"Results": "\n".join(lines), "Counts": "\n".join(counts)}


def sections(doc: str) -> dict[str, str]:
    parts = re.split(r"^## (.+)\n", doc, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def table_of(section: str) -> str:
    return "\n".join(line for line in section.splitlines() if line.startswith("|"))


def wrong_tables(doc: str) -> list[str]:
    cut = sections(doc)
    return [name for name, table in tables(committed()).items() if table_of(cut[name]) != table]


def test_document_tables_equal_the_results():
    doc = DOC.read_text()
    assert wrong_tables(doc) == []
    for name, table in tables(committed()).items():
        digits = [m.start() for m in re.finditer(r"\d", table)]
        assert len(digits) > 20
        for at in digits:
            other = str((int(table[at]) + 1) % 10)
            altered_doc = doc.replace(table, table[:at] + other + table[at + 1 :])
            assert altered_doc != doc
            assert wrong_tables(altered_doc) == [name]


def meaning(column: str) -> str:
    [found] = re.findall(rf"^\| `{column}` \| (.+) \|$", DICTIONARY.read_text(), re.MULTILINE)
    return found


# The `### ` part of each reading, named by its id in the heading, and what it must hold.
ZONE_COLUMNS = ("PULocationID", "DOLocationID")
CITY_WORDS = ("Newark Airport", "counts as in the city")
PARTS = {
    "shared": (("shared_request_flag", "shared_match_flag"), ()),
    "miles_in_city": (("trip_miles", *ZONE_COLUMNS), CITY_WORDS),
    "minutes_in_city": (("trip_time", *ZONE_COLUMNS), CITY_WORDS),
    "minutes_by_clock": (("trip_time", "pickup_datetime", "dropoff_datetime"), ()),
    "pay_by_dropoff_day": (("driver_pay", "pickup_datetime", "dropoff_datetime"), ()),
}
ASSERTED = {
    "Why definitions are measured apart": (
        "impossible rows",
        "](../results/quality/quality.json)",
    ),
    "Settled by the question": ("settled_by", "null", "leave both readings open"),
    "Results": ("No reading is called the right one", "the data's owner decides"),
}
COMMANDS = ("sano.tlc fetch", "sano.definitions")


def flat(text: str) -> str:
    return " ".join(text.split())


def readings_parts(section: str) -> dict[str, str]:
    """Each `### ` part, by the reading id in backticks that ends its heading."""
    found = {}
    for part in re.split(r"^### ", section, flags=re.MULTILINE)[1:]:
        [name] = re.findall(r"\(`(\w+)`\)", part.splitlines()[0])
        found[name] = part
    return found


def wanted() -> list[tuple[str, str | None, str]]:
    """Every asserted text, with its section and, in `The readings`, its part."""
    found = [(section, None, text) for section, texts in ASSERTED.items() for text in texts]
    for part, (columns, words) in PARTS.items():
        texts = [*map(meaning, columns), *words]
        found += [("The readings", part, text) for text in texts]
    found += [("Reproduce", None, command) for command in COMMANDS]
    return found


def missing(cut: dict[str, str]) -> list[tuple[str, str | None, str]]:
    parts = readings_parts(cut["The readings"])
    found = []
    for section, part, text in wanted():
        if section == "Reproduce":
            fences = re.findall(r"^```sh\n(.*?)^```$", cut[section], re.MULTILINE | re.DOTALL)
            held = len(fences) == 1 and text in fences[0]
        else:
            held = text in flat(parts.get(part, "") if part else cut[section])
        if not held:
            found.append((section, part, text))
    return found


def without(cut: dict[str, str], section: str, part: str | None, text: str) -> dict[str, str]:
    """The sections with `text` taken out of its own section or part."""
    pattern = r"\s+".join(map(re.escape, text.split()))
    body = cut[section]
    target = readings_parts(body)[part] if part else body
    stripped = re.sub(pattern, "", target)
    assert stripped != target, text
    return {**cut, section: body.replace(target, stripped)}


def test_document_sections():
    doc = DOC.read_text()
    assert re.findall(r"^## (.+)$", doc, re.MULTILINE) == SECTIONS
    cut = sections(doc)
    assert list(readings_parts(cut["The readings"])) == list(PARTS)
    assert len(re.findall(r"^### ", cut["The readings"], re.MULTILINE)) == 5
    assert missing(cut) == []
    for section, part, text in wanted():
        assert (section, part, text) in missing(without(cut, section, part, text))
