"""The data files are the TLC's, verified, and the slice follows its written rule."""

import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from sano import tlc

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures"
SLICE = FIXTURES / "fhvhv_2026-07_slice.parquet"
ZONES = FIXTURES / "taxi_zone_lookup.csv"
BASELINE_DOC = ROOT / "baseline" / "safe-data-agent" / "docs" / "data.md"
TRIPS_NAME = "fhvhv_tripdata_2026-07.parquet"
ZONES_NAME = "taxi_zone_lookup.csv"
NAMES = (
    "negative_amount",
    "non_positive_miles",
    "non_positive_time",
    "pickup_outside_month",
    "dropoff_before_pickup",
    "unknown_zone",
    "duplicate_row",
    "missing_required",
)
AMOUNTS = (
    "base_passenger_fare tolls bcf sales_tax congestion_surcharge airport_fee tips "
    "driver_pay cbd_congestion_fee"
).split()
REQUIRED = (
    "hvfhs_license_num pickup_datetime dropoff_datetime PULocationID DOLocationID "
    "trip_miles trip_time base_passenger_fare driver_pay"
).split()
SCHEMA_NAMES = pq.read_schema(SLICE).names


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def manifest() -> dict:
    files = json.loads((FIXTURES / "SOURCES.json").read_text())["files"]
    return {entry["file"]: entry for entry in files}


def local_sources(directory: Path) -> list[dict]:
    """Copies of the committed fixtures under the TLC's names, served by file:// URLs."""
    directory.mkdir()
    sources = []
    for name, fixture in ((TRIPS_NAME, SLICE), (ZONES_NAME, ZONES)):
        copy = directory / name
        shutil.copyfile(fixture, copy)
        sources.append(
            {"name": name, "url": copy.as_uri(), "size": copy.stat().st_size, "sha256": sha(copy)}
        )
    return sources


def run_cli(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "sano.tlc", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )


# Sources and fetch


def test_sources_are_the_ones_safe_data_agent_records():
    text = " ".join(BASELINE_DOC.read_text().split())
    assert [s["name"] for s in tlc.SOURCES] == [TRIPS_NAME, ZONES_NAME]
    for source in tlc.SOURCES:
        recorded = re.search(
            re.escape(source["url"]) + r" \(([\d,]+) bytes, SHA-256 `([0-9a-f]{64})`\)", text
        )
        assert recorded, source["url"]
        assert source["size"] == int(recorded[1].replace(",", ""))
        assert source["sha256"] == recorded[2]


def test_fetch_downloads_a_matching_file_and_keeps_it_the_second_time(tmp_path):
    sources = local_sources(tmp_path / "remote")
    out = tmp_path / "out"
    tlc.fetch(out, sources=sources)
    assert sorted(p.name for p in out.iterdir()) == sorted([TRIPS_NAME, ZONES_NAME])
    assert sha(out / TRIPS_NAME) == sources[0]["sha256"]
    for source in sources:
        os.utime(out / source["name"], (1_000_000, 1_000_000))
    tlc.fetch(out, sources=sources)
    for source in sources:
        assert (out / source["name"]).stat().st_mtime == 1_000_000


def test_fetch_refuses_a_download_with_a_wrong_sha256(tmp_path):
    sources = local_sources(tmp_path / "remote")
    sources[0]["sha256"] = "0" * 64
    out = tmp_path / "out"
    with pytest.raises(tlc.SourceError, match=re.escape(TRIPS_NAME)):
        tlc.fetch(out, sources=sources)
    assert list(out.iterdir()) == []


def test_fetch_refuses_a_wrong_file_already_there_without_downloading(tmp_path):
    sources = local_sources(tmp_path / "remote")
    out = tmp_path / "out"
    out.mkdir()
    (out / TRIPS_NAME).write_bytes(b"not the file")
    with pytest.raises(tlc.SourceError, match=re.escape(TRIPS_NAME)):
        tlc.fetch(out, sources=sources)
    assert (out / TRIPS_NAME).read_bytes() == b"not the file"
    assert [p.name for p in out.iterdir()] == [TRIPS_NAME]


def test_fetch_failed_download_names_the_file_and_leaves_nothing(tmp_path):
    sources = local_sources(tmp_path / "remote")
    sources[0]["url"] = (tmp_path / "absent").as_uri()
    out = tmp_path / "out"
    with pytest.raises(tlc.SourceError, match=re.escape(TRIPS_NAME) + ".*failed"):
        tlc.fetch(out, sources=sources)
    assert list(out.iterdir()) == []


def test_fetch_says_a_dropped_connection_was_cut_short(tmp_path, monkeypatch):
    class Dropped(io.BytesIO):
        headers = {"Content-Length": "10"}

    monkeypatch.setattr(tlc.urllib.request, "urlopen", lambda *a, **k: Dropped(b"1234"))
    out = tmp_path / "out"
    with pytest.raises(tlc.SourceError, match="cut short: got 4 of 10 bytes"):
        tlc.fetch(out)
    assert list(out.iterdir()) == []


class Endless(io.BytesIO):
    """A response that keeps sending; it ends after 1000 reads so a lost limit cannot hang."""

    headers: dict = {}
    reads = 0

    def read1(self, size=-1):
        self.reads += 1
        return b"1234" if self.reads <= 1000 else b""


def test_fetch_stops_a_download_longer_than_its_size(tmp_path, monkeypatch):
    response = Endless()
    monkeypatch.setattr(tlc.urllib.request, "urlopen", lambda *a, **k: response)
    source = {"name": TRIPS_NAME, "url": "https://x.invalid/f", "size": 10, "sha256": "0" * 64}
    out = tmp_path / "out"
    with pytest.raises(tlc.SourceError, match=re.escape(TRIPS_NAME) + ".*expected 10 bytes"):
        tlc.fetch(out, sources=[source])
    assert response.reads == 3  # 12 bytes: the first read past the size is the last
    assert list(out.iterdir()) == []


def test_fetch_stops_a_download_that_takes_too_long(tmp_path, monkeypatch):
    response = Endless()
    monkeypatch.setattr(tlc.urllib.request, "urlopen", lambda *a, **k: response)
    clock = iter(range(0, 10**9, 1000))  # each look at the clock is 1000 s later
    monkeypatch.setattr(tlc, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    out = tmp_path / "out"
    with pytest.raises(tlc.SourceError, match=re.escape(TRIPS_NAME) + ".*after 3600 seconds"):
        tlc.fetch(out)
    assert response.reads == 4  # looks at 1000, 2000 and 3000 s pass; 4000 s is too late
    assert list(out.iterdir()) == []


def test_cli_fetch_exits_non_zero_naming_a_wrong_file(tmp_path):
    (tmp_path / TRIPS_NAME).write_bytes(b"not the file")
    result = run_cli("fetch", "--out", str(tmp_path))
    assert result.returncode != 0
    assert TRIPS_NAME in result.stdout + result.stderr


def test_cli_slice_refuses_a_wrong_file_and_writes_nothing(tmp_path):
    (tmp_path / TRIPS_NAME).write_bytes(b"not the file")
    result = run_cli("slice", "--src", str(tmp_path), "--out", str(tmp_path / "out"))
    assert result.returncode != 0
    assert TRIPS_NAME in result.stdout + result.stderr
    assert not (tmp_path / "out").exists()


def test_cli_slice_writes_the_slice_from_verified_files(tmp_path, monkeypatch):
    sources = local_sources(tmp_path / "src")
    monkeypatch.setattr(tlc, "SOURCES", sources)
    out = tmp_path / "out"
    assert tlc.main(["slice", "--src", str(tmp_path / "src"), "--out", str(out)]) == 0
    assert sorted(p.name for p in out.iterdir()) == sorted([SLICE.name, ZONES_NAME, "SOURCES.json"])
    assert (out / ZONES_NAME).read_bytes() == ZONES.read_bytes()


# The committed fixtures


def test_fixtures_match_their_manifest():
    entries = manifest()
    assert list(entries) == [SLICE.name, ZONES.name]
    rows = {SLICE.name: pq.read_table(SLICE).num_rows, ZONES.name: pacsv.read_csv(ZONES).num_rows}
    keys = {
        "file",
        "source_url",
        "source_sha256",
        "source_size_bytes",
        "license_name",
        "license_url",
        "selection_rule",
        "sha256",
        "rows",
    }
    for source, (name, entry) in zip(tlc.SOURCES, entries.items(), strict=True):
        assert set(entry) == keys | ({"classes"} if name == SLICE.name else set())
        assert entry["sha256"] == sha(FIXTURES / name), name
        assert entry["rows"] == rows[name], name
        assert entry["source_url"] == source["url"]
        assert entry["source_sha256"] == source["sha256"]
        assert entry["source_size_bytes"] == source["size"]
    # The zone lookup is the TLC's whole file.
    assert sha(ZONES) == tlc.SOURCES[1]["sha256"]
    assert entries[SLICE.name]["selection_rule"] == tlc.selection_rule(500, 20)
    assert SLICE.stat().st_size < 2 * 1024 * 1024


def test_classify_on_the_slice_gives_the_manifest_counts():
    classes = manifest()[SLICE.name]["classes"]
    assert tlc.CLASSES == NAMES
    assert tuple(classes) == NAMES
    found = tlc.classify(pq.read_table(SLICE), tlc.load_zone_ids(ZONES))
    assert {n: len(found[n]) for n in NAMES} == {n: classes[n]["slice_rows"] for n in NAMES}
    for name, counts in classes.items():
        assert (counts["full_file_rows"] > 0) == (counts["slice_rows"] > 0), name


# The selection rule


def shows(row: dict, zone_ids: set[int]) -> set[str]:
    """The classes one row shows, written here apart from classify (duplicates aside)."""

    def below(column, limit, or_equal=False):
        value = row[column]
        return value is not None and (value < limit or (or_equal and value == limit))

    pickup, dropoff = row["pickup_datetime"], row["dropoff_datetime"]
    found = set()
    if any(below(c, 0) for c in AMOUNTS):
        found.add("negative_amount")
    if below("trip_miles", 0, True):
        found.add("non_positive_miles")
    if below("trip_time", 0, True):
        found.add("non_positive_time")
    if pickup is not None and (pickup.year, pickup.month) != (2026, 7):
        found.add("pickup_outside_month")
    if pickup is not None and dropoff is not None and dropoff < pickup:
        found.add("dropoff_before_pickup")
    if any(row[c] is not None and row[c] not in zone_ids for c in ("PULocationID", "DOLocationID")):
        found.add("unknown_zone")
    if any(row[c] is None for c in REQUIRED):
        found.add("missing_required")
    return found


def expected_positions(table: pa.Table, per_licence: int, per_class: int) -> list[int]:
    zone_ids = tlc.load_zone_ids(ZONES)
    taken = dict.fromkeys(("HV0003", "HV0005", *NAMES), 0)
    first: dict[tuple, int] = {}
    picked = set()
    for i, row in enumerate(table.to_pylist()):
        found = shows(row, zone_ids)
        earlier = first.setdefault(tuple(row.values()), i)
        if earlier != i:
            found.add("duplicate_row")
        licence = row["hvfhs_license_num"]
        keys = [(n, per_class) for n in found]
        if licence in ("HV0003", "HV0005"):
            keys.append((licence, per_licence))
        for key, quota in keys:
            if taken[key] < quota:
                taken[key] += 1
                picked.add(i)
        if i in picked and earlier != i:
            picked.add(earlier)
    return sorted(picked)


def test_write_slice_writes_the_rows_the_rule_names(tmp_path):
    source = pq.read_table(SLICE)
    tlc.write_slice(SLICE, ZONES, tmp_path, per_licence=10, per_class=2)
    written = pq.read_table(tmp_path / SLICE.name)
    expected = expected_positions(source, 10, 2)
    assert 20 < len(expected) < source.num_rows
    assert written.num_rows == len(expected)
    assert written.schema.equals(source.schema, check_metadata=True)
    assert written.equals(source.take(expected))

    zone_ids = tlc.load_zone_ids(ZONES)
    full, sliced = tlc.classify(source, zone_ids), tlc.classify(written, zone_ids)
    entries = json.loads((tmp_path / "SOURCES.json").read_text())["files"]
    assert entries[0]["classes"] == {
        n: {"full_file_rows": len(full[n]), "slice_rows": len(sliced[n])} for n in NAMES
    }
    assert any(len(full[n]) != len(sliced[n]) for n in NAMES)
    assert entries[0]["rows"] == len(expected)
    assert entries[0]["sha256"] == sha(tmp_path / SLICE.name)
    assert entries[0]["source_sha256"] == sha(SLICE)
    assert entries[0]["selection_rule"] == tlc.selection_rule(10, 2)
    assert (tmp_path / ZONES_NAME).read_bytes() == ZONES.read_bytes()


# Rule tests on altered copies that live only in memory


def clean_rows() -> list[dict]:
    """Three real rows of the slice that show no class."""
    zone_ids = tlc.load_zone_ids(ZONES)
    rows = [r for r in pq.read_table(SLICE).to_pylist() if not shows(r, zone_ids)][:3]
    assert len(rows) == 3
    return rows


def classify_rows(rows: list[dict]) -> dict[str, list[int]]:
    table = pa.Table.from_pylist(rows, schema=pq.read_schema(SLICE))
    return tlc.classify(table, tlc.load_zone_ids(ZONES))


def only(**flagged: list[int]) -> dict[str, list[int]]:
    return {n: flagged.get(n, []) for n in NAMES}


def test_the_rows_to_alter_show_no_class():
    assert classify_rows(clean_rows()) == only()


@pytest.mark.parametrize(
    ("name", "column", "change"),
    [
        *[("negative_amount", c, lambda row: -0.01) for c in AMOUNTS],
        ("non_positive_miles", "trip_miles", lambda row: 0.0),
        ("non_positive_miles", "trip_miles", lambda row: -1.0),
        ("non_positive_time", "trip_time", lambda row: 0),
        ("non_positive_time", "trip_time", lambda row: -1),
        ("pickup_outside_month", "pickup_datetime", lambda row: datetime(2026, 6, 30, 23, 59, 59)),
        (
            "dropoff_before_pickup",
            "dropoff_datetime",
            lambda row: row["pickup_datetime"] - timedelta(seconds=1),
        ),
        ("unknown_zone", "PULocationID", lambda row: 266),
        ("unknown_zone", "DOLocationID", lambda row: 0),
    ],
)
def test_one_altered_value_flags_that_row_for_that_class(name, column, change):
    rows = clean_rows()
    rows[1][column] = change(rows[1])
    assert classify_rows(rows) == only(**{name: [1]})


def test_month_ends_and_equal_times():
    rows = clean_rows()
    rows[0]["pickup_datetime"] = datetime(2026, 7, 1)
    rows[1]["pickup_datetime"] = rows[1]["dropoff_datetime"] = datetime(2026, 7, 31, 23, 59, 59)
    rows[2]["pickup_datetime"] = rows[2]["dropoff_datetime"] = datetime(2026, 8, 1)
    assert classify_rows(rows) == only(pickup_outside_month=[2])


def test_a_second_copy_is_a_duplicate_row():
    rows = clean_rows()
    assert classify_rows([*rows, dict(rows[1]), dict(rows[1])]) == only(duplicate_row=[3, 4])


@pytest.mark.parametrize("column", SCHEMA_NAMES)
def test_a_null_counts_only_for_missing_required(column):
    rows = clean_rows()
    rows[1][column] = None
    expected = only(missing_required=[1]) if column in REQUIRED else only()
    assert classify_rows(rows) == expected
    # Nulls equal nulls when looking for copies.
    copied = classify_rows([*rows, dict(rows[1])])
    assert copied["duplicate_row"] == [3]


def test_select_adds_the_earlier_copy_of_a_picked_duplicate():
    rows = clean_rows()
    table = pa.Table.from_pylist([*rows, dict(rows[1])], schema=pq.read_schema(SLICE))
    zone_ids = tlc.load_zone_ids(ZONES)
    assert tlc.select(table, zone_ids, per_licence=0, per_class=1) == [1, 3]
    assert expected_positions(table, 0, 1) == [1, 3]


# The document


def section(title: str) -> str:
    parts = re.split(r"^## (.+)$", (ROOT / "docs" / "data.md").read_text(), flags=re.M)
    sections = dict(zip(parts[1::2], parts[2::2], strict=True))
    return sections[title]


def table_block(text: str) -> list[str]:
    blocks = re.findall(r"(?:^\|.*\n)+", text, flags=re.M)
    assert len(blocks) == 1
    return blocks[0].splitlines()[2:]


def test_doc_sources_section():
    entries = list(manifest().values())
    assert table_block(section("Sources")) == [
        f"| `{s['name']}` | {e['source_url']} | {e['source_size_bytes']} | `{e['source_sha256']}` |"
        for s, e in zip(tlc.SOURCES, entries, strict=True)
    ]
    for s, e in zip(tlc.SOURCES, entries, strict=True):
        assert (s["url"], s["size"], s["sha256"]) == (
            e["source_url"],
            e["source_size_bytes"],
            e["source_sha256"],
        )


def test_doc_licence_section():
    quote = re.search(r'which says: "(New York.*?)"', " ".join(BASELINE_DOC.read_text().split()))[1]
    text = section("Licence")
    assert f"\n> {quote}\n" in text
    for entry in manifest().values():
        assert entry["license_name"] in text
        assert f"{entry['license_url']}," in text


def test_doc_slice_section():
    entry = manifest()[SLICE.name]
    text = section("Slice")
    assert f"\n> {entry['selection_rule']}\n" in text
    assert f"holds {entry['rows']} rows" in text
    assert table_block(text) == [
        f"| `{n}` | {c['full_file_rows']} | {c['slice_rows']} |"
        for n, c in entry["classes"].items()
    ]


def test_doc_commands_section():
    assert re.findall(r"```\n(.*?)```", section("Commands"), flags=re.S) == [
        "uv run --no-sync python -m sano.tlc fetch --out data/tlc\n"
        "uv run --no-sync python -m sano.tlc slice --src data/tlc --out tests/fixtures\n"
    ]
