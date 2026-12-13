"""Draws the README's three receipts from the results files.

.venv/bin/python docs/receipts/draw.py
"""

import json
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCES = {
    "definitions": "results/definitions/definitions.json",
    "before": "results/cost/before.json",
    "parquet": "results/cost/parquet.json",
    "diff": "results/migration/diff.json",
}
W, SLOT = 1000, 390
YELLOW, INK, PAPER, GREY, RED, MARK = (
    "#F5B800", "#17140D", "#FFFDF6", "#6F695B", "#C8321E", "#FFDD66",
)  # fmt: skip
MONO = "ui-monospace,'SF Mono',Menlo,Consolas,'DejaVu Sans Mono',monospace"
SANS = "'Helvetica Neue',Helvetica,Arial,sans-serif"


def text(x, y, words, size, fill=INK, weight=400, anchor="start", font=MONO):
    return (
        f'<text x="{x}" y="{y}" font-family="{font}" font-size="{size}" font-weight="{weight}" '
        f'text-anchor="{anchor}" fill="{fill}">{escape(words)}</text>'
    )


def title(y, words, size, under):
    return text(W / 2, y, words, size, weight=700, anchor="middle", font=SANS) + text(
        W / 2, y + 39, under, 22, anchor="middle", font=SANS
    )


def paper(width, height):
    teeth = "".join(
        f"L{width - i * 15 - 7.5} {height - 9:.1f}L{width - (i + 1) * 15} {height:.1f}"
        for i in range(width // 15)
    )
    return f'<path d="M0 -20H{width}V{height:.1f}{teeth}Z" fill="{PAPER}"/>'


def rule(x1, x2, y):
    return (
        f'<path d="M{x1} {y:.1f}H{x2}" stroke="{INK}" stroke-width="1.5" stroke-dasharray="5 5"/>'
    )


def printed(top, height, width, receipts):
    """The receipts, each (x, class, body), coming out of their slots."""
    inside = "".join(
        f'<g transform="translate({x} {top})"><g class="{name}">{body}</g></g>'
        for x, name, body in receipts
    )
    slots = "".join(
        f'<rect x="{x - 16}" y="{top - 12}" width="{width + 32}" height="20" rx="10" fill="{INK}"/>'
        for x, _, _ in receipts
    )
    return (
        f'<defs><clipPath id="k"><rect y="{top}" width="{W}" height="{height - top}"/></clipPath>'
        f'</defs><g clip-path="url(#k)">{inside}</g>{slots}'
    )


def printing(name, length, start, end, cycle, timing):
    """Out of the slot from `start` to `end` seconds, then held, then dropped."""
    up = f"transform:translateY(-{length + 24:.0f}px)"
    return (
        f"@keyframes {name}{{0%,{start / cycle * 100:.2f}%{{{up};"
        f"animation-timing-function:{timing}}}"
        f"{end / cycle * 100:.2f}%,95%{{transform:none;animation-timing-function:ease-in}}"
        f"98%,100%{{transform:translateY(620px)}}}}.{name}{{animation:{name} {cycle}s infinite}}"
    )


def appearing(name, start, cycle):
    at = start / cycle * 100
    return (
        f"@keyframes {name}{{0%,{at:.2f}%{{opacity:0}}{at + 1.5:.2f}%,95%{{opacity:1}}"
        f"98%,100%{{opacity:0}}}}.{name}{{animation:{name} {cycle}s infinite}}"
    )


def svg(height, name, words, css, body):
    """With motion turned off every part stands in its final place."""
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {height}" width="{W}" '
        f'height="{height}" role="img" aria-labelledby="t d"><title id="t">{escape(name)}</title>'
        f'<desc id="d">{escape(words)}</desc><style>{css}'
        "@media(prefers-reduced-motion:reduce){*{animation:none!important}}</style>"
        f'<rect width="{W}" height="{height}" fill="{YELLOW}"/>{body}</svg>\n'
    )


def question(sources):
    """The same question under two definitions: two receipts."""
    definitions = sources["definitions"]
    reading = next(r for r in definitions["readings"] if r["id"] == "lyft_miles_in_city")
    count = definitions["counts"]["lyft"]
    trips, outside = count["trips"], count["outside_city"]
    base, other = f"{reading['base']:.2f}", f"{reading['other']:.2f}"
    apart = f"{reading['change_pct']:.1f}%"
    height, cycle, top, length = 640, 11, 168, 372

    def receipt(word, color, averaged, miles):
        right = SLOT - 28
        return (
            paper(SLOT, length)
            + text(SLOT / 2, 44, "LYFT · JULY 2026", 19, weight=700, anchor="middle")
            + rule(28, right, 64)
            + text(28, 100, "Trips leaving the city", 18, GREY)
            + text(28, 128, word, 21, color, 700)
            + text(28, 172, "Trips averaged", 18, GREY)
            + text(right, 172, f"{averaged:,}", 19, weight=700, anchor="end")
            + rule(28, right, 196)
            + text(28, 232, "AVERAGE TRIP", 19, weight=700)
            + text(28, 312, "miles", 21, GREY)
            + text(right, 312, miles, 84, weight=700, anchor="end", font=SANS)
            + text(SLOT / 2, 348, "0 errors", 17, GREY, anchor="middle")
        )

    words = (
        "The same question, how long is the average Lyft trip, prints two receipts: "
        f"{base} miles when trips leaving the city are included, {other} when they are left out. "
        f"{apart} apart, with no error on either."
    )
    css = (
        printing("a", length, 0.6, 2.4, cycle, "steps(14,end)")
        + printing("b", length, 3.4, 5.2, cycle, "steps(14,end)")
        + appearing("g", 5.7, cycle)
    )
    asked = f"{apart} apart. Which one does your AI agent give?"
    body = (
        title(
            76, "How long is the average Lyft trip?", 46, "One question. Clean data. Two receipts."
        )
        + printed(
            top,
            height,
            SLOT,
            [
                (72, "a", receipt("INCLUDED", INK, trips, base)),
                (538, "b", receipt(f"LEFT OUT: {outside:,}", RED, trips - outside, other)),
            ],
        )
        + f'<g class="g">{text(W / 2, 600, asked, 28, weight=700, anchor="middle", font=SANS)}</g>'
    )
    return svg(height, "One question, two answers", words, css, body)


def cost(sources):
    """The same answer before and after: each receipt is as long as the bytes read."""
    before, after = (
        next(q for q in sources[name]["questions"] if q["id"] == "uber_driver_pay_july_15")
        for name in ("before", "parquet")
    )
    big, small = before["bytes_read"] / 1e6, after["bytes_read"] / 1e6
    height, cycle, top, done = 640, 12, 168, 7.0
    short = 84
    scale = short / small  # units of paper for each MB
    length = big * scale
    less = f"{100 * (1 - small / big):.1f}%"
    right = SLOT - 28
    tape = (
        paper(SLOT, length)
        + text(28, 60, "READ", 21, GREY)
        + text(right, 66, f"{big:.0f} MB", 58, weight=700, anchor="end", font=SANS)
    )
    for read in range(5, int(big), 5):
        y = length - read * scale
        if y > 130:
            tape += rule(0, SLOT, y) + text(28, round(y + 32), f"{read} MB", 22, GREY)
            tape += text(right, round(y + 32), "still reading", 19, GREY, anchor="end")
    strip = (
        paper(SLOT, short)
        + text(28, 54, "READ", 21, GREY)
        + text(right, 60, f"{small:.1f} MB", 52, weight=700, anchor="end", font=SANS)
    )
    words = (
        f"One question about a single day read {big:.0f} MB before and {small:.1f} MB after, "
        f"{less} less, with the same answer. Each receipt is as long as the data it read: "
        "the first runs off the picture."
    )
    css = (
        printing("a", length, 0.5, done, cycle, "linear")
        + printing("b", short, 0.5, 0.7, cycle, "linear")
        + appearing("g", 1.2, cycle)
        + appearing("e", done + 0.3, cycle)
    )
    under = "Same question, same answer. Each receipt is as long as the data it read."
    whole = text(538, 320, "That is the whole receipt.", 27, weight=700, font=SANS)
    body = (
        title(76, "How much were Uber drivers paid on July 15?", 42, under)
        + printed(top, height, SLOT, [(72, "a", tape), (538, "b", strip)])
        + f'<g class="g">{whole}</g><g class="e">'
        + text(538, 470, less, 96, weight=700, font=SANS)
        + text(538, 512, "less data read", 30, weight=700, font=SANS)
        + text(538, 580, "Drawn to scale.", 20, font=SANS)
        + "</g>"
    )
    return svg(height, "The same answer, reading far less", words, css, body)


def migration(sources):
    """Every day of the month in both databases. It is drawn only when they are the same."""
    days = sorted(sources["diff"]["tables"]["trips"]["partitions"], key=lambda p: p["key"])
    for day in days:
        same = (day["rows_pg"], day["checksum_pg"]) == (day["rows_duckdb"], day["checksum_duckdb"])
        if not same or day["only_in_pg"] or day["only_in_duckdb"]:
            raise ValueError(f"{day['key']} differs between the two databases")
    if len(days) != 31:
        raise ValueError(f"{len(days)} days, not the 31 of July")
    height, cycle, top, width, length = 740, 13, 156, 405, 488
    right = width - 22

    def receipt(name, key):
        body = (
            paper(width, length)
            + text(width / 2, 46, name, 23, weight=700, anchor="middle")
            + text(22, 76, "July", 16, GREY)
            + text(right, 76, "trips per day", 16, GREY, anchor="end")
        )
        for i, day in enumerate(days):
            x, y = 22 if i < 16 else 213, 106 + i % 16 * 21.5
            body += (
                f'<rect class="d{i}" x="{x - 6}" y="{y - 16}" width="178" height="20" '
                f'fill="{MARK}"/>'
                + text(x, y, day["key"][-2:], 17, GREY)
                + text(x + 168, y, f"{day[key]:,}", 17, weight=600, anchor="end")
            )
        total = f"{sum(day[key] for day in days):,}"
        return (
            body
            + rule(22, right, 446)
            + text(22, 472, "TOTAL", 19, weight=700)
            + text(right, 472, total, 21, weight=700, anchor="end")
        )

    words = (
        "Two receipts, PostgreSQL and DuckDB, list the trips of each day of July 2026. "
        f"All {len(days)} days match, {sum(day['rows_pg'] for day in days):,} trips in each. "
        "Rows different: 0."
    )
    css = (
        printing("a", length, 0, 1.3, cycle, "steps(16,end)")
        + "".join(appearing(f"d{i}", 1.6 + 0.2 * i, cycle) for i in range(len(days)))
        + appearing("e", 8.2, cycle)
    )
    found = text(W / 2, 708, "Rows different: 0", 46, weight=700, anchor="middle", font=SANS)
    under = "Every day of the month, checked in both databases."
    body = (
        title(70, "Did the move change any number?", 44, under)
        + printed(
            top,
            height,
            width,
            [
                (62, "a", receipt("PostgreSQL", "rows_pg")),
                (533, "a", receipt("DuckDB", "rows_duckdb")),
            ],
        )
        + f'<g class="e">{found}</g>'
    )
    return svg(height, "Every day, the same in both databases", words, css, body)


FIGURES = {"question": question, "cost": cost, "migration": migration}


def main():
    sources = {name: json.loads((ROOT / path).read_text()) for name, path in SOURCES.items()}
    for name, figure in FIGURES.items():
        (Path(__file__).parent / f"{name}.svg").write_text(figure(sources))


if __name__ == "__main__":
    main()
