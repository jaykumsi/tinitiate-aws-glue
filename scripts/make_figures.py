"""Draw the course page's SVG figures: terminal windows and the shuffle/skew charts.

Numbers come from the real lesson output in pyspark-course/expected/, so rerun the lessons first:
    python scripts/make_figures.py
"""
import re
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "images" / "pyspark"
EXPECTED = ROOT / "pyspark-course" / "expected"

INK, MUTE, RULE, ZONE = "#16161a", "#55565c", "#e2e2de", "#f6f6f2"
BLUE = "#257de0"                                  # single sequential hue for one-series charts
KEYS = ["#257de0", "#f47230", "#00b894"]          # validated categorical slots 1-3 (always labelled)
MONO = "JetBrains Mono, Consolas, Menlo, monospace"
SANS = "Inter, Segoe UI, system-ui, sans-serif"


def save(name, width, height, body):
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" '
           f'height="{height}" font-family="{SANS}">\n{body}\n</svg>\n')
    (OUT / name).write_text(svg, encoding="utf-8", newline="\n")
    print("wrote", OUT / name)


# ---------------------------------------------------------------- terminal windows
def terminal(name, title, lines, width=980):
    """lines: list of (kind, text); kind 'cmd' gets a yellow prompt, 'out' is output, 'note' is dim."""
    lh, top = 21, 52
    height = top + lh * len(lines) + 22
    body = [f'<rect width="{width}" height="{height}" rx="10" fill="#0e0e10"/>',
            f'<rect width="{width}" height="34" rx="10" fill="#1d1d21"/><rect y="24" width="{width}" height="10" fill="#1d1d21"/>',
            '<circle cx="20" cy="17" r="6" fill="#ff5f57"/><circle cx="40" cy="17" r="6" fill="#febc2e"/>'
            '<circle cx="60" cy="17" r="6" fill="#28c840"/>',
            f'<text x="{width/2}" y="22" fill="#a6a7ad" font-size="13" text-anchor="middle">{escape(title)}</text>']
    y = top + 4
    for kind, text in lines:
        if kind == "cmd":
            body.append(f'<text x="18" y="{y}" font-family="{MONO}" font-size="14" xml:space="preserve">'
                        f'<tspan fill="#ffe500">PS&gt; </tspan><tspan fill="#ffffff">{escape(text)}</tspan></text>')
        else:
            fill = "#8a8b91" if kind == "note" else "#d4d4d8"
            body.append(f'<text x="18" y="{y}" font-family="{MONO}" font-size="14" fill="{fill}" '
                        f'xml:space="preserve">{escape(text)}</text>')
        y += lh
    save(name, width, height, "\n".join(body))


def expected_lines(lesson, start=None, stop=None, limit=None):
    text = (EXPECTED / f"{lesson}.txt").read_text(encoding="utf-8").strip("\n").splitlines()
    if start:
        text = text[next(i for i, t in enumerate(text) if start in t):]
    if stop:
        text = text[:next(i for i, t in enumerate(text) if stop in t)]
    return [("out", t) for t in text[:limit]]


def terminals():
    terminal("term-setup.svg", "Windows PowerShell / macOS Terminal", [
        ("cmd", "cd tinitiate-aws-glue/pyspark-course"),
        ("cmd", "docker compose up -d"),
        ("out", " Container tini-glue  Started"),
        ("cmd", "docker ps --filter name=tini-glue"),
        ("out", "NAMES       IMAGE                                 STATUS          PORTS"),
        ("out", "tini-glue   public.ecr.aws/glue/aws-glue-libs:5   Up 54 seconds   0.0.0.0:4040->4040/tcp"),
    ])
    terminal("term-run.svg", "Run a lesson inside the Glue container",
             [("cmd", "docker exec -it tini-glue spark-submit lessons/00_hello_glue.py")]
             + expected_lines("00_hello_glue"))
    terminal("term-hold-ui.svg", "Keep the Spark UI open while you look at it", [
        ("cmd", "docker exec -it -e HOLD_UI=600 tini-glue spark-submit lessons/17_skew.py"),
        ("note", "... the lesson output ..."),
        ("out", "Spark UI is open on http://localhost:4040 for 600 seconds (Ctrl+C to stop)."),
    ])


# ---------------------------------------------------------------- shuffle diagram
def shuffle_diagram():
    w, h = 960, 430
    b = [f'<rect width="{w}" height="{h}" fill="#ffffff"/>']
    cols = [(40, "Stage 1: map tasks", "read + narrow work (filter, select)"),
            (370, "Exchange = the shuffle", "rows written to local shuffle files"),
            (700, "Stage 2: reduce tasks", "one task per shuffle partition")]
    for x, head, sub in cols:
        b.append(f'<text x="{x}" y="34" font-size="16" font-weight="600" fill="{INK}">{head}</text>')
        b.append(f'<text x="{x}" y="54" font-size="13" fill="{MUTE}">{sub}</text>')
    # map tasks: each input partition holds records of all three doctors
    maps = [[1, 2, 3, 1, 1, 2], [3, 1, 2, 2, 3, 1], [1, 3, 3, 2, 1, 1]]
    reduce_y = [90, 200, 310]
    for i, recs in enumerate(maps):
        y = 90 + i * 110
        b.append(f'<rect x="40" y="{y}" width="220" height="78" rx="8" fill="{ZONE}" stroke="{RULE}"/>')
        b.append(f'<text x="52" y="{y + 22}" font-size="13" fill="{MUTE}">input partition {i}</text>')
        for j, k in enumerate(recs):
            cx = 52 + j * 34
            b.append(f'<rect x="{cx}" y="{y + 34}" width="28" height="30" rx="4" fill="{KEYS[k-1]}"/>'
                     f'<text x="{cx + 14}" y="{y + 54}" font-size="13" font-weight="600" fill="{INK}" '
                     f'text-anchor="middle">{k}</text>')
        for r in range(3):           # every map task sends rows to every reduce task
            b.append(f'<path d="M260 {y + 39} C 470 {y + 39}, 500 {reduce_y[r] + 39}, 700 {reduce_y[r] + 39}" '
                     f'fill="none" stroke="{KEYS[r]}" stroke-width="2" opacity=".55"/>')
    b.append(f'<rect x="370" y="80" width="230" height="318" rx="10" fill="none" stroke="{INK}" '
             f'stroke-dasharray="6 5" stroke-width="1.5"/>')
    b.append(f'<text x="485" y="390" font-size="13" fill="{INK}" text-anchor="middle">'
             f'network + disk: the expensive part</text>')
    for r in range(3):
        y = reduce_y[r]
        b.append(f'<rect x="700" y="{y}" width="220" height="78" rx="8" fill="{ZONE}" stroke="{RULE}"/>')
        b.append(f'<text x="712" y="{y + 22}" font-size="13" fill="{MUTE}">shuffle partition {r}</text>')
        b.append(f'<rect x="712" y="{y + 34}" width="28" height="30" rx="4" fill="{KEYS[r]}"/>'
                 f'<text x="726" y="{y + 54}" font-size="13" font-weight="600" fill="{INK}" text-anchor="middle">{r+1}</text>')
        b.append(f'<text x="752" y="{y + 54}" font-size="14" fill="{INK}">all rows of doctor {r + 1}</text>')
    b.append(f'<text x="40" y="420" font-size="13" fill="{MUTE}">Squares are rows, numbered by doctor_id. '
             f'Each row goes to partition hash(doctor_id) % 3, so every row of one doctor meets in one task.</text>')
    save("shuffle-diagram.svg", w, h, "\n".join(b))


# ---------------------------------------------------------------- skew charts
def partition_counts(after):
    text = (EXPECTED / "17_skew.txt").read_text(encoding="utf-8")
    block = text.split(after, 1)[1]
    return [int(n.replace(",", "")) for n in re.findall(r"partition\s+\d+\s+([\d,]+)", block)[:8]]


def skew_partitions():
    panels = [("Hash on doctor_id", partition_counts("Hash partitioning: rows")),
              ("Hash on (doctor_id, salt), 32 salts", partition_counts("Hash partitioning on (doctor_id, salt)"))]
    w, h, pw, ph, top = 960, 380, 420, 250, 70
    vmax = max(max(c) for _, c in panels)
    b = [f'<rect width="{w}" height="{h}" fill="#ffffff"/>',
         f'<text x="40" y="30" font-size="16" font-weight="600" fill="{INK}">Rows in each of the 8 shuffle '
         f'partitions (8,000,000 encounters, 90% for doctor 1)</text>']
    for p, (title, counts) in enumerate(panels):
        x0 = 40 + p * (pw + 60)
        b.append(f'<text x="{x0}" y="{top - 14}" font-size="14" font-weight="600" fill="{INK}">{title}</text>')
        for tick in [0, 2_000_000, 4_000_000, 6_000_000]:
            y = top + ph - ph * tick / vmax
            b.append(f'<line x1="{x0 + 40}" x2="{x0 + pw}" y1="{y:.1f}" y2="{y:.1f}" stroke="{RULE}"/>'
                     f'<text x="{x0 + 34}" y="{y + 4:.1f}" font-size="11" fill="{MUTE}" text-anchor="end">'
                     f'{tick // 1_000_000}M</text>')
        bw = (pw - 40) / 8
        for i, c in enumerate(counts):
            bh = max(ph * c / vmax, 2)
            x = x0 + 40 + i * bw + 2
            y = top + ph - bh
            b.append(f'<path d="M{x:.1f} {top + ph} V{y + 4:.1f} q0 -4 4 -4 H{x + bw - 8:.1f} q4 0 4 4 V{top + ph} Z" '
                     f'fill="{BLUE}"><title>partition {i}: {c:,} rows</title></path>')
            b.append(f'<text x="{x + (bw - 4) / 2:.1f}" y="{top + ph + 16}" font-size="11" fill="{MUTE}" '
                     f'text-anchor="middle">{i}</text>')
        hi = max(range(8), key=lambda i: counts[i])
        hx = x0 + 40 + hi * bw + bw / 2
        b.append(f'<text x="{hx:.1f}" y="{top + ph - ph * counts[hi] / vmax - 8:.1f}" font-size="12" '
                 f'font-weight="600" fill="{INK}" text-anchor="middle">{counts[hi] / 1e6:.2f}M</text>')
        b.append(f'<text x="{x0 + 40 + (pw - 40) / 2}" y="{top + ph + 36}" font-size="12" fill="{MUTE}" '
                 f'text-anchor="middle">shuffle partition (= one task)</text>')
    save("skew-partitions.svg", w, h, "\n".join(b))


def skew_times():
    text = (EXPECTED / "17_skew.txt").read_text(encoding="utf-8").split("Summary", 1)[1]
    rows = [(n.strip(), float(s)) for n, s in re.findall(r"^\s{2}(\S.*?)\s+([\d.]+)s$", text, re.M)]
    w, top, bh, gap, label_w = 960, 56, 34, 14, 230
    h = top + len(rows) * (bh + gap) + 30
    vmax = max(s for _, s in rows)
    plot = w - label_w - 120
    b = [f'<rect width="{w}" height="{h}" fill="#ffffff"/>',
         f'<text x="40" y="30" font-size="16" font-weight="600" fill="{INK}">Same join, four ways: '
         f'total job time in seconds (local[4], lower is better)</text>']
    for i, (name, secs) in enumerate(rows):
        y = top + i * (bh + gap)
        bw = plot * secs / vmax
        b.append(f'<text x="{label_w}" y="{y + bh / 2 + 5}" font-size="14" fill="{INK}" text-anchor="end">{name}</text>')
        b.append(f'<path d="M{label_w + 12} {y} H{label_w + 12 + bw - 4:.1f} q4 0 4 4 V{y + bh - 4} q0 4 -4 4 '
                 f'H{label_w + 12} Z" fill="{BLUE}"><title>{name}: {secs}s</title></path>')
        b.append(f'<text x="{label_w + 20 + bw:.1f}" y="{y + bh / 2 + 5}" font-size="14" font-weight="600" '
                 f'fill="{INK}">{secs:.1f}s</text>')
    save("skew-times.svg", w, h, "\n".join(b))


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    terminals()
    shuffle_diagram()
    skew_partitions()
    skew_times()
