"""Screenshot the Spark UI of a running lesson with headless Edge (for the course page images).

Start a lesson with the UI held open, then run this script:
    docker exec -e HOLD_UI=900 tini-glue spark-submit lessons/17_skew.py    (or 16_shuffle.py)
    python scripts/capture_spark_ui.py
"""
import json
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "images" / "pyspark"
UI = "http://localhost:4040"
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"


def get(path):
    with urllib.request.urlopen(UI + path, timeout=10) as r:
        return json.load(r)


def shot(url, name, width=1440, height=1100):
    out = OUT / name
    subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--hide-scrollbars",
                    f"--window-size={width},{height}", "--virtual-time-budget=5000",
                    f"--screenshot={out}", url], check=True, capture_output=True)
    print(f"{name:40s} <- {url}")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    app = get("/api/v1/applications")[0]["id"]
    base = f"/api/v1/applications/{app}"
    jobs = get(f"{base}/jobs")
    by_group = {}
    for j in jobs:
        by_group.setdefault(j.get("jobGroup"), []).extend(j["stageIds"])

    def biggest_stage(group):
        """The stage of a job group that read the most shuffle data (the join stage)."""
        best = None
        for sid in set(by_group[group]):
            try:
                st = get(f"{base}/stages/{sid}")[0]
            except Exception:
                continue
            if st["status"] == "COMPLETE" and (best is None or st["shuffleReadBytes"] > best["shuffleReadBytes"]):
                best = st
        return best

    sql = get(f"{base}/sql?details=false&offset=0&length=200")

    def sql_id(group):
        job_ids = {j["jobId"] for j in jobs if j.get("jobGroup") == group}
        for ex in sql:
            if job_ids & set(ex.get("successJobIds", [])):
                return ex["id"]
        sys.exit(f"no SQL execution for {group}")

    if "groupby" in by_group:                     # lesson 16
        shot(f"{UI}/SQL/execution/?id={sql_id('groupby')}", "ui-sql-groupby.png", height=1900)
        shot(f"{UI}/stages/", "ui-stages.png", height=1000)
        return
    skew = biggest_stage("skewed join")
    aqe = biggest_stage("aqe skew join")
    shot(f"{UI}/jobs/", "ui-jobs.png", height=900)
    shot(f"{UI}/stages/stage/?id={skew['stageId']}&attempt=0", "ui-skewed-stage.png", height=1250)
    shot(f"{UI}/stages/stage/?id={aqe['stageId']}&attempt=0", "ui-aqe-stage.png", height=1250)
    shot(f"{UI}/SQL/execution/?id={sql_id('skewed join')}", "ui-sql-sortmerge.png", height=1700)
    shot(f"{UI}/SQL/execution/?id={sql_id('broadcast join')}", "ui-sql-broadcast.png", height=1100)


if __name__ == "__main__":
    main()
