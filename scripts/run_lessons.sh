#!/usr/bin/env bash
# Run every lesson in the tini-glue container and record its output in pyspark-course/expected/.
# Usage (from the repo root, container started with docker compose up -d):  bash scripts/run_lessons.sh [lesson-prefix]
set -u
cd "$(dirname "$0")/../pyspark-course"
mkdir -p expected output
status=0
for f in lessons/[0-9][0-9]_*.py; do
  case "$(basename "$f")" in "${1:-}"*) ;; *) continue ;; esac
  name=$(basename "$f" .py)
  if docker exec tini-glue spark-submit "$f" > "expected/$name.txt" 2> "output/$name.stderr.txt"; then
    echo "ok    $name"
  else
    echo "FAIL  $name (see pyspark-course/output/$name.stderr.txt)"; status=1
  fi
done
exit $status
