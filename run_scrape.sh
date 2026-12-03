#!/usr/bin/env bash
# Scrape (resumable), export CSVs about weekly, commit and push. Called daily by anacron.
set -euo pipefail
cd "$(dirname "$0")"
source .venv/bin/activate
set -a; [ -f .env ] && source .env; set +a

EXPORT_FLAG=""
if [ ! -f data/jiji/.last_export ] || [ -n "$(find data/jiji/.last_export -mtime +6)" ]; then
  EXPORT_FLAG="--export"
fi

set +e; python scraper/scrape.py $EXPORT_FLAG; rc=$?; set -e
if [ "$rc" -eq 2 ]; then echo "Blocked by Cloudflare, nothing pushed."; exit 2; fi
[ -n "$EXPORT_FLAG" ] && touch data/jiji/.last_export

git add data/jiji/export
if ! git diff --cached --quiet; then
  git commit -q -m "data: jiji export $(date +%F)"
  git pull --rebase -q
  git push -q
fi
exit "$rc"