#!/usr/bin/env bash
# Scrape, then commit and push any new snapshot. Called daily by anacron.
set -euo pipefail
cd "$(dirname "$0")"
source .venv/bin/activate
set -a; [ -f .env ] && source .env; set +a

set +e; python scraper/scrape.py; rc=$?; set -e
if [ "$rc" -eq 2 ]; then echo "Blocked by Cloudflare, nothing pushed."; exit 2; fi

git add data/jiji/raw
if ! git diff --cached --quiet; then
  git commit -q -m "data: jiji snapshot $(date +%F)"
  git pull --rebase -q
  git push -q
fi
exit "$rc"
