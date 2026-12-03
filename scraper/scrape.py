#!/usr/bin/env python3
"""Jiji scraper: one snapshot per category per ISO week.

Safe to run daily: categories that already have a finished snapshot this week are skipped.
Exit codes: 0 ok, 1 some categories failed, 2 blocked by a Cloudflare challenge (run aborted).
"""
import argparse, hashlib, json, logging, os, random, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urljoin

import requests

BASE_SITE = "https://jiji.com.et"
BASE_URL = BASE_SITE + "/api_web/v1/listing"
# Slugs guessed from your old filenames, verify each one against the probe/first run.
CATEGORIES = ["electronics", "vehicles", "real-estate", "mobile-phones-tablets"]
WORKERS = 3
DELAY = (1.5, 3.0)
OUT_DIR = Path(__file__).resolve().parent.parent / "data" / "jiji" / "raw"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": BASE_SITE + "/",
}
log = logging.getLogger("jiji")


class ChallengeError(Exception):
    """Cloudflare is challenging us. We stop instead of retrying."""


def make_session():
    s = requests.Session()
    s.headers.update(HEADERS)
    s.get(BASE_SITE + "/", timeout=30)  # load the homepage first, like a browser would
    return s


def is_challenge(r):
    return r.status_code in (403, 503) and (
        r.headers.get("Cf-Mitigated", "").lower() == "challenge" or "Just a moment" in r.text[:500]
    )


def extract_items(data):
    adv = data.get("adverts_list") or {}
    if isinstance(adv, dict) and isinstance(adv.get("adverts"), list):
        return adv["adverts"]

    def walk(o):
        if isinstance(o, list) and o and isinstance(o[0], dict) and "guid" in o[0]:
            return o
        if isinstance(o, dict):
            for v in o.values():
                found = walk(v)
                if found is not None:
                    return found
        return None

    return walk(data) or []


def fetch_page(session, slug, page, lsmid=None, retries=4):
    """Return the list of items, or None if the page could not be fetched."""
    params = {"slug": slug, "init_page": "true" if page == 1 else "false", "page": page, "webp": "false"}
    if lsmid:
        params["lsmid"] = lsmid
    for attempt in range(retries):
        try:
            time.sleep(random.uniform(*DELAY))
            r = session.get(BASE_URL, params=params, timeout=30)
            if is_challenge(r):
                raise ChallengeError(f"Cloudflare challenge on {slug} page {page}")
            if r.status_code == 200:
                return extract_items(r.json())
            log.warning("%s p%d: HTTP %d", slug, page, r.status_code)
        except ChallengeError:
            raise
        except (requests.RequestException, ValueError) as e:
            log.warning("%s p%d: %s", slug, page, e)
        time.sleep(2 ** attempt * 3)
    return None


def hash_id(value, salt):
    if value is None:
        return None
    return hashlib.sha256((salt + str(value)).encode()).hexdigest()[:16]


def image_urls(images):
    out = []
    for im in images or []:
        out.append(im if isinstance(im, str) else (im.get("url") or im.get("src") or "") if isinstance(im, dict) else "")
    return [u for u in out if u]


def normalize(item, slug, scraped_at, salt):
    price_obj = item.get("price_obj") or {}
    condition = next((a.get("value") for a in item.get("attrs") or [] if a.get("name") == "Condition"), None)
    return {
        "guid": item.get("guid"),
        "category": slug,
        "title": item.get("title"),
        "price": price_obj.get("value"),
        "price_text": item.get("price_title"),
        "currency": price_obj.get("currency") or "ETB",
        "condition": condition,
        "region": item.get("region_name"),
        "region_id": item.get("region_id"),
        "city": item.get("region_parent_name"),
        "url": urljoin(BASE_SITE, item.get("url", "")),
        "images": image_urls(item.get("images")),
        "count_images": item.get("count_images"),
        "seller_hash": hash_id(item.get("user_id"), salt),  # raw user_id is never stored
        "status": item.get("status"),
        "scraped_at": scraped_at,
    }


def done_this_week(slug, today, out_dir=OUT_DIR):
    """True if a finished snapshot for this ISO week exists (partial files never count)."""
    for f in (out_dir / slug).glob("*.jsonl"):
        try:
            d = date.fromisoformat(f.stem)
        except ValueError:
            continue
        if d.isocalendar()[:2] == today.isocalendar()[:2]:
            return True
    return False


def scrape_category(session, slug, salt, max_pages=None, lsmid=None, out_dir=OUT_DIR):
    scraped_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    final = out_dir / slug / f"{scraped_at[:10]}.jsonl"
    part = final.with_suffix(".jsonl.part")
    final.parent.mkdir(parents=True, exist_ok=True)

    seen, total, page, bad, finished = set(), 0, 1, 0, False
    try:
        with open(part, "w", encoding="utf-8") as f, ThreadPoolExecutor(WORKERS) as pool:
            while True:
                if max_pages is not None and page > max_pages:
                    finished = True
                    break
                last = page + WORKERS - 1 if max_pages is None else min(page + WORKERS - 1, max_pages)
                pages = list(range(page, last + 1))
                results = list(pool.map(lambda p: fetch_page(session, slug, p, lsmid), pages))
                page = last + 1
                if all(r is None for r in results):
                    bad += 1
                    if bad >= 2:
                        log.error("%s: repeated failures, giving up", slug)
                        break
                    continue
                bad = 0
                new = 0
                for items in results:
                    for item in items or []:
                        g = item.get("guid")
                        if g and g not in seen:
                            seen.add(g)
                            f.write(json.dumps(normalize(item, slug, scraped_at, salt), ensure_ascii=False) + "\n")
                            new += 1
                total += new
                log.info("%s pages %d-%d: %d new, %d total", slug, pages[0], pages[-1], new, total)
                if new == 0:
                    finished = True  # category exhausted
                    break
    finally:
        if finished and total > 0:
            os.replace(part, final)
        elif part.exists():
            part.unlink()
    if finished and total > 0:
        log.info("%s: saved %d rows -> %s", slug, total, final)
    return finished and total > 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--categories", nargs="+", default=CATEGORIES)
    ap.add_argument("--max-pages", type=int, default=None, help="limit pages per category (for testing)")
    ap.add_argument("--force", action="store_true", help="ignore the weekly skip check")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    salt = os.environ.get("JIJI_SALT")
    if not salt:
        log.error("Set JIJI_SALT (a secret string) so seller hashes stay stable across runs.")
        return 1
    lsmid = os.environ.get("JIJI_LSMID")

    todo = [c for c in args.categories if args.force or not done_this_week(c, date.today())]
    for c in set(args.categories) - set(todo):
        log.info("%s: already scraped this week, skipping", c)
    if not todo:
        return 0

    try:
        session = make_session()
        failed = [c for c in todo if not scrape_category(session, c, salt, args.max_pages, lsmid)]
    except ChallengeError as e:
        log.error("%s. Stopping; not retrying against a block.", e)
        return 2
    except requests.RequestException as e:
        log.error("Network error: %s", e)
        return 1
    if failed:
        log.error("Failed categories: %s", ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
