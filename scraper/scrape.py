#!/usr/bin/env python3
"""Jiji scraper v1.

Working store: SQLite (data/jiji/jiji.db, not committed).
Phases per run:  1) list newest-first per category  2) fetch real date_created per new listing
                 3) (optional) export CSVs: data/jiji/export/<category>/<year>.csv
Everything is resumable: stop it any time and run it again.
Exit codes: 0 ok, 1 some failure, 2 blocked by a Cloudflare challenge (run aborted).
"""
import argparse, bisect, csv, hashlib, json, logging, os, random, re, sqlite3, statistics, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests

BASE_SITE = "https://jiji.com.et"
LIST_URL = BASE_SITE + "/api_web/v1/listing"
ITEM_URL = BASE_SITE + "/api_web/v1/item"
CATEGORIES = ["mobile-phones-tablets", "electronics"]  # add more slugs once verified
WORKERS = 3
DELAY = (1.5, 3.0)
DEFAULT_MAX_PAGES = 300      # list pages per category per run (0 = no limit)
DEFAULT_MAX_DETAILS = 2000   # detail fetches per run (0 = no limit)
ANCHORS = 60                 # spread-out detail fetches per run, used to estimate dates by id
ROWS_PER_FILE = 75_000       # keeps each CSV roughly 50 MB, under GitHub's 100 MB file limit
ROOT = Path(__file__).resolve().parent.parent / "data" / "jiji"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": BASE_SITE + "/",
}
log = logging.getLogger("jiji")

COLS = ["guid", "id", "category", "subcategory", "subcategory_slug", "title", "description_snippet",
        "price", "price_text", "currency", "condition", "attrs", "region", "region_id", "city", "url",
        "image_first", "count_images", "promoted", "is_job", "seller_hash", "status",
        "date_created", "date_source", "first_seen", "last_seen"]
EXPORT_COLS = ["guid", "id", "category", "subcategory", "title", "description_snippet", "price", "currency",
               "condition", "attrs", "region", "city", "url", "image_first", "count_images", "promoted",
               "seller_hash", "status", "date_created", "date_source", "first_seen", "last_seen"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS listings (
  guid TEXT PRIMARY KEY, id INTEGER, category TEXT, subcategory TEXT, subcategory_slug TEXT,
  title TEXT, description_snippet TEXT, price REAL, price_text TEXT, currency TEXT, condition TEXT,
  attrs TEXT, region TEXT, region_id INTEGER, city TEXT, url TEXT, image_first TEXT, count_images INTEGER,
  promoted TEXT, is_job INTEGER, seller_hash TEXT, status TEXT,
  date_created TEXT, date_source TEXT, first_seen TEXT, last_seen TEXT);
CREATE INDEX IF NOT EXISTS idx_cat ON listings(category);
CREATE INDEX IF NOT EXISTS idx_pending ON listings(date_source);
CREATE TABLE IF NOT EXISTS price_history (guid TEXT, seen_at TEXT, price REAL);
CREATE INDEX IF NOT EXISTS idx_ph ON price_history(guid);
CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT);
"""


class ChallengeError(Exception):
    """Cloudflare is challenging us. We stop instead of retrying."""


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(path=None):
    path = path or (ROOT / "jiji.db")
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(path))
    db.executescript(SCHEMA)
    return db


def get_state(db, key):
    r = db.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
    return r[0] if r else None


def set_state(db, key, value):
    db.execute("INSERT INTO state VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))
    db.commit()


# ---------- HTTP ----------
def make_session():
    s = requests.Session()
    s.headers.update(HEADERS)
    s.get(BASE_SITE + "/", timeout=30)  # load the homepage first, like a browser would
    return s


def is_challenge(r):
    return r.status_code in (403, 503) and (
        r.headers.get("Cf-Mitigated", "").lower() == "challenge" or "Just a moment" in r.text[:500])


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
    """List of items, or None if the page could not be fetched."""
    params = {"slug": slug, "sort": "new", "init_page": "true" if page == 1 else "false",
              "page": page, "webp": "false"}
    if lsmid:
        params["lsmid"] = lsmid
    for attempt in range(retries):
        try:
            time.sleep(random.uniform(*DELAY))
            r = session.get(LIST_URL, params=params, timeout=30)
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


def fetch_detail(session, guid, retries=3):
    """('ok', iso_date) | ('missing', None) | ('error', None)."""
    for attempt in range(retries):
        try:
            time.sleep(random.uniform(*DELAY))
            r = session.get(f"{ITEM_URL}/{guid}", params={"webp": "false"}, timeout=30)
            if is_challenge(r):
                raise ChallengeError("Cloudflare challenge on item detail")
            if r.status_code in (404, 410):
                return "missing", None
            if r.status_code == 200:
                created = (r.json().get("advert") or {}).get("date_created")
                if created:
                    dt = parsedate_to_datetime(created).astimezone(timezone.utc)
                    return "ok", dt.isoformat(timespec="seconds")
                log.warning("detail %s: no date_created in response", guid)
                return "error", None
            log.warning("detail %s: HTTP %d", guid, r.status_code)
        except ChallengeError:
            raise
        except (requests.RequestException, ValueError, TypeError) as e:
            log.warning("detail %s: %s", guid, e)
        time.sleep(2 ** attempt * 3)
    return "error", None


# ---------- parsing ----------
def hash_id(value, salt):
    return None if value is None else hashlib.sha256((salt + str(value)).encode()).hexdigest()[:16]


def parse_currency(item):
    po = item.get("price_obj") or {}
    if po.get("currency"):
        return po["currency"]
    m = re.match(r"\s*([A-Z]{3})\b", item.get("price_title") or po.get("view") or "")
    return m.group(1) if m else None


def first_image(images):
    for im in images or []:
        u = im if isinstance(im, str) else (im.get("url") if isinstance(im, dict) else None)
        if u:
            return u
    return None


def normalize(item, category, salt):
    po = item.get("price_obj") or {}
    attrs = {a.get("name"): a.get("value") for a in item.get("attrs") or [] if a.get("name")}
    return {
        "guid": item.get("guid"), "id": item.get("id"), "category": category,
        "subcategory": item.get("category_name"), "subcategory_slug": item.get("category_slug"),
        "title": item.get("title"), "description_snippet": item.get("short_description"),
        "price": po.get("value"), "price_text": item.get("price_title"), "currency": parse_currency(item),
        "condition": attrs.get("Condition"),
        "attrs": json.dumps(attrs, ensure_ascii=False, sort_keys=True) if attrs else None,
        "region": item.get("region_name"), "region_id": item.get("region_id"),
        "city": item.get("region_parent_name"),
        "url": (item.get("url") and (BASE_SITE + item["url"] if item["url"].startswith("/") else item["url"]).split("?")[0]),
        "image_first": first_image(item.get("images")), "count_images": item.get("count_images"),
        "promoted": item.get("is_boost") or None, "is_job": int(bool(item.get("is_job"))),
        "seller_hash": hash_id(item.get("user_id"), salt),  # raw user_id is never stored
        "status": item.get("status"),
    }


def upsert(db, rows, now):
    """Insert new listings, refresh known ones, log price changes. Returns number of new listings."""
    new = 0
    insert = f"INSERT INTO listings ({','.join(COLS)}) VALUES ({','.join(':' + c for c in COLS)})"
    for r in rows:
        old = db.execute("SELECT price FROM listings WHERE guid=?", (r["guid"],)).fetchone()
        if old is None:
            new += 1
            db.execute(insert, {**r, "date_created": None, "date_source": None, "first_seen": now, "last_seen": now})
            db.execute("INSERT INTO price_history VALUES (?,?,?)", (r["guid"], now, r["price"]))
        else:
            if old[0] != r["price"]:
                db.execute("INSERT INTO price_history VALUES (?,?,?)", (r["guid"], now, r["price"]))
            db.execute("UPDATE listings SET last_seen=?, price=?, price_text=?, status=?, promoted=?, title=? WHERE guid=?",
                       (now, r["price"], r["price_text"], r["status"], r["promoted"], r["title"], r["guid"]))
    db.commit()
    return new


# ---------- phase 1: listings ----------
def _crawl(db, session, cat, salt, start, max_pages, lsmid, stop_when_quiet, state_key=None, label=""):
    """Fetch list pages from `start`. Returns (next_page, status) where status is one of:
    'ended' (the feed ran out), 'quiet' (two batches with nothing new), 'cap' (page cap reached), 'failed'."""
    page, fetched, bad, quiet, total_new = start, 0, 0, 0, 0
    with ThreadPoolExecutor(WORKERS) as pool:
        while max_pages is None or fetched < max_pages:
            n = WORKERS if max_pages is None else min(WORKERS, max_pages - fetched)
            pages = list(range(page, page + n))
            results = list(pool.map(lambda p: fetch_page(session, cat, p, lsmid), pages))
            ok = []
            for r in results:      # keep only pages before the first failure so none are skipped
                if r is None:
                    break
                ok.append(r)
            if not ok:
                bad += 1
                if bad >= 2:
                    log.error("%s: repeated failures, giving up for now", cat)
                    return page, "failed"
                continue
            bad, now, new, ended = 0, utcnow(), 0, False
            for items in ok:
                if not items:
                    ended = True
                    break
                new += upsert(db, [normalize(i, cat, salt) for i in items if i.get("guid")], now)
            page += len(ok)
            fetched += len(ok)
            total_new += new
            if state_key:
                set_state(db, state_key, page)
            log.info("%s (%s): pages up to %d, %d new this batch, %d new this pass",
                     cat, label, page - 1, new, total_new)
            if ended:
                return page, "ended"
            if stop_when_quiet:
                quiet = quiet + 1 if new == 0 else 0
                if quiet >= 2:
                    return page, "quiet"
    return page, "cap"


def _warn_if_empty(db, cat):
    if db.execute("SELECT COUNT(*) FROM listings WHERE category=?", (cat,)).fetchone()[0] == 0:
        log.warning("%s: no listings found, check that the slug is right", cat)


def scrape_listings(db, session, cat, salt, max_pages, lsmid=None):
    """Pass 1 always starts at the top of the newest-first feed, so listings posted since the last run are
    never missed. Pass 2 keeps filling in older listings until the whole feed has been covered once."""
    done = get_state(db, f"{cat}:backfill_done") == "1"

    log.info("%s: checking the top of the feed for new listings", cat)
    _, status = _crawl(db, session, cat, salt, 1, max_pages, lsmid, True, label="top")
    if status == "failed":
        return False
    if status == "cap":
        log.warning("%s: page cap reached before hitting known listings, there may be a gap", cat)
    if status == "ended":
        _warn_if_empty(db, cat)
        if not done:
            set_state(db, f"{cat}:backfill_done", 1)   # the top pass already reached the end
        return True
    if done:
        return True

    start = int(get_state(db, f"{cat}:next_page") or 1)
    log.info("%s: backfill continues at page %d", cat, start)
    _, status = _crawl(db, session, cat, salt, start, max_pages, lsmid, False, f"{cat}:next_page", "backfill")
    if status == "ended":
        set_state(db, f"{cat}:backfill_done", 1)
        set_state(db, f"{cat}:next_page", 1)
        log.info("%s: backfill reached the end of the feed", cat)
    return status != "failed"


# ---------- phase 2: real dates ----------
def pick_detail_order(db, limit):
    """Anchors first (evenly spread over the whole id range, incl. lowest and highest), then newest-first.
    Anchors give the date estimator observed dates at both ends, so no listing is out of range."""
    pending = [r[0] for r in db.execute("SELECT guid FROM listings WHERE date_source IS NULL ORDER BY id")]
    n = len(pending)
    if n == 0:
        return []
    a = min(ANCHORS, n)
    idx = sorted({round(i * (n - 1) / (a - 1)) for i in range(a)}) if a > 1 else [0]
    anchors = [pending[i] for i in idx]
    taken = set(idx)
    rest = [pending[i] for i in range(n - 1, -1, -1) if i not in taken]
    order = anchors + rest
    return order[:limit] if limit else order


def fill_details(db, session, limit):
    guids = pick_detail_order(db, limit)
    log.info("details: %d listings to fetch dates for", len(guids))
    ok = miss = err = bad = 0
    with ThreadPoolExecutor(WORKERS) as pool:
        for i in range(0, len(guids), 30):
            chunk = guids[i:i + 30]
            results = list(pool.map(lambda g: fetch_detail(session, g), chunk))
            chunk_err = 0
            for g, (status, created) in zip(chunk, results):
                if status == "ok":
                    db.execute("UPDATE listings SET date_created=?, date_source='observed' WHERE guid=?", (created, g))
                    ok += 1
                elif status == "missing":
                    db.execute("UPDATE listings SET date_source='missing' WHERE guid=?", (g,))
                    miss += 1
                else:
                    chunk_err += 1
            db.commit()
            err += chunk_err
            bad = bad + 1 if chunk_err == len(chunk) else 0
            log.info("details: %d done, %d removed, %d errors", ok, miss, err)
            if bad >= 2:
                log.error("details: repeated failures, stopping for now")
                break
    return ok, miss, err


# ---------- phase 3: export ----------
class DateEstimator:
    """Estimate date_created from the numeric id by interpolating between observed (id, date) pairs."""

    def __init__(self, pairs):
        d = {}
        for i, iso in pairs:
            d[i] = datetime.fromisoformat(iso).timestamp()
        self.ids = sorted(d)
        self.ts = [d[i] for i in self.ids]

    def estimate(self, i):
        if len(self.ids) < 20 or i < self.ids[0] or i > self.ids[-1]:
            return None
        k = bisect.bisect_left(self.ids, i)
        if self.ids[k] == i:
            return self.ts[k]
        x0, x1, y0, y1 = self.ids[k - 1], self.ids[k], self.ts[k - 1], self.ts[k]
        return y0 + (y1 - y0) * (i - x0) / (x1 - x0)

    def median_error_days(self):
        errs = []
        for k in range(1, len(self.ids) - 1):
            x0, x1, y0, y1 = self.ids[k - 1], self.ids[k + 1], self.ts[k - 1], self.ts[k + 1]
            guess = y0 + (y1 - y0) * (self.ids[k] - x0) / (x1 - x0)
            errs.append(abs(guess - self.ts[k]) / 86400)
        return statistics.median(errs) if errs else None


PHONE_RE = re.compile(r"(?<!\d)(?:\+?251|0)[\s\-.]*[1-9](?:[\s\-.]*\d){7,8}(?!\d)")


def scrub(text):
    """Remove Ethiopian phone numbers (09.., 07.., +251.., with spaces/dashes) from free text."""
    return PHONE_RE.sub("[phone removed]", text) if isinstance(text, str) else text


def iso_from_ts(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")


def file_hash(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def write_csv_if_changed(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".csv.tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    if path.exists() and file_hash(path) == file_hash(tmp):
        tmp.unlink()
        return False
    os.replace(tmp, path)
    return True


def export(db, export_dir=None, rows_per_file=None):
    export_dir = Path(export_dir or ROOT / "export")
    rows_per_file = rows_per_file or ROWS_PER_FILE
    est = DateEstimator(db.execute(
        "SELECT id, date_created FROM listings WHERE date_source='observed' AND id IS NOT NULL").fetchall())
    err = est.median_error_days()
    log.info("export: %d observed dates to estimate from, median leave-one-out error: %s days",
             len(est.ids), "n/a" if err is None else f"{err:.2f}")
    for cat in [r[0] for r in db.execute("SELECT DISTINCT category FROM listings ORDER BY 1")]:
        by_year = {}
        cur = db.execute("SELECT * FROM listings WHERE category=? ORDER BY id", (cat,))
        names = [d[0] for d in cur.description]
        for tup in cur:
            row = dict(zip(names, tup))
            if row["date_source"] != "observed":
                ts = est.estimate(row["id"]) if row["id"] is not None else None
                row["date_created"] = iso_from_ts(ts) if ts is not None else None
                row["date_source"] = "estimated" if ts is not None else "unknown"
            row["title"], row["description_snippet"] = scrub(row["title"]), scrub(row["description_snippet"])
            year = row["date_created"][:4] if row["date_created"] else "unknown"
            by_year.setdefault(year, []).append([row[c] for c in EXPORT_COLS])
        keep, changed = set(), 0
        for year, rows in sorted(by_year.items()):
            for n in range(0, len(rows), rows_per_file):
                part = n // rows_per_file + 1
                name = f"{year}.csv" if part == 1 else f"{year}_part{part}.csv"
                changed += write_csv_if_changed(export_dir / cat / name, EXPORT_COLS, rows[n:n + rows_per_file])
                keep.add(name)
        changes = db.execute(
            "SELECT p.guid, p.seen_at, p.price FROM price_history p JOIN listings l ON l.guid=p.guid "
            "WHERE l.category=? AND p.guid IN (SELECT guid FROM price_history GROUP BY guid HAVING COUNT(*)>1) "
            "ORDER BY p.guid, p.seen_at", (cat,)).fetchall()
        if changes:
            changed += write_csv_if_changed(export_dir / cat / "price_changes.csv", ["guid", "seen_at", "price"], changes)
            keep.add("price_changes.csv")
        for f in (export_dir / cat).glob("*.csv"):
            if f.name not in keep:
                f.unlink()
        log.info("export: %s: %d files, %d rewritten", cat, len(keep), changed)


# ---------- main ----------
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--categories", nargs="+", default=CATEGORIES)
    ap.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES, help="list pages per category per run, 0 = no limit")
    ap.add_argument("--max-details", type=int, default=DEFAULT_MAX_DETAILS, help="detail fetches per run, 0 = no limit")
    ap.add_argument("--no-details", action="store_true", help="skip phase 2 (dates will be estimated from id)")
    ap.add_argument("--export", action="store_true", help="export CSVs after scraping")
    ap.add_argument("--export-only", action="store_true", help="only export CSVs, no scraping")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    db = connect()

    if not args.export_only:
        salt = os.environ.get("JIJI_SALT")
        if not salt:
            log.error("Set JIJI_SALT (a secret string) so seller hashes stay stable across runs.")
            return 1
        lsmid = os.environ.get("JIJI_LSMID")
        failed = []
        try:
            session = make_session()
            for cat in args.categories:
                if not scrape_listings(db, session, cat, salt, args.max_pages or None, lsmid):
                    failed.append(cat)
            if not args.no_details:
                fill_details(db, session, args.max_details or None)
        except ChallengeError as e:
            log.error("%s. Stopping; not retrying against a block.", e)
            return 2
        except requests.RequestException as e:
            log.error("Network error: %s", e)
            return 1
        if failed:
            log.error("Failed categories: %s", ", ".join(failed))
    if args.export or args.export_only:
        export(db)
    return 1 if (not args.export_only and failed) else 0


if __name__ == "__main__":
    sys.exit(main())