"""Collect additional SMM Shanxi alumina index (ao) flashes into suffix ox.

Extends approved ao rows (SMM山西氧化铝指数) by walking public SMM news
search pages with several public search terms. Only cached HTML is evidence;
fetch is serial and modest. Offline parsing is the default when ``--fetch``
is omitted.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import math
import os
import random
import re
import time
import urllib.parse
import uuid
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "raw" / "rolling" / "spot8" / "ox"
CACHE = OUT / "cache" / "search"
PREV_ACCEPTED = ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
REAL_RETURNS = ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
SEARCH_URL = "https://news.smm.cn/search"
CHINA_TZ = dt.timezone(dt.timedelta(hours=8))
CUTOFF = dt.time(18, 0, 0)
TERMS = ["SMM氧化铝指数", "SMM山西氧化铝指数", "山西氧化铝指数", "山西氧化铝", "山西地区氧化铝"]
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)

QP_HEADERS = [
    "symbol", "trade_date", "spot_price", "unit", "published_at", "source",
    "url", "grade", "location", "tax", "evidence",
]
REF_HEADERS = QP_HEADERS + ["reason", "raw_title"]
BENCH = {
    "symbol": "ao",
    "unit": "CNY/t",
    "grade": "氧化铝现货（SMM山西氧化铝指数）",
    "location": "山西",
    "tax": "未注明（来源未明示）",
    "source": "SMM_live_flash_search",
}
PRICE_RE = re.compile(r"SMM山西氧化铝指数报([0-9]+(?:\.[0-9]+)?)元/吨")
DATE_Y_RE = re.compile(r"(\d{4})年(\d{1,2})月(\d{1,2})日")
DATE_MD_RE = re.compile(r"(?<!\d)(\d{1,2})月(\d{1,2})日")
STALE_RE = re.compile(r"昨日|上周|前日|周度|上周五|月均|年度|预测|预计|累计|平均")


def strip_tags(text: str | None) -> str:
    if not text:
        return ""
    return re.sub(r"\s+", " ", BeautifulSoup(text, "lxml").get_text(" ", strip=True)).strip()


def rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def fetch_term(term: str, max_pages: int, min_date: dt.date, delay: float) -> dict:
    """Fetch missing pages of one SMM search term, newest first, cached."""
    d = CACHE / re.sub(r"[^\w\u4e00-\u9fff-]+", "_", term)
    d.mkdir(parents=True, exist_ok=True)
    sess = requests.Session()
    sess.trust_env = False
    sess.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})
    live = cache_hits = 0
    stop = "max_pages"
    total = None
    for page in range(1, max_pages + 1):
        cp = d / f"p{page:03d}.html"
        if cp.exists():
            html = cp.read_text(encoding="utf-8", errors="replace")
            cache_hits += 1
        else:
            url = SEARCH_URL + "?" + urllib.parse.urlencode(
                {"keywords": term, "type": "94", "field": "7", "page": str(page)}
            )
            try:
                r = sess.get(url, timeout=30)
            except requests.RequestException:
                stop = "request_error"
                break
            if r.status_code != 200:
                stop = f"http_{r.status_code}"
                break
            html = r.text
            cp.write_text(html, encoding="utf-8")
            live += 1
            time.sleep(delay + random.uniform(0.0, 0.2))
        parsed = parse_search_html(html)
        if not parsed["ok"]:
            stop = parsed["reason"]
            break
        total = parsed["length"]
        items = parsed["items"]
        dates = []
        for it in items:
            try:
                dates.append(
                    dt.datetime.fromtimestamp(int(it["pubDate"]), CHINA_TZ).date()
                )
            except (KeyError, TypeError, ValueError):
                pass
        if not items:
            stop = "empty_page"
            break
        if dates and min(dates) < min_date:
            stop = "reached_min_date"
            break
        if total is not None and page * 10 >= total:
            stop = "last_page"
            break
    return {"term": term, "pages_live": live, "pages_cached": cache_hits, "total": total, "stop": stop}


def parse_search_html(html: str) -> dict:
    marker = 'id="__NEXT_DATA__"'
    i = html.find(marker)
    if i < 0:
        return {"ok": False, "reason": "next_data_missing", "items": [], "length": 0}
    j = html.find(">", i) + 1
    k = html.find("</script>", j)
    if j <= 0 or k < 0:
        return {"ok": False, "reason": "next_data_broken", "items": [], "length": 0}
    try:
        d = json.loads(html[j:k])
        sp = d["props"]["pageProps"]["searchListProps"]
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "reason": f"next_data_error:{exc!r}", "items": [], "length": 0}
    return {"ok": True, "reason": "", "items": sp.get("newsListList") or [], "length": int(sp.get("length") or 0)}


def explicit_date_matches(text: str, trade_date: dt.date) -> tuple[bool, bool]:
    """Return (has_date, month_day_matches) for first explicit Chinese date."""
    m = DATE_Y_RE.search(text)
    if m:
        return True, (int(m.group(2)), int(m.group(3))) == (trade_date.month, trade_date.day)
    m = DATE_MD_RE.search(text)
    if m:
        return True, (int(m.group(1)), int(m.group(2))) == (trade_date.month, trade_date.day)
    return False, False


def parse_item(item: dict, evidence: str, min_date: dt.date, max_date: dt.date) -> dict:
    try:
        pub = dt.datetime.fromtimestamp(int(item["pubDate"]), CHINA_TZ).replace(tzinfo=None)
    except (KeyError, TypeError, ValueError):
        return {"ok": False, "reason": "missing_pub_timestamp"}
    pub_iso = pub.strftime("%Y-%m-%d %H:%M:%S")
    trade_date = pub.date()
    title = strip_tags(item.get("title"))
    profile = strip_tags(item.get("profile"))
    nid = str(item.get("newsId") or "")
    base = {
        "symbol": "ao", "trade_date": trade_date.isoformat(), "published_at": pub_iso,
        "url": f"https://news.smm.cn/live/detail/{nid}", "evidence": evidence,
        "title": title, "profile": profile,
    }
    if trade_date < min_date or trade_date > max_date:
        return {**base, "ok": False, "reason": "outside_target_window"}
    if STALE_RE.search(profile):
        return {**base, "ok": False, "reason": "stale_or_weekly_wording"}
    for label, s in (("title", title), ("profile", profile)):
        has, ok = explicit_date_matches(s, trade_date)
        if has and not ok:
            return {**base, "ok": False, "reason": f"{label}_date_mismatch"}
    if not (explicit_date_matches(title, trade_date)[0] or explicit_date_matches(profile, trade_date)[0]):
        return {**base, "ok": False, "reason": "missing_explicit_date"}
    m = PRICE_RE.search(re.sub(r"\s+", "", profile))
    if not m:
        return {**base, "ok": False, "reason": "missing_smm_shanxi_index"}
    price = float(m.group(1))
    if not math.isfinite(price) or not (1000.0 <= price <= 10000.0):
        return {**base, "ok": False, "reason": "price_out_of_range", "price": price}
    if pub.time() > CUTOFF:
        return {**base, "ok": False, "reason": "published_after_1800", "price": price}
    obs = {
        "symbol": BENCH["symbol"], "trade_date": trade_date.isoformat(),
        "spot_price": fmt(price), "unit": BENCH["unit"], "published_at": pub_iso,
        "source": BENCH["source"], "url": base["url"], "grade": BENCH["grade"],
        "location": BENCH["location"], "tax": BENCH["tax"], "evidence": evidence,
    }
    return {**base, "ok": True, "reason": "", "price": price, "observation": obs}


def fmt(value: float) -> str:
    if abs(value - round(value)) < 1e-9:
        return str(int(round(value)))
    return f"{value:.6f}".rstrip("0").rstrip(".")


def load_approved_dates() -> set[str]:
    if not PREV_ACCEPTED.exists():
        return set()
    df = pd.read_csv(PREV_ACCEPTED)
    if "symbol" not in df.columns or "trade_date" not in df.columns:
        return set()
    return set(df.loc[df["symbol"] == "ao", "trade_date"].astype(str))


def load_calendar(min_date: dt.date, max_date: dt.date) -> set[str]:
    if not REAL_RETURNS.exists():
        return set()
    s = set(pd.read_parquet(REAL_RETURNS, columns=["trade_date"])["trade_date"].astype(str))
    return {d for d in s if min_date.isoformat() <= d <= max_date.isoformat()}


def build(min_date: dt.date, max_date: dt.date) -> dict:
    approved = load_approved_dates()
    calendar = load_calendar(min_date, max_date)
    by_date: dict[str, list[dict]] = {}
    refs: list[dict] = []
    seen_items: set[str] = set()
    pages = 0
    for cp in sorted(CACHE.glob("*/p*.html")):
        pages += 1
        parsed = parse_search_html(cp.read_text(encoding="utf-8", errors="replace"))
        if not parsed["ok"]:
            continue
        for it in parsed["items"]:
            nid = str(it.get("newsId") or "")
            if not nid or nid in seen_items:
                continue
            seen_items.add(nid)
            p = parse_item(it, rel(cp), min_date, max_date)
            td = p.get("trade_date", "")
            if td in approved:
                continue
            if not p["ok"]:
                refs.append({
                    "symbol": "ao", "trade_date": td,
                    "spot_price": fmt(p["price"]) if isinstance(p.get("price"), (int, float)) else "",
                    "unit": BENCH["unit"] if p.get("price") is not None else "",
                    "published_at": p.get("published_at", ""), "source": BENCH["source"],
                    "url": p.get("url", ""), "grade": BENCH["grade"],
                    "location": BENCH["location"], "tax": BENCH["tax"],
                    "evidence": p.get("evidence", ""), "reason": p.get("reason", "rejected"),
                    "raw_title": p.get("title", ""),
                })
                continue
            if calendar and td not in calendar:
                refs.append({
                    "symbol": "ao", "trade_date": td, "spot_price": fmt(p["price"]),
                    "unit": BENCH["unit"], "published_at": p["published_at"],
                    "source": BENCH["source"], "url": p["url"], "grade": BENCH["grade"],
                    "location": BENCH["location"], "tax": BENCH["tax"],
                    "evidence": p["evidence"], "reason": "not_trading_day",
                    "raw_title": p["title"],
                })
                continue
            by_date.setdefault(td, []).append(p)
    quotes: list[dict] = []
    for td, rows in sorted(by_date.items()):
        prices = {round(float(r["price"]), 6) for r in rows}
        if len(prices) > 1:
            for r in rows:
                refs.append({
                    "symbol": "ao", "trade_date": td, "spot_price": fmt(r["price"]),
                    "unit": BENCH["unit"], "published_at": r["published_at"],
                    "source": BENCH["source"], "url": r["url"], "grade": BENCH["grade"],
                    "location": BENCH["location"], "tax": BENCH["tax"],
                    "evidence": r["evidence"], "reason": "conflicting_same_day_values",
                    "raw_title": r["title"],
                })
            continue
        chosen = sorted(rows, key=lambda x: x["published_at"])[0]
        quotes.append(chosen["observation"])
    quotes.sort(key=lambda r: r["trade_date"])
    refs.sort(key=lambda r: (r["trade_date"], r["published_at"], r["reason"]))
    return {"quotes": quotes, "references": refs, "approved": approved, "calendar": calendar,
            "cache_pages": pages, "raw_items": len(seen_items)}


def write_csv(path: Path, rows: list[dict], headers: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=headers, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        w.writerows({k: r.get(k, "") for k in headers} for r in rows)
    os.replace(tmp, path)


def validate(quotes: list[dict], approved: set[str]) -> None:
    seen: set[str] = set()
    for r in quotes:
        td = r["trade_date"]
        if td in seen:
            raise ValueError(f"duplicate trade_date: {td}")
        seen.add(td)
        if td in approved:
            raise ValueError(f"overlaps approved date: {td}")
        if r["published_at"][:10] != td or r["published_at"][11:] > "18:00:00":
            raise ValueError(f"time lock violation: {r}")
        if not r["evidence"].startswith("data/raw/rolling/spot8/ox/"):
            raise ValueError(f"evidence outside ox area: {r}")
        if not (ROOT / r["evidence"]).exists():
            raise ValueError(f"evidence missing: {r['evidence']}")
        if r["location"] != "山西" or "SMM山西氧化铝指数" not in r["grade"]:
            raise ValueError(f"wrong benchmark: {r}")
        if float(r["spot_price"]) <= 0:
            raise ValueError(f"bad price: {r}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fetch", action="store_true")
    ap.add_argument("--terms", default=",".join(TERMS))
    ap.add_argument("--max-pages", type=int, default=60)
    ap.add_argument("--delay", type=float, default=1.0)
    ap.add_argument("--min-date", default="2024-01-02")
    ap.add_argument("--max-date", default="2026-12-25")
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args(argv)
    min_date = dt.date.fromisoformat(args.min_date)
    max_date = dt.date.fromisoformat(args.max_date)
    out = Path(args.out)
    if not out.is_absolute():
        out = ROOT / out
    fetches = []
    if args.fetch:
        for term in [t.strip() for t in args.terms.split(",") if t.strip()]:
            f = fetch_term(term, args.max_pages, min_date, args.delay)
            fetches.append(f)
            print(f"[fetch] {json.dumps(f, ensure_ascii=False)}", flush=True)
    res = build(min_date, max_date)
    validate(res["quotes"], res["approved"])
    write_csv(out / "quotes.csv", res["quotes"], QP_HEADERS)
    write_csv(out / "references.csv", res["references"], REF_HEADERS)
    q = res["quotes"]
    audit = {
        "worker_suffix": "ox",
        "symbol": "ao",
        "benchmark": BENCH,
        "fetches": fetches,
        "cache_pages": res["cache_pages"],
        "raw_items": res["raw_items"],
        "quotes_rows": len(q),
        "references_rows": len(res["references"]),
        "min_trade_date": q[0]["trade_date"] if q else None,
        "max_trade_date": q[-1]["trade_date"] if q else None,
        "approved_dates_excluded": len(res["approved"]),
        "trading_calendar_days": len(res["calendar"]),
        "reference_reasons": {
            k: sum(1 for r in res["references"] if r["reason"] == k)
            for k in sorted({r["reason"] for r in res["references"]})
        },
    }
    (out / "audit.json").write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
