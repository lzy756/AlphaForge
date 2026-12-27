"""Step G (pulse): new suffix-only collection for b and supplemental CJ.

Sources and exact benchmarks:
* b: 10jqka iNews daily ``进口大豆港口价格汇总`` table, exact ``日照港``
  column ``港口分销价`` in 元/吨.  Article timestamp and in-page
  ``最新更新时间`` must both be on the article day, Shanghai time <=18:00;
  the later of the two is stored as ``published_at``.
* CJ: HuaTai Futures morning report exact line
  ``现货方面，河北一级灰枣现货价格`` in 元/公斤, converted x1000 to CNY/t,
  attributed to the publication date (same screen as existing CJ).

Everything is cached under data/raw/rolling/spot8/pulse/cache.  Default run is
offline replay; pass --fetch to serially download missing public seed pages.
Rows already accepted in data/raw/rolling/spot8/verified/accepted_rows.csv for
the same URL/date are skipped, except rows whose evidence already lives in this
suffix's own cache (idempotent rerun after acceptance keeps them); nonmatches
go to references.csv.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import re
import time
from decimal import Decimal
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "pulse"
CACHE_DIR = OUT_DIR / "cache"
B_CACHE = CACHE_DIR / "b"
CJ_CACHE = CACHE_DIR / "cj"
SEED_B = PROJECT_ROOT / "config" / "spot8_seeds" / "pulse_b.txt"
SEED_CJ = PROJECT_ROOT / "config" / "spot8_seeds" / "pulse_cj.txt"
SCREENED_SEEDS = (
    PROJECT_ROOT / "config" / "spot8_seeds" / "s_ap.txt",
    PROJECT_ROOT / "config" / "spot8_seeds" / "s_cj.txt",
)
ACCEPTED_PATH = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
REAL_RETURNS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
AUDIT_PATH = OUT_DIR / "audit.json"

QUOTE_FIELDS = [
    "symbol", "trade_date", "spot_price", "unit", "published_at", "source",
    "url", "grade", "location", "tax", "evidence",
]
REFERENCE_FIELDS = [
    "symbol", "trade_date", "spot_price", "unit", "raw_value", "raw_unit",
    "published_at", "source", "url", "grade", "location", "tax", "reason",
    "evidence",
]

B_SOURCE = "同花顺iNews_进口大豆港口价格汇总"
B_GRADE = "进口大豆（日照港港口分销价）"
B_LOCATION = "日照港"
CJ_SOURCE = "华泰期货_河北一级灰枣早报_按发布日"
CJ_GRADE = "一级灰枣（未注明采价时刻，可能引用前一日）"
CJ_LOCATION = "河北"
CJ_PHRASE = "河北一级灰枣现货价格"
CJ_RE = re.compile(
    r"(?:现货方面[，,：:]?\s*)?(?:据钢联数据[，,]?\s*)?河北一级灰枣现货价格\s*(\d+(?:\.\d+)?)\s*"
    r"(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/公斤"
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.5",
}
BLOCK_STATUSES = {403, 429, 451, 503}


def rel_path(path: Path | str) -> str:
    p = Path(path)
    try:
        return p.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except (ValueError, OSError):
        return p.as_posix()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def dec_str(value: Decimal) -> str:
    value = value.normalize()
    if value == value.to_integral_value():
        return str(value.quantize(Decimal("1")))
    return format(value, "f")


def norm_text(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    return re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()


def read_url_list(path: Path) -> list[str]:
    if not path.exists():
        return []
    urls: list[str] = []
    seen: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        url = line.strip()
        if url and url not in seen:
            seen.add(url)
            urls.append(url)
    return urls


def cache_path(kind: str, url: str) -> Path:
    base = B_CACHE if kind == "b" else CJ_CACHE
    slug = url.rstrip("/").split("/")[-1].replace(".shtml", "")
    if kind == "b":
        m = re.search(r"/(c\d+)\.shtml", url)
        slug = m.group(1) if m else slug
    return base / f"{slug}.html"


def fetch_missing(urls: list[str], kind: str, delay: float, timeout: float = 25.0) -> tuple[int, list[str]]:
    """Serially fetch missing pages. Stop the batch on block status."""
    target_dir = B_CACHE if kind == "b" else CJ_CACHE
    target_dir.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update(HEADERS)
    fetched = 0
    errors: list[str] = []
    for url in urls:
        target = cache_path(kind, url)
        if target.exists() and target.stat().st_size > 1000:
            continue
        try:
            resp = session.get(url, timeout=timeout)
            if resp.status_code in BLOCK_STATUSES:
                errors.append(f"blocked HTTP {resp.status_code}: {url}")
                print(f"[block] HTTP {resp.status_code} {url}", flush=True)
                break
            if resp.status_code != 200:
                errors.append(f"HTTP {resp.status_code}: {url}")
                print(f"[reject] HTTP {resp.status_code} {url}", flush=True)
                continue
            # Public Chinese pages here are UTF-8 even when headers claim
            # ISO-8859-1; decode bytes explicitly to avoid mojibake caches.
            try:
                text = resp.content.decode("utf-8")
            except UnicodeDecodeError:
                text = resp.content.decode("gb18030", errors="replace")
            if any(k in text for k in ("安全验证", "人机验证", "访问过于频繁", "请完成验证")):
                errors.append(f"challenge page: {url}")
                print(f"[block] challenge {url}", flush=True)
                break
            target.write_text(text, encoding="utf-8")
            fetched += 1
            print(f"[fetch] {kind} {resp.status_code} {len(resp.content)}B {url}", flush=True)
        except requests.RequestException as exc:
            errors.append(f"{type(exc).__name__}: {url}")
            print(f"[error] {kind} {type(exc).__name__} {url}", flush=True)
        time.sleep(delay)
    return fetched, errors


def parse_10jqka_bean(html: str, url: str) -> dict:
    """Parse 10jqka 进口大豆港口价格汇总 for 日照港 港口分销价."""
    soup = BeautifulSoup(html, "html.parser")
    title_el = soup.find("title")
    title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True)) if title_el else ""
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()
    ts_matches = re.findall(r"(20\d{2}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", text)
    article_ts = ts_matches[0] if ts_matches else ""
    article_dt = None
    if article_ts:
        try:
            article_dt = dt.datetime.strptime(article_ts, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            article_dt = None
    url_date_m = re.search(r"/(20\d{2})(\d{2})(\d{2})/", url)
    url_date = dt.date(*(int(x) for x in url_date_m.groups())) if url_date_m else None

    update_raw = ""
    update_dt = None
    upd_m = re.search(
        r"最新更新时间[：:]\s*(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})", text
    )
    if upd_m:
        update_raw = upd_m.group(0)
        month, day, hour, minute = (int(x) for x in upd_m.groups())
        ref_year = (article_dt.year if article_dt else
                    (url_date.year if url_date else 2000))
        try:
            update_dt = dt.datetime(ref_year, month, day, hour, minute, 0)
        except ValueError:
            update_dt = None

    unit_declared = bool(re.search(r"单位[：:]\s*元/吨", text))
    header: list[str] = []
    price_idx = -1
    price_cell = ""
    beans_cell = ""
    port_cell = ""
    for tr in soup.find_all("tr"):
        cells = [re.sub(r"\s+", " ", c.get_text(" ", strip=True)).strip()
                 for c in tr.find_all(["th", "td"])]
        if not cells:
            continue
        if any("港口分销价" in c for c in cells) and any("港口" in c for c in cells):
            header = cells
            price_idx = next(i for i, c in enumerate(cells) if "港口分销价" in c)
            continue
        if len(cells) >= 2 and "大豆" in cells[0] and "日照港" in cells[1]:
            beans_cell, port_cell = cells[0], cells[1]
            if price_idx >= 0 and price_idx < len(cells):
                price_cell = cells[price_idx]
            elif len(cells) >= 3:
                price_cell = cells[2]
            break

    price_value = None
    clean_price = price_cell.replace(",", "").replace("，", "").strip()
    if re.fullmatch(r"\d+(?:\.\d+)?", clean_price):
        price_value = Decimal(clean_price)

    matched_phrase = (
        "进口大豆" in text and "港口分销价" in text and "日照港" in text
        and (not header or "品名" in header)
    )
    return {
        "title": title,
        "article_ts": article_ts,
        "article_dt": article_dt,
        "url_date": url_date,
        "update_raw": update_raw,
        "update_dt": update_dt,
        "unit_declared": unit_declared,
        "header": header,
        "beans_cell": beans_cell,
        "port_cell": port_cell,
        "price_cell": price_cell,
        "price_value": price_value,
        "matched_phrase": matched_phrase,
        "raw_text": text[:1200],
    }


def parse_sina_cj(html: str, url: str) -> dict:
    """Parse HuaTai 河北一级灰枣现货价格 from a Sina article."""
    soup = BeautifulSoup(html, "html.parser")
    title_el = soup.find("title")
    title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True)) if title_el else ""
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()
    published_at = ""
    published_dt = None
    for prop in ("bytedance:published_time", "article:published_time"):
        meta = soup.find("meta", attrs={"property": prop})
        content = (meta.get("content") or "").strip() if meta else ""
        if not content:
            continue
        try:
            parsed = dt.datetime.fromisoformat(content)
        except ValueError:
            continue
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(dt.timezone(dt.timedelta(hours=8)))
            parsed = parsed.replace(tzinfo=None)
        published_dt = parsed
        published_at = parsed.strftime("%Y-%m-%d %H:%M:%S")
        break
    if published_dt is None:
        m = re.search(r"published at (20\d{2}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", html)
        if m:
            try:
                published_dt = dt.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
                published_at = m.group(1)
            except ValueError:
                pass

    url_date_m = re.search(r"/(20\d{2})-(\d{2})-(\d{2})/", url)
    url_date = dt.date(*(int(x) for x in url_date_m.groups())) if url_date_m else None
    match = CJ_RE.search(text)
    low = high = midpoint = None
    raw_value = match.group(0) if match else ""
    if match:
        low = Decimal(match.group(1)) * Decimal(1000)
        high = Decimal(match.group(2) or match.group(1)) * Decimal(1000)
        midpoint = (low + high) / Decimal(2)
    idx = text.find(CJ_PHRASE)
    snippet = text[max(0, idx - 120): idx + 260] if idx >= 0 else text[:400]
    return {
        "title": title,
        "text": text,
        "published_at": published_at,
        "published_dt": published_dt,
        "url_date": url_date,
        "match": match is not None,
        "low": low,
        "high": high,
        "midpoint": midpoint,
        "is_range": bool(match and match.group(2)),
        "raw_value": raw_value,
        "snippet": snippet,
        "has_huatai": "华泰期货" in text,
    }


def load_calendar() -> set[str]:
    df = pd.read_parquet(REAL_RETURNS_PATH, columns=["trade_date"])
    return {pd.Timestamp(x).strftime("%Y-%m-%d") for x in df["trade_date"].dropna().unique()}


def load_accepted() -> tuple[set[tuple[str, str]], set[str], set[str]]:
    accepted_dates: set[tuple[str, str]] = set()
    accepted_cj_urls: set[str] = set()
    accepted_all_urls: set[str] = set()
    if not ACCEPTED_PATH.exists():
        return accepted_dates, accepted_cj_urls, accepted_all_urls
    own_prefix = rel_path(OUT_DIR).rstrip("/") + "/"
    with ACCEPTED_PATH.open(encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            evidence = (row.get("evidence") or "").replace("\\", "/")
            if evidence.startswith(own_prefix):
                # Already published from this suffix's own cache: keep re-emitting
                # it on rerun instead of discarding cached evidence.
                continue
            accepted_dates.add((row.get("symbol", ""), row.get("trade_date", "")))
            accepted_all_urls.add(row.get("url", ""))
            if row.get("symbol") == "CJ":
                accepted_cj_urls.add(row.get("url", ""))
    return accepted_dates, accepted_cj_urls, accepted_all_urls


def make_reference(symbol: str, url: str, evidence: str, reason: str, **kw: object) -> dict:
    out = {field: "" for field in REFERENCE_FIELDS}
    out.update({
        "symbol": symbol,
        "trade_date": kw.get("trade_date", ""),
        "spot_price": kw.get("spot_price", ""),
        "unit": kw.get("unit", "CNY/t"),
        "raw_value": kw.get("raw_value", ""),
        "raw_unit": kw.get("raw_unit", ""),
        "published_at": kw.get("published_at", ""),
        "source": kw.get("source", ""),
        "url": url,
        "grade": kw.get("grade", ""),
        "location": kw.get("location", ""),
        "tax": kw.get("tax", ""),
        "reason": reason,
        "evidence": evidence,
    })
    return out


def evaluate_b(url: str, html: str, evidence: str, calendar: set[str], accepted_dates: set[tuple[str, str]]) -> tuple[dict | None, dict | None, dict]:
    p = parse_10jqka_bean(html, url)
    base_ref = dict(
        published_at=p["article_ts"], raw_value=p["price_cell"],
        raw_unit="元/吨", source=B_SOURCE, grade=B_GRADE,
        location=B_LOCATION, tax="未注明",
    )
    trade_date = p["url_date"].isoformat() if p["url_date"] else ""
    reasons: list[str] = []
    if not p["matched_phrase"]:
        reasons.append("缺少进口大豆/日照港/港口分销价表头或正文")
    if not p["unit_declared"]:
        reasons.append("未注明单位：元/吨")
    if p["price_value"] is None:
        reasons.append(f"日照港港口分销价非数值: {p['price_cell']!r}")
    if p["article_dt"] is None:
        reasons.append("缺少文章发布时间")
    if p["update_dt"] is None:
        reasons.append("缺少可解析的最新更新时间")
    if p["url_date"] is None:
        reasons.append("URL缺少文章日期")
    elif p["article_dt"] is not None and p["article_dt"].date() != p["url_date"]:
        reasons.append("文章发布时间与URL日期不一致")
    if p["article_dt"] and p["update_dt"] and p["update_dt"].date() != p["article_dt"].date():
        reasons.append("最新更新时间与文章日期不同日")
    published_dt = None
    if p["article_dt"] and p["update_dt"]:
        published_dt = max(p["article_dt"], p["update_dt"])
    if published_dt is None:
        reasons.append("无法确定较晚发布时间")
    elif published_dt.date() != (p["url_date"] or p["article_dt"].date()):
        reasons.append("较晚发布时间不在文章日")
    elif published_dt.time() > dt.time(18, 0, 0):
        reasons.append(f"较晚发布时间晚于18:00: {published_dt.strftime('%H:%M:%S')}")
    if trade_date and trade_date not in calendar:
        reasons.append("非real_returns交易日")
    if trade_date and ("b", trade_date) in accepted_dates:
        reasons.append("已在accepted_rows.csv存在b同日记录")
    if reasons:
        kw = dict(base_ref)
        kw["trade_date"] = trade_date
        kw["spot_price"] = dec_str(p["price_value"]) if p["price_value"] is not None else ""
        kw["published_at"] = (published_dt.strftime("%Y-%m-%d %H:%M:%S")
                              if published_dt else p["article_ts"])
        ref = make_reference("b", url, evidence, "; ".join(reasons), **kw)
        return None, ref, p
    quote = {
        "symbol": "b",
        "trade_date": trade_date,
        "spot_price": dec_str(p["price_value"]),
        "unit": "CNY/t",
        "published_at": published_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "source": B_SOURCE,
        "url": url,
        "grade": B_GRADE,
        "location": B_LOCATION,
        "tax": "未注明",
        "evidence": evidence,
    }
    meta = {
        "url": url, "trade_date": trade_date,
        "article_ts": p["article_ts"], "update_raw": p["update_raw"],
        "used_published_at": quote["published_at"],
        "price_cell": p["price_cell"], "header": p["header"],
        "evidence_sha256": sha256_file(PROJECT_ROOT / evidence),
    }
    return quote, None, meta


def evaluate_cj(url: str, html: str, evidence: str, calendar: set[str],
                accepted_dates: set[tuple[str, str]], accepted_cj_urls: set[str],
                accepted_all_urls: set[str]) -> tuple[dict | None, dict | None, dict]:
    p = parse_sina_cj(html, url)
    pub_date = p["published_dt"].date().isoformat() if p["published_dt"] else ""
    trade_date = pub_date
    base_ref = dict(
        trade_date=trade_date, published_at=p["published_at"], raw_value=p["raw_value"],
        raw_unit="元/公斤", source=CJ_SOURCE, grade=CJ_GRADE,
        location=CJ_LOCATION, tax="未注明",
    )
    reasons: list[str] = []
    if url in accepted_cj_urls or url in accepted_all_urls:
        reasons.append("URL已在accepted_rows.csv")
    if not p["match"]:
        reasons.append("未匹配现货方面，河北一级灰枣现货价格...元/公斤")
    if p["published_dt"] is None:
        reasons.append("缺少可解析的发布时间")
    if p["url_date"] is None:
        reasons.append("URL缺少文章日期")
    elif p["published_dt"] is not None and p["published_dt"].date() != p["url_date"]:
        reasons.append("发布时间与URL日期不一致")
    if p["published_dt"] is not None:
        if p["published_dt"].time() > dt.time(18, 0, 0):
            reasons.append(f"发布时间晚于18:00: {p['published_at']}")
    if not p["has_huatai"]:
        reasons.append("正文未注明华泰期货来源")
    if trade_date and trade_date not in calendar:
        reasons.append("非real_returns交易日")
    if trade_date and ("CJ", trade_date) in accepted_dates:
        reasons.append("已在accepted_rows.csv存在CJ同日记录")
    if reasons:
        ref = make_reference(
            "CJ", url, evidence, "; ".join(reasons),
            spot_price=dec_str(p["midpoint"]) if p["midpoint"] is not None else "",
            **base_ref,
        )
        ref["raw_value"] = (p["snippet"] if not p["match"] else p["raw_value"])
        return None, ref, p
    grade = CJ_GRADE + ("（区间中点）" if p["is_range"] else "")
    quote = {
        "symbol": "CJ",
        "trade_date": trade_date,
        "spot_price": dec_str(p["midpoint"]),
        "unit": "CNY/t",
        "published_at": p["published_at"],
        "source": CJ_SOURCE,
        "url": url,
        "grade": grade,
        "location": CJ_LOCATION,
        "tax": "未注明",
        "evidence": evidence,
    }
    meta = {
        "url": url, "trade_date": trade_date,
        "published_at": p["published_at"],
        "raw_value": p["raw_value"],
        "low": dec_str(p["low"]), "high": dec_str(p["high"]),
        "midpoint": dec_str(p["midpoint"]), "is_range": p["is_range"],
        "title": p["title"],
        "evidence_sha256": sha256_file(PROJECT_ROOT / evidence),
    }
    return quote, None, meta


def collect(fetch: bool = False, delay: float = 0.8) -> dict:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    B_CACHE.mkdir(parents=True, exist_ok=True)
    CJ_CACHE.mkdir(parents=True, exist_ok=True)
    calendar = load_calendar()
    accepted_dates, accepted_cj_urls, accepted_all_urls = load_accepted()

    b_urls = read_url_list(SEED_B)
    cj_urls = read_url_list(SEED_CJ)
    # Seed-list duplicates that are already accepted CJ are skipped before fetch.
    screened_urls = set()
    for path in SCREENED_SEEDS:
        screened_urls.update(read_url_list(path))
    skipped_cj_duplicates = [
        u for u in cj_urls
        if u in screened_urls and (u in accepted_cj_urls or u in accepted_all_urls)
    ]
    cj_to_fetch = [u for u in cj_urls if u not in set(skipped_cj_duplicates)]
    b_to_fetch = list(b_urls)

    errors: list[str] = []
    fetched_b = fetched_cj = 0
    if fetch:
        fetched_b, err_b = fetch_missing(b_to_fetch, "b", delay)
        errors.extend(err_b)
        fetched_cj, err_cj = fetch_missing(cj_to_fetch, "cj", delay)
        errors.extend(err_cj)

    quotes: list[dict] = []
    references: list[dict] = []
    quote_meta: list[dict] = []
    missing_cache: list[str] = []
    skip_reasons: dict[str, int] = {}

    def bump(reason: str) -> None:
        key = reason.split(":")[0].split(";")[0]
        skip_reasons[key] = skip_reasons.get(key, 0) + 1

    # b
    seen_b_dates: set[str] = set()
    for url in b_urls:
        target = cache_path("b", url)
        if not target.exists():
            missing_cache.append(url)
            continue
        html = target.read_text(encoding="utf-8", errors="ignore")
        ev = rel_path(target)
        quote, ref, meta_or_parse = evaluate_b(url, html, ev, calendar, accepted_dates)
        if quote is not None and quote["trade_date"] in seen_b_dates:
            ref = make_reference(
                "b", url, ev, "同一批次存在重复trade_date（保留首次出现）",
                trade_date=quote["trade_date"], spot_price=quote["spot_price"],
                published_at=quote["published_at"], raw_value=meta_or_parse.get("price_cell", ""),
                raw_unit="元/吨", source=B_SOURCE, grade=B_GRADE,
                location=B_LOCATION, tax="未注明",
            )
            quote = None
        if quote is not None:
            seen_b_dates.add(quote["trade_date"])
            quotes.append(quote)
            quote_meta.append(meta_or_parse)
        elif ref is not None:
            bump(ref["reason"])
            references.append(ref)

    # CJ
    seen_cj_dates: set[str] = set()
    for url in skipped_cj_duplicates:
        target = cache_path("cj", url)
        if target.exists():
            meta = {"url": url, "skipped_reason": "duplicate accepted CJ seed URL"}
            quote_meta.append(meta)
    for url in cj_to_fetch:
        target = cache_path("cj", url)
        if not target.exists():
            missing_cache.append(url)
            continue
        html = target.read_text(encoding="utf-8", errors="ignore")
        ev = rel_path(target)
        quote, ref, parse = evaluate_cj(
            url, html, ev, calendar, accepted_dates, accepted_cj_urls,
            accepted_all_urls,
        )
        if quote is not None and quote["trade_date"] in seen_cj_dates:
            ref = make_reference(
                "CJ", url, ev, "同一批次存在重复trade_date（保留首次出现）",
                trade_date=quote["trade_date"], spot_price=quote["spot_price"],
                published_at=quote["published_at"], raw_value=parse.get("raw_value", ""),
                raw_unit="元/公斤", source=CJ_SOURCE, grade=CJ_GRADE,
                location=CJ_LOCATION, tax="未注明",
            )
            quote = None
        if quote is not None:
            seen_cj_dates.add(quote["trade_date"])
            quotes.append(quote)
            quote_meta.append(parse)
        elif ref is not None:
            bump(ref["reason"])
            references.append(ref)

    quotes.sort(key=lambda r: (r["symbol"], r["trade_date"], r["url"]))
    references.sort(key=lambda r: (r["symbol"], r["trade_date"], r["url"]))

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with QUOTES_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=QUOTE_FIELDS)
        writer.writeheader()
        writer.writerows(quotes)
    with REFERENCES_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REFERENCE_FIELDS)
        writer.writeheader()
        writer.writerows(references)

    per_symbol = {}
    for sym in ("b", "CJ"):
        rows = [r for r in quotes if r["symbol"] == sym]
        per_symbol[sym] = {
            "quotes_rows": len(rows),
            "date_range": [rows[0]["trade_date"], rows[-1]["trade_date"]] if rows else [None, None],
            "references_rows": sum(1 for r in references if r["symbol"] == sym),
        }
    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "scope": ["b", "CJ"],
        "seed_files": {
            "b": rel_path(SEED_B), "b_urls": len(b_urls),
            "cj": rel_path(SEED_CJ), "cj_urls": len(cj_urls),
        },
        "fetch": {
            "enabled": fetch, "delay_seconds": delay,
            "fetched_b": fetched_b, "fetched_cj": fetched_cj,
            "errors": errors,
        },
        "skipped_cj_duplicate_seed_urls": len(skipped_cj_duplicates),
        "missing_cache": missing_cache,
        "quotes_rows": len(quotes),
        "references_rows": len(references),
        "per_symbol": per_symbol,
        "reason_counts": skip_reasons,
        "quotes": quote_meta,
        "notes": [
            "b uses later of article timestamp and in-page 最新更新时间; both must be same day and <=18:00 Shanghai.",
            "CJ is attributed to the article publication date per existing screened methodology; x1000 from 元/公斤.",
            "Rows already present by URL/date in verified/accepted_rows.csv are excluded, except own cached evidence.",
            "Real collection is from public seed pages; no related-article expansion endpoint was available in static HTML.",
        ],
    }
    AUDIT_PATH.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[done] quotes={len(quotes)} references={len(references)} "
        f"b={per_symbol['b']['quotes_rows']} CJ={per_symbol['CJ']['quotes_rows']} "
        f"missing_cache={len(missing_cache)} errors={len(errors)}",
        flush=True,
    )
    for sym in ("b", "CJ"):
        info = per_symbol[sym]
        print(f"[span] {sym} {info['date_range'][0]}..{info['date_range'][1]} "
              f"quotes={info['quotes_rows']} refs={info['references_rows']}", flush=True)
    return audit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect pulse suffix spot quotes for b and CJ.")
    parser.add_argument("--fetch", action="store_true", help="download missing public seed pages")
    parser.add_argument("--delay", type=float, default=0.8, help="seconds between HTTP requests")
    args = parser.parse_args(argv)
    audit = collect(fetch=args.fetch, delay=args.delay)
    return 0 if audit["quotes_rows"] > 0 or args.fetch else 2


if __name__ == "__main__":
    raise SystemExit(main())
