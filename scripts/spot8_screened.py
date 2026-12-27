"""Build the screened extra spot benchmark set (Step R5).

This script consolidates only three narrow, auditable benchmarks into
``data/raw/rolling/spot8/screened/quotes.csv``:

* ``CJ``: HuaTai daily reports' exact line ``河北一级灰枣现货价格`` taken from
  the existing farms archive.  The 2024-10-30 Cuierzhuang market-grade row
  (spot 一级 = futures 二级) is explicitly excluded.  Location is kept at
  province level (河北), and the grade states that the observation time is
  not disclosed and may refer to the preceding day.
* ``PK``: Yinhe Futures' exact line ``全国期货交割标准一级油料米均价`` from
  the farms archive plus the public 10jqka Yinhe morning-report pages.  The
  seed URL list is copied into the raw screened directory for offline reuse;
  duplicate article IDs are de-duplicated.
* ``nr``: Qingdao bonded STR20 warehouse spot benchmarks in CNY/t.  Rows from
  coastal/quotes.csv have priority; unified/quotes.csv ``nr`` rows are added
  only when their source metadata confirms the same STR20 / Qingdao bonded
  benchmark.  ``lu`` and ``ao`` are never included.

By default the command is fully offline and reads only local caches/files.
Use ``--fetch-pk`` to request missing public 10jqka seed pages serially.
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

import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8"
FARMS_DIR = RAW_ROOT / "farms"
COASTAL_DIR = RAW_ROOT / "coastal"
UNIFIED_DIR = RAW_ROOT / "unified"
OUT_DIR = RAW_ROOT / "screened"
PK_CACHE_DIR = OUT_DIR / "cache" / "pk"
PKMORE_RAW = OUT_DIR / "pkmore.txt"
PKMORE_LOG = PROJECT_ROOT / "logs" / "team-spot8-1227" / "pkmore.txt"

QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
METADATA_PATH = OUT_DIR / "raw_metadata.json"
AUDIT_PATH = OUT_DIR / "audit.json"

QUOTE_FIELDS = [
    "symbol", "trade_date", "spot_price", "unit", "published_at", "source",
    "url", "grade", "location", "tax", "evidence",
]
REFERENCE_FIELDS = [
    "symbol", "trade_date", "spot_price", "unit", "published_at", "source",
    "url", "grade", "location", "tax", "evidence", "reason", "raw_text",
]

CJ_SOURCE = "华泰期货_河北一级灰枣早报_按发布日"
CJ_GRADE = "一级灰枣（未注明采价时刻，可能引用前一日）"
CJ_LOCATION = "河北"
CJ_PHRASE = "河北一级灰枣现货价格"
CJ_PRICE_RE = re.compile(
    r"河北一级灰枣现货价格\s*(\d+(?:\.\d+)?)\s*"
    r"(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/公斤"
)

PK_SOURCE = "银河期货_全国期货交割标准一级油料米早评_按发布日"
PK_GRADE = "全国期货交割标准一级油料米均价"
PK_LOCATION = "全国"
PK_PHRASE = "全国期货交割标准一级油料米均价"
PK_PRICE_RE = re.compile(
    r"全国期货交割标准一级油料米均价\s*(\d+(?:\.\d+)?)\s*"
    r"(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/吨"
)
PK_OTHER_RE = re.compile(r"全国油厂一级油料米均价\s*(\d+(?:\.\d+)?)\s*元/吨")

# Explicit stale wording in the *spot* sentence.  "较前一日变动" is a change
# comparison, not a stale observation, and is intentionally not matched.
STALE_RE = re.compile(
    r"昨日|上周|周末|前日|上一?个?交易日|本周|本月|截至|截止|"
    r"\d{4}年\d{1,2}月\d{1,2}日|\d{1,2}月\d{1,2}日"
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.5",
}


def rel_path(path: Path | str) -> str:
    """Project-relative POSIX path for evidence/metadata fields."""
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


def spot_sentence(text: str, phrase: str) -> str:
    """Return the full-stop delimited sentence containing ``phrase``."""
    idx = text.find(phrase)
    if idx < 0:
        return ""
    start = text.rfind("。", 0, idx) + 1
    end = text.find("。", idx)
    if end < 0:
        end = len(text)
    return text[start:end].strip()


def parse_bounds(text: str, phrase: str, pattern: re.Pattern[str],
                 native_unit: str, multiplier: Decimal,
                 target_unit: str = "CNY/t") -> dict | None:
    """Parse a single price or range and return all preserved bounds."""
    match = pattern.search(text)
    if not match:
        return None
    low_native = Decimal(match.group(1))
    high_native = Decimal(match.group(2) or match.group(1))
    low = low_native * multiplier
    high = high_native * multiplier
    midpoint = (low + high) / Decimal(2)
    return {
        "raw_text": spot_sentence(text, phrase) or text.strip(),
        "native_low": dec_str(low_native),
        "native_high": dec_str(high_native),
        "native_unit": native_unit,
        "multiplier": dec_str(multiplier),
        "low": dec_str(low),
        "high": dec_str(high),
        "midpoint": dec_str(midpoint),
        "is_range": low_native != high_native,
        "target_unit": target_unit,
    }


def load_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def time_ok(published_at: str) -> bool:
    """Published <= 18:00 Shanghai on the same date, with parseable time."""
    try:
        stamp = dt.datetime.strptime(published_at, "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return False
    return stamp.time() <= dt.time(18, 0)


def date_of(published_at: str) -> str:
    return published_at[:10]


def ref_row(symbol: str, trade_date: str, source: str, url: str,
            grade: str, location: str, tax: str, evidence: str,
            reason: str, raw_text: str,
            spot_price: str = "", unit: str = "CNY/t",
            published_at: str = "") -> dict:
    return {
        "symbol": symbol,
        "trade_date": trade_date,
        "spot_price": spot_price,
        "unit": unit,
        "published_at": published_at,
        "source": source,
        "url": url,
        "grade": grade,
        "location": location,
        "tax": tax,
        "evidence": evidence,
        "reason": reason,
        "raw_text": raw_text,
    }


def collect_cj(farms_rows: list[dict], farms_meta: dict,
               references: list[dict], quote_meta: list[dict]) -> list[dict]:
    """Filter HuaTai CJ daily summary lines from farms archive."""
    quote_index = {}
    for meta in farms_meta.get("quotes", []):
        if meta.get("symbol") == "CJ":
            quote_index[(meta.get("url"), meta.get("trade_date"))] = meta

    rows: list[dict] = []
    for row in farms_rows:
        if row.get("symbol") != "CJ":
            continue
        meta = quote_index.get((row.get("url"), row.get("trade_date")))
        trade_date = row.get("trade_date", "")
        raw_text = (meta or {}).get("raw_text", "")
        base_ev = row.get("evidence", "")
        if meta is None:
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "missing farms raw_metadata entry", "",
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        if trade_date == "2024-10-30" or "期货二级" in raw_text or "期货二级" in row.get("grade", ""):
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "mixed market grade: 2024-10-30 / 一级（期货二级） is not the exact "
                "河北一级灰枣现货价格 benchmark",
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        if CJ_PHRASE not in raw_text:
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "raw_text lacks explicit 河北一级灰枣现货价格 phrase", raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        sentence = spot_sentence(raw_text, CJ_PHRASE)
        if STALE_RE.search(sentence):
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "explicit stale spot wording in spot sentence: " + sentence,
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        bounds = parse_bounds(raw_text, CJ_PHRASE, CJ_PRICE_RE,
                              "元/公斤", Decimal(1000))
        if bounds is None:
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "no numerical exact-benchmark 河北一级灰枣现货价格", raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        if not time_ok(row.get("published_at", "")):
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "published_at missing or after 18:00 cutoff", raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        cache_file = PROJECT_ROOT / base_ev
        if not cache_file.exists():
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "original cached HTML missing", raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        html = cache_file.read_text(encoding="utf-8", errors="ignore")
        if "华泰期货" not in html:
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "cached article is not attributed to 华泰期货", raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        if Decimal(row.get("spot_price", "0")) != Decimal(bounds["midpoint"]):
            references.append(ref_row(
                "CJ", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "farms spot_price disagrees with raw_text parsed midpoint",
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue

        out = {
            "symbol": "CJ",
            "trade_date": trade_date,
            "spot_price": bounds["midpoint"],
            "unit": "CNY/t",
            "published_at": row.get("published_at", ""),
            "source": CJ_SOURCE,
            "url": row.get("url", ""),
            "grade": CJ_GRADE,
            "location": CJ_LOCATION,
            "tax": row.get("tax") or "未注明",
            "evidence": rel_path(cache_file),
        }
        rows.append(out)
        quote_meta.append({
            **out,
            "origin": "farms_cj_huatai",
            "source_quote_file": rel_path(FARMS_DIR / "quotes.csv"),
            "source_metadata": rel_path(FARMS_DIR / "raw_metadata.json"),
            "original_source": row.get("source", ""),
            "original_grade": row.get("grade", ""),
            "original_location": row.get("location", ""),
            "article_title": meta.get("article_title", ""),
            "raw_text": raw_text,
            "low": bounds["low"],
            "high": bounds["high"],
            "midpoint": bounds["midpoint"],
            "native_low": bounds["native_low"],
            "native_high": bounds["native_high"],
            "native_unit": bounds["native_unit"],
            "multiplier": bounds["multiplier"],
            "is_range": bounds["is_range"],
            "measurement_time_note": (
                "原文未注明采价时刻，可能引用前一日；仅按发布日作为报告基准"
            ),
            "proof": {
                "cached_html": rel_path(cache_file),
                "cached_html_sha256": sha256_file(cache_file),
                "farms_metadata": rel_path(FARMS_DIR / "raw_metadata.json"),
                "farms_quote": rel_path(FARMS_DIR / "quotes.csv"),
            },
        })
    return rows


def pk_article_id(url: str) -> str:
    match = re.search(r"/(c\d+)\.shtml", url)
    if match:
        return match.group(1)
    stem = url.rstrip("/").rsplit("/", 1)[-1]
    stem = re.sub(r"\.shtml.*$", "", stem)
    return re.sub(r"[^A-Za-z0-9_-]", "_", stem)


def load_pkmore_urls(copy_to_raw: bool = True) -> list[str]:
    source = PKMORE_RAW if PKMORE_RAW.exists() else PKMORE_LOG
    if not source.exists():
        return []
    text = source.read_text(encoding="utf-8")
    if copy_to_raw and source != PKMORE_RAW:
        PKMORE_RAW.parent.mkdir(parents=True, exist_ok=True)
        if not PKMORE_RAW.exists() or PKMORE_RAW.read_text(encoding="utf-8") != text:
            PKMORE_RAW.write_text(text, encoding="utf-8")
    return [line.strip() for line in text.splitlines()
            if line.strip().startswith("http")]


def fetch_missing_pk_pages(urls: list[str], delay: float = 1.0,
                           timeout: float = 25.0) -> None:
    """Serially fetch only missing public 10jqka pages into the raw cache."""
    PK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update(HEADERS)
    for url in urls:
        aid = pk_article_id(url)
        target = PK_CACHE_DIR / f"{aid}.html"
        if target.exists() and target.stat().st_size > 1000:
            continue
        try:
            resp = session.get(url, timeout=timeout)
            if resp.status_code == 200:
                if not resp.encoding or resp.encoding.lower() == "iso-8859-1":
                    resp.encoding = resp.apparent_encoding or "utf-8"
                target.write_text(resp.text, encoding="utf-8")
                print(f"[fetch] {resp.status_code} {len(resp.content)}B {url}")
            else:
                print(f"[reject] HTTP {resp.status_code} {url}")
        except requests.RequestException as exc:
            print(f"[fetch-error] {type(exc).__name__}: {url}")
        time.sleep(delay)


def html_text(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    return "\n".join(part.strip() for part in soup.stripped_strings)


def parse_pk_html(html: str, url: str) -> dict:
    """Extract time, attribution and exact PK benchmark from a 10jqka page."""
    text = html_text(html)
    title_match = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
    title = (title_match.group(1).strip() if title_match else "")
    time_match = re.search(r"(20\d{2}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", text)
    published_at = time_match.group(1) if time_match else ""
    url_date_match = re.search(r"/(20\d{2})(\d{2})(\d{2})/", url)
    url_date = ("-".join(url_date_match.groups())
                if url_date_match else "")
    sentence = spot_sentence(text, PK_PHRASE)
    other_match = PK_OTHER_RE.search(text)
    return {
        "title": title,
        "text": text,
        "published_at": published_at,
        "url_date": url_date,
        "sentence": sentence,
        "has_exact": PK_PHRASE in text,
        "has_huatai": "银河期货" in text,
        "other_sentence": spot_sentence(text, "全国油厂一级油料米均价"),
        "other_price": other_match.group(1) if other_match else "",
    }


def collect_pk(farms_rows: list[dict], farms_meta: dict,
               references: list[dict], quote_meta: list[dict],
               meta_extra: dict, fetch_pk: bool = False) -> list[dict]:
    """Collect Yinhe PK exact lines from farms plus cached 10jqka pages."""
    rows: list[dict] = []
    farms_index = {}
    for meta in farms_meta.get("quotes", []):
        if meta.get("symbol") == "PK":
            farms_index[(meta.get("url"), meta.get("trade_date"))] = meta

    for row in farms_rows:
        if row.get("symbol") != "PK":
            continue
        meta = farms_index.get((row.get("url"), row.get("trade_date")))
        trade_date = row.get("trade_date", "")
        raw_text = (meta or {}).get("raw_text", "")
        base_ev = row.get("evidence", "")
        if meta is None or PK_PHRASE not in raw_text:
            references.append(ref_row(
                "PK", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "farms row lacks exact 全国期货交割标准一级油料米均价 phrase",
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        sentence = spot_sentence(raw_text, PK_PHRASE)
        if STALE_RE.search(sentence):
            references.append(ref_row(
                "PK", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "explicit stale spot wording: " + sentence, raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        bounds = parse_bounds(raw_text, PK_PHRASE, PK_PRICE_RE,
                              "元/吨", Decimal(1))
        if bounds is None:
            references.append(ref_row(
                "PK", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "no numerical exact-benchmark 全国期货交割标准一级油料米均价",
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        if not time_ok(row.get("published_at", "")):
            references.append(ref_row(
                "PK", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "published_at missing or after 18:00 cutoff", raw_text,
                row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        cache_file = PROJECT_ROOT / base_ev
        if not cache_file.exists() or "银河期货" not in cache_file.read_text(
                encoding="utf-8", errors="ignore"):
            references.append(ref_row(
                "PK", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "cached article missing or not attributed to 银河期货",
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue
        if Decimal(row.get("spot_price", "0")) != Decimal(bounds["midpoint"]):
            references.append(ref_row(
                "PK", trade_date, row.get("source", ""), row.get("url", ""),
                row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), base_ev,
                "farms spot_price disagrees with raw_text parsed midpoint",
                raw_text, row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
            continue

        out = {
            "symbol": "PK",
            "trade_date": trade_date,
            "spot_price": bounds["midpoint"],
            "unit": "CNY/t",
            "published_at": row.get("published_at", ""),
            "source": PK_SOURCE,
            "url": row.get("url", ""),
            "grade": PK_GRADE,
            "location": PK_LOCATION,
            "tax": row.get("tax") or "未注明",
            "evidence": rel_path(cache_file),
        }
        rows.append(out)
        quote_meta.append({
            **out,
            "origin": "farms_pk_yinhe",
            "source_quote_file": rel_path(FARMS_DIR / "quotes.csv"),
            "source_metadata": rel_path(FARMS_DIR / "raw_metadata.json"),
            "article_title": meta.get("article_title", ""),
            "raw_text": raw_text,
            "low": bounds["low"],
            "high": bounds["high"],
            "midpoint": bounds["midpoint"],
            "native_low": bounds["native_low"],
            "native_high": bounds["native_high"],
            "native_unit": bounds["native_unit"],
            "multiplier": bounds["multiplier"],
            "is_range": bounds["is_range"],
            "measurement_time_note": (
                "article publication time retained; spot observation time not stated; "
                "treated as publication-date reported benchmark only"
            ),
            "proof": {
                "cached_html": rel_path(cache_file),
                "cached_html_sha256": sha256_file(cache_file),
                "farms_metadata": rel_path(FARMS_DIR / "raw_metadata.json"),
                "farms_quote": rel_path(FARMS_DIR / "quotes.csv"),
            },
        })

    urls = load_pkmore_urls(copy_to_raw=True)
    dedup_urls: dict[str, str] = {}
    unique_urls: list[tuple[str, str]] = []
    for url in urls:
        aid = pk_article_id(url)
        if aid in dedup_urls:
            dedup_urls[aid] = dedup_urls[aid]
            continue
        dedup_urls[aid] = url
        unique_urls.append((aid, url))
    if fetch_pk:
        fetch_missing_pk_pages([u for _, u in unique_urls])

    meta_extra["pk_seed_urls"] = {
        "raw_copy": rel_path(PKMORE_RAW),
        "source_log": rel_path(PKMORE_LOG),
        "input_urls": len(urls),
        "unique_article_ids": len(unique_urls),
        "duplicate_urls": [
            u for u in urls if pk_article_id(u) in dedup_urls
            and dedup_urls[pk_article_id(u)] != u
        ],
        "article_ids": [aid for aid, _ in unique_urls],
    }

    for aid, url in unique_urls:
        cache_file = PK_CACHE_DIR / f"{aid}.html"
        if not cache_file.exists() or cache_file.stat().st_size < 1:
            references.append(ref_row(
                "PK", "", PK_SOURCE, url, PK_GRADE, PK_LOCATION, "未注明",
                rel_path(cache_file),
                "public 10jqka page unavailable in cache (HTTP 404 or not fetched)",
                "",
            ))
            continue
        html = cache_file.read_text(encoding="utf-8", errors="ignore")
        parsed = parse_pk_html(html, url)
        published_at = parsed["published_at"]
        trade_date = date_of(published_at) if published_at else parsed["url_date"]
        if not published_at or not time_ok(published_at):
            references.append(ref_row(
                "PK", trade_date, PK_SOURCE, url, PK_GRADE, PK_LOCATION,
                "未注明", rel_path(cache_file),
                "published_at missing or after 18:00 cutoff", "",
                published_at=published_at,
            ))
            continue
        if parsed["url_date"] and parsed["url_date"] != published_at[:10]:
            references.append(ref_row(
                "PK", trade_date, PK_SOURCE, url, PK_GRADE, PK_LOCATION,
                "未注明", rel_path(cache_file),
                f"article publication date {published_at[:10]} differs from URL date "
                f"{parsed['url_date']}",
                parsed["sentence"], published_at=published_at,
            ))
            continue
        if not parsed["has_huatai"]:
            references.append(ref_row(
                "PK", trade_date, PK_SOURCE, url, PK_GRADE, PK_LOCATION,
                "未注明", rel_path(cache_file),
                "article is not attributed to 银河期货", parsed["sentence"],
                published_at=published_at,
            ))
            continue
        if not parsed["has_exact"]:
            reason = (
                "other benchmark/grades: only 全国油厂一级油料米均价 found, "
                "not 全国期货交割标准一级油料米均价"
                if parsed["other_price"] else
                "no exact 全国期货交割标准一级油料米均价 benchmark"
            )
            references.append(ref_row(
                "PK", trade_date, PK_SOURCE, url, PK_GRADE, PK_LOCATION,
                "未注明", rel_path(cache_file), reason,
                parsed["other_sentence"] or parsed["sentence"],
                parsed["other_price"] or "", published_at=published_at,
            ))
            continue
        sentence = parsed["sentence"]
        if STALE_RE.search(sentence):
            references.append(ref_row(
                "PK", trade_date, PK_SOURCE, url, PK_GRADE, PK_LOCATION,
                "未注明", rel_path(cache_file),
                "explicit stale spot wording: " + sentence, sentence,
                published_at=published_at,
            ))
            continue
        bounds = parse_bounds(sentence, PK_PHRASE, PK_PRICE_RE,
                              "元/吨", Decimal(1))
        if bounds is None:
            references.append(ref_row(
                "PK", trade_date, PK_SOURCE, url, PK_GRADE, PK_LOCATION,
                "未注明", rel_path(cache_file),
                "no numerical exact-benchmark 全国期货交割标准一级油料米均价",
                sentence, published_at=published_at,
            ))
            continue
        out = {
            "symbol": "PK",
            "trade_date": trade_date,
            "spot_price": bounds["midpoint"],
            "unit": "CNY/t",
            "published_at": published_at,
            "source": PK_SOURCE,
            "url": url,
            "grade": PK_GRADE,
            "location": PK_LOCATION,
            "tax": "未注明",
            "evidence": rel_path(cache_file),
        }
        rows.append(out)
        quote_meta.append({
            **out,
            "origin": "10jqka_pk_yinhe_morning_report",
            "article_id": aid,
            "article_title": parsed["title"],
            "source_metadata": rel_path(PKMORE_RAW),
            "raw_text": sentence,
            "low": bounds["low"],
            "high": bounds["high"],
            "midpoint": bounds["midpoint"],
            "native_low": bounds["native_low"],
            "native_high": bounds["native_high"],
            "native_unit": bounds["native_unit"],
            "multiplier": bounds["multiplier"],
            "is_range": bounds["is_range"],
            "measurement_time_note": (
                "article publication time retained; spot observation time not stated; "
                "morning report (早评) treated as publication-date reported benchmark only"
            ),
            "proof": {
                "cached_html": rel_path(cache_file),
                "cached_html_sha256": sha256_file(cache_file),
                "article_id": aid,
                "seed_list": rel_path(PKMORE_RAW),
            },
        })
    return rows


def nr_match_type(row: dict, origin: str) -> tuple[bool, str]:
    """Validate exact Qingdao bonded STR20 warehouse spot benchmark."""
    if row.get("symbol") != "nr":
        return False, "symbol is not nr"
    unit = (row.get("unit") or "").strip()
    if unit not in {"CNY/t", "元/吨"}:
        return False, f"unit {unit!r} is not CNY/t"
    grade = row.get("grade") or ""
    location = row.get("location") or ""
    text = f"{grade} {location}".upper()
    if "STR20" not in text:
        return False, "grade/location lacks STR20"
    if "青岛" not in text:
        return False, "grade/location lacks 青岛"
    if "保税" not in text and "库内" not in text:
        return False, "grade/location lacks 保税/库内"
    if "泰国" not in text and "泰标" not in text and "20号胶" not in text:
        return False, "grade/location lacks Thai STR20 / 20号胶 identity"
    if origin == "coastal":
        if "库内" not in text:
            return False, "coastal STR20 row lacks 库内 warehouse wording"
        if "人民币" not in grade:
            return False, "coastal STR20 row lacks official RMB reference wording"
    if not row.get("source") or not row.get("url") or not row.get("evidence"):
        return False, "source/url/evidence missing"
    if not time_ok(row.get("published_at", "")):
        return False, "published_at missing or after 18:00 cutoff"
    return True, ""


def collect_nr(references: list[dict], quote_meta: list[dict],
               meta_extra: dict) -> list[dict]:
    """Combine coastal nr (priority) and exact-match unified nr rows."""
    coastal_rows = [r for r in load_csv(COASTAL_DIR / "quotes.csv")
                    if r.get("symbol") == "nr"]
    unified_rows = [r for r in load_csv(UNIFIED_DIR / "quotes.csv")
                    if r.get("symbol") == "nr"]

    candidates: dict[str, dict] = {}
    overlaps: list[dict] = []
    for origin, rows, priority in (
        ("coastal", coastal_rows, 1),
        ("unified", unified_rows, 2),
    ):
        for row in rows:
            ok, reason = nr_match_type(row, origin)
            if not ok:
                references.append(ref_row(
                    "nr", row.get("trade_date", ""), row.get("source", ""),
                    row.get("url", ""), row.get("grade", ""),
                    row.get("location", ""), row.get("tax", ""),
                    row.get("evidence", ""), f"{origin} rejected: {reason}",
                    "", row.get("spot_price", ""), row.get("unit", "CNY/t"),
                    row.get("published_at", ""),
                ))
                continue
            evidence_path = PROJECT_ROOT / row.get("evidence", "")
            extra_validation = ""
            if origin == "unified" and evidence_path.exists():
                try:
                    ev = json.loads(evidence_path.read_text(encoding="utf-8"))
                except (ValueError, OSError):
                    ev = {}
                if ev:
                    if ev.get("symbol") not in (None, "nr"):
                        references.append(ref_row(
                            "nr", row.get("trade_date", ""), row.get("source", ""),
                            row.get("url", ""), row.get("grade", ""),
                            row.get("location", ""), row.get("tax", ""),
                            row.get("evidence", ""),
                            f"{origin} rejected: evidence symbol mismatch",
                            "", row.get("spot_price", ""), row.get("unit", "CNY/t"),
                            row.get("published_at", ""),
                        ))
                        continue
                    if ev.get("trade_date") not in (None, row.get("trade_date")):
                        references.append(ref_row(
                            "nr", row.get("trade_date", ""), row.get("source", ""),
                            row.get("url", ""), row.get("grade", ""),
                            row.get("location", ""), row.get("tax", ""),
                            row.get("evidence", ""),
                            f"{origin} rejected: evidence trade_date mismatch",
                            "", row.get("spot_price", ""), row.get("unit", "CNY/t"),
                            row.get("published_at", ""),
                        ))
                        continue
                    parsed_price = (ev.get("parsed") or {}).get("spot_price")
                    if parsed_price is not None and Decimal(str(parsed_price)) != Decimal(
                            row.get("spot_price", "0")):
                        references.append(ref_row(
                            "nr", row.get("trade_date", ""), row.get("source", ""),
                            row.get("url", ""), row.get("grade", ""),
                            row.get("location", ""), row.get("tax", ""),
                            row.get("evidence", ""),
                            f"{origin} rejected: evidence sample price mismatch",
                            "", row.get("spot_price", ""), row.get("unit", "CNY/t"),
                            row.get("published_at", ""),
                        ))
                        continue
                    extra_validation = "unified evidence JSON matches symbol/date/spot"
            out = dict(row)
            out["symbol"] = "nr"
            out["unit"] = "CNY/t"
            trade_date = row.get("trade_date", "")
            meta = {
                **out,
                "origin": f"{origin}_nr",
                "priority": priority,
                "exact_match_type": True,
                "original_source": row.get("source", ""),
                "original_grade": row.get("grade", ""),
                "original_location": row.get("location", ""),
                "original_tax": row.get("tax", ""),
                "original_evidence": row.get("evidence", ""),
                "low": row.get("spot_price", ""),
                "high": row.get("spot_price", ""),
                "midpoint": row.get("spot_price", ""),
                "is_range": False,
                "evidence_exists": evidence_path.exists(),
                "validation": extra_validation or f"{origin} exact STR20 Qingdao bonded RMB match",
                "source_metadata": (
                    [
                        rel_path(COASTAL_DIR / "quotes.csv"),
                        rel_path(COASTAL_DIR / "audit.json"),
                        rel_path(COASTAL_DIR / "manifest.json"),
                    ]
                    if origin == "coastal" else
                    [
                        rel_path(UNIFIED_DIR / "quotes.csv"),
                        rel_path(UNIFIED_DIR / "audit.json"),
                        rel_path(PROJECT_ROOT / row.get("evidence", "")),
                    ]
                ),
            }
            if evidence_path.exists():
                meta.setdefault("proof", {})["evidence_sha256"] = sha256_file(evidence_path)
            existing = candidates.get(trade_date)
            if existing is None:
                candidates[trade_date] = {"row": out, "meta": meta}
            else:
                old_row = existing["row"]
                old_price = Decimal(old_row.get("spot_price", "0"))
                new_price = Decimal(out.get("spot_price", "0"))
                diff = new_price - old_price
                overlaps.append({
                    "symbol": "nr",
                    "trade_date": trade_date,
                    "kept_origin": existing["meta"]["origin"],
                    "kept_source": old_row.get("source", ""),
                    "kept_price": old_row.get("spot_price", ""),
                    "other_origin": origin,
                    "other_source": out.get("source", ""),
                    "other_price": out.get("spot_price", ""),
                    "difference_other_minus_kept": dec_str(diff),
                    "pct_diff": (
                        dec_str((diff / old_price) * Decimal(100))
                        if old_price else ""
                    ),
                    "action": "kept higher-priority coastal" if priority > existing[
                        "meta"]["priority"] else "kept earlier priority; duplicate logged",
                })
                if priority < existing["meta"]["priority"]:
                    candidates[trade_date] = {"row": out, "meta": meta}
                else:
                    references.append(ref_row(
                        "nr", trade_date, out.get("source", ""), out.get("url", ""),
                        out.get("grade", ""), out.get("location", ""),
                        out.get("tax", ""), out.get("evidence", ""),
                        f"overlap duplicate rejected; kept {existing['meta']['origin']} "
                        f"price {old_row.get('spot_price', '')}, other price "
                        f"{out.get('spot_price', '')}, diff {dec_str(diff)}",
                        "", out.get("spot_price", ""), "CNY/t",
                        out.get("published_at", ""),
                    ))

    # Diagnostic overlap check against unified references.csv nr rows (these
    # are not eligible for quotes because they fail the 18:00 time lock).
    unified_ref_rows = [
        r for r in load_csv(UNIFIED_DIR / "references.csv")
        if r.get("symbol") == "nr"
    ]
    ref_overlaps: list[dict] = []
    coastal_by_date = {
        r.get("trade_date", ""): r for r in coastal_rows
        if r.get("trade_date") in candidates
    }
    for row in unified_ref_rows:
        trade_date = row.get("trade_date", "")
        if trade_date in coastal_by_date:
            kept = coastal_by_date[trade_date]
            kept_price = Decimal(kept.get("spot_price", "0"))
            other_price = Decimal(row.get("spot_price", "0"))
            if other_price:
                diff = other_price - kept_price
                ref_overlaps.append({
                    "symbol": "nr",
                    "trade_date": trade_date,
                    "kept_origin": "coastal",
                    "kept_price": kept.get("spot_price", ""),
                    "other_source": "unified/references.csv",
                    "other_source_label": row.get("source", ""),
                    "other_evidence": row.get("evidence", ""),
                    "other_price": row.get("spot_price", ""),
                    "difference_other_minus_kept": dec_str(diff),
                    "pct_diff": dec_str((diff / kept_price) * Decimal(100)),
                    "included_in_quotes": False,
                    "reason_not_included": "unified reference fails time lock; diagnostic only",
                })

    meta_extra["nr_overlaps"] = overlaps
    meta_extra["nr_reference_overlaps"] = ref_overlaps

    # Sort candidates by date; output rows and metadata in date order.
    ordered = [candidates[d] for d in sorted(candidates)]
    for item in ordered:
        quote_meta.append(item["meta"])
    return [item["row"] for item in ordered]


def dedup_quotes(quotes: list[dict], references: list[dict],
                 meta_extra: dict) -> list[dict]:
    """Per-symbol/date de-duplication with earlier publication priority."""
    grouped: dict[tuple[str, str], dict] = {}
    for row in quotes:
        key = (row["symbol"], row["trade_date"])
        if key not in grouped:
            grouped[key] = row
            continue
        old = grouped[key]
        # Prefer the row published earlier on the same trade date.
        if (row.get("published_at", "") < old.get("published_at", "")
                and row.get("spot_price") == old.get("spot_price")):
            grouped[key] = row
        else:
            references.append(ref_row(
                row["symbol"], row["trade_date"], row.get("source", ""),
                row.get("url", ""), row.get("grade", ""), row.get("location", ""),
                row.get("tax", ""), row.get("evidence", ""),
                "duplicate symbol/trade_date rejected; kept "
                f"{old.get('source', '')} {old.get('spot_price', '')}, other "
                f"{row.get('spot_price', '')}",
                "", row.get("spot_price", ""), row.get("unit", "CNY/t"),
                row.get("published_at", ""),
            ))
    meta_extra["dedup_rule"] = (
        "per symbol/trade_date unique; farms/coastal priority preserved; "
        "duplicate PK article IDs collapsed before parsing"
    )
    return sorted(grouped.values(), key=lambda r: (r["symbol"], r["trade_date"]))


def build_result(fetch_pk: bool = False) -> dict:
    """Read local sources and build screened rows plus provenance metadata."""
    farms_rows = load_csv(FARMS_DIR / "quotes.csv")
    farms_meta = json.loads(
        (FARMS_DIR / "raw_metadata.json").read_text(encoding="utf-8")
    )
    references: list[dict] = []
    quote_meta: list[dict] = []
    meta_extra: dict = {}

    cj_rows = collect_cj(farms_rows, farms_meta, references, quote_meta)
    pk_rows = collect_pk(farms_rows, farms_meta, references, quote_meta,
                         meta_extra, fetch_pk=fetch_pk)
    nr_rows = collect_nr(references, quote_meta, meta_extra)

    # Never allow other symbols (notably lu/ao) into the screened set.
    allowed = {"CJ", "PK", "nr"}
    for row in cj_rows + pk_rows + nr_rows:
        if row["symbol"] not in allowed:
            raise AssertionError(f"unexpected symbol {row['symbol']}")

    quotes = dedup_quotes(cj_rows + pk_rows + nr_rows, references, meta_extra)

    # Ensure quote metadata order matches final sorted quote rows.
    meta_by_key = {
        (m["symbol"], m["trade_date"]): m for m in quote_meta
    }
    ordered_quote_meta = [meta_by_key[(r["symbol"], r["trade_date"])] for r in quotes]

    per_symbol = {}
    for symbol in ("CJ", "PK", "nr"):
        sym_rows = [r for r in quotes if r["symbol"] == symbol]
        per_symbol[symbol] = {
            "quotes_rows": len(sym_rows),
            "min_trade_date": sym_rows[0]["trade_date"] if sym_rows else None,
            "max_trade_date": sym_rows[-1]["trade_date"] if sym_rows else None,
            "unique_trade_dates": len({r["trade_date"] for r in sym_rows}),
        }

    payload = {
        "benchmarks": {
            "CJ": {
                "grade": CJ_GRADE,
                "location": CJ_LOCATION,
                "unit": "CNY/t",
                "tax": "未注明",
                "source": CJ_SOURCE,
                "note": (
                    "Only HuaTai daily summary lines explicitly stating "
                    "河北一级灰枣现货价格. 2024-10-30 (spot 一级 = futures 二级) "
                    "excluded. Location kept at 河北 province level. Observation "
                    "time not stated and may refer to preceding day; treated as "
                    "publication-date reported benchmark only."
                ),
            },
            "PK": {
                "grade": PK_GRADE,
                "location": PK_LOCATION,
                "unit": "CNY/t",
                "tax": "未注明",
                "source": PK_SOURCE,
                "note": (
                    "Yinhe Futures exact line 全国期货交割标准一级油料米均价 from "
                    "farms archive plus public 10jqka morning reports; article "
                    "IDs de-duplicated; 全国油厂一级油料米均价 and failed pages "
                    "rejected into references."
                ),
            },
            "nr": {
                "grade": "青岛保税区泰标STR20（泰国20号胶）库内现货 人民币参考价",
                "location": "山东青岛（保税库内现货）",
                "unit": "CNY/t",
                "source": "coastal/quotes.csv (priority) + exact-match unified/quotes.csv nr",
                "note": (
                    "Only STR20 Qingdao bonded warehouse spot RMB benchmarks in "
                    "CNY/t. No lu and no ao. Coastal rows retain priority on "
                    "overlaps; unified rows retain original source/metadata and "
                    "are checked against their evidence JSON."
                ),
            },
        },
        "sources": {
            "farms_quotes": rel_path(FARMS_DIR / "quotes.csv"),
            "farms_metadata": rel_path(FARMS_DIR / "raw_metadata.json"),
            "coastal_quotes": rel_path(COASTAL_DIR / "quotes.csv"),
            "coastal_audit": rel_path(COASTAL_DIR / "audit.json"),
            "coastal_manifest": rel_path(COASTAL_DIR / "manifest.json"),
            "unified_quotes": rel_path(UNIFIED_DIR / "quotes.csv"),
            "unified_audit": rel_path(UNIFIED_DIR / "audit.json"),
            "unified_references": rel_path(UNIFIED_DIR / "references.csv"),
            "pk_seed_list": rel_path(PKMORE_RAW),
            "pk_cache_dir": rel_path(PK_CACHE_DIR),
        },
        "quote_columns": QUOTE_FIELDS,
        "quotes": ordered_quote_meta,
        "references": references,
        "per_symbol": per_symbol,
        **meta_extra,
    }
    audit = {
        "scope": ["CJ", "PK", "nr"],
        "excluded_symbols": ["lu", "ao"],
        "quotes_rows": len(quotes),
        "references_rows": len(references),
        "per_symbol": per_symbol,
        "sources": payload["sources"],
        "pk_seed_urls": meta_extra.get("pk_seed_urls", {}),
        "nr_overlaps": meta_extra.get("nr_overlaps", []),
        "nr_reference_overlaps": meta_extra.get("nr_reference_overlaps", []),
        "checks": {
            "cj_2024_10_30_excluded": not any(
                r["symbol"] == "CJ" and r["trade_date"] == "2024-10-30"
                for r in quotes
            ),
            "cj_location_province_only": all(
                r["location"] == "河北" for r in quotes if r["symbol"] == "CJ"
            ),
            "cj_grade_time_note": all(
                "未注明采价时刻" in r["grade"] and "可能引用前一日" in r["grade"]
                for r in quotes if r["symbol"] == "CJ"
            ),
            "only_allowed_symbols": all(
                r["symbol"] in {"CJ", "PK", "nr"} for r in quotes
            ),
            "all_units_cny_t": all(r["unit"] == "CNY/t" for r in quotes),
            "all_pre_1800": all(time_ok(r["published_at"]) for r in quotes),
        },
    }
    return {
        "quotes": quotes,
        "references": references,
        "quote_meta": ordered_quote_meta,
        "reference_meta": references,
        "metadata": payload,
        "audit": audit,
    }


def write_outputs(result: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with QUOTES_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=QUOTE_FIELDS,
                                extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(result["quotes"])
    with REFERENCES_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REFERENCE_FIELDS,
                                extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(result["references"])
    METADATA_PATH.write_text(
        json.dumps(result["metadata"], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    AUDIT_PATH.write_text(
        json.dumps(result["audit"], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build screened spot8 CJ/PK/nr benchmark CSV (offline by default)."
    )
    parser.add_argument(
        "--fetch-pk", action="store_true",
        help="serially fetch missing public 10jqka PK seed pages into raw cache",
    )
    parser.add_argument(
        "--no-write", action="store_true",
        help="build and print summary without rewriting output files",
    )
    args = parser.parse_args(argv)
    result = build_result(fetch_pk=args.fetch_pk)
    if not args.no_write:
        write_outputs(result)
    audit = result["audit"]
    print(
        "screened quotes={q} references={r} ".format(
            q=audit["quotes_rows"], r=audit["references_rows"]
        )
        + " ".join(
            f"{s}={audit['per_symbol'][s]['quotes_rows']}"
            f"({audit['per_symbol'][s]['min_trade_date']}.."
            f"{audit['per_symbol'][s]['max_trade_date']})"
            for s in ("CJ", "PK", "nr")
        )
    )
    print(
        "PK seed URLs={u} unique={v} dup_urls={d}".format(
            u=audit["pk_seed_urls"].get("input_urls"),
            v=audit["pk_seed_urls"].get("unique_article_ids"),
            d=len(audit["pk_seed_urls"].get("duplicate_urls", [])),
        )
    )
    print(
        "nr quote overlaps={qo} diagnostic unified-reference overlaps={ro}".format(
            qo=len(audit["nr_overlaps"]),
            ro=len(audit["nr_reference_overlaps"]),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
