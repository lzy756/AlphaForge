"""PK peanut supplemental spot collection with strict benchmark separation.

Worker C suffix ``pk_spot``.  Outputs live under

``data/raw/rolling/spot8/pk_spot/``

and contain two deliberately isolated series:

* ``quotes.csv``: only the exact approved Yinhe Futures benchmark
  ``全国期货交割标准一级油料米均价`` from public 10jqka or Sina Yinhe
  (银河期货) articles, using source
  ``银河期货_全国期货交割标准一级油料米早评_按发布日``.  Older pre-standard
  wording ``全国油厂一级油料米均价`` is never admitted to quotes and is
  recorded in ``references.csv`` as a different-price reference.
* ``series_10jqka_linyi45.csv``: a strictly separate audited candidate series
  parsed from 同花顺iNews ``各地区花生现货价格汇总`` table rows whose
  ``品名及规格`` contains ``花生米(含油≥45%)`` and ``地区`` contains
  ``山东临沂``.  It is never mixed into ``quotes.csv``.  Its overlap with
  existing approved PK rows is summarized in ``overlap_audit.json``.

Default mode is strictly offline.  ``--fetch`` serially downloads missing
public pages into ``cache/yinhe/`` and ``cache/10jqka/``.  ``--discover`` runs
serial ``https://www.so.com/s`` queries with ``trust_env=False`` across
2024..2026 and populates the two config seed files, stopping immediately on a
block/captcha page.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import html as html_lib
import json
import re
import sys
import time
import urllib.parse
from decimal import Decimal, InvalidOperation
from pathlib import Path

import requests
from bs4 import BeautifulSoup

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import spot8_screened as ss  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8"
OUT_DIR = RAW_ROOT / "pk_spot"
CACHE_YINHE_DIR = OUT_DIR / "cache" / "yinhe"
CACHE_10JQKA_DIR = OUT_DIR / "cache" / "10jqka"

SEED_YINHE_CONFIG = PROJECT_ROOT / "config" / "spot8_seeds" / "pk_yinhe.txt"
SEED_10JQKA_CONFIG = PROJECT_ROOT / "config" / "spot8_seeds" / "pk_10jqka.txt"

ACCEPTED_ROWS = RAW_ROOT / "verified" / "accepted_rows.csv"
TRADE_DAYS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

QUOTES_PATH = OUT_DIR / "quotes.csv"
SERIES_PATH = OUT_DIR / "series_10jqka_linyi45.csv"
OVERLAP_AUDIT_PATH = OUT_DIR / "overlap_audit.json"
REFERENCES_PATH = OUT_DIR / "references.csv"
AUDIT_PATH = OUT_DIR / "audit.json"

OUT_REL_PREFIX = "data/raw/rolling/spot8/pk_spot/"
YINHE_CACHE_PREFIX = OUT_REL_PREFIX + "cache/yinhe/"
LINYI_CACHE_PREFIX = OUT_REL_PREFIX + "cache/10jqka/"

QUOTE_FIELDS = list(ss.QUOTE_FIELDS)
REFERENCE_FIELDS = list(ss.REFERENCE_FIELDS)

PK_SOURCE = ss.PK_SOURCE
PK_GRADE = ss.PK_GRADE
PK_LOCATION = ss.PK_LOCATION
PK_PHRASE = ss.PK_PHRASE

OLD_PHRASE = "全国油厂一级油料米均价"
OLD_SOURCE = "银河期货_全国油厂一级油料米_旧口径参考_非报价"
OLD_GRADE = "全国油厂一级油料米均价（旧口径，非期货交割标准一级，仅参考）"
OLD_REASON = (
    "older pre-standard wording 全国油厂一级油料米均价 only; different-price "
    "reference, not 全国期货交割标准一级油料米均价"
)

LINYI_SOURCE = "同花顺iNews_各地区花生现货价格汇总"
LINYI_GRADE = "花生米(含油≥45%)现货均价"
LINYI_LOCATION = "山东临沂"
LINYI_UNIT = "CNY/t"
LINYI_TAX = "未注明"
LINYI_MIN_PRICE = Decimal("4000")
LINYI_MAX_PRICE = Decimal("15000")

CHINA_TZ = dt.timezone(dt.timedelta(hours=8))
CUTOFF = dt.time(18, 0, 0)
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.5",
}

TS_SOURCE = (
    r"20\d{2}(?:[-/.]\d{1,2}[-/.]\d{1,2}|年\d{1,2}月\d{1,2}日)"
    r"[T\s]+\d{1,2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:\s*(?:Z|[+-]\d{2}:?\d{2}))?"
)
TIMESTAMP_RE = re.compile(TS_SOURCE)
ARTICLE_DT_LABELS = (
    "article_dt",
    "weibo: article:create_at",
    "bytedance:published_time",
    "article:published_time",
    "publish_time",
    "publishTime",
    "pub_time",
    "pubTime",
    "datePublished",
    "发布时间",
    "创建时间",
    "发布日期",
    "createTime",
)
UPDATE_DT_LABELS = (
    "update_dt",
    "update_time",
    "updateTime",
    "article:modified_time",
    "og:updated_time",
    "bytedance:lrDate_time",
    "bytedance:updated_time",
    "dateModified",
    "更新时间",
    "最后更新",
    "更新日期",
)
EPOCH_ARTICLE_LABELS = ("ctime", "publishTimestamp", "pubTimestamp")
EPOCH_UPDATE_LABELS = ("mtime", "updateTimestamp", "utc_time")
BLOCK_KEYWORDS = (
    "验证码",
    "人机验证",
    "安全验证",
    "访问过于频繁",
    "访问受限",
    "异常访问",
    "请完成验证",
    "禁止访问",
    "captcha",
    "access denied",
)
DISCOVER_HOST = "https://www.so.com/s"


def rel_project(path: Path | str) -> str:
    """Project-relative POSIX path for evidence and metadata fields."""
    p = Path(path)
    try:
        return p.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except (ValueError, OSError):
        return p.as_posix()


def is_evidence_under_out(value: str) -> bool:
    """True for a relative POSIX path strictly inside the pk_spot area."""
    if not value or value.startswith("/") or "\\" in value:
        return False
    if ".." in value.split("/"):
        return False
    return value.startswith(OUT_REL_PREFIX)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def dec_str(value: Decimal) -> str:
    value = value.normalize()
    if value == value.to_integral_value():
        return str(value.quantize(Decimal("1")))
    return format(value, "f")


def round_json(value: Decimal | None, places: int = 6) -> float | None:
    if value is None:
        return None
    rounded = round(value, places)
    if rounded == 0:
        return 0.0
    return float(rounded)


def load_seed_urls(path: Path) -> list[str]:
    if not path.exists():
        return []
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith("http")
    ]


def article_key(url: str) -> str:
    match = re.search(r"/c(\d+)\.shtml", url)
    if match:
        return f"c{match.group(1)}"
    match = re.search(r"/m(\d+)_futures", url)
    if match:
        return f"m{match.group(1)}_futures"
    match = re.search(r"/(doc-[A-Za-z0-9]+)\.shtml", url)
    if match:
        return match.group(1)
    stem = url.rstrip("/").rsplit("/", 1)[-1]
    stem = re.sub(r"\.shtml.*$", "", stem)
    return re.sub(r"[^A-Za-z0-9_-]", "_", stem) or "article"


def dedup_seed_urls(urls: list[str]) -> tuple[list[tuple[str, str]], list[str]]:
    seen: dict[str, str] = {}
    unique: list[tuple[str, str]] = []
    duplicates: list[str] = []
    for url in urls:
        key = article_key(url)
        if key in seen:
            duplicates.append(url)
            continue
        seen[key] = url
        unique.append((key, url))
    return unique, duplicates


def url_date_of(url: str) -> str:
    match = re.search(r"/(20\d{2})(\d{2})(\d{2})/", url)
    if match:
        return "-".join(match.groups())
    match = re.search(r"/(20\d{2})-(\d{2})-(\d{2})/", url)
    if match:
        return "-".join(match.groups())
    return ""


def canonical_10jqka_url(html: str, fallback: str) -> str:
    match = re.search(
        r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\']([^"\']+)["\']',
        html,
        re.I,
    ) or re.search(
        r'<link[^>]+href=["\']([^"\']+)["\'][^>]+rel=["\']canonical["\']',
        html,
        re.I,
    )
    if match and "10jqka.com.cn" in match.group(1):
        return match.group(1)
    return fallback


def _safe_netloc(url: str) -> str:
    try:
        return urllib.parse.urlparse(url).netloc.lower()
    except ValueError:
        return ""


def is_10jqka_url(url: str) -> bool:
    return "10jqka.com.cn" in _safe_netloc(url)


def is_sina_url(url: str) -> bool:
    return "sina.com.cn" in _safe_netloc(url)


def make_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.headers.update(HEADERS)
    return session


def is_blocked_text(text: str | None) -> bool:
    if not text:
        return False
    haystack = text[:12000].lower()
    return any(keyword in haystack for keyword in BLOCK_KEYWORDS)


def decode_response(resp: requests.Response) -> str:
    encoding = getattr(resp, "encoding", None)
    if not encoding or encoding.lower() == "iso-8859-1":
        try:
            resp.encoding = getattr(resp, "apparent_encoding", None) or "utf-8"
        except (AttributeError, ValueError):
            pass
    return resp.text


def strip_tags(value: str) -> str:
    return BeautifulSoup(value or "", "html.parser").get_text(" ", strip=True).strip()


def extract_title(html: str) -> str:
    match = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
    return strip_tags(match.group(1)) if match else ""


def html_text(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    return "\n".join(part.strip() for part in soup.stripped_strings if part.strip())


def first_timestamp(text: str) -> str:
    match = TIMESTAMP_RE.search(text or "")
    if not match:
        return ""
    return normalize_timestamp(match.group(0))


def normalize_timestamp(raw: str) -> str:
    value = raw.strip()
    value = re.sub(
        r"(\d{4})年(\d{1,2})月(\d{1,2})日",
        r"\1-\2-\3",
        value,
    )
    value = value.replace("/", "-")
    match = re.match(
        r"(\d{4})-(\d{1,2})-(\d{1,2})[T\s]+(\d{1,2}):(\d{2})"
        r"(?::(\d{2}))?(?:\.\d+)?(?:\s*(Z|[+-]\d{2}:?\d{2}))?",
        value,
    )
    if not match:
        return ""
    year, month, day, hour, minute, second, tz = match.groups()
    try:
        stamp = dt.datetime(
            int(year),
            int(month),
            int(day),
            int(hour),
            int(minute),
            int(second or 0),
        )
    except ValueError:
        return ""
    if tz:
        if tz.upper() == "Z":
            tzinfo = dt.timezone.utc
        else:
            sign = 1 if tz[0] == "+" else -1
            digits = tz[1:].replace(":", "")
            tzinfo = dt.timezone(
                sign
                * dt.timedelta(hours=int(digits[:2]), minutes=int(digits[2:4]))
            )
        stamp = stamp.replace(tzinfo=tzinfo).astimezone(CHINA_TZ).replace(tzinfo=None)
    return stamp.strftime("%Y-%m-%d %H:%M:%S")


def find_labeled_timestamp(
    haystack: str,
    labels: tuple[str, ...],
    window: int = 220,
) -> tuple[str, str]:
    for label in labels:
        for match in re.finditer(re.escape(label), haystack, re.I):
            segment = haystack[match.end():match.end() + window]
            stamp = TIMESTAMP_RE.search(segment)
            if stamp:
                normalized = normalize_timestamp(stamp.group(0))
                if normalized:
                    return normalized, label
    return "", ""


def find_labeled_epoch(
    haystack: str,
    labels: tuple[str, ...],
    window: int = 80,
) -> tuple[str, str]:
    for label in labels:
        for match in re.finditer(re.escape(label), haystack, re.I):
            segment = haystack[match.end():match.end() + window]
            epoch = re.search(r"(?<!\d)(\d{10}|\d{13})(?!\d)", segment)
            if not epoch:
                continue
            raw = int(epoch.group(1))
            if raw > 10**12:
                raw = raw / 1000.0
            try:
                stamp = dt.datetime.fromtimestamp(raw, CHINA_TZ).replace(tzinfo=None)
            except (OverflowError, OSError, ValueError):
                continue
            return stamp.strftime("%Y-%m-%d %H:%M:%S"), label
    return "", ""


def parse_article_dt(html: str, text: str) -> tuple[str, str]:
    stamp, label = find_labeled_timestamp(html, ARTICLE_DT_LABELS)
    if stamp:
        return stamp, label
    stamp, label = find_labeled_timestamp(text, ARTICLE_DT_LABELS)
    if stamp:
        return stamp, label
    stamp, label = find_labeled_epoch(html, EPOCH_ARTICLE_LABELS)
    if stamp:
        return stamp, label
    stamp = first_timestamp(text)
    if stamp:
        return stamp, "first_visible_timestamp"
    return "", ""


def parse_update_dt(html: str, text: str) -> tuple[str, str]:
    stamp, label = find_labeled_timestamp(html, UPDATE_DT_LABELS)
    if stamp:
        return stamp, label
    stamp, label = find_labeled_timestamp(text, UPDATE_DT_LABELS)
    if stamp:
        return stamp, label
    stamp, label = find_labeled_epoch(html, EPOCH_UPDATE_LABELS)
    if stamp:
        return stamp, label
    return "", ""


def peanut_snippet(text: str) -> str:
    for phrase in ("油料米", "花生通货米", "花生"):
        sentence = ss.spot_sentence(text, phrase)
        if sentence:
            return sentence
    return ""


def has_yinhe_attribution(html: str, text: str, title: str) -> bool:
    if "银河期货" in text or "银河期货" in title:
        return True
    author_meta = re.search(
        r'<meta[^>]+(?:name|property)=["\'][^"\']*author[^"\']*["\'][^>]+'
        r'content=["\']([^"\']*)["\']',
        html,
        re.I,
    ) or re.search(
        r'<meta[^>]+content=["\']([^"\']*)["\'][^>]+'
        r'(?:name|property)=["\'][^"\']*author[^"\']*["\']',
        html,
        re.I,
    )
    return bool(author_meta and "银河期货" in author_meta.group(1))


def parse_yinhe_html(html: str, seed_url: str) -> dict:
    text = html_text(html)
    title = extract_title(html)
    source_url = seed_url
    if is_10jqka_url(seed_url) and "m.10jqka.com.cn" in seed_url:
        source_url = canonical_10jqka_url(html, seed_url)
    published_at, published_label = parse_article_dt(html, text)
    date_candidates = (url_date_of(source_url), url_date_of(seed_url))
    url_date = next((value for value in date_candidates if value), "")
    sentence = ss.spot_sentence(text, PK_PHRASE)
    other_sentence = ss.spot_sentence(text, OLD_PHRASE)
    other_match = ss.PK_OTHER_RE.search(text)
    return {
        "title": title,
        "text": text,
        "url": source_url,
        "published_at": published_at,
        "published_at_label": published_label,
        "url_date": url_date,
        "sentence": sentence,
        "has_exact": PK_PHRASE in text,
        "has_old": OLD_PHRASE in text,
        "has_yinhe": has_yinhe_attribution(html, text, title),
        "other_sentence": other_sentence,
        "other_price": other_match.group(1) if other_match else "",
    }


def normalize_cell(value: str) -> str:
    value = html_lib.unescape(value or "")
    value = value.replace("（", "(").replace("）", ")")
    value = value.replace("％", "%").replace("≥", "≥")
    value = value.replace(">=", "≥")
    value = re.sub(r"[\s\u3000\u200b]+", "", value)
    return value


def parse_price_cell(value: str) -> Decimal | None:
    cleaned = html_lib.unescape(value or "")
    cleaned = cleaned.replace(",", "").replace("，", "")
    cleaned = cleaned.replace("元/吨", "").replace("元／吨", "")
    cleaned = cleaned.strip()
    match = re.fullmatch(r"[^\d]*(\d+(?:\.\d+)?)[^\d]*", cleaned)
    if not match:
        return None
    try:
        price = Decimal(match.group(1))
    except InvalidOperation:
        return None
    if price <= 0:
        return None
    return price


def _table_rows_from_fragment(fragment: str) -> list[list[str]]:
    soup = BeautifulSoup(fragment, "html.parser")
    tables: list[list[list[str]]] = []
    for table in soup.find_all("table"):
        rows: list[list[str]] = []
        for tr in table.find_all("tr"):
            cells = [
                cell.get_text(" ", strip=True)
                for cell in tr.find_all(["th", "td"], recursive=False)
            ]
            if cells:
                rows.append(cells)
        if rows:
            tables.append(rows)
    return tables


def extract_tables(html: str) -> list[list[list[str]]]:
    tables = _table_rows_from_fragment(html)
    if tables:
        return tables
    candidates = [
        html,
        html_lib.unescape(html),
        html.replace("\\u003c", "<")
        .replace("\\u003e", ">")
        .replace("\\u0026", "&")
        .replace('\\"', '"'),
    ]
    seen: set[str] = set()
    for candidate in candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        for match in re.finditer(r"<table\b.*?</table>", candidate, re.I | re.S):
            tables.extend(_table_rows_from_fragment(match.group(0)))
        if tables:
            return tables
    return []


def price_column_index(headers: list[str]) -> int | None:
    preferred = ("现货均价", "均价", "价格", "报价", "现货价格")
    for needle in preferred:
        for idx, header in enumerate(headers):
            if needle in header:
                return idx
    return None


def extract_linyi_matches(html: str) -> tuple[list[dict], str]:
    """Return exact 山东临沂 花生米(含油≥45%) table matches and raw row text."""
    tables = extract_tables(html)
    matches: list[dict] = []
    for rows in tables:
        header_idx = None
        name_col = region_col = price_col = None
        for idx, row in enumerate(rows):
            norm = [normalize_cell(cell) for cell in row]
            if header_idx is None:
                if any("品名及规格" in cell for cell in norm) and any(
                    "地区" in cell for cell in norm
                ):
                    header_idx = idx
                    for col, cell in enumerate(norm):
                        if "品名及规格" in cell:
                            name_col = col
                        elif "地区" in cell:
                            region_col = col
                    price_col = price_column_index(norm)
                    if price_col is None:
                        for col, cell in enumerate(norm):
                            if "价" in cell and col not in (name_col, region_col):
                                price_col = col
                                break
                continue
            if name_col is None or region_col is None:
                continue
            if len(row) <= max(name_col, region_col):
                continue
            name_cell = norm[name_col]
            region_cell = norm[region_col]
            if "花生米(含油≥45%)" not in name_cell or "山东临沂" not in region_cell:
                continue
            raw_row = " | ".join(row)
            price_value: Decimal | None = None
            if price_col is not None and price_col < len(row):
                price_value = parse_price_cell(row[price_col])
                price_raw = row[price_col]
            else:
                price_raw = ""
                for col, cell in enumerate(row):
                    if col in (name_col, region_col):
                        continue
                    parsed = parse_price_cell(cell)
                    if parsed is not None and LINYI_MIN_PRICE <= parsed <= LINYI_MAX_PRICE:
                        price_value = parsed
                        price_raw = cell
                        break
            matches.append(
                {
                    "name": row[name_col],
                    "region": row[region_col],
                    "price_raw": price_raw,
                    "price": dec_str(price_value) if price_value is not None else "",
                    "row": row,
                    "raw_row": raw_row,
                    "table_index": len(matches),
                }
            )
    if matches:
        return matches, matches[0]["raw_row"]
    text = html_text(html)
    normalized_text = re.sub(r"\s+", " ", text)
    pattern = re.compile(
        r"花生米\s*[（(]\s*含油\s*≥\s*45\s*%\s*[）)]"
        r".{0,120}?山东临沂.{0,120}?(\d[\d,]*(?:\.\d+)?)"
    )
    fallback = pattern.search(normalized_text)
    if fallback:
        try:
            price_value = Decimal(fallback.group(1).replace(",", ""))
        except InvalidOperation:
            price_value = None
        if price_value is not None:
            return (
                [
                    {
                        "name": "花生米(含油≥45%)",
                        "region": "山东临沂",
                        "price_raw": fallback.group(1),
                        "price": dec_str(price_value),
                        "row": [],
                        "raw_row": fallback.group(0),
                        "table_index": 0,
                    }
                ],
                fallback.group(0),
            )
    return [], ""


def parse_linyi_html(html: str, seed_url: str) -> dict:
    text = html_text(html)
    article_dt, article_label = parse_article_dt(html, text)
    update_dt, update_label = parse_update_dt(html, text)
    matches, raw_row = extract_linyi_matches(html)
    return {
        "url": seed_url,
        "title": extract_title(html),
        "article_dt": article_dt,
        "article_dt_label": article_label,
        "update_dt": update_dt,
        "update_dt_label": update_label,
        "url_date": url_date_of(seed_url),
        "matches": matches,
        "raw_row": raw_row,
    }


def load_trade_days() -> set[str]:
    """Trading days from the local rolling returns calendar."""
    if not TRADE_DAYS_PATH.exists():
        return set()
    import pandas as pd

    frame = pd.read_parquet(TRADE_DAYS_PATH, columns=["trade_date"])
    return set(pd.to_datetime(frame["trade_date"]).dt.strftime("%Y-%m-%d"))


def load_accepted_pk_rows() -> list[dict]:
    rows = ss.load_csv(ACCEPTED_ROWS)
    return [
        row
        for row in rows
        if (row.get("symbol") or "").strip().upper() == "PK"
        and (row.get("trade_date") or "").strip()
    ]


def accepted_evidence_is_own(row: dict) -> bool:
    evidence = (row.get("evidence") or "").strip().replace("\\", "/")
    return evidence.startswith(OUT_REL_PREFIX)


def blocked_accepted_pk_dates(rows: list[dict]) -> set[str]:
    dates: set[str] = set()
    for row in rows:
        if accepted_evidence_is_own(row):
            continue
        date = (row.get("trade_date") or "").strip()
        if date:
            dates.add(date)
    return dates


def _reject(
    references: list[dict],
    trade_date: str,
    source: str,
    url: str,
    grade: str,
    location: str,
    evidence: str,
    reason: str,
    raw_text: str,
    spot_price: str = "",
    published_at: str = "",
) -> None:
    references.append(
        ss.ref_row(
            "PK",
            trade_date,
            source,
            url,
            grade,
            location,
            "未注明",
            evidence,
            reason,
            raw_text,
            spot_price,
            "CNY/t",
            published_at,
        )
    )


def _yinhe_pairs(
    urls: list[tuple[str, str]],
    trade_days: set[str],
    accepted_dates: set[str],
) -> tuple[list[tuple[dict, dict]], list[dict], dict]:
    references: list[dict] = []
    pairs: list[tuple[dict, dict]] = []
    missing_cache = 0
    for key, seed_url in urls:
        cache_file = CACHE_YINHE_DIR / f"{key}.html"
        evidence = rel_project(cache_file)
        if not cache_file.exists() or cache_file.stat().st_size < 1:
            missing_cache += 1
            _reject(
                references,
                "",
                PK_SOURCE,
                seed_url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "public 10jqka/sina page unavailable in cache (HTTP 404 or not fetched)",
                "",
            )
            continue
        html = cache_file.read_text(encoding="utf-8", errors="ignore")
        parsed = parse_yinhe_html(html, seed_url)
        url = parsed["url"]
        published_at = parsed["published_at"]
        url_date = parsed["url_date"]
        trade_date = published_at[:10] if published_at else (url_date or "")
        sentence = parsed["sentence"]
        fallback_text = (
            sentence or parsed["other_sentence"] or peanut_snippet(parsed["text"])
        )
        old_added = False
        if parsed["has_old"]:
            _reject(
                references,
                trade_date,
                OLD_SOURCE,
                url,
                OLD_GRADE,
                PK_LOCATION,
                evidence,
                OLD_REASON,
                parsed["other_sentence"] or fallback_text,
                parsed["other_price"],
                published_at,
            )
            old_added = True

        if not parsed["has_exact"]:
            if not old_added:
                reason = (
                    "other benchmark/grades: only 全国油厂一级油料米均价 found, "
                    "not 全国期货交割标准一级油料米均价"
                    if parsed["has_old"]
                    else "no exact 全国期货交割标准一级油料米均价 benchmark"
                )
                _reject(
                    references,
                    trade_date,
                    PK_SOURCE,
                    url,
                    PK_GRADE,
                    PK_LOCATION,
                    evidence,
                    reason,
                    fallback_text,
                    parsed["other_price"],
                    published_at,
                )
            continue
        if not published_at or not ss.time_ok(published_at):
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "published_at missing or after 18:00 cutoff",
                fallback_text,
                "",
                published_at,
            )
            continue
        if url_date and url_date != published_at[:10]:
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                f"article publication date {published_at[:10]} differs from URL date "
                f"{url_date}",
                fallback_text,
                "",
                published_at,
            )
            continue
        if not parsed["has_yinhe"]:
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "article is not attributed to 银河期货",
                fallback_text,
                "",
                published_at,
            )
            continue
        if ss.STALE_RE.search(sentence):
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "explicit stale spot wording: " + sentence,
                sentence,
                "",
                published_at,
            )
            continue
        bounds = ss.parse_bounds(sentence, PK_PHRASE, ss.PK_PRICE_RE, "元/吨", Decimal(1))
        if bounds is None:
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "no numerical exact-benchmark 全国期货交割标准一级油料米均价",
                sentence,
                "",
                published_at,
            )
            continue
        if trade_date in accepted_dates:
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "trade_date already present in verified/accepted_rows.csv for PK "
                "(no overlapping approved dates)",
                sentence,
                bounds["midpoint"],
                published_at,
            )
            continue
        if trade_date not in trade_days:
            _reject(
                references,
                trade_date,
                PK_SOURCE,
                url,
                PK_GRADE,
                PK_LOCATION,
                evidence,
                "publication date is not a real_returns trading day",
                sentence,
                bounds["midpoint"],
                published_at,
            )
            continue

        quote = {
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
            "evidence": evidence,
        }
        meta = {
            **quote,
            "origin": "10jqka_or_sina_yinhe_pk_exact",
            "article_id": key,
            "seed_url": seed_url,
            "article_title": parsed["title"],
            "published_at_label": parsed["published_at_label"],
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
                "morning report treated as publication-date reported benchmark only"
            ),
            "proof": {
                "cached_html": evidence,
                "cached_html_sha256": sha256_file(cache_file),
                "article_id": key,
                "seed_file": rel_project(SEED_YINHE_CONFIG),
            },
        }
        pairs.append((quote, meta))
    return pairs, references, {"missing_cache": missing_cache}


def _linyi_pairs(
    urls: list[tuple[str, str]],
    trade_days: set[str],
) -> tuple[list[tuple[dict, dict]], list[dict], dict]:
    references: list[dict] = []
    pairs: list[tuple[dict, dict]] = []
    missing_cache = 0
    for key, seed_url in urls:
        cache_file = CACHE_10JQKA_DIR / f"{key}.html"
        evidence = rel_project(cache_file)
        if not cache_file.exists() or cache_file.stat().st_size < 1:
            missing_cache += 1
            _reject(
                references,
                "",
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                "public 10jqka page unavailable in cache (HTTP 404 or not fetched)",
                "",
            )
            continue
        html = cache_file.read_text(encoding="utf-8", errors="ignore")
        parsed = parse_linyi_html(html, seed_url)
        article_dt = parsed["article_dt"]
        update_dt = parsed["update_dt"] or article_dt
        trade_date = article_dt[:10] if article_dt else (parsed["url_date"] or "")
        raw_row = parsed["raw_row"] or parsed["title"]
        if not article_dt:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                "missing article_dt (publication time) for same-day time lock",
                raw_row,
                "",
                "",
            )
            continue
        if parsed["url_date"] and parsed["url_date"] != article_dt[:10]:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                f"article_dt date {article_dt[:10]} differs from URL date "
                f"{parsed['url_date']}",
                raw_row,
                "",
                article_dt,
            )
            continue
        if update_dt[:10] != article_dt[:10]:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                f"article_dt {article_dt} and update_dt {update_dt} are not same-day",
                raw_row,
                "",
                update_dt,
            )
            continue
        effective_dt = max(article_dt, update_dt)
        if not ss.time_ok(effective_dt):
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                f"max(article_dt, update_dt) {effective_dt} is after 18:00 cutoff",
                raw_row,
                "",
                effective_dt,
            )
            continue
        matches = parsed["matches"]
        if not matches:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                "no exact 花生米(含油≥45%) 山东临沂 table row",
                raw_row,
                "",
                effective_dt,
            )
            continue
        distinct_prices = {match["price"] for match in matches if match["price"]}
        if len(distinct_prices) > 1:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                "conflicting 山东临沂 prices in same table article: "
                + ",".join(sorted(distinct_prices)),
                raw_row,
                "",
                effective_dt,
            )
            continue
        selected = matches[0]
        if not selected["price"]:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                "unparseable 山东临沂 price cell",
                raw_row,
                selected.get("price_raw", ""),
                effective_dt,
            )
            continue
        try:
            price = Decimal(selected["price"])
        except InvalidOperation:
            price = None
        if price is None or not (LINYI_MIN_PRICE <= price <= LINYI_MAX_PRICE):
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                f"price {selected['price']} outside [4000, 15000]",
                raw_row,
                selected["price"],
                effective_dt,
            )
            continue
        if trade_date not in trade_days:
            _reject(
                references,
                trade_date,
                LINYI_SOURCE,
                seed_url,
                LINYI_GRADE,
                LINYI_LOCATION,
                evidence,
                "trade_date is not a real_returns trading day",
                raw_row,
                selected["price"],
                effective_dt,
            )
            continue
        series_row = {
            "symbol": "PK",
            "trade_date": trade_date,
            "spot_price": dec_str(price),
            "unit": LINYI_UNIT,
            "published_at": effective_dt,
            "source": LINYI_SOURCE,
            "url": seed_url,
            "grade": LINYI_GRADE,
            "location": LINYI_LOCATION,
            "tax": LINYI_TAX,
            "evidence": evidence,
        }
        meta = {
            **series_row,
            "origin": "10jqka_linyi45_table",
            "article_id": key,
            "seed_url": seed_url,
            "article_title": parsed["title"],
            "article_dt": article_dt,
            "article_dt_label": parsed["article_dt_label"],
            "update_dt": update_dt,
            "update_dt_label": parsed["update_dt_label"],
            "effective_dt": effective_dt,
            "url_date": parsed["url_date"],
            "raw_row": selected["raw_row"],
            "name_cell": selected["name"],
            "region_cell": selected["region"],
            "price_raw": selected["price_raw"],
            "proof": {
                "cached_html": evidence,
                "cached_html_sha256": sha256_file(cache_file),
                "article_id": key,
                "seed_file": rel_project(SEED_10JQKA_CONFIG),
            },
        }
        pairs.append((series_row, meta))
    return pairs, references, {"missing_cache": missing_cache}


def _dedup_pairs(
    pairs: list[tuple[dict, dict]],
    references: list[dict],
    source: str,
    grade: str,
    location: str,
    series_label: str,
) -> tuple[list[tuple[dict, dict]], list[dict]]:
    ordered = sorted(
        pairs,
        key=lambda item: (
            item[0]["trade_date"],
            item[0]["published_at"],
            item[0]["url"],
        ),
    )
    kept_by_date: dict[str, tuple[dict, dict]] = {}
    kept_order: list[str] = []
    for row, meta in ordered:
        trade_date = row["trade_date"]
        existing = kept_by_date.get(trade_date)
        if existing is None:
            kept_by_date[trade_date] = (row, meta)
            kept_order.append(trade_date)
            continue
        existing_row = existing[0]
        reason = (
            f"duplicate trade_date in {series_label} rejected; kept "
            f"{existing_row['source']} {existing_row['spot_price']} published "
            f"{existing_row['published_at']}, other {row['spot_price']} "
            f"published {row['published_at']}"
        )
        if row["spot_price"] != existing_row["spot_price"]:
            reason = (
                f"conflicting same-day price in {series_label} rejected; kept "
                f"{existing_row['spot_price']} published "
                f"{existing_row['published_at']}, other {row['spot_price']} "
                f"published {row['published_at']}"
            )
        _reject(
            references,
            trade_date,
            row["source"],
            row["url"],
            grade,
            location,
            row["evidence"],
            reason,
            meta.get("raw_row") or meta.get("raw_text") or "",
            row["spot_price"],
            row["published_at"],
        )
    return [kept_by_date[date] for date in sorted(kept_order)], []


def summary_stats(values: list[Decimal]) -> dict:
    if not values:
        return {
            "count": 0,
            "mean": None,
            "median": None,
            "min": None,
            "max": None,
        }
    ordered = sorted(values)
    count = len(ordered)
    total = sum(ordered, Decimal("0"))
    median = (
        ordered[count // 2]
        if count % 2
        else (ordered[count // 2 - 1] + ordered[count // 2]) / Decimal(2)
    )
    return {
        "count": count,
        "mean": round_json(total / Decimal(count)),
        "median": round_json(median),
        "min": round_json(ordered[0]),
        "max": round_json(ordered[-1]),
    }


def compute_overlap_audit(series_rows: list[dict], accepted_pk_rows: list[dict]) -> dict:
    accepted_by_date: dict[str, dict] = {}
    for row in accepted_pk_rows:
        date = (row.get("trade_date") or "").strip()
        if not date:
            continue
        try:
            price = Decimal(str(row.get("spot_price") or "").strip())
        except (InvalidOperation, ValueError):
            continue
        if price <= 0:
            continue
        accepted_by_date.setdefault(date, row)

    series_by_date: dict[str, dict] = {}
    for row in series_rows:
        try:
            price = Decimal(str(row.get("spot_price") or "").strip())
        except (InvalidOperation, ValueError):
            continue
        if price > 0:
            series_by_date[row["trade_date"]] = row

    overlap_dates = sorted(set(accepted_by_date) & set(series_by_date))
    comparisons: list[dict] = []
    spreads: list[Decimal] = []
    pct_diffs: list[Decimal] = []
    for date in overlap_dates:
        accepted_row = accepted_by_date[date]
        series_row = series_by_date[date]
        accepted_price = Decimal(str(accepted_row["spot_price"]).strip())
        series_price = Decimal(str(series_row["spot_price"]).strip())
        spread = series_price - accepted_price
        pct_diff = (spread / accepted_price) * Decimal(100)
        spreads.append(spread)
        pct_diffs.append(pct_diff)
        comparisons.append(
            {
                "trade_date": date,
                "accepted_pk_price": dec_str(accepted_price),
                "series_linyi45_price": dec_str(series_price),
                "spread": dec_str(spread),
                "pct_diff": dec_str(pct_diff),
                "accepted_pk_published_at": accepted_row.get("published_at", ""),
                "accepted_pk_evidence": accepted_row.get("evidence", ""),
                "series_published_at": series_row.get("published_at", ""),
                "series_evidence": series_row.get("evidence", ""),
            }
        )

    same_sign = opposite_sign = zero_or_missing = 0
    for previous, current in zip(comparisons, comparisons[1:]):
        series_delta = Decimal(current["series_linyi45_price"]) - Decimal(
            previous["series_linyi45_price"]
        )
        accepted_delta = Decimal(current["accepted_pk_price"]) - Decimal(
            previous["accepted_pk_price"]
        )
        series_sign = (series_delta > 0) - (series_delta < 0)
        accepted_sign = (accepted_delta > 0) - (accepted_delta < 0)
        if series_sign == 0 or accepted_sign == 0:
            zero_or_missing += 1
        elif series_sign == accepted_sign:
            same_sign += 1
        else:
            opposite_sign += 1
    comparable = same_sign + opposite_sign
    direction = {
        "definition": (
            "sign(series_linyi45[t] - series_linyi45[prev]) equals sign of "
            "accepted PK benchmark change on consecutive overlapping dates"
        ),
        "consecutive_pairs": max(len(comparisons) - 1, 0),
        "same_sign": same_sign,
        "opposite_sign": opposite_sign,
        "zero_or_missing_change": zero_or_missing,
        "same_direction_rate": (
            round(same_sign / comparable, 6) if comparable else None
        ),
    }
    return {
        "symbol": "PK",
        "series_file": rel_project(SERIES_PATH),
        "series_source": LINYI_SOURCE,
        "series_grade": LINYI_GRADE,
        "series_location": LINYI_LOCATION,
        "series_rows": len(series_rows),
        "accepted_rows_file": rel_project(ACCEPTED_ROWS),
        "accepted_pk_rows": len(accepted_pk_rows),
        "overlap_count": len(overlap_dates),
        "overlapping_dates": len(overlap_dates),
        "overlap_dates": overlap_dates,
        "spread_definition": (
            "series_10jqka_linyi45 spot_price minus accepted PK spot_price (CNY/t)"
        ),
        "pct_diff_definition": "spread / accepted PK spot_price * 100",
        "spread": summary_stats(spreads),
        "pct_diff": summary_stats(pct_diffs),
        "direction_sign_agreement": direction,
        "comparisons": comparisons,
    }


def validate_result(result: dict) -> None:
    quotes = result["quotes"]
    series = result["series_linyi45"]
    references = result["references"]
    quote_dates = [row["trade_date"] for row in quotes]
    series_dates = [row["trade_date"] for row in series]
    if len(quote_dates) != len(set(quote_dates)):
        raise ValueError("duplicate quote trade_date in pk_spot result")
    if len(series_dates) != len(set(series_dates)):
        raise ValueError("duplicate series trade_date in pk_spot result")
    for row in quotes:
        if not is_evidence_under_out(row["evidence"]):
            raise ValueError(f"quote evidence outside pk_spot: {row['evidence']}")
        if not row["evidence"].startswith(YINHE_CACHE_PREFIX):
            raise ValueError(f"quote evidence not under cache/yinhe: {row['evidence']}")
        if not (PROJECT_ROOT / row["evidence"]).exists():
            raise ValueError(f"quote evidence missing: {row['evidence']}")
        if row["source"] != PK_SOURCE or row["grade"] != PK_GRADE:
            raise ValueError(f"quote benchmark mismatch: {row}")
        if row["location"] != PK_LOCATION or row["tax"] != "未注明":
            raise ValueError(f"quote location/tax mismatch: {row}")
        if row["unit"] != "CNY/t":
            raise ValueError(f"quote unit mismatch: {row}")
        if not ss.time_ok(row["published_at"]):
            raise ValueError(f"quote time lock violation: {row}")
    for row in series:
        if not is_evidence_under_out(row["evidence"]):
            raise ValueError(f"series evidence outside pk_spot: {row['evidence']}")
        if not row["evidence"].startswith(LINYI_CACHE_PREFIX):
            raise ValueError(
                f"series evidence not under cache/10jqka: {row['evidence']}"
            )
        if not (PROJECT_ROOT / row["evidence"]).exists():
            raise ValueError(f"series evidence missing: {row['evidence']}")
        if row["source"] != LINYI_SOURCE or row["grade"] != LINYI_GRADE:
            raise ValueError(f"series benchmark mismatch: {row}")
        if row["location"] != LINYI_LOCATION or row["tax"] != LINYI_TAX:
            raise ValueError(f"series location/tax mismatch: {row}")
        if row["unit"] != LINYI_UNIT:
            raise ValueError(f"series unit mismatch: {row}")
        price = Decimal(row["spot_price"])
        if not (LINYI_MIN_PRICE <= price <= LINYI_MAX_PRICE):
            raise ValueError(f"series price out of range: {row}")
        if not ss.time_ok(row["published_at"]):
            raise ValueError(f"series time lock violation: {row}")
    for row in references:
        if not is_evidence_under_out(row["evidence"]):
            raise ValueError(f"reference evidence outside pk_spot: {row['evidence']}")
    if any(row["source"] == LINYI_SOURCE for row in quotes):
        raise ValueError("linyi45 series leaked into quotes.csv")
    if any(row["source"] != LINYI_SOURCE for row in series):
        raise ValueError("non-linyi source in series_10jqka_linyi45.csv")


def collect() -> dict:
    """Build all pk_spot outputs strictly from local files (no network)."""
    yinhe_urls = load_seed_urls(SEED_YINHE_CONFIG)
    linyi_urls = load_seed_urls(SEED_10JQKA_CONFIG)
    yinhe_unique, yinhe_duplicates = dedup_seed_urls(yinhe_urls)
    linyi_unique, linyi_duplicates = dedup_seed_urls(linyi_urls)

    try:
        trade_days = load_trade_days()
    except Exception:  # pragma: no cover - only if parquet cache is unusable
        trade_days = set()
    accepted_pk_rows = load_accepted_pk_rows()
    blocked_dates = blocked_accepted_pk_dates(accepted_pk_rows)

    references: list[dict] = []
    quote_pairs, yinhe_refs, yinhe_info = _yinhe_pairs(
        yinhe_unique, trade_days, blocked_dates
    )
    references.extend(yinhe_refs)
    series_pairs, series_refs, linyi_info = _linyi_pairs(linyi_unique, trade_days)
    references.extend(series_refs)

    quote_pairs, _ = _dedup_pairs(
        quote_pairs,
        references,
        PK_SOURCE,
        PK_GRADE,
        PK_LOCATION,
        "quotes.csv",
    )
    series_pairs, _ = _dedup_pairs(
        series_pairs,
        references,
        LINYI_SOURCE,
        LINYI_GRADE,
        LINYI_LOCATION,
        "series_10jqka_linyi45.csv",
    )

    quotes = [row for row, _ in quote_pairs]
    quote_meta = [meta for _, meta in quote_pairs]
    series = [row for row, _ in series_pairs]
    series_meta = [meta for _, meta in series_pairs]
    references.sort(
        key=lambda row: (
            row.get("trade_date", ""),
            row.get("published_at", ""),
            row.get("url", ""),
            row.get("reason", ""),
        )
    )

    overlap = compute_overlap_audit(series, accepted_pk_rows)

    quote_meta_by_key = {(m["trade_date"], m["url"]): m for m in quote_meta}
    ordered_quote_meta = [
        quote_meta_by_key[(row["trade_date"], row["url"])] for row in quotes
    ]
    series_meta_by_key = {(m["trade_date"], m["url"]): m for m in series_meta}
    ordered_series_meta = [
        series_meta_by_key[(row["trade_date"], row["url"])] for row in series
    ]

    per_symbol = {
        "PK": {
            "quotes_rows": len(quotes),
            "min_trade_date": quotes[0]["trade_date"] if quotes else None,
            "max_trade_date": quotes[-1]["trade_date"] if quotes else None,
            "unique_trade_dates": len({row["trade_date"] for row in quotes}),
        },
        "PK_linyi45_series": {
            "series_rows": len(series),
            "min_trade_date": series[0]["trade_date"] if series else None,
            "max_trade_date": series[-1]["trade_date"] if series else None,
            "unique_trade_dates": len({row["trade_date"] for row in series}),
        },
    }
    evidence_rows = quotes + series + references
    checks = {
        "only_pk": all(row["symbol"] == "PK" for row in quotes + series),
        "quotes_only_exact_yinhe_source": all(
            row["source"] == PK_SOURCE
            and row["grade"] == PK_GRADE
            and row["location"] == PK_LOCATION
            and row["unit"] == "CNY/t"
            and row["tax"] == "未注明"
            for row in quotes
        ),
        "series_only_linyi_source": all(
            row["source"] == LINYI_SOURCE
            and row["grade"] == LINYI_GRADE
            and row["location"] == LINYI_LOCATION
            and row["unit"] == LINYI_UNIT
            and row["tax"] == LINYI_TAX
            for row in series
        ),
        "quotes_never_include_linyi_source": all(
            row["source"] != LINYI_SOURCE for row in quotes
        ),
        "series_never_mixed_into_quotes": (
            not any(
                row["source"] == LINYI_SOURCE
                or row["evidence"].startswith(LINYI_CACHE_PREFIX)
                for row in quotes
            )
            and not any(
                row["source"] == PK_SOURCE
                or row["evidence"].startswith(YINHE_CACHE_PREFIX)
                for row in series
            )
        ),
        "quotes_evidence_under_yinhe_cache": all(
            row["evidence"].startswith(YINHE_CACHE_PREFIX) for row in quotes
        ),
        "series_evidence_under_10jqka_cache": all(
            row["evidence"].startswith(LINYI_CACHE_PREFIX) for row in series
        ),
        "all_evidence_under_pk_spot": all(
            is_evidence_under_out(row["evidence"]) for row in evidence_rows
        ),
        "all_units_cny_t": all(
            row["unit"] == "CNY/t" for row in quotes + series
        ),
        "all_pre_1800": all(
            ss.time_ok(row["published_at"]) for row in quotes + series
        ),
        "all_trading_days": (
            all(row["trade_date"] in trade_days for row in quotes + series)
            if trade_days
            else None
        ),
        "no_overlap_with_accepted_pk_rows": not any(
            row["trade_date"] in blocked_dates for row in quotes
        ),
        "no_old_price_in_quotes": all(
            OLD_PHRASE not in meta.get("raw_text", "")
            and meta.get("source") != OLD_SOURCE
            for meta in ordered_quote_meta
        ),
        "series_prices_in_range": all(
            LINYI_MIN_PRICE <= Decimal(row["spot_price"]) <= LINYI_MAX_PRICE
            for row in series
        ),
        "series_same_day_article_update": all(
            meta["article_dt"][:10]
            == meta["update_dt"][:10]
            == meta["trade_date"]
            for meta in ordered_series_meta
        ),
        "series_max_time_pre_1800": all(
            ss.time_ok(meta["effective_dt"]) for meta in ordered_series_meta
        ),
    }
    reference_reasons: dict[str, int] = {}
    for row in references:
        reason = row.get("reason", "")
        reference_reasons[reason] = reference_reasons.get(reason, 0) + 1

    audit = {
        "scope": ["PK"],
        "suffix": "pk_spot",
        "benchmarks": {
            "PK_quotes_yinhe": {
                "grade": PK_GRADE,
                "location": PK_LOCATION,
                "unit": "CNY/t",
                "tax": "未注明",
                "source": PK_SOURCE,
                "note": (
                    "Only exact 全国期货交割标准一级油料米均价 from public 10jqka "
                    "or Sina Yinhe (银河期货) morning reports; publication same-day "
                    "<=18:00:00; stale wording rejected; old 全国油厂一级油料米均价 "
                    "kept in references.csv only; accepted PK dates skipped except "
                    "own pk_spot/ prefix."
                ),
            },
            "PK_series_10jqka_linyi45": {
                "grade": LINYI_GRADE,
                "location": LINYI_LOCATION,
                "unit": LINYI_UNIT,
                "tax": LINYI_TAX,
                "source": LINYI_SOURCE,
                "note": (
                    "Strictly separate audited candidate series from 同花顺iNews "
                    "各地区花生现货价格汇总 table rows: 品名及规格 contains "
                    "花生米(含油≥45%) and 地区 contains 山东临沂; same-day "
                    "max(article_dt, update_dt) <= 18:00:00; price [4000, 15000]; "
                    "trade_date in real_returns.parquet; NEVER mixed into quotes.csv."
                ),
            },
        },
        "quotes_rows": len(quotes),
        "series_linyi45_rows": len(series),
        "references_rows": len(references),
        "per_symbol": per_symbol,
        "seeds": {
            "yinhe": {
                "config": rel_project(SEED_YINHE_CONFIG),
                "input_urls": len(yinhe_urls),
                "unique_article_ids": len(yinhe_unique),
                "duplicate_urls": yinhe_duplicates,
                "missing_cache": yinhe_info["missing_cache"],
            },
            "linyi45": {
                "config": rel_project(SEED_10JQKA_CONFIG),
                "input_urls": len(linyi_urls),
                "unique_article_ids": len(linyi_unique),
                "duplicate_urls": linyi_duplicates,
                "missing_cache": linyi_info["missing_cache"],
            },
        },
        "sources": {
            "out_dir": rel_project(OUT_DIR),
            "cache_yinhe": rel_project(CACHE_YINHE_DIR),
            "cache_10jqka": rel_project(CACHE_10JQKA_DIR),
            "quotes": rel_project(QUOTES_PATH),
            "series_10jqka_linyi45": rel_project(SERIES_PATH),
            "overlap_audit": rel_project(OVERLAP_AUDIT_PATH),
            "references": rel_project(REFERENCES_PATH),
            "seed_yinhe": rel_project(SEED_YINHE_CONFIG),
            "seed_10jqka": rel_project(SEED_10JQKA_CONFIG),
            "accepted_rows": rel_project(ACCEPTED_ROWS),
            "trade_calendar": rel_project(TRADE_DAYS_PATH),
        },
        "accepted_pk_dates_excluded": sorted(blocked_dates),
        "overlap_summary": {
            "overlap_count": overlap["overlap_count"],
            "spread": overlap["spread"],
            "pct_diff": overlap["pct_diff"],
            "direction_sign_agreement": overlap["direction_sign_agreement"],
        },
        "reference_reasons": reference_reasons,
        "quotes": ordered_quote_meta,
        "series_linyi45": ordered_series_meta,
        "checks": checks,
    }
    result = {
        "quotes": quotes,
        "series_linyi45": series,
        "references": references,
        "overlap_audit": overlap,
        "quotes_meta": ordered_quote_meta,
        "series_meta": ordered_series_meta,
        "audit": audit,
    }
    validate_result(result)
    return result


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=fields,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(rows)


def write_outputs(result: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    CACHE_YINHE_DIR.mkdir(parents=True, exist_ok=True)
    CACHE_10JQKA_DIR.mkdir(parents=True, exist_ok=True)
    write_csv(QUOTES_PATH, result["quotes"], QUOTE_FIELDS)
    write_csv(SERIES_PATH, result["series_linyi45"], QUOTE_FIELDS)
    write_csv(REFERENCES_PATH, result["references"], REFERENCE_FIELDS)
    OVERLAP_AUDIT_PATH.write_text(
        json.dumps(result["overlap_audit"], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    AUDIT_PATH.write_text(
        json.dumps(result["audit"], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def fetch_missing(
    urls: list[tuple[str, str]],
    cache_dir: Path,
    session: requests.Session,
    *,
    delay: float = 1.2,
    timeout: float = 30.0,
    fetch_canonical_mobile: bool = False,
) -> dict:
    """Serially cache missing public pages; stop immediately on a block page."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    report = {
        "fetched": 0,
        "skipped_cached": 0,
        "rejected": 0,
        "canonical_fetches": 0,
        "stopped_reason": "",
    }
    for key, url in urls:
        target = cache_dir / f"{key}.html"
        if target.exists() and target.stat().st_size > 1000:
            report["skipped_cached"] += 1
            continue
        try:
            resp = session.get(url, timeout=timeout)
        except requests.RequestException as exc:
            report["rejected"] += 1
            print(f"[fetch-error] {type(exc).__name__}: {url}")
            if delay > 0:
                time.sleep(delay)
            continue
        status = getattr(resp, "status_code", None)
        if status != 200:
            report["rejected"] += 1
            print(f"[reject] HTTP {status} {url}")
            if status in (403, 429, 503) or is_blocked_text(
                getattr(resp, "text", "")[:8000]
            ):
                report["stopped_reason"] = f"http_{status}_blocked_or_captcha"
                break
            if delay > 0:
                time.sleep(delay)
            continue
        text = decode_response(resp)
        if is_blocked_text(text[:8000]):
            report["stopped_reason"] = "blocked_or_captcha"
            break
        if (
            fetch_canonical_mobile
            and "m.10jqka.com.cn" in url
            and is_10jqka_url(url)
        ):
            canonical = canonical_10jqka_url(text, url)
            if canonical != url:
                if delay > 0:
                    time.sleep(delay)
                try:
                    resp2 = session.get(canonical, timeout=timeout)
                except requests.RequestException:
                    resp2 = None
                if resp2 is not None and getattr(resp2, "status_code", None) == 200:
                    text2 = decode_response(resp2)
                    if is_blocked_text(text2[:8000]):
                        report["stopped_reason"] = "blocked_or_captcha"
                        break
                    text = text2
                    report["canonical_fetches"] += 1
                    print(f"[fetch-canonical] {canonical}")
        target.write_text(text, encoding="utf-8")
        report["fetched"] += 1
        print(f"[fetch] {status} {len(text)} chars {key} {url}")
        if delay > 0:
            time.sleep(delay)
    return report


def fetch_all(
    *,
    delay: float = 1.2,
    timeout: float = 30.0,
    session: requests.Session | None = None,
) -> dict:
    yinhe_urls, _ = dedup_seed_urls(load_seed_urls(SEED_YINHE_CONFIG))
    linyi_urls, _ = dedup_seed_urls(load_seed_urls(SEED_10JQKA_CONFIG))
    sess = session if session is not None else make_session()
    sess.trust_env = False
    yinhe_report = fetch_missing(
        yinhe_urls,
        CACHE_YINHE_DIR,
        sess,
        delay=delay,
        timeout=timeout,
        fetch_canonical_mobile=True,
    )
    if yinhe_report["stopped_reason"]:
        linyi_report = {
            "fetched": 0,
            "skipped_cached": 0,
            "rejected": 0,
            "canonical_fetches": 0,
            "stopped_reason": "skipped_after_source_stop",
        }
    else:
        linyi_report = fetch_missing(
            linyi_urls,
            CACHE_10JQKA_DIR,
            sess,
            delay=delay,
            timeout=timeout,
            fetch_canonical_mobile=False,
        )
    return {"yinhe": yinhe_report, "linyi45": linyi_report}


def extract_search_urls(html: str) -> list[str]:
    found: list[str] = []
    seen: set[str] = set()

    def add(raw: str) -> None:
        value = html_lib.unescape(raw or "").strip()
        if not value:
            return
        value = value.replace("\\/", "/")
        if value.startswith("//"):
            value = "https:" + value
        value = value.rstrip(".,;)]}>\"'")
        if not value.startswith(("http://", "https://")):
            return
        if value not in seen:
            seen.add(value)
            found.append(value)

    soup = BeautifulSoup(html, "html.parser")
    for anchor in soup.find_all("a", href=True):
        for attr in ("data-url", "data-mdurl", "data-href", "data-res-url"):
            if anchor.get(attr):
                add(anchor[attr])
        href = anchor.get("href", "")
        if "so.com" in href or href.startswith("/link"):
            absolute = (
                href
                if href.startswith("http")
                else "https://www.so.com" + href
            )
            query = urllib.parse.parse_qs(urllib.parse.urlparse(absolute).query)
            for key in ("url", "target", "u"):
                for value in query.get(key, []):
                    add(value)
        else:
            add(href)
    for match in re.finditer(
        r'(?:data-url|data-mdurl|data-href)\s*=\s*["\']([^"\']+)["\']',
        html,
        re.I,
    ):
        add(match.group(1))
    for match in re.finditer(r"https?://[^\s\"'<>\\]+", html):
        add(match.group(0))
    for match in re.finditer(r"https?:\\/\\/[^\s\"'<>]+", html):
        add(match.group(0))
    return found


def is_yinhe_discover_url(url: str, years: set[int]) -> bool:
    desktop = re.search(
        r"10jqka\.com\.cn/(20\d{2})(\d{2})(\d{2})/c\d+\.shtml",
        url,
    )
    if desktop:
        return int(desktop.group(1)) in years
    sina = re.search(
        r"sina\.com\.cn/(?:[^?#]*/)?(20\d{2})-(\d{2})-(\d{2})/doc-[A-Za-z0-9]+\.shtml",
        url,
    )
    if sina:
        return int(sina.group(1)) in years
    return False


def is_linyi_discover_url(url: str, years: set[int]) -> bool:
    if not is_10jqka_url(url):
        return False
    desktop = re.search(
        r"10jqka\.com\.cn/(20\d{2})(\d{2})(\d{2})/c\d+\.shtml",
        url,
    )
    if desktop:
        return int(desktop.group(1)) in years
    mobile = re.search(
        r"10jqka\.com\.cn/(?:[^?#]*/)?m\d+_futures/?(?:[?#]|$)",
        url,
    )
    return bool(mobile)


def classify_discover_urls(
    urls: list[str],
    kind: str,
    years: list[int],
) -> list[str]:
    year_set = set(years)
    accepted: list[str] = []
    seen: set[str] = set()
    for url in urls:
        if kind == "yinhe":
            ok = is_yinhe_discover_url(url, year_set)
        elif kind == "linyi":
            ok = is_linyi_discover_url(url, year_set)
        else:
            ok = False
        if not ok:
            continue
        key = article_key(url)
        if key in seen:
            continue
        seen.add(key)
        accepted.append(url)
    return accepted


def build_discover_queries(years: list[int]) -> list[dict]:
    queries: list[dict] = []
    for year in years:
        queries.extend(
            [
                {
                    "kind": "yinhe",
                    "query": f"银河期货 全国期货交割标准一级油料米均价 {year}",
                },
                {
                    "kind": "yinhe",
                    "query": f"银河期货 花生 早评 {year} site:10jqka.com.cn",
                },
                {
                    "kind": "yinhe",
                    "query": f"银河期货 花生 早评 {year} site:finance.sina.com.cn",
                },
                {
                    "kind": "linyi",
                    "query": f"同花顺iNews 各地区花生现货价格汇总 {year}",
                },
                {
                    "kind": "linyi",
                    "query": (
                        "各地区花生现货价格汇总 山东临沂 花生米 含油45% "
                        f"{year}"
                    ),
                },
            ]
        )
    return queries


def search_once(
    session: requests.Session,
    query: str,
    page: int,
    timeout: float = 30.0,
) -> dict:
    url = (
        DISCOVER_HOST
        + "?"
        + urllib.parse.urlencode({"q": query, "pn": str(page)})
    )
    try:
        resp = session.get(url, timeout=timeout)
    except requests.RequestException as exc:
        return {
            "url": url,
            "status": None,
            "blocked": False,
            "error": True,
            "reason": f"request_error:{type(exc).__name__}",
            "urls": [],
        }
    status = getattr(resp, "status_code", None)
    text = getattr(resp, "text", "") or ""
    final_url = getattr(resp, "url", url) or url
    blocked = status in (403, 429, 503)
    if not blocked:
        blocked = is_blocked_text(text[:12000]) or "captcha" in final_url.lower()
    if blocked:
        return {
            "url": url,
            "status": status,
            "blocked": True,
            "error": False,
            "reason": (
                f"http_{status}_blocked_or_captcha"
                if status in (403, 429, 503)
                else "blocked_or_captcha"
            ),
            "urls": [],
        }
    if status != 200:
        return {
            "url": url,
            "status": status,
            "blocked": False,
            "error": True,
            "reason": f"http_{status}",
            "urls": [],
        }
    return {
        "url": url,
        "status": status,
        "blocked": False,
        "error": False,
        "reason": "",
        "urls": extract_search_urls(text),
    }


def merge_seed_urls(path: Path, new_urls: list[str]) -> list[str]:
    existing_text = path.read_text(encoding="utf-8") if path.exists() else ""
    existing_lines = [line for line in existing_text.splitlines() if line.strip()]
    existing_urls = [
        line.strip()
        for line in existing_lines
        if line.strip().startswith("http")
    ]
    existing_keys = {article_key(url) for url in existing_urls}
    additions: list[str] = []
    addition_keys: set[str] = set()
    for url in new_urls:
        key = article_key(url)
        if key in existing_keys or key in addition_keys:
            continue
        addition_keys.add(key)
        additions.append(url)
    lines = existing_lines + additions
    text = "\n".join(lines) + ("\n" if lines else "")
    if not path.exists() or existing_text != text:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return existing_urls + additions


def run_discover(
    years: list[int] | None = None,
    *,
    session: requests.Session | None = None,
    delay: float = 1.5,
    max_pages: int = 3,
    timeout: float = 30.0,
) -> dict:
    years = list(years) if years is not None else [2024, 2025, 2026]
    sess = session if session is not None else make_session()
    sess.trust_env = False
    queries = build_discover_queries(years)
    discovered: dict[str, list[str]] = {"yinhe": [], "linyi": []}
    seen_keys: dict[str, set[str]] = {"yinhe": set(), "linyi": set()}
    requests_made = 0
    pages_ok = 0
    stopped_reason = ""
    query_log: list[dict] = []
    for item in queries:
        if stopped_reason:
            break
        kind = item["kind"]
        query = item["query"]
        for page in range(1, max_pages + 1):
            if stopped_reason:
                break
            result = search_once(sess, query, page, timeout=timeout)
            requests_made += 1
            query_log.append(
                {
                    "kind": kind,
                    "query": query,
                    "page": page,
                    "status": result["status"],
                    "blocked": result["blocked"],
                    "reason": result["reason"],
                    "urls_found": len(result["urls"]),
                }
            )
            if result["blocked"]:
                stopped_reason = result["reason"] or "blocked_or_captcha"
                break
            if result["error"] or result["status"] != 200:
                stopped_reason = result["reason"] or "discover_error"
                break
            pages_ok += 1
            accepted = classify_discover_urls(result["urls"], kind, years)
            for url in accepted:
                key = article_key(url)
                if key in seen_keys[kind]:
                    continue
                seen_keys[kind].add(key)
                discovered[kind].append(url)
            if delay > 0 and not stopped_reason:
                time.sleep(delay)
            if not accepted and not result["urls"]:
                break
        if delay > 0 and not stopped_reason:
            time.sleep(delay)
    merged_yinhe = merge_seed_urls(SEED_YINHE_CONFIG, discovered["yinhe"])
    merged_linyi = merge_seed_urls(SEED_10JQKA_CONFIG, discovered["linyi"])
    summary = {
        "years": years,
        "requests_made": requests_made,
        "pages_ok": pages_ok,
        "stopped_reason": stopped_reason,
        "discovered": {
            "yinhe": len(discovered["yinhe"]),
            "linyi45": len(discovered["linyi"]),
        },
        "seed_files": {
            "yinhe": {
                "path": rel_project(SEED_YINHE_CONFIG),
                "total_urls": len(merged_yinhe),
            },
            "linyi45": {
                "path": rel_project(SEED_10JQKA_CONFIG),
                "total_urls": len(merged_linyi),
            },
        },
        "queries": query_log,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


def parse_years(value: str) -> list[int]:
    years = []
    for part in value.split(","):
        part = part.strip()
        if not part:
            continue
        year = int(part)
        if year < 2000 or year > 2100:
            raise argparse.ArgumentTypeError(f"invalid year: {year}")
        if year not in years:
            years.append(year)
    if not years:
        raise argparse.ArgumentTypeError("at least one year is required")
    return years


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Build PK pk_spot outputs with strict Yinhe quote vs "
            "10jqka Linyi-45 series separation (offline by default)."
        )
    )
    parser.add_argument(
        "--discover",
        action="store_true",
        help=(
            "serially query https://www.so.com/s across 2024..2026 and populate "
            "config/spot8_seeds/pk_yinhe.txt and pk_10jqka.txt; stop on block/captcha"
        ),
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="serially download missing seed pages into cache/yinhe and cache/10jqka",
    )
    parser.add_argument(
        "--no-write",
        action="store_true",
        help="build and print summary without rewriting output files",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.2,
        help="serial delay in seconds between live requests (default 1.2)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="HTTP timeout in seconds (default 30)",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=3,
        help="maximum search result pages per discover query (default 3)",
    )
    parser.add_argument(
        "--years",
        type=parse_years,
        default=[2024, 2025, 2026],
        help="comma-separated discover years (default 2024,2025,2026)",
    )
    args = parser.parse_args(argv)

    if args.discover:
        run_discover(
            years=args.years,
            delay=args.delay,
            max_pages=args.max_pages,
            timeout=args.timeout,
        )
        if not args.fetch:
            return 0
    if args.fetch:
        report = fetch_all(delay=args.delay, timeout=args.timeout)
        print(json.dumps(report, ensure_ascii=False, indent=2))

    result = collect()
    if not args.no_write:
        write_outputs(result)
    audit = result["audit"]
    per_symbol = audit["per_symbol"]["PK"]
    series_symbol = audit["per_symbol"]["PK_linyi45_series"]
    seeds = audit["seeds"]
    overlap = result["overlap_audit"]
    print(
        f"pk_spot quotes={audit['quotes_rows']} "
        f"series_linyi45={audit['series_linyi45_rows']} "
        f"references={audit['references_rows']} "
        f"PK={per_symbol['quotes_rows']}"
        f"({per_symbol['min_trade_date']}..{per_symbol['max_trade_date']}) "
        f"PK_linyi45={series_symbol['series_rows']}"
        f"({series_symbol['min_trade_date']}..{series_symbol['max_trade_date']})"
    )
    print(
        f"seeds yinhe input={seeds['yinhe']['input_urls']} "
        f"unique={seeds['yinhe']['unique_article_ids']} "
        f"dup={len(seeds['yinhe']['duplicate_urls'])} "
        f"linyi input={seeds['linyi45']['input_urls']} "
        f"unique={seeds['linyi45']['unique_article_ids']} "
        f"dup={len(seeds['linyi45']['duplicate_urls'])}"
    )
    print(
        f"overlap_count={overlap['overlap_count']} "
        f"spread_mean={overlap['spread']['mean']} "
        f"direction_rate="
        f"{overlap['direction_sign_agreement']['same_direction_rate']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
