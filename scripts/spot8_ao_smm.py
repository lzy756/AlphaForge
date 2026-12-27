"""Collect SMM Shanxi alumina index (ao) evidence into suffix ao_smm.

The benchmark is the SMM Shanxi alumina spot index:
``氧化铝现货（SMM山西氧化铝指数）``, symbol ``ao``, unit ``CNY/t``, location
``山西`` and tax ``未注明（来源未明示）``.

Offline mode is the default: ``quotes.csv``, ``references.csv`` and
``audit.json`` are rebuilt purely from local cache under
``data/raw/rolling/spot8/ao_smm/cache/``:

* ``cache/search/`` - cached SMM ``__NEXT_DATA__`` search pages;
* ``cache/detail/{nid}.html`` - cached SMM live flash detail pages;
* ``cache/web/`` - cached 10jqka / eastmoney republished articles.

Optional explicit network modes (serial, no anti-bot bypass, always
``trust_env=False``):

* ``--fetch`` - walk public SMM search pages for the configured terms, then
  fetch candidate detail pages whose search profile may be truncated;
* ``--discover`` - query 360 search for SMM Shanxi alumina index articles on
  10jqka.com.cn / eastmoney.com and append unique URLs to the seed file;
* ``--fetch-seeds`` - fetch seed URLs into ``cache/web/``.

Every accepted observation must have an explicit Chinese date matching the
Shanghai publication date (year included when present), no stale/weekly
wording, a plausible Shanxi alumina index value, a same-day publication time
at or before 18:00:00 Shanghai, and a trade date present in
``data/processed/rolling/real_returns.parquet``.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import html as html_lib
import json
import math
import os
import re
import time
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from bs4 import BeautifulSoup

DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parents[1]
ROOT = DEFAULT_PROJECT_ROOT
SUFFIX = "ao_smm"
OUT = ROOT / "data" / "raw" / "rolling" / "spot8" / SUFFIX
CACHE = OUT / "cache"
SEARCH_CACHE = CACHE / "search"
DETAIL_CACHE = CACHE / "detail"
WEB_CACHE = CACHE / "web"
PREV_ACCEPTED = ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
REAL_RETURNS = ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
SEED_FILE = ROOT / "config" / "spot8_seeds" / "ao_smm.txt"

DEFAULT_OUT = DEFAULT_PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / SUFFIX
DEFAULT_CACHE = DEFAULT_OUT / "cache"
DEFAULT_SEARCH_CACHE = DEFAULT_CACHE / "search"
DEFAULT_DETAIL_CACHE = DEFAULT_CACHE / "detail"
DEFAULT_WEB_CACHE = DEFAULT_CACHE / "web"
DEFAULT_PREV_ACCEPTED = (
    DEFAULT_PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
)
DEFAULT_REAL_RETURNS = (
    DEFAULT_PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
)
DEFAULT_SEED_FILE = DEFAULT_PROJECT_ROOT / "config" / "spot8_seeds" / "ao_smm.txt"

CHINA_TZ = dt.timezone(dt.timedelta(hours=8))
CUTOFF = dt.time(18, 0, 0)
OWN_PREFIX = "data/raw/rolling/spot8/ao_smm/"
SEARCH_URL = "https://news.smm.cn/search"
DETAIL_URL = "https://news.smm.cn/live/detail/{nid}"
DISCOVER_URL = "https://www.so.com/s"
TERMS = [
    "SMM氧化铝指数",
    "山西氧化铝",
    "多地氧化铝指数",
    "氧化铝现货指数",
    "SMM山西氧化铝指数",
]
DISCOVER_QUERIES = [
    "SMM山西氧化铝指数报 site:10jqka.com.cn",
    "SMM山西氧化铝指数报 site:eastmoney.com",
]
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)
BLOCKED_HTTP_STATUSES = frozenset({403, 429, 451, 503})
BLOCK_TEXT_KEYWORDS = (
    "验证码",
    "人机验证",
    "安全验证",
    "访问过于频繁",
    "禁止访问",
    "access denied",
    "captcha",
    "challenge",
    "您的访问请求可能对网站造成安全威胁",
    "您的请求可能存在威胁",
)

QP_HEADERS = [
    "symbol",
    "trade_date",
    "spot_price",
    "unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "evidence",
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
PRICE_SHORT_UNIT_RE = re.compile(r"SMM山西氧化铝指数报([0-9]+(?:\.[0-9]+)?)/吨")
DATE_Y_RE = re.compile(r"(?<!\d)(\d{4})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日")
DATE_MD_RE = re.compile(r"(?<!\d)(\d{1,2})\s*月\s*(\d{1,2})\s*日")
STALE_RE = re.compile(
    r"昨日|上周|前日|周度|上周五|月均|年度|预测|预计|累计|平均|本周四|较上周四"
)
DETAIL_SKIP_RE = re.compile(
    r"本周四|较上周四|升水|贴水|基差日报|昨日|上周|前日|周度|上周五|"
    r"月均|年度|预测|预计|累计|平均"
)
DATETIME_RE = re.compile(
    r"(\d{4})[-/.年](\d{1,2})[-/.月](\d{1,2})日?"
    r"[ T]+(\d{1,2}):(\d{2})(?::(\d{2}))?"
)
ISO_DATETIME_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?"
    r"(?:Z|[+-]\d{2}:?\d{2})?"
)
SMM_DETAIL_PATHS = (
    '[class*="detail_newsLiveDetailContentText"]',
    '[class*="detail_newsLiveDetailContent"]',
    '[class*="detail_content"]',
    '[class*="article-content"]',
    '[class*="detail-content"]',
)
WEB_CONTENT_SELECTORS = (
    ".article-body",
    ".articleBody",
    ".article-content",
    ".article_content",
    '[class*="article-body"]',
    '[class*="article-content"]',
    ".main-text",
    ".mainText",
    '[class*="main-text"]',
    "#content",
    "#ContentBody",
    ".ContentBody",
    ".newsContent",
    ".news-content",
    '[class*="newsContent"]',
    '[class*="ContentBody"]',
    ".txtinfos",
    ".detail-content",
    ".post-content",
    "[class*='content']",
    "[id*='content']",
    "article",
)


def normalize_space(text: str | None) -> str:
    if not text:
        return ""
    return re.sub(r"\s+", " ", text.replace("\xa0", " ")).strip()


def compact_text(text: str | None) -> str:
    return re.sub(r"\s+", "", text or "")


def strip_tags(text: Any) -> str:
    if not text:
        return ""
    soup = BeautifulSoup(str(text), "lxml")
    value = soup.get_text(" ", strip=True)
    value = html_lib.unescape(value)
    return normalize_space(value)


def fmt(value: float) -> str:
    if abs(value - round(value)) < 1e-9:
        return str(int(round(value)))
    return f"{value:.6f}".rstrip("0").rstrip(".")


def _as_abs(path: Path, base: Path) -> Path:
    path = Path(path)
    if path.is_absolute():
        return path
    return base / path


def _same_path(left: Path, right: Path) -> bool:
    try:
        return Path(left).resolve() == Path(right).resolve()
    except OSError:
        return Path(left) == Path(right)


def resolve_paths(
    *,
    root: Path | str | None = None,
    out: Path | str | None = None,
    cache_dir: Path | str | None = None,
    search_dir: Path | str | None = None,
    detail_dir: Path | str | None = None,
    web_dir: Path | str | None = None,
    prev_accepted: Path | str | None = None,
    real_returns: Path | str | None = None,
    seed_file: Path | str | None = None,
) -> dict[str, Path]:
    root_p = Path(root) if root is not None else Path(ROOT)
    root_changed = not _same_path(root_p, DEFAULT_PROJECT_ROOT)
    if out is not None:
        out_p = _as_abs(Path(out), root_p)
    elif not _same_path(Path(OUT), DEFAULT_OUT):
        out_p = _as_abs(Path(OUT), root_p)
    elif root_changed:
        out_p = root_p / "data" / "raw" / "rolling" / "spot8" / SUFFIX
    else:
        out_p = Path(OUT)

    if cache_dir is not None:
        cache_p = _as_abs(Path(cache_dir), root_p)
    elif not _same_path(Path(CACHE), DEFAULT_CACHE):
        cache_p = _as_abs(Path(CACHE), root_p)
    else:
        cache_p = out_p / "cache"

    if search_dir is not None:
        search_p = _as_abs(Path(search_dir), root_p)
    elif not _same_path(Path(SEARCH_CACHE), DEFAULT_SEARCH_CACHE):
        search_p = _as_abs(Path(SEARCH_CACHE), root_p)
    elif cache_p.name.lower() == "search":
        search_p = cache_p
    else:
        search_p = cache_p / "search"

    if detail_dir is not None:
        detail_p = _as_abs(Path(detail_dir), root_p)
    elif not _same_path(Path(DETAIL_CACHE), DEFAULT_DETAIL_CACHE):
        detail_p = _as_abs(Path(DETAIL_CACHE), root_p)
    else:
        detail_p = cache_p / "detail"

    if web_dir is not None:
        web_p = _as_abs(Path(web_dir), root_p)
    elif not _same_path(Path(WEB_CACHE), DEFAULT_WEB_CACHE):
        web_p = _as_abs(Path(WEB_CACHE), root_p)
    else:
        web_p = cache_p / "web"

    if prev_accepted is not None:
        prev_p = _as_abs(Path(prev_accepted), root_p)
    elif not _same_path(Path(PREV_ACCEPTED), DEFAULT_PREV_ACCEPTED):
        prev_p = _as_abs(Path(PREV_ACCEPTED), root_p)
    else:
        prev_p = (
            root_p
            / "data"
            / "raw"
            / "rolling"
            / "spot8"
            / "verified"
            / "accepted_rows.csv"
        )

    if real_returns is not None:
        returns_p = _as_abs(Path(real_returns), root_p)
    elif not _same_path(Path(REAL_RETURNS), DEFAULT_REAL_RETURNS):
        returns_p = _as_abs(Path(REAL_RETURNS), root_p)
    else:
        returns_p = (
            root_p
            / "data"
            / "processed"
            / "rolling"
            / "real_returns.parquet"
        )

    if seed_file is not None:
        seed_p = _as_abs(Path(seed_file), root_p)
    elif not _same_path(Path(SEED_FILE), DEFAULT_SEED_FILE):
        seed_p = _as_abs(Path(SEED_FILE), root_p)
    else:
        seed_p = root_p / "config" / "spot8_seeds" / "ao_smm.txt"

    return {
        "root": root_p,
        "out": out_p,
        "cache": cache_p,
        "search": search_p,
        "detail": detail_p,
        "web": web_p,
        "prev_accepted": prev_p,
        "real_returns": returns_p,
        "seed_file": seed_p,
    }


def rel(path: Path, root: Path | None = None) -> str:
    base = Path(root) if root is not None else Path(ROOT)
    return Path(path).resolve().relative_to(base.resolve()).as_posix()


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2))


def write_csv(path: Path, rows: list[dict[str, Any]], headers: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh, fieldnames=headers, extrasaction="ignore", lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows({k: r.get(k, "") for k in headers} for r in rows)
    os.replace(tmp, path)


def make_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})
    return session


def response_text(resp: Any) -> str:
    text = getattr(resp, "text", None)
    if isinstance(text, str) and text:
        return text
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)) and content:
        raw = bytes(content)
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            return raw.decode("gb18030", errors="replace")
    return ""


def is_blocked_text(text: str | None) -> bool:
    if not text:
        return False
    hay = text[:20000].lower()
    return any(keyword.lower() in hay for keyword in BLOCK_TEXT_KEYWORDS)


def parse_datetime_text(raw: str | None) -> dt.datetime | None:
    if not raw:
        return None
    text = normalize_space(str(raw))
    if not text:
        return None
    match = ISO_DATETIME_RE.search(text)
    if match:
        candidate = match.group(0).replace("Z", "+00:00")
        try:
            parsed = dt.datetime.fromisoformat(candidate)
            if parsed.tzinfo is not None:
                parsed = parsed.astimezone(CHINA_TZ).replace(tzinfo=None)
            return parsed.replace(microsecond=0)
        except ValueError:
            pass
    match = DATETIME_RE.search(text)
    if match:
        year, month, day, hour, minute = (int(x) for x in match.groups()[:5])
        second = int(match.group(6) or 0)
        try:
            return dt.datetime(year, month, day, hour, minute, second)
        except ValueError:
            return None
    return None


def extract_explicit_dates(text: str | None) -> list[tuple[int | None, int, int]]:
    compact = compact_text(text)
    if not compact:
        return []
    full_spans: list[tuple[int, int]] = []
    dates: list[tuple[int | None, int, int]] = []
    for match in DATE_Y_RE.finditer(compact):
        full_spans.append((match.start(), match.end()))
        dates.append((int(match.group(1)), int(match.group(2)), int(match.group(3))))
    for match in DATE_MD_RE.finditer(compact):
        start, end = match.span()
        if any(a <= start < b or a < end <= b for a, b in full_spans):
            continue
        dates.append((None, int(match.group(1)), int(match.group(2))))
    return dates


def has_stale_wording(*texts: str | None) -> bool:
    combined = compact_text(" ".join(t or "" for t in texts))
    return bool(STALE_RE.search(combined))


def parse_search_html(html: str) -> dict[str, Any]:
    if is_blocked_text(html):
        return {"ok": False, "reason": "challenge_page", "items": [], "length": 0}
    match = re.search(
        r'<script[^>]*id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', html, re.S
    )
    if not match:
        marker = 'id="__NEXT_DATA__"'
        i = html.find(marker)
        if i < 0:
            return {"ok": False, "reason": "next_data_missing", "items": [], "length": 0}
        j = html.find(">", i) + 1
        k = html.find("</script>", j)
        if j <= 0 or k < 0:
            return {"ok": False, "reason": "next_data_broken", "items": [], "length": 0}
        payload = html[j:k]
    else:
        payload = match.group(1)
    try:
        data = json.loads(payload)
        props = data["props"]["pageProps"]["searchListProps"]
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False,
            "reason": f"next_data_error:{exc!r}",
            "items": [],
            "length": 0,
        }
    return {
        "ok": True,
        "reason": "",
        "items": props.get("newsListList") or [],
        "length": int(props.get("length") or 0),
    }


def parse_smm_detail_html(
    html: str,
    nid: str = "",
    url: str = "",
    evidence: str = "",
) -> dict[str, Any]:
    base: dict[str, Any] = {
        "ok": False,
        "reason": "",
        "nid": nid,
        "url": url,
        "evidence": evidence,
        "title": "",
        "body": "",
        "published_dt": None,
        "published_at": "",
        "visible_dt": None,
        "pub_timestamp_dt": None,
        "source": BENCH["source"],
    }
    if not html:
        return {**base, "reason": "empty_detail_html"}
    if is_blocked_text(html):
        return {**base, "reason": "challenge_page"}
    soup = BeautifulSoup(html, "lxml")

    title = ""
    title_node = soup.select_one('[class*="detail_title"]')
    if title_node is not None:
        title = normalize_space(title_node.get_text(" ", strip=True))
    if not title:
        h1 = soup.find("h1")
        if h1 is not None:
            title = normalize_space(h1.get_text(" ", strip=True))
    if not title:
        for attr, key in (("property", "og:title"), ("name", "title")):
            meta = soup.find("meta", attrs={attr: key})
            if meta and meta.get("content"):
                title = normalize_space(str(meta["content"]))
                break
    if not title and soup.title is not None:
        title = clean_smm_title(soup.title.get_text(" ", strip=True))

    body = ""
    content_node = None
    for selector in SMM_DETAIL_PATHS:
        content_node = soup.select_one(selector)
        if content_node is not None:
            body = normalize_space(content_node.get_text(" ", strip=True))
            if body:
                break
    if not body:
        meta = soup.find("meta", attrs={"name": "description"})
        if meta and meta.get("content"):
            body = normalize_space(str(meta["content"]))
    if not body:
        temp = BeautifulSoup(html, "lxml")
        for bad in temp(["script", "style", "noscript"]):
            bad.decompose()
        body = normalize_space(temp.get_text(" ", strip=True))

    origin_node = soup.select_one('[class*="detail_origin"]')
    if origin_node is None:
        origin_node = soup.select_one('[class*="wrapper-left-content"]')
    origin_text = (
        normalize_space(origin_node.get_text(" ", strip=True)) if origin_node else ""
    )
    visible_dt = parse_datetime_text(origin_text) if origin_text else None
    if visible_dt is None:
        temp = BeautifulSoup(html, "lxml")
        for bad in temp(["script", "style", "noscript"]):
            bad.decompose()
        visible_dt = parse_datetime_text(temp.get_text(" ", strip=True))
    if visible_dt is None:
        text_match = re.search(r"\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}", html)
        if text_match:
            visible_dt = parse_datetime_text(text_match.group(0))

    unix_dt = None
    unix_match = re.search(r'"pubTimestamp"\s*:\s*(\d{10})', html)
    if unix_match:
        try:
            unix_dt = dt.datetime.fromtimestamp(
                int(unix_match.group(1)), CHINA_TZ
            ).replace(tzinfo=None)
        except (ValueError, OSError):
            unix_dt = None

    chosen = visible_dt or unix_dt
    if not (title or body or chosen):
        return {**base, "reason": "empty_detail_page"}
    return {
        **base,
        "ok": True,
        "reason": "",
        "title": title,
        "body": body,
        "published_dt": chosen,
        "published_at": chosen.strftime("%Y-%m-%d %H:%M:%S") if chosen else "",
        "visible_dt": visible_dt,
        "pub_timestamp_dt": unix_dt,
    }


def clean_smm_title(text: str) -> str:
    value = normalize_space(text)
    value = re.sub(r"_(?:有色快讯)?-?上海有色网.*$", "", value)
    value = re.sub(r"_上海有色网.*$", "", value)
    value = re.sub(r"-上海有色网.*$", "", value)
    return value.strip()


def evaluate_candidate(
    *,
    title: str,
    body: str,
    pub_dt: dt.datetime | None,
    url: str,
    evidence: str,
    min_date: dt.date,
    max_date: dt.date,
    source: str,
    title_label: str = "title",
    body_label: str = "body",
    nid: str = "",
) -> dict[str, Any]:
    base: dict[str, Any] = {
        "symbol": "ao",
        "trade_date": pub_dt.date().isoformat() if pub_dt else "",
        "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S") if pub_dt else "",
        "url": url,
        "evidence": evidence,
        "source": source,
        "title": title,
        "profile": body,
        "news_id": nid,
    }
    if pub_dt is None:
        return {**base, "ok": False, "reason": "missing_pub_timestamp"}
    trade_date = pub_dt.date()
    if trade_date < min_date or trade_date > max_date:
        return {**base, "ok": False, "reason": "outside_target_window"}
    if has_stale_wording(title, body):
        return {**base, "ok": False, "reason": "stale_or_weekly_wording"}

    title_dates = extract_explicit_dates(title)
    body_dates = extract_explicit_dates(body)
    for dates in (title_dates, body_dates):
        for year, _month, _day in dates:
            if year is not None and year != pub_dt.year:
                return {**base, "ok": False, "reason": "explicit_year_mismatch"}
    for label, dates in ((title_label, title_dates), (body_label, body_dates)):
        for _year, month, day in dates:
            if (month, day) != (pub_dt.month, pub_dt.day):
                return {**base, "ok": False, "reason": f"{label}_date_mismatch"}
    if not title_dates and not body_dates:
        return {**base, "ok": False, "reason": "missing_explicit_date"}

    match = None
    for text in (body, title):
        compact = compact_text(text)
        match = PRICE_RE.search(compact)
        if not match and "元/吨" in compact:
            match = PRICE_SHORT_UNIT_RE.search(compact)
        if match:
            break
    if not match:
        return {**base, "ok": False, "reason": "missing_smm_shanxi_index"}
    price = float(match.group(1))
    if not math.isfinite(price) or not (1000.0 <= price <= 10000.0):
        return {**base, "ok": False, "reason": "price_out_of_range", "price": price}
    if pub_dt.time() > CUTOFF:
        return {**base, "ok": False, "reason": "published_after_1800", "price": price}

    observation = {
        "symbol": BENCH["symbol"],
        "trade_date": trade_date.isoformat(),
        "spot_price": fmt(price),
        "unit": BENCH["unit"],
        "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "source": source,
        "url": url,
        "grade": BENCH["grade"],
        "location": BENCH["location"],
        "tax": BENCH["tax"],
        "evidence": evidence,
    }
    return {
        **base,
        "ok": True,
        "reason": "",
        "price": price,
        "observation": observation,
    }


def parse_item(
    item: dict[str, Any],
    evidence: str,
    min_date: dt.date,
    max_date: dt.date,
    detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    pub_dt: dt.datetime | None = None
    try:
        pub_dt = dt.datetime.fromtimestamp(
            int(item["pubDate"]), CHINA_TZ
        ).replace(tzinfo=None)
    except (KeyError, TypeError, ValueError):
        pub_dt = None
    title_search = strip_tags(item.get("title"))
    profile_search = strip_tags(item.get("profile"))
    nid = str(item.get("newsId") or "")
    url = DETAIL_URL.format(nid=urllib.parse.quote(nid, safe="")) if nid else ""
    title = title_search
    body = profile_search
    body_label = "profile"
    used_evidence = evidence
    used_source = BENCH["source"]
    if detail and detail.get("ok"):
        detail_title = normalize_space(detail.get("title") or "")
        detail_body = normalize_space(detail.get("body") or "")
        detail_pub = detail.get("published_dt")
        if detail_pub is not None and (pub_dt is None or detail_pub > pub_dt):
            pub_dt = detail_pub
        if detail_title:
            if title_search and title_search != detail_title:
                title = f"{title_search} {detail_title}"
            else:
                title = detail_title
        if detail_body:
            if not body or body in detail_body:
                body = detail_body
            else:
                body = f"{detail_body} {body}"
            body_label = "body"
            if detail.get("evidence"):
                used_evidence = str(detail["evidence"])
            if detail.get("source"):
                used_source = str(detail["source"])
    return evaluate_candidate(
        title=title,
        body=body,
        pub_dt=pub_dt,
        url=url,
        evidence=used_evidence,
        min_date=min_date,
        max_date=max_date,
        source=used_source,
        title_label="title",
        body_label=body_label,
        nid=nid,
    )


def parse_smm_detail_standalone(
    detail: dict[str, Any],
    evidence: str,
    min_date: dt.date,
    max_date: dt.date,
) -> dict[str, Any]:
    nid = str(detail.get("nid") or "")
    url = str(detail.get("url") or "")
    if not url and nid:
        url = DETAIL_URL.format(nid=urllib.parse.quote(nid, safe=""))
    if not detail.get("ok"):
        return {
            "symbol": "ao",
            "trade_date": "",
            "published_at": "",
            "url": url,
            "evidence": evidence,
            "source": BENCH["source"],
            "title": str(detail.get("title") or ""),
            "profile": str(detail.get("body") or ""),
            "news_id": nid,
            "ok": False,
            "reason": str(detail.get("reason") or "invalid_detail_page"),
        }
    return evaluate_candidate(
        title=normalize_space(detail.get("title") or ""),
        body=normalize_space(detail.get("body") or ""),
        pub_dt=detail.get("published_dt"),
        url=url,
        evidence=evidence,
        min_date=min_date,
        max_date=max_date,
        source=BENCH["source"],
        title_label="title",
        body_label="body",
        nid=nid,
    )


def extract_web_url(html: str, soup: BeautifulSoup) -> str:
    for selector in (
        'link[rel="canonical"]',
        'meta[property="og:url"]',
        'meta[name="url"]',
    ):
        tag = soup.select_one(selector)
        if tag is not None:
            value = tag.get("href") or tag.get("content")
            if value:
                return html_lib.unescape(str(value).strip())
    match = re.search(
        r"https?://[^\"'\s<>]*(?:10jqka\.com\.cn|eastmoney\.com)[^\"'\s<>]*",
        html,
        re.I,
    )
    if match:
        return html_lib.unescape(match.group(0)).rstrip(".,;)")
    return ""


def extract_web_publish_dt(html: str, soup: BeautifulSoup) -> dt.datetime | None:
    meta_names = {
        "publishdate",
        "publish_date",
        "pubdate",
        "pub_date",
        "publish-time",
        "publish_time",
        "article:published_time",
        "og:published_time",
        "datepublished",
        "create_at",
        "weibo:article:create_at",
    }
    for tag in soup.find_all("meta"):
        key = (
            tag.get("name") or tag.get("property") or tag.get("itemprop") or ""
        ).lower()
        content = tag.get("content") or ""
        if key in meta_names and content:
            parsed = parse_datetime_text(str(content))
            if parsed is not None:
                return parsed
    for tag in soup.find_all("time"):
        value = tag.get("datetime") or tag.get_text(" ", strip=True)
        parsed = parse_datetime_text(str(value))
        if parsed is not None:
            return parsed
    for script in soup.find_all("script"):
        script_type = (script.get("type") or "").lower()
        script_text = script.string or script.get_text() or ""
        if "ld+json" not in script_type and "datePublished" not in script_text:
            continue
        match = re.search(r'"datePublished"\s*:\s*"([^"]+)"', script_text)
        if match:
            parsed = parse_datetime_text(match.group(1))
            if parsed is not None:
                return parsed
    for selector in (
        '[class*="publish"]',
        '[class*="pubtime"]',
        '[class*="time"]',
        '[class*="date"]',
        '[id*="publish"]',
        '[id*="time"]',
        '[id*="date"]',
    ):
        for node in soup.select(selector):
            parsed = parse_datetime_text(node.get_text(" ", strip=True))
            if parsed is not None:
                return parsed
    for tag in soup.find_all("meta"):
        content = tag.get("content") or ""
        if re.search(r"\d{1,2}:\d{2}", str(content)):
            parsed = parse_datetime_text(str(content))
            if parsed is not None:
                return parsed
    temp = BeautifulSoup(html, "lxml")
    for bad in temp(["script", "style", "noscript"]):
        bad.decompose()
    return parse_datetime_text(temp.get_text(" ", strip=True))


def extract_web_title(soup: BeautifulSoup) -> str:
    for tag in soup.find_all("h1"):
        text = normalize_space(tag.get_text(" ", strip=True))
        if text:
            return clean_web_title(text)
    for attr, key in (("property", "og:title"), ("name", "title")):
        meta = soup.find("meta", attrs={attr: key})
        if meta and meta.get("content"):
            return clean_web_title(str(meta["content"]))
    if soup.title is not None:
        return clean_web_title(soup.title.get_text(" ", strip=True))
    return ""


def clean_web_title(text: str) -> str:
    value = normalize_space(text)
    value = re.sub(
        r"[_\-|]\s*(?:同花顺财经|同花顺|东方财富网|东方财富|财经网|网易财经|新浪财经).*$",
        "",
        value,
    )
    return value.strip()


def extract_web_content(html: str, soup: BeautifulSoup) -> str:
    candidates: list[tuple[int, str]] = []
    seen: set[int] = set()
    for selector in WEB_CONTENT_SELECTORS:
        for node in soup.select(selector):
            node_id = id(node)
            if node_id in seen:
                continue
            seen.add(node_id)
            text = normalize_space(node.get_text(" ", strip=True))
            if text:
                candidates.append((len(text), text))
    if candidates:
        return max(candidates, key=lambda item: item[0])[1]
    temp = BeautifulSoup(html, "lxml")
    for bad in temp(["script", "style", "noscript"]):
        bad.decompose()
    return normalize_space(temp.get_text(" ", strip=True))


def source_for_url(url: str) -> str:
    lower = (url or "").lower()
    if "10jqka.com.cn" in lower:
        return "SMM_10jqka_republish"
    if "eastmoney.com" in lower:
        return "SMM_eastmoney_republish"
    return "SMM_web_seed"


def parse_web_article_html(
    html: str,
    url: str = "",
    evidence: str = "",
    min_date: dt.date | None = None,
    max_date: dt.date | None = None,
) -> dict[str, Any]:
    min_d = min_date or dt.date(2024, 1, 1)
    max_d = max_date or dt.date(2026, 12, 25)
    if is_blocked_text(html):
        return {
            "symbol": "ao",
            "trade_date": "",
            "published_at": "",
            "url": url,
            "evidence": evidence,
            "source": source_for_url(url),
            "title": "",
            "profile": "",
            "ok": False,
            "reason": "challenge_page",
        }
    soup = BeautifulSoup(html, "lxml")
    title = extract_web_title(soup)
    body = extract_web_content(html, soup)
    resolved_url = url or extract_web_url(html, soup)
    pub_dt = extract_web_publish_dt(html, soup)
    source = source_for_url(resolved_url)
    result = evaluate_candidate(
        title=title,
        body=body,
        pub_dt=pub_dt,
        url=resolved_url,
        evidence=evidence,
        min_date=min_d,
        max_date=max_d,
        source=source,
        title_label="title",
        body_label="body",
    )
    result["web_url"] = resolved_url
    return result


def load_web_manifest(web_dir: Path) -> dict[str, str]:
    path = web_dir / "manifest.json"
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if isinstance(payload, dict):
        data = payload.get("files", payload)
        if not isinstance(data, dict):
            return {}
        mapping: dict[str, str] = {}
        for key, value in data.items():
            if isinstance(value, str) and value:
                mapping[str(key)] = value
            elif isinstance(value, dict) and value.get("url"):
                mapping[str(key)] = str(value["url"])
        return mapping
    if isinstance(payload, list):
        mapping = {}
        for row in payload:
            if isinstance(row, dict) and row.get("file") and row.get("url"):
                mapping[str(row["file"])] = str(row["url"])
        return mapping
    return {}


def write_web_manifest(web_dir: Path, mapping: dict[str, str]) -> None:
    atomic_write_json(web_dir / "manifest.json", {"files": mapping})


def web_cache_filename(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    host = re.sub(r"[^A-Za-z0-9]+", "_", parsed.netloc.lower()).strip("_")
    stem = re.sub(r"[^A-Za-z0-9]+", "_", Path(parsed.path).stem).strip("_")
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()[:8]
    parts = [part for part in (host, stem, digest) if part]
    return "_".join(parts)[:150] + ".html"


def load_seed_urls(path: Path) -> list[str]:
    if not path.exists():
        return []
    urls: list[str] = []
    seen: set[str] = set()
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    for line in lines:
        url = line.strip()
        if not url or url.startswith("#"):
            continue
        if url not in seen:
            seen.add(url)
            urls.append(url)
    return urls


def normalize_discovery_url(candidate: str) -> str | None:
    value = html_lib.unescape((candidate or "").strip()).rstrip(".,;)]}'\"")
    if not value:
        return None
    if value.startswith("//"):
        value = "https:" + value
    elif value.startswith("/"):
        value = urllib.parse.urljoin("https://www.so.com", value)
    if not value.startswith(("http://", "https://")):
        return None
    parsed = urllib.parse.urlsplit(value)
    host = parsed.netloc.lower()
    if host.endswith("so.com"):
        query = urllib.parse.parse_qs(parsed.query)
        for key in ("url", "u", "link"):
            if key in query and query[key]:
                value = query[key][0]
                parsed = urllib.parse.urlsplit(value)
                host = parsed.netloc.lower()
                break
    target = (
        host == "10jqka.com.cn"
        or host.endswith(".10jqka.com.cn")
        or host == "eastmoney.com"
        or host.endswith(".eastmoney.com")
    )
    if not target:
        return None
    if re.search(
        r"\.(?:css|js|png|jpe?g|gif|svg|ico|woff2?)(?:$|\?)", parsed.path, re.I
    ):
        return None
    if not parsed.path or parsed.path == "/":
        return None
    return urllib.parse.urlunsplit(
        (parsed.scheme or "https", parsed.netloc, parsed.path, parsed.query, "")
    )


def extract_discovery_urls(html: str) -> list[str]:
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    candidates: list[str] = []
    for anchor in soup.find_all("a", href=True):
        candidates.append(str(anchor["href"]))
    unescaped = html_lib.unescape(html)
    for match in re.finditer(r'https?://[^"\'\s<>]+', unescaped):
        candidates.append(match.group(0))
    urls: list[str] = []
    seen: set[str] = set()
    for candidate in candidates:
        normalized = normalize_discovery_url(candidate)
        if normalized and normalized not in seen:
            seen.add(normalized)
            urls.append(normalized)
    return urls


def discover_seed_urls(
    seed_file: Path | str | None = None,
    *,
    delay: float = 0.5,
    timeout: float = 30.0,
    session: Any = None,
    queries: list[str] | None = None,
    root: Path | str | None = None,
) -> dict[str, Any]:
    paths = resolve_paths(root=root, seed_file=seed_file)
    seed_path = paths["seed_file"]
    exists = seed_path.exists()
    existing_lines: list[str] = []
    existing_urls: set[str] = set()
    if exists:
        try:
            existing_lines = seed_path.read_text(
                encoding="utf-8", errors="replace"
            ).splitlines()
        except OSError:
            existing_lines = []
        existing_urls = {
            line.strip()
            for line in existing_lines
            if line.strip() and not line.strip().startswith("#")
        }
    sess = session if session is not None else make_session()
    records: list[dict[str, Any]] = []
    new_urls: list[str] = []
    blocked = False
    stop = "completed"
    for query in queries or DISCOVER_QUERIES:
        url = DISCOVER_URL + "?" + urllib.parse.urlencode({"q": query})
        try:
            resp = sess.get(url, timeout=timeout)
        except requests.RequestException as exc:
            stop = "request_error"
            records.append({"query": query, "url": url, "error": str(exc)})
            break
        status = getattr(resp, "status_code", None)
        text = response_text(resp)
        record: dict[str, Any] = {"query": query, "url": url, "status": status}
        if status in BLOCKED_HTTP_STATUSES:
            stop = f"blocked_http_{status}"
            blocked = True
            record["stop"] = "blocked"
            records.append(record)
            break
        if is_blocked_text(text):
            stop = "challenge_page"
            blocked = True
            record["stop"] = "challenge"
            records.append(record)
            break
        if status != 200:
            stop = f"http_{status}"
            record["error"] = f"http_{status}"
            records.append(record)
            break
        found = extract_discovery_urls(text)
        record["urls"] = found
        records.append(record)
        for found_url in found:
            if found_url not in existing_urls and found_url not in new_urls:
                new_urls.append(found_url)
        if delay > 0:
            time.sleep(delay)
    if new_urls:
        lines = [line.strip() for line in existing_lines if line.strip()]
        seen = set(lines)
        for found_url in new_urls:
            if found_url not in seen:
                lines.append(found_url)
                seen.add(found_url)
        atomic_write_text(seed_path, "\n".join(lines) + "\n")
    return {
        "seed_file": str(seed_path),
        "urls": new_urls,
        "new_urls": new_urls,
        "urls_found": new_urls,
        "records": records,
        "blocked": blocked,
        "stop": stop,
    }


def load_approved_dates(
    path: Path | str | None = None, *, root: Path | str | None = None
) -> set[str]:
    if path is None:
        prev_path = resolve_paths(root=root)["prev_accepted"]
    else:
        base = Path(root) if root is not None else Path(ROOT)
        prev_path = _as_abs(Path(path), base)
    if not prev_path.exists():
        return set()
    dates: set[str] = set()
    try:
        with prev_path.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh)
            if not reader.fieldnames:
                return set()
            for row in reader:
                if (row.get("symbol") or "").strip() != "ao":
                    continue
                trade_date = (row.get("trade_date") or "").strip()
                if not trade_date:
                    continue
                evidence = (row.get("evidence") or "").replace("\\", "/").strip()
                if evidence.startswith("./"):
                    evidence = evidence[2:]
                if evidence.startswith(OWN_PREFIX):
                    continue
                dates.add(trade_date)
    except (OSError, csv.Error, UnicodeDecodeError):
        return set()
    return dates


def load_calendar(
    min_date: dt.date,
    max_date: dt.date,
    path: Path | str | None = None,
    *,
    root: Path | str | None = None,
) -> set[str]:
    if path is None:
        returns_path = resolve_paths(root=root)["real_returns"]
    else:
        base = Path(root) if root is not None else Path(ROOT)
        returns_path = _as_abs(Path(path), base)
    if not returns_path.exists():
        return set()
    try:
        frame = pd.read_parquet(returns_path)
    except Exception:  # noqa: BLE001
        return set()
    if "trade_date" not in frame.columns:
        return set()
    try:
        dates = set(
            pd.to_datetime(frame["trade_date"])
            .dt.strftime("%Y-%m-%d")
            .dropna()
            .astype(str)
        )
    except Exception:  # noqa: BLE001
        dates = set(frame["trade_date"].astype(str))
    return {d for d in dates if min_date.isoformat() <= d <= max_date.isoformat()}


def _sanitize_term(term: str) -> str:
    return re.sub(r"[^\w\u4e00-\u9fff-]+", "_", term)


def _safe_nid(nid: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", str(nid)) or "unknown"


def fetch_term(
    term: str,
    max_pages: int,
    min_date: dt.date,
    delay: float,
    *,
    max_date: dt.date | None = None,
    search_root: Path | str | None = None,
    root: Path | str | None = None,
    session: Any = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    _ = max_date
    paths = resolve_paths(root=root, search_dir=search_root)
    search_dir = paths["search"]
    term_dir = search_dir / _sanitize_term(term)
    term_dir.mkdir(parents=True, exist_ok=True)
    sess = session if session is not None else make_session()
    live = 0
    cache_hits = 0
    stop = "max_pages"
    total: int | None = None
    blocked = False
    for page in range(1, max_pages + 1):
        cache_path = term_dir / f"p{page:03d}.html"
        if cache_path.exists():
            html = cache_path.read_text(encoding="utf-8", errors="replace")
            cache_hits += 1
            if is_blocked_text(html):
                stop = "challenge_page"
                blocked = True
                break
        else:
            url = SEARCH_URL + "?" + urllib.parse.urlencode(
                {
                    "keywords": term,
                    "type": "94",
                    "field": "7",
                    "page": str(page),
                }
            )
            try:
                resp = sess.get(url, timeout=timeout)
            except requests.RequestException:
                stop = "request_error"
                break
            status = getattr(resp, "status_code", None)
            if status in BLOCKED_HTTP_STATUSES:
                stop = f"http_{status}"
                blocked = True
                break
            if status != 200:
                stop = f"http_{status}"
                break
            html = response_text(resp)
            if is_blocked_text(html):
                stop = "challenge_page"
                blocked = True
                break
            atomic_write_text(cache_path, html)
            live += 1
            if delay > 0:
                time.sleep(delay)
        parsed = parse_search_html(html)
        if not parsed["ok"]:
            stop = parsed["reason"]
            break
        total = parsed["length"]
        items = parsed["items"]
        dates = []
        for item in items:
            try:
                dates.append(
                    dt.datetime.fromtimestamp(int(item["pubDate"]), CHINA_TZ).date()
                )
            except (KeyError, TypeError, ValueError):
                pass
        if not items:
            stop = "empty_page"
            break
        if dates and min(dates) < min_date:
            stop = "reached_min_date"
            break
        if total is not None and total > 0 and page * 10 >= total:
            stop = "last_page"
            break
    return {
        "term": term,
        "pages_live": live,
        "pages_cached": cache_hits,
        "total": total,
        "stop": stop,
        "blocked": blocked,
    }


def fetch_search_terms(
    terms: list[str],
    max_pages: int,
    min_date: dt.date,
    delay: float,
    *,
    max_date: dt.date | None = None,
    search_root: Path | str | None = None,
    root: Path | str | None = None,
    session: Any = None,
) -> list[dict[str, Any]]:
    sess = session if session is not None else make_session()
    results: list[dict[str, Any]] = []
    for term in terms:
        cleaned = term.strip()
        if not cleaned:
            continue
        result = fetch_term(
            cleaned,
            max_pages,
            min_date,
            delay,
            max_date=max_date,
            search_root=search_root,
            root=root,
            session=sess,
        )
        results.append(result)
        if result.get("blocked"):
            break
    return results


def load_search_pages(
    search_dir: Path,
) -> list[tuple[Path, dict[str, Any]]]:
    pages: list[tuple[Path, dict[str, Any]]] = []
    if not search_dir.exists():
        return pages
    for cache_path in sorted(search_dir.rglob("*.html")):
        try:
            html = cache_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        pages.append((cache_path, parse_search_html(html)))
    return pages


def is_detail_candidate(
    item: dict[str, Any],
    approved: set[str] | None = None,
    min_date: dt.date = dt.date(2024, 1, 1),
    max_date: dt.date = dt.date(2026, 12, 25),
) -> bool:
    title = strip_tags(item.get("title"))
    profile = strip_tags(item.get("profile"))
    text = compact_text(f"{title} {profile}")
    if not any(keyword in text for keyword in ("氧化铝指数", "氧化铝现货", "山西")):
        return False
    if DETAIL_SKIP_RE.search(text):
        return False
    try:
        pub_dt = dt.datetime.fromtimestamp(
            int(item["pubDate"]), CHINA_TZ
        ).replace(tzinfo=None)
    except (KeyError, TypeError, ValueError):
        return False
    if pub_dt.time() > CUTOFF:
        return False
    trade_date = pub_dt.date()
    if trade_date < min_date or trade_date > max_date:
        return False
    if approved and trade_date.isoformat() in approved:
        return False
    return True


def fetch_detail_pages(
    *,
    search_root: Path | str | None = None,
    detail_root: Path | str | None = None,
    prev_accepted: Path | str | None = None,
    root: Path | str | None = None,
    min_date: dt.date = dt.date(2024, 1, 1),
    max_date: dt.date = dt.date(2026, 12, 25),
    delay: float = 0.5,
    session: Any = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    paths = resolve_paths(
        root=root,
        search_dir=search_root,
        detail_dir=detail_root,
        prev_accepted=prev_accepted,
    )
    search_dir = paths["search"]
    detail_dir = paths["detail"]
    root_p = paths["root"]
    approved = load_approved_dates(paths["prev_accepted"], root=root_p)
    pages = load_search_pages(search_dir)
    candidates: list[tuple[str, dict[str, Any]]] = []
    seen_nids: set[str] = set()
    for _cache_path, parsed in pages:
        if not parsed["ok"]:
            continue
        for item in parsed["items"]:
            nid = str(item.get("newsId") or "")
            if not nid or nid in seen_nids:
                continue
            seen_nids.add(nid)
            if is_detail_candidate(item, approved, min_date, max_date):
                candidates.append((nid, item))
    detail_dir.mkdir(parents=True, exist_ok=True)
    sess = session if session is not None else make_session()
    records: list[dict[str, Any]] = []
    fetched = 0
    cached = 0
    blocked = False
    stop = "completed"
    for nid, _item in candidates:
        cache_path = detail_dir / f"{_safe_nid(nid)}.html"
        if cache_path.exists():
            cached += 1
            records.append(
                {
                    "nid": nid,
                    "from_cache": True,
                    "status": "cached",
                    "cache_file": rel(cache_path, root_p),
                }
            )
            continue
        url = DETAIL_URL.format(nid=urllib.parse.quote(nid, safe=""))
        try:
            resp = sess.get(url, timeout=timeout)
        except requests.RequestException as exc:
            stop = "request_error"
            records.append({"nid": nid, "url": url, "error": str(exc)})
            break
        status = getattr(resp, "status_code", None)
        if status in BLOCKED_HTTP_STATUSES:
            stop = f"http_{status}"
            blocked = True
            records.append({"nid": nid, "url": url, "status": status, "stop": "blocked"})
            break
        if status != 200:
            records.append(
                {"nid": nid, "url": url, "status": status, "error": f"http_{status}"}
            )
            continue
        text = response_text(resp)
        if is_blocked_text(text):
            stop = "challenge_page"
            blocked = True
            records.append(
                {"nid": nid, "url": url, "status": status, "stop": "challenge"}
            )
            break
        atomic_write_text(cache_path, text)
        fetched += 1
        records.append(
            {
                "nid": nid,
                "url": url,
                "status": status,
                "from_cache": False,
                "cache_file": rel(cache_path, root_p),
            }
        )
        if delay > 0:
            time.sleep(delay)
    return {
        "candidates": len(candidates),
        "fetched": fetched,
        "cached": cached,
        "blocked": blocked,
        "stop": stop,
        "records": records,
    }


def fetch_search_and_details(
    terms: list[str] | None = None,
    max_pages: int = 80,
    min_date: dt.date = dt.date(2024, 1, 1),
    max_date: dt.date = dt.date(2026, 12, 25),
    delay: float = 0.5,
    *,
    root: Path | str | None = None,
    search_root: Path | str | None = None,
    detail_root: Path | str | None = None,
    prev_accepted: Path | str | None = None,
    session: Any = None,
) -> dict[str, Any]:
    paths = resolve_paths(
        root=root,
        search_dir=search_root,
        detail_dir=detail_root,
        prev_accepted=prev_accepted,
    )
    resolved_search = paths["search"]
    resolved_detail = paths["detail"]
    root_p = paths["root"]
    sess = session if session is not None else make_session()
    fetches = fetch_search_terms(
        terms or TERMS,
        max_pages,
        min_date,
        delay,
        max_date=max_date,
        search_root=resolved_search,
        session=sess,
    )
    if any(result.get("blocked") for result in fetches):
        detail_fetch = {
            "candidates": 0,
            "fetched": 0,
            "cached": 0,
            "blocked": True,
            "stop": "skipped_after_search_block",
            "records": [],
        }
    else:
        detail_fetch = fetch_detail_pages(
            search_root=resolved_search,
            detail_root=resolved_detail,
            prev_accepted=paths["prev_accepted"],
            root=root_p,
            min_date=min_date,
            max_date=max_date,
            delay=delay,
            session=sess,
        )
    return {"fetches": fetches, "detail_fetch": detail_fetch}


def fetch_seed_pages(
    seed_file: Path | str | None = None,
    *,
    web_dir: Path | str | None = None,
    delay: float = 0.5,
    timeout: float = 30.0,
    session: Any = None,
    root: Path | str | None = None,
) -> dict[str, Any]:
    paths = resolve_paths(root=root, web_dir=web_dir, seed_file=seed_file)
    seed_path = paths["seed_file"]
    web_path = paths["web"]
    root_p = paths["root"]
    urls = load_seed_urls(seed_path)
    web_path.mkdir(parents=True, exist_ok=True)
    manifest = load_web_manifest(web_path)
    existing_by_url = {url: filename for filename, url in manifest.items()}
    sess = session if session is not None else make_session()
    records: list[dict[str, Any]] = []
    live = 0
    cached = 0
    blocked = False
    stop = "completed"
    changed = False
    for url in urls:
        filename = existing_by_url.get(url) or web_cache_filename(url)
        cache_path = web_path / filename
        if cache_path.exists():
            cached += 1
            records.append(
                {
                    "url": url,
                    "cache_file": rel(cache_path, root_p),
                    "from_cache": True,
                    "status": "cached",
                }
            )
            if manifest.get(filename) != url:
                manifest[filename] = url
                changed = True
            continue
        try:
            resp = sess.get(url, timeout=timeout)
        except requests.RequestException as exc:
            stop = "request_error"
            records.append({"url": url, "error": str(exc)})
            break
        status = getattr(resp, "status_code", None)
        if status in BLOCKED_HTTP_STATUSES:
            stop = f"blocked_http_{status}"
            blocked = True
            records.append({"url": url, "status": status, "stop": "blocked"})
            break
        text = response_text(resp)
        if is_blocked_text(text):
            stop = "challenge_page"
            blocked = True
            records.append({"url": url, "status": status, "stop": "challenge"})
            break
        if status != 200:
            records.append({"url": url, "status": status, "error": f"http_{status}"})
            continue
        atomic_write_text(cache_path, text)
        manifest[filename] = url
        changed = True
        live += 1
        records.append(
            {
                "url": url,
                "cache_file": rel(cache_path, root_p),
                "from_cache": False,
                "status": status,
            }
        )
        if delay > 0:
            time.sleep(delay)
    if changed and manifest:
        write_web_manifest(web_path, manifest)
    return {
        "seed_urls": len(urls),
        "fetched": live,
        "cached": cached,
        "blocked": blocked,
        "stop": stop,
        "records": records,
    }


def make_reference(parsed: dict[str, Any], reason: str | None = None) -> dict[str, Any]:
    price = parsed.get("price")
    if price is None and isinstance(parsed.get("spot_price"), (int, float)):
        price = parsed.get("spot_price")
    has_price = isinstance(price, (int, float)) and not isinstance(price, bool)
    if has_price and not math.isfinite(float(price)):
        has_price = False
    return {
        "symbol": "ao",
        "trade_date": str(parsed.get("trade_date", "") or ""),
        "spot_price": fmt(float(price)) if has_price else "",
        "unit": BENCH["unit"] if has_price else "",
        "published_at": str(parsed.get("published_at", "") or ""),
        "source": str(parsed.get("source", BENCH["source"]) or BENCH["source"]),
        "url": str(parsed.get("url", "") or ""),
        "grade": BENCH["grade"],
        "location": BENCH["location"],
        "tax": BENCH["tax"],
        "evidence": str(parsed.get("evidence", "") or ""),
        "reason": reason or str(parsed.get("reason", "rejected") or "rejected"),
        "raw_title": str(parsed.get("title", "") or ""),
    }


def build(
    min_date: dt.date,
    max_date: dt.date,
    *,
    root: Path | str | None = None,
    out: Path | str | None = None,
    cache_dir: Path | str | None = None,
    search_dir: Path | str | None = None,
    detail_dir: Path | str | None = None,
    web_dir: Path | str | None = None,
    prev_accepted: Path | str | None = None,
    real_returns: Path | str | None = None,
) -> dict[str, Any]:
    paths = resolve_paths(
        root=root,
        out=out,
        cache_dir=cache_dir,
        search_dir=search_dir,
        detail_dir=detail_dir,
        web_dir=web_dir,
        prev_accepted=prev_accepted,
        real_returns=real_returns,
    )
    root_p = paths["root"]
    search_p = paths["search"]
    detail_p = paths["detail"]
    web_p = paths["web"]
    if not search_p.exists() and paths["cache"].exists():
        if any(paths["cache"].glob("*/p*.html")) or any(paths["cache"].glob("p*.html")):
            search_p = paths["cache"]
    approved = load_approved_dates(paths["prev_accepted"], root=root_p)
    calendar = load_calendar(min_date, max_date, paths["real_returns"], root=root_p)
    by_date: dict[str, list[dict[str, Any]]] = {}
    refs: list[dict[str, Any]] = []

    def handle_result(parsed: dict[str, Any]) -> None:
        trade_date = str(parsed.get("trade_date") or "")
        if trade_date and trade_date in approved:
            return
        if not parsed.get("ok"):
            refs.append(make_reference(parsed))
            return
        if trade_date not in calendar:
            refs.append(make_reference(parsed, reason="not_trading_day"))
            return
        by_date.setdefault(trade_date, []).append(parsed)

    pages = load_search_pages(search_p)
    search_items: dict[str, tuple[dict[str, Any], Path]] = {}
    for cache_path, parsed in pages:
        if not parsed["ok"]:
            continue
        for item in parsed["items"]:
            nid = str(item.get("newsId") or "")
            if not nid or nid in search_items:
                continue
            search_items[nid] = (item, cache_path)

    detail_map: dict[str, dict[str, Any]] = {}
    detail_page_count = 0
    if detail_p.exists():
        for cache_path in sorted(detail_p.rglob("*.html")):
            detail_page_count += 1
            nid = cache_path.stem
            try:
                html = cache_path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            if nid in detail_map:
                continue
            detail_evidence = rel(cache_path, root_p)
            detail_url = (
                DETAIL_URL.format(nid=urllib.parse.quote(nid, safe="")) if nid else ""
            )
            detail_map[nid] = parse_smm_detail_html(
                html, nid=nid, url=detail_url, evidence=detail_evidence
            )

    processed_nids: set[str] = set()
    raw_items = 0
    for nid, (item, cache_path) in search_items.items():
        processed_nids.add(nid)
        raw_items += 1
        search_evidence = rel(cache_path, root_p)
        detail = detail_map.get(nid)
        parsed = parse_item(
            item,
            search_evidence,
            min_date,
            max_date,
            detail=detail if detail and detail.get("ok") else None,
        )
        handle_result(parsed)

    for nid, detail in detail_map.items():
        if nid in processed_nids:
            continue
        processed_nids.add(nid)
        raw_items += 1
        if not detail.get("ok"):
            continue
        parsed = parse_smm_detail_standalone(
            detail,
            str(detail.get("evidence") or ""),
            min_date,
            max_date,
        )
        handle_result(parsed)

    manifest = load_web_manifest(web_p)
    web_page_count = 0
    if web_p.exists():
        for cache_path in sorted(web_p.rglob("*.html")):
            web_page_count += 1
            raw_items += 1
            try:
                html = cache_path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            relative_name = cache_path.relative_to(web_p).as_posix()
            fallback_url = manifest.get(relative_name) or manifest.get(cache_path.name) or ""
            parsed = parse_web_article_html(
                html,
                url=fallback_url,
                evidence=rel(cache_path, root_p),
                min_date=min_date,
                max_date=max_date,
            )
            handle_result(parsed)

    quotes: list[dict[str, Any]] = []
    for trade_date, rows in sorted(by_date.items()):
        prices = {round(float(row["price"]), 6) for row in rows}
        if len(prices) > 1:
            for row in rows:
                refs.append(make_reference(row, reason="conflicting_same_day_values"))
            continue
        chosen = sorted(
            rows,
            key=lambda row: (
                row.get("published_at", ""),
                row.get("evidence", ""),
                row.get("url", ""),
            ),
        )[0]
        quotes.append(chosen["observation"])
    quotes.sort(key=lambda row: row["trade_date"])
    refs.sort(
        key=lambda row: (
            row.get("trade_date", ""),
            row.get("published_at", ""),
            row.get("reason", ""),
            row.get("evidence", ""),
            row.get("url", ""),
        )
    )
    reasons = {
        reason: sum(1 for row in refs if row.get("reason") == reason)
        for reason in sorted({row.get("reason", "") for row in refs})
    }
    return {
        "quotes": quotes,
        "references": refs,
        "approved": approved,
        "calendar": calendar,
        "cache_pages": len(pages),
        "detail_pages": detail_page_count,
        "web_pages": web_page_count,
        "raw_items": raw_items,
        "reference_reasons": reasons,
    }


def validate(
    quotes: list[dict[str, Any]],
    approved: set[str] | None = None,
    root: Path | str | None = None,
) -> None:
    base = (Path(root) if root is not None else Path(ROOT)).resolve()
    approved_set = set(approved or ())
    seen: set[str] = set()
    for row in quotes:
        trade_date = str(row.get("trade_date") or "")
        if trade_date in seen:
            raise ValueError(f"duplicate trade_date: {trade_date}")
        seen.add(trade_date)
        if trade_date in approved_set:
            raise ValueError(f"overlaps approved date: {trade_date}")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", trade_date):
            raise ValueError(f"bad trade_date: {row}")
        published_at = str(row.get("published_at") or "")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", published_at):
            raise ValueError(f"bad published_at: {row}")
        if published_at[:10] != trade_date or published_at[11:] > "18:00:00":
            raise ValueError(f"time lock violation: {row}")
        evidence = str(row.get("evidence") or "")
        if (
            not evidence
            or "\\" in evidence
            or evidence.startswith("/")
            or not evidence.startswith(OWN_PREFIX)
        ):
            raise ValueError(f"evidence outside ao_smm area: {row}")
        if not (base / evidence).exists():
            raise ValueError(f"evidence missing: {evidence}")
        if (
            row.get("symbol") != BENCH["symbol"]
            or row.get("unit") != BENCH["unit"]
            or row.get("location") != BENCH["location"]
            or row.get("grade") != BENCH["grade"]
            or row.get("tax") != BENCH["tax"]
        ):
            raise ValueError(f"wrong benchmark: {row}")
        try:
            price = float(row.get("spot_price"))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"bad price: {row}") from exc
        if not math.isfinite(price) or not (1000.0 <= price <= 10000.0):
            raise ValueError(f"bad price: {row}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Collect SMM Shanxi alumina index evidence into ao_smm."
    )
    parser.add_argument("--fetch", action="store_true", help="fetch SMM search and detail pages")
    parser.add_argument("--discover", action="store_true", help="discover public seed URLs via 360 search")
    parser.add_argument("--fetch-seeds", action="store_true", help="fetch seed URLs into cache/web")
    parser.add_argument("--terms", default=",".join(TERMS))
    parser.add_argument("--max-pages", type=int, default=80)
    parser.add_argument("--delay", type=float, default=0.5)
    parser.add_argument("--min-date", default="2024-01-01")
    parser.add_argument("--max-date", default="2026-12-25")
    parser.add_argument("--out", default=None)
    parser.add_argument("--root", "--project-root", dest="root", default=None)
    parser.add_argument("--cache-dir", default=None)
    parser.add_argument("--search-dir", default=None)
    parser.add_argument("--detail-dir", default=None)
    parser.add_argument("--web-dir", default=None)
    parser.add_argument("--prev-accepted", default=None)
    parser.add_argument("--real-returns", default=None)
    parser.add_argument("--seed-file", default=None)
    args = parser.parse_args(argv)
    min_date = dt.date.fromisoformat(args.min_date)
    max_date = dt.date.fromisoformat(args.max_date)

    root_arg = args.root
    out_arg = args.out
    if root_arg is None and out_arg is not None:
        candidate = Path(out_arg)
        if not candidate.is_absolute():
            candidate = Path(ROOT) / candidate
        try:
            candidate = candidate.resolve()
        except OSError:
            pass
        parts = candidate.parts
        suffix_parts = ("data", "raw", "rolling", "spot8", SUFFIX)
        if len(parts) >= len(suffix_parts) and parts[-len(suffix_parts):] == suffix_parts:
            root_arg = str(candidate.parents[len(suffix_parts) - 1])

    paths = resolve_paths(
        root=root_arg,
        out=out_arg,
        cache_dir=args.cache_dir,
        search_dir=args.search_dir,
        detail_dir=args.detail_dir,
        web_dir=args.web_dir,
        prev_accepted=args.prev_accepted,
        real_returns=args.real_returns,
        seed_file=args.seed_file,
    )
    for key in ("search", "detail", "web"):
        paths[key].mkdir(parents=True, exist_ok=True)

    discover_result: dict[str, Any] | None = None
    fetch_results: list[dict[str, Any]] = []
    detail_fetch: dict[str, Any] | None = None
    seed_fetch: dict[str, Any] | None = None

    if args.discover:
        discover_result = discover_seed_urls(
            seed_file=paths["seed_file"], delay=args.delay
        )
    if args.fetch:
        terms = [term.strip() for term in args.terms.split(",") if term.strip()]
        combined = fetch_search_and_details(
            terms=terms,
            max_pages=args.max_pages,
            min_date=min_date,
            max_date=max_date,
            delay=args.delay,
            root=paths["root"],
            search_root=paths["search"],
            detail_root=paths["detail"],
            prev_accepted=paths["prev_accepted"],
            session=make_session(),
        )
        fetch_results = combined["fetches"]
        detail_fetch = combined["detail_fetch"]
        for result in fetch_results:
            print(f"[fetch] {json.dumps(result, ensure_ascii=False)}", flush=True)
        detail_summary = {
            key: value for key, value in detail_fetch.items() if key != "records"
        }
        print(f"[detail] {json.dumps(detail_summary, ensure_ascii=False)}", flush=True)
    if args.fetch_seeds:
        seed_fetch = fetch_seed_pages(
            seed_file=paths["seed_file"],
            web_dir=paths["web"],
            delay=args.delay,
            root=paths["root"],
        )
        seed_summary = {
            key: value for key, value in seed_fetch.items() if key != "records"
        }
        print(f"[seeds] {json.dumps(seed_summary, ensure_ascii=False)}", flush=True)

    result = build(
        min_date,
        max_date,
        root=paths["root"],
        out=paths["out"],
        cache_dir=paths["cache"],
        search_dir=paths["search"],
        detail_dir=paths["detail"],
        web_dir=paths["web"],
        prev_accepted=paths["prev_accepted"],
        real_returns=paths["real_returns"],
    )
    validate(result["quotes"], result["approved"], root=paths["root"])
    write_csv(paths["out"] / "quotes.csv", result["quotes"], QP_HEADERS)
    write_csv(paths["out"] / "references.csv", result["references"], REF_HEADERS)
    quotes = result["quotes"]
    audit = {
        "worker_suffix": SUFFIX,
        "symbol": "ao",
        "benchmark": BENCH,
        "fetches": fetch_results,
        "detail_fetch": detail_fetch,
        "seed_fetch": seed_fetch,
        "discover": discover_result,
        "cache_pages": result["cache_pages"],
        "detail_pages": result["detail_pages"],
        "web_pages": result["web_pages"],
        "raw_items": result["raw_items"],
        "quotes_rows": len(quotes),
        "references_rows": len(result["references"]),
        "min_trade_date": quotes[0]["trade_date"] if quotes else None,
        "max_trade_date": quotes[-1]["trade_date"] if quotes else None,
        "approved_dates_excluded": len(result["approved"]),
        "trading_calendar_days": len(result["calendar"]),
        "reference_reasons": result["reference_reasons"],
    }
    atomic_write_json(paths["out"] / "audit.json", audit)
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
