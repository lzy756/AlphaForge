#!/usr/bin/env python3
"""Collect the 10jqka iNews 进口大豆港口价格汇总 benchmark (suffix b_port).

Approved benchmark:
  source = 同花顺iNews_进口大豆港口价格汇总
  symbol = b, location = 日照港, unit = CNY/t
  grade = 进口大豆（日照港港口分销价）, tax = 未注明

Default mode is offline: read ``config/spot8_seeds/b_port.txt`` and replay
local pages under ``data/raw/rolling/spot8/b_port/cache/pages/{aid}.html``.

``--discover`` serially searches 360 (``https://www.so.com/s``) month by month
for new public 10jqka article links and appends them to the seed file.
``--fetch`` serially downloads missing seed pages into the local page cache.
Both network modes stop immediately on an explicit block or captcha page.

Only strict, same-day, pre-18:00 Shanghai observations from the desktop
``/YYYYMMDD/c<id>.shtml`` and mobile ``/m<id>_futures/`` templates are eligible.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import html as html_lib
import json
import re
import time
import urllib.parse
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import requests
from bs4 import BeautifulSoup

SUFFIX = "b_port"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / SUFFIX
CACHE_DIR = OUT_DIR / "cache"
PAGES_DIR = CACHE_DIR / "pages"
SEED_PATH = PROJECT_ROOT / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
SEED_FILE = SEED_PATH
ACCEPTED_PATH = (
    PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
)
REAL_RETURNS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
AUDIT_PATH = OUT_DIR / "audit.json"

OWN_EVIDENCE_PREFIX = f"data/raw/rolling/spot8/{SUFFIX}/"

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
B_TAX = "未注明"
B_UNIT = "CNY/t"

SEARCH_URL = "https://www.so.com/s"
DISCOVER_QUERY = "进口大豆港口价格汇总 日照港 {year}年{month}月 site:10jqka.com.cn"
BLOCK_STATUSES = {403, 429, 451, 503}
BLOCK_KEYWORDS = ("captcha", "安全验证", "验证码", "antispider")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.5",
}

ARTICLE_ID_RE = re.compile(
    r"10jqka\.com\.cn/(?:20\d{6}/c(\d+)\.shtml|m(\d+)_futures/?)"
)
DESKTOP_URL_RE = re.compile(r"10jqka\.com\.cn/20\d{6}/c\d+\.shtml")
SEARCH_RESULT_URL_RE = re.compile(
    r"(?:https?:)?//(?P<host>(?:[A-Za-z0-9-]+\.)*10jqka\.com\.cn)/"
    r"(?P<path>20\d{6}/c\d+\.shtml|m\d+_futures/?)"
)
URL_DATE_RE = re.compile(r"/(20\d{2})(\d{2})(\d{2})/")
ARTICLE_DT_RE = re.compile(
    r"(20\d{2})-(\d{1,2})-(\d{1,2})[ T](\d{1,2}):(\d{2})(?::(\d{2}))?"
)
UPDATE_RE = re.compile(
    r"最新更新时间\s*[：:]\s*(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})(?::(\d{2}))?"
)
TITLE_MD_RE = re.compile(r"(\d{1,2})月(\d{1,2})日")
UNIT_RE = re.compile(r"元\s*[/／]\s*吨")

_DEFAULT_PROJECT_ROOT = PROJECT_ROOT
_DEFAULT_OUT_DIR = OUT_DIR
_DEFAULT_CACHE_DIR = CACHE_DIR
_DEFAULT_PAGES_DIR = PAGES_DIR
_DEFAULT_SEED_PATH = SEED_PATH
_DEFAULT_ACCEPTED_PATH = ACCEPTED_PATH
_DEFAULT_RETURNS_PATH = REAL_RETURNS_PATH
_DEFAULT_QUOTES_PATH = QUOTES_PATH
_DEFAULT_REFERENCES_PATH = REFERENCES_PATH
_DEFAULT_AUDIT_PATH = AUDIT_PATH


def rel_path(path: Path | str, project_root: Path | None = None) -> str:
    p = Path(path)
    root = Path(project_root) if project_root is not None else Path(PROJECT_ROOT)
    try:
        return p.resolve().relative_to(root.resolve()).as_posix()
    except (ValueError, OSError):
        return p.as_posix()


def sha256_file(path: Path) -> str:
    if not path.exists() or not path.is_file():
        return ""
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


def decode_bytes(content: bytes) -> str:
    try:
        return content.decode("utf-8")
    except UnicodeDecodeError:
        return content.decode("gb18030", errors="replace")


def response_text(resp: Any) -> str:
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)) and len(content) > 0:
        return decode_bytes(bytes(content))
    text = getattr(resp, "text", "")
    return text if isinstance(text, str) else ""


def is_blocked_text(text: str | None) -> bool:
    hay = (text or "").lower()
    return any(keyword.lower() in hay for keyword in BLOCK_KEYWORDS)


def make_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.headers.update(HEADERS)
    return session


def article_id(url: str) -> str | None:
    match = ARTICLE_ID_RE.search(url or "")
    if not match:
        return None
    return match.group(1) or match.group(2)


def is_desktop_url(url: str) -> bool:
    return bool(DESKTOP_URL_RE.search(url or ""))


def normalize_10jqka_url(raw: str | None) -> str | None:
    value = html_lib.unescape((raw or "").strip())
    if not value:
        return None
    if value.startswith("//"):
        value = "https:" + value
    scheme = "http" if value.lower().startswith("http://") else "https"
    match = SEARCH_RESULT_URL_RE.search(value)
    if not match:
        return None
    return f"{scheme}://{match.group('host')}/{match.group('path')}"


def dedupe_urls_by_id(urls: Iterable[str]) -> list[str]:
    """Deduplicate by numeric article ID, preferring desktop over mobile."""
    ordered_ids: list[str] = []
    by_id: dict[str, str] = {}
    for raw in urls:
        url = (raw or "").strip()
        aid = article_id(url)
        if not aid:
            continue
        if aid not in by_id:
            by_id[aid] = url
            ordered_ids.append(aid)
        elif is_desktop_url(url) and not is_desktop_url(by_id[aid]):
            by_id[aid] = url
    return [by_id[aid] for aid in ordered_ids]


def read_url_list(path: Path) -> list[str]:
    if not path.exists():
        return []
    urls: list[str] = []
    seen: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        url = line.strip()
        if not url or url.startswith("#"):
            continue
        if "10jqka.com.cn/" not in url:
            continue
        if url not in seen:
            seen.add(url)
            urls.append(url)
    return dedupe_urls_by_id(urls)


def extract_result_urls(html: str) -> list[str]:
    soup = BeautifulSoup(html, "html.parser")
    urls: list[str] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a"):
        raw = anchor.get("data-mdurl")
        if raw is None:
            continue
        url = normalize_10jqka_url(raw if isinstance(raw, str) else " ".join(raw))
        if url and url not in seen:
            seen.add(url)
            urls.append(url)
    return urls


def merge_seed_urls(seed_path: Path, new_urls: Iterable[str]) -> list[str]:
    """Append newly discovered URLs while preserving every existing line."""
    path = Path(seed_path)
    existing_text = path.read_text(encoding="utf-8") if path.exists() else ""
    existing_urls: set[str] = set()
    existing_by_id: dict[str, list[str]] = {}
    for line in existing_text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "10jqka.com.cn/" in stripped:
            existing_urls.add(stripped)
            aid = article_id(stripped)
            if aid:
                existing_by_id.setdefault(aid, []).append(stripped)

    appended: list[str] = []
    for url in new_urls:
        aid = article_id(url)
        if not aid or url in existing_urls:
            continue
        if aid in existing_by_id:
            existing_has_desktop = any(is_desktop_url(x) for x in existing_by_id[aid])
            if not (is_desktop_url(url) and not existing_has_desktop):
                continue
        appended.append(url)
        existing_urls.add(url)
        existing_by_id.setdefault(aid, []).append(url)

    if appended:
        text = existing_text
        if text and not text.endswith(("\n", "\r")):
            text += "\n"
        text += "\n".join(appended) + "\n"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return appended


def _infer_root_from_out(out: Path) -> Path | None:
    try:
        parts = out.resolve().parts
    except OSError:
        parts = out.parts
    target = ("data", "raw", "rolling", "spot8", SUFFIX)
    for idx in range(0, len(parts) - len(target) + 1):
        if tuple(parts[idx:idx + len(target)]) == target:
            if idx == 0:
                return Path(out.anchor) if out.anchor else Path(".")
            return Path(*parts[:idx])
    return None


def _resolve_root(project_root: Path | None, out: Path) -> Path:
    if project_root is not None:
        return Path(project_root)
    root = Path(PROJECT_ROOT)
    try:
        out.resolve().relative_to(root.resolve())
    except (ValueError, OSError):
        inferred = _infer_root_from_out(out)
        if inferred is not None:
            return inferred
    return root


def _resolve_out_dir(out_dir: Path | str | None) -> Path:
    if out_dir is not None:
        return Path(out_dir)
    if OUT_DIR != _DEFAULT_OUT_DIR:
        return Path(OUT_DIR)
    if PROJECT_ROOT != _DEFAULT_PROJECT_ROOT:
        return Path(PROJECT_ROOT) / "data" / "raw" / "rolling" / "spot8" / SUFFIX
    return Path(_DEFAULT_OUT_DIR)


def _resolve_pages_dir(
    out: Path,
    pages_dir: Path | str | None,
    cache_dir: Path | str | None,
    explicit_out: bool,
) -> Path:
    if pages_dir is not None:
        return Path(pages_dir)
    if cache_dir is not None:
        base = Path(cache_dir)
        return base if base.name == "pages" else base / "pages"
    if explicit_out:
        return out / "cache" / "pages"
    if PAGES_DIR != _DEFAULT_PAGES_DIR:
        return Path(PAGES_DIR)
    if CACHE_DIR != _DEFAULT_CACHE_DIR:
        base = Path(CACHE_DIR)
        return base if base.name == "pages" else base / "pages"
    return out / "cache" / "pages"


def _resolve_seed_path(seed_path: Path | str | None) -> Path:
    if seed_path is not None:
        return Path(seed_path)
    if SEED_PATH != _DEFAULT_SEED_PATH:
        return Path(SEED_PATH)
    if SEED_FILE != _DEFAULT_SEED_PATH:
        return Path(SEED_FILE)
    if PROJECT_ROOT != _DEFAULT_PROJECT_ROOT:
        return Path(PROJECT_ROOT) / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
    return Path(_DEFAULT_SEED_PATH)


def _resolve_accepted_path(accepted_path: Path | str | None) -> Path:
    if accepted_path is not None:
        return Path(accepted_path)
    if ACCEPTED_PATH != _DEFAULT_ACCEPTED_PATH:
        return Path(ACCEPTED_PATH)
    if PROJECT_ROOT != _DEFAULT_PROJECT_ROOT:
        return (
            Path(PROJECT_ROOT) / "data" / "raw" / "rolling" / "spot8" / "verified"
            / "accepted_rows.csv"
        )
    return Path(_DEFAULT_ACCEPTED_PATH)


def _resolve_returns_path(returns_path: Path | str | None) -> Path:
    if returns_path is not None:
        return Path(returns_path)
    if REAL_RETURNS_PATH != _DEFAULT_RETURNS_PATH:
        return Path(REAL_RETURNS_PATH)
    if PROJECT_ROOT != _DEFAULT_PROJECT_ROOT:
        return Path(PROJECT_ROOT) / "data" / "processed" / "rolling" / "real_returns.parquet"
    return Path(_DEFAULT_RETURNS_PATH)


def _resolve_output_path(
    explicit: Path | str | None,
    derived: Path,
    global_value: Path,
    default_global: Path,
) -> Path:
    if explicit is not None:
        return Path(explicit)
    if global_value != default_global:
        return Path(global_value)
    return derived


def page_cache_path(aid_or_url: str, pages_dir: Path | str | None = None) -> Path:
    aid = article_id(aid_or_url) or str(aid_or_url)
    base = Path(pages_dir) if pages_dir is not None else _resolve_pages_dir(
        _resolve_out_dir(None), None, None, False
    )
    return base / f"{aid}.html"


def cache_path(url: str, pages_dir: Path | str | None = None) -> Path:
    aid = article_id(url)
    if not aid:
        raise ValueError(f"unsupported 10jqka URL: {url}")
    base = Path(pages_dir) if pages_dir is not None else _resolve_pages_dir(
        _resolve_out_dir(None), None, None, False
    )
    return base / f"{aid}.html"


def discover_urls(
    start_year: int = 2024,
    end_year: int = 2026,
    delay: float = 1.0,
    seed_path: Path | str | None = None,
    session: requests.Session | None = None,
    timeout: float = 25.0,
    max_pages: int = 2,
) -> dict[str, Any]:
    """Search 360 month by month and merge new 10jqka article URLs into seeds."""
    seed = _resolve_seed_path(seed_path)
    sess = session if session is not None else make_session()
    sess.trust_env = False
    stats: dict[str, Any] = {
        "start_year": int(start_year),
        "end_year": int(end_year),
        "queries": 0,
        "pages": 0,
        "errors": [],
        "statuses": {},
        "stopped": False,
        "stop_reason": "",
        "discovered": 0,
        "appended": 0,
        "discovered_urls": [],
        "appended_urls": [],
    }
    raw_urls: list[str] = []
    stop_reason = ""

    for year in range(int(start_year), int(end_year) + 1):
        if stop_reason:
            break
        for month in range(1, 13):
            if stop_reason:
                break
            query = DISCOVER_QUERY.format(year=year, month=month)
            for page in range(1, max_pages + 1):
                url = f"{SEARCH_URL}?{urllib.parse.urlencode({'q': query, 'pn': page})}"
                stats["queries"] += 1
                try:
                    resp = sess.get(url, timeout=timeout)
                except requests.RequestException as exc:
                    stats["errors"].append(f"{type(exc).__name__}: {url}")
                    if delay and delay > 0:
                        time.sleep(delay)
                    continue
                status = int(getattr(resp, "status_code", 0) or 0)
                stats["statuses"][str(status)] = stats["statuses"].get(str(status), 0) + 1
                text = response_text(resp)
                if status in BLOCK_STATUSES:
                    stop_reason = f"blocked HTTP {status}: {url}"
                    stats["errors"].append(stop_reason)
                    print(f"[block] discover HTTP {status} {url}", flush=True)
                    break
                if is_blocked_text(text):
                    stop_reason = f"blocked challenge: {url}"
                    stats["errors"].append(stop_reason)
                    print(f"[block] discover challenge {url}", flush=True)
                    break
                if status != 200:
                    stats["errors"].append(f"HTTP {status}: {url}")
                    if delay and delay > 0:
                        time.sleep(delay)
                    continue
                stats["pages"] += 1
                raw_urls.extend(extract_result_urls(text))
                if delay and delay > 0:
                    time.sleep(delay)
            if stop_reason:
                break

    discovered = dedupe_urls_by_id(raw_urls)
    appended = merge_seed_urls(seed, discovered)
    stats["discovered"] = len(discovered)
    stats["appended"] = len(appended)
    stats["discovered_urls"] = discovered
    stats["appended_urls"] = appended
    stats["stopped"] = bool(stop_reason)
    stats["stop_reason"] = stop_reason
    return stats


def discover(
    start_year: int = 2024,
    end_year: int = 2026,
    delay: float = 1.0,
    seed_path: Path | str | None = None,
    session: requests.Session | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    return discover_urls(
        start_year=start_year,
        end_year=end_year,
        delay=delay,
        seed_path=seed_path,
        session=session,
        **kwargs,
    )


def fetch_missing(
    urls: Iterable[str],
    pages_dir: Path | str | None = None,
    delay: float = 1.0,
    session: requests.Session | None = None,
    timeout: float = 25.0,
    cache_dir: Path | str | None = None,
) -> tuple[int, list[str]]:
    """Serially cache missing public seed pages, stopping on block/captcha."""
    if pages_dir is None and cache_dir is not None:
        base = Path(cache_dir)
        target_dir = base if base.name == "pages" else base / "pages"
    elif pages_dir is not None:
        target_dir = Path(pages_dir)
    else:
        target_dir = _resolve_pages_dir(_resolve_out_dir(None), None, None, False)
    target_dir.mkdir(parents=True, exist_ok=True)
    sess = session if session is not None else make_session()
    sess.trust_env = False
    fetched = 0
    errors: list[str] = []
    for url in dedupe_urls_by_id(urls):
        aid = article_id(url)
        if not aid:
            continue
        target = target_dir / f"{aid}.html"
        if target.exists() and target.stat().st_size > 0:
            continue
        try:
            resp = sess.get(url, timeout=timeout)
        except requests.RequestException as exc:
            errors.append(f"{type(exc).__name__}: {url}")
            print(f"[error] fetch {type(exc).__name__} {url}", flush=True)
            if delay and delay > 0:
                time.sleep(delay)
            continue
        status = int(getattr(resp, "status_code", 0) or 0)
        text = response_text(resp)
        if status in BLOCK_STATUSES:
            errors.append(f"blocked HTTP {status}: {url}")
            print(f"[block] fetch HTTP {status} {url}", flush=True)
            break
        if is_blocked_text(text):
            errors.append(f"blocked challenge: {url}")
            print(f"[block] fetch challenge {url}", flush=True)
            break
        if status != 200:
            errors.append(f"HTTP {status}: {url}")
            print(f"[reject] fetch HTTP {status} {url}", flush=True)
            if delay and delay > 0:
                time.sleep(delay)
            continue
        target.write_text(text, encoding="utf-8")
        fetched += 1
        print(f"[fetch] {status} {len(text)} chars {url}", flush=True)
        if delay and delay > 0:
            time.sleep(delay)
    return fetched, errors


def fetch_pages(
    urls: Iterable[str],
    pages_dir: Path | str | None = None,
    delay: float = 1.0,
    session: requests.Session | None = None,
    **kwargs: Any,
) -> tuple[int, list[str]]:
    return fetch_missing(urls, pages_dir=pages_dir, delay=delay, session=session, **kwargs)


def _parse_title(soup: BeautifulSoup) -> str:
    for tag_name in ("title", "h1"):
        element = soup.find(tag_name)
        if element:
            title = re.sub(r"\s+", " ", element.get_text(" ", strip=True)).strip()
            if title:
                return title
    return ""


def _extract_article_dt(text: str, html: str) -> tuple[dt.datetime | None, str]:
    for haystack in (text, html):
        if not haystack:
            continue
        for match in ARTICLE_DT_RE.finditer(haystack):
            year, month, day, hour, minute, second = match.groups()
            try:
                parsed = dt.datetime(
                    int(year), int(month), int(day), int(hour), int(minute),
                    int(second or 0),
                )
            except ValueError:
                continue
            return parsed, match.group(0)
    return None, ""


def _extract_update_dt(
    text: str, html: str, ref_year: int
) -> tuple[dt.datetime | None, str]:
    for haystack in (text, html):
        if not haystack:
            continue
        match = UPDATE_RE.search(haystack)
        if not match:
            continue
        raw = match.group(0)
        month, day, hour, minute, second = match.groups()
        try:
            parsed = dt.datetime(
                ref_year, int(month), int(day), int(hour), int(minute),
                int(second or 0),
            )
        except ValueError:
            return None, raw
        return parsed, raw
    return None, ""


def _parse_table(soup: BeautifulSoup) -> dict[str, Any]:
    tables = soup.find_all("table")
    if not tables:
        tables = [soup]
    header: list[str] = []
    price_idx = -1
    port_idx = -1
    beans_cell = ""
    port_cell = ""
    price_cell = ""
    header_found = False
    row_found = False

    for table in tables:
        table_header_found = False
        table_price_idx = -1
        table_port_idx = -1
        for tr in table.find_all("tr"):
            cells = [
                re.sub(r"\s+", " ", cell.get_text(" ", strip=True)).strip()
                for cell in tr.find_all(["th", "td"])
            ]
            if not cells:
                continue
            candidate_price_idx = next(
                (i for i, cell in enumerate(cells) if "港口分销价" in cell), -1
            )
            if candidate_price_idx >= 0:
                candidate_port_idx = next(
                    (
                        i for i, cell in enumerate(cells)
                        if i != candidate_price_idx and "港口" in cell
                    ),
                    -1,
                )
                if candidate_port_idx >= 0:
                    table_header_found = True
                    table_price_idx = candidate_price_idx
                    table_port_idx = candidate_port_idx
                    if not header_found:
                        header = cells
                        price_idx = candidate_price_idx
                        port_idx = candidate_port_idx
                        header_found = True
                    continue
            if not table_header_found or row_found:
                continue
            if not any("大豆" in cell for cell in cells):
                continue
            candidate_port = (
                cells[table_port_idx] if table_port_idx < len(cells) else ""
            )
            if "日照港" not in candidate_port:
                continue
            beans_cell = next((cell for cell in cells if "大豆" in cell), "")
            port_cell = candidate_port
            if table_price_idx < len(cells):
                price_cell = cells[table_price_idx]
            row_found = True
            break

    price_value: Decimal | None = None
    clean_price = price_cell.replace(",", "").replace("，", "").strip()
    if re.fullmatch(r"\d+(?:\.\d+)?", clean_price):
        price_value = Decimal(clean_price)
    return {
        "header": header,
        "price_idx": price_idx,
        "port_idx": port_idx,
        "beans_cell": beans_cell,
        "port_cell": port_cell,
        "price_cell": price_cell,
        "price_value": price_value,
        "header_found": header_found,
        "row_found": row_found,
    }


def parse_10jqka_bean(html: str, url: str) -> dict[str, Any]:
    """Parse both desktop c*.shtml and mobile m*_futures/ 10jqka templates."""
    soup = BeautifulSoup(html, "html.parser")
    title = _parse_title(soup)
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()
    article_dt, article_ts_raw = _extract_article_dt(text, html)
    article_ts = article_dt.strftime("%Y-%m-%d %H:%M:%S") if article_dt else ""

    url_date_match = URL_DATE_RE.search(url or "")
    url_date: dt.date | None = None
    if url_date_match:
        try:
            url_date = dt.date(*(int(value) for value in url_date_match.groups()))
        except ValueError:
            url_date = None

    ref_year = (
        article_dt.year if article_dt is not None
        else (url_date.year if url_date is not None else 2000)
    )
    update_dt, update_raw = _extract_update_dt(text, html, ref_year)
    unit_declared = bool(UNIT_RE.search(text)) or bool(UNIT_RE.search(html or ""))
    table = _parse_table(soup)
    matched_phrase = (
        ("进口大豆" in text or "大豆" in text)
        and "港口分销价" in text
        and "日照港" in text
    )
    return {
        "title": title,
        "text": text,
        "raw_text": text[:1200],
        "article_dt": article_dt,
        "article_ts": article_ts,
        "article_ts_raw": article_ts_raw,
        "url_date": url_date,
        "update_dt": update_dt,
        "update_raw": update_raw,
        "unit_declared": unit_declared,
        "header": table["header"],
        "price_idx": table["price_idx"],
        "port_idx": table["port_idx"],
        "beans_cell": table["beans_cell"],
        "port_cell": table["port_cell"],
        "price_cell": table["price_cell"],
        "price_value": table["price_value"],
        "header_found": table["header_found"],
        "row_found": table["row_found"],
        "matched_phrase": matched_phrase,
    }


parse_article = parse_10jqka_bean


def load_calendar(path: Path | str | None = None) -> set[str]:
    source = _resolve_returns_path(path)
    df = pd.read_parquet(source, columns=["trade_date"])
    return {
        pd.Timestamp(value).strftime("%Y-%m-%d")
        for value in df["trade_date"].dropna().unique()
    }


def load_accepted(
    path: Path | str | None = None,
    *,
    out_dir: Path | str | None = None,
    project_root: Path | str | None = None,
) -> set[tuple[str, str]]:
    source = _resolve_accepted_path(path)
    accepted_dates: set[tuple[str, str]] = set()
    if not source.exists():
        return accepted_dates
    with source.open(encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            evidence = (row.get("evidence") or "").replace("\\", "/")
            if evidence.startswith(OWN_EVIDENCE_PREFIX):
                continue
            symbol = (row.get("symbol") or "").strip()
            trade_date = (row.get("trade_date") or "").strip()
            if symbol == "b" and trade_date:
                accepted_dates.add(("b", trade_date))
    return accepted_dates


def is_valid_evidence(evidence: str) -> bool:
    if not evidence or "\\" in evidence:
        return False
    if evidence.startswith("/") or re.match(r"^[A-Za-z]:", evidence):
        return False
    if not evidence.startswith(OWN_EVIDENCE_PREFIX):
        return False
    return not any(part in ("", ".", "..") for part in evidence.split("/"))


def make_reference(symbol: str, url: str, evidence: str, reason: str,
                   **kw: object) -> dict[str, str]:
    out = {field: "" for field in REFERENCE_FIELDS}
    out.update({
        "symbol": symbol,
        "trade_date": str(kw.get("trade_date", "")),
        "spot_price": str(kw.get("spot_price", "")),
        "unit": str(kw.get("unit", B_UNIT)),
        "raw_value": str(kw.get("raw_value", "")),
        "raw_unit": str(kw.get("raw_unit", "")),
        "published_at": str(kw.get("published_at", "")),
        "source": str(kw.get("source", "")),
        "url": url,
        "grade": str(kw.get("grade", "")),
        "location": str(kw.get("location", "")),
        "tax": str(kw.get("tax", "")),
        "reason": reason,
        "evidence": evidence,
    })
    return out


def evaluate_b(
    url: str,
    html: str,
    evidence: str,
    calendar: set[str],
    accepted_dates: set[tuple[str, str]],
    project_root: Path | str | None = None,
) -> tuple[dict | None, dict | None, dict]:
    parsed = parse_10jqka_bean(html, url)
    root = Path(project_root) if project_root is not None else Path(PROJECT_ROOT)
    article_dt = parsed["article_dt"]
    update_dt = parsed["update_dt"]
    url_date = parsed["url_date"]
    trade_date_obj: dt.date | None = None
    if url_date is not None:
        trade_date_obj = url_date
    elif article_dt is not None:
        trade_date_obj = article_dt.date()
    trade_date = trade_date_obj.isoformat() if trade_date_obj is not None else ""

    reasons: list[str] = []
    if article_id(url) is None:
        reasons.append("URL不是支持的10jqka桌面或移动文章链接")
    if url_date is None and is_desktop_url(url):
        reasons.append("URL缺少文章日期")
    if article_dt is None:
        reasons.append("缺少文章发布时间")
    if update_dt is None:
        reasons.append("缺少可解析的最新更新时间")
    if url_date is not None and article_dt is not None and article_dt.date() != url_date:
        reasons.append("文章发布时间与URL日期不一致")
    if not parsed["unit_declared"]:
        reasons.append("未注明单位：元/吨")
    if not parsed["header_found"]:
        reasons.append("缺少港口/港口分销价表头")
    if not parsed["row_found"]:
        reasons.append("未找到含大豆与日照港的数据行")
    if not parsed["matched_phrase"]:
        reasons.append("缺少进口大豆/日照港/港口分销价正文内容")
    if parsed["price_value"] is None:
        reasons.append(f"日照港港口分销价非数值: {parsed['price_cell']!r}")
    elif not (Decimal("2000") <= parsed["price_value"] <= Decimal("7000")):
        reasons.append(
            f"日照港港口分销价超出[2000, 7000]: {dec_str(parsed['price_value'])}"
        )

    title_md = TITLE_MD_RE.search(parsed["title"] or "")
    if title_md and trade_date_obj is not None:
        title_month, title_day = int(title_md.group(1)), int(title_md.group(2))
        if (title_month, title_day) != (trade_date_obj.month, trade_date_obj.day):
            reasons.append("标题M月D日与交易日不一致")
    if article_dt is not None and trade_date_obj is not None:
        if article_dt.date() != trade_date_obj:
            reasons.append("文章发布时间与交易日不一致")
    if update_dt is not None and trade_date_obj is not None:
        if update_dt.date() != trade_date_obj:
            reasons.append("最新更新时间与交易日不同日")

    published_dt: dt.datetime | None = None
    if article_dt is not None and update_dt is not None:
        published_dt = max(article_dt, update_dt)
    if published_dt is None:
        reasons.append("无法确定较晚发布时间")
    elif trade_date_obj is None or published_dt.date() != trade_date_obj:
        reasons.append("较晚发布时间与交易日不同日")
    elif published_dt.time() > dt.time(18, 0, 0):
        reasons.append(f"较晚发布时间晚于18:00: {published_dt.strftime('%H:%M:%S')}")

    if not is_valid_evidence(evidence):
        reasons.append(
            "证据路径必须为data/raw/rolling/spot8/b_port/下的项目相对POSIX路径"
        )
    if trade_date and trade_date not in calendar:
        reasons.append("非real_returns交易日")
    if trade_date and ("b", trade_date) in accepted_dates:
        reasons.append("已在accepted_rows.csv存在b同日记录")
    reasons = list(dict.fromkeys(reasons))

    published_text = (
        published_dt.strftime("%Y-%m-%d %H:%M:%S")
        if published_dt is not None else parsed["article_ts"]
    )
    price_text = (
        dec_str(parsed["price_value"])
        if parsed["price_value"] is not None else ""
    )
    if reasons:
        ref = make_reference(
            "b", url, evidence, "; ".join(reasons),
            trade_date=trade_date,
            spot_price=price_text,
            published_at=published_text,
            raw_value=parsed["price_cell"],
            raw_unit="元/吨",
            source=B_SOURCE,
            grade=B_GRADE,
            location=B_LOCATION,
            tax=B_TAX,
        )
        parsed["used_published_at"] = published_text
        parsed["evidence_sha256"] = sha256_file(root / evidence)
        return None, ref, parsed

    quote = {
        "symbol": "b",
        "trade_date": trade_date,
        "spot_price": price_text,
        "unit": B_UNIT,
        "published_at": published_text,
        "source": B_SOURCE,
        "url": url,
        "grade": B_GRADE,
        "location": B_LOCATION,
        "tax": B_TAX,
        "evidence": evidence,
    }
    meta = {
        "url": url,
        "trade_date": trade_date,
        "article_ts": parsed["article_ts"],
        "update_raw": parsed["update_raw"],
        "used_published_at": quote["published_at"],
        "price_cell": parsed["price_cell"],
        "header": parsed["header"],
        "title": parsed["title"],
        "url_date": url_date.isoformat() if url_date is not None else "",
        "evidence_sha256": sha256_file(root / evidence),
    }
    return quote, None, meta


def _reference_from_quote(quote: dict, meta: dict, reason: str) -> dict[str, str]:
    return make_reference(
        "b", quote["url"], quote["evidence"], reason,
        trade_date=quote["trade_date"],
        spot_price=quote["spot_price"],
        published_at=quote["published_at"],
        raw_value=str(meta.get("price_cell", "")),
        raw_unit="元/吨",
        source=quote["source"],
        grade=quote["grade"],
        location=quote["location"],
        tax=quote["tax"],
    )


def collect(
    fetch: bool = False,
    delay: float = 1.0,
    discover: bool = False,
    start_year: int = 2024,
    end_year: int = 2026,
    *,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
    pages_dir: Path | str | None = None,
    seed_path: Path | str | None = None,
    accepted_path: Path | str | None = None,
    returns_path: Path | str | None = None,
    quotes_path: Path | str | None = None,
    references_path: Path | str | None = None,
    audit_path: Path | str | None = None,
    project_root: Path | str | None = None,
    session: requests.Session | None = None,
    discover_session: requests.Session | None = None,
) -> dict[str, Any]:
    explicit_out = out_dir is not None
    out = _resolve_out_dir(out_dir)
    root = _resolve_root(project_root, out)
    pages = _resolve_pages_dir(out, pages_dir, cache_dir, explicit_out)
    seed = _resolve_seed_path(seed_path)
    accepted = _resolve_accepted_path(accepted_path)
    returns = _resolve_returns_path(returns_path)
    quotes_file = _resolve_output_path(
        quotes_path, out / "quotes.csv", QUOTES_PATH, _DEFAULT_QUOTES_PATH
    )
    references_file = _resolve_output_path(
        references_path, out / "references.csv", REFERENCES_PATH, _DEFAULT_REFERENCES_PATH
    )
    audit_file = _resolve_output_path(
        audit_path, out / "audit.json", AUDIT_PATH, _DEFAULT_AUDIT_PATH
    )

    discover_stats: dict[str, Any] = {"enabled": bool(discover)}
    if discover:
        discover_stats = discover_urls(
            start_year=start_year,
            end_year=end_year,
            delay=delay,
            seed_path=seed,
            session=discover_session,
        )
        discover_stats["enabled"] = True

    seed_urls = read_url_list(seed)
    fetched = 0
    fetch_errors: list[str] = []
    if fetch:
        fetched, fetch_errors = fetch_missing(
            seed_urls, pages_dir=pages, delay=delay, session=session
        )

    out.mkdir(parents=True, exist_ok=True)
    pages.mkdir(parents=True, exist_ok=True)
    calendar = load_calendar(returns)
    accepted_dates = load_accepted(accepted)

    candidates: list[tuple[dict[str, str], dict[str, Any]]] = []
    references: list[dict[str, str]] = []
    missing_cache: list[str] = []
    reason_counts: dict[str, int] = {}

    def bump(reason: str) -> None:
        key = reason.split(":")[0].split(";")[0].strip()
        reason_counts[key] = reason_counts.get(key, 0) + 1

    for url in seed_urls:
        aid = article_id(url)
        if not aid:
            continue
        target = pages / f"{aid}.html"
        if not target.exists():
            missing_cache.append(url)
            continue
        html = target.read_text(encoding="utf-8", errors="ignore")
        evidence = rel_path(target, root)
        quote, ref, meta = evaluate_b(
            url, html, evidence, calendar, accepted_dates, project_root=root
        )
        if quote is not None:
            candidates.append((quote, meta))
        elif ref is not None:
            bump(ref["reason"])
            references.append(ref)

    grouped: dict[str, list[tuple[dict[str, str], dict[str, Any]]]] = {}
    for quote, meta in candidates:
        grouped.setdefault(quote["trade_date"], []).append((quote, meta))

    quotes: list[dict[str, str]] = []
    quote_meta: list[dict[str, Any]] = []
    for trade_date in sorted(grouped):
        items = grouped[trade_date]
        prices = sorted({quote["spot_price"] for quote, _ in items}, key=Decimal)
        if len(prices) > 1:
            reason = f"同一交易日存在冲突价格（conflict same-day prices）: {', '.join(prices)}"
            for quote, meta in items:
                ref = _reference_from_quote(quote, meta, reason)
                bump(reason)
                references.append(ref)
            continue
        quote, meta = items[0]
        quotes.append(quote)
        quote_meta.append(meta)
        for duplicate_quote, duplicate_meta in items[1:]:
            ref = _reference_from_quote(
                duplicate_quote, duplicate_meta,
                "同一交易日存在重复同价记录（保留首次出现）",
            )
            bump(ref["reason"])
            references.append(ref)

    quotes.sort(key=lambda row: (row["symbol"], row["trade_date"], row["url"]))
    references.sort(
        key=lambda row: (
            row["symbol"], row["trade_date"], row["url"], row.get("reason", "")
        )
    )
    quote_meta.sort(key=lambda row: (row.get("trade_date", ""), row.get("url", "")))

    for directory in (out, quotes_file.parent, references_file.parent, audit_file.parent):
        directory.mkdir(parents=True, exist_ok=True)
    with quotes_file.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=QUOTE_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(quotes)
    with references_file.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REFERENCE_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(references)

    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "scope": ["b"],
        "suffix": SUFFIX,
        "seed_file": rel_path(seed, root),
        "seed_urls": len(seed_urls),
        "cache_pages_dir": rel_path(pages, root),
        "fetch": {
            "enabled": bool(fetch),
            "delay_seconds": delay,
            "fetched": fetched,
            "errors": fetch_errors,
        },
        "discover": discover_stats,
        "missing_cache": missing_cache,
        "quotes_rows": len(quotes),
        "references_rows": len(references),
        "reason_counts": reason_counts,
        "quotes": quote_meta,
        "notes": [
            "b uses the later of article timestamp and in-page 最新更新时间; both must "
            "match trade_date and be <=18:00 Shanghai.",
            "Only 日照港 港口分销价 rows for 大豆 in [2000, 7000] CNY/t are eligible.",
            "Conflicting same-day prices are all routed to references.csv.",
            "Rows already present by (b, trade_date) in verified/accepted_rows.csv are "
            "skipped, except evidence already under data/raw/rolling/spot8/b_port/.",
        ],
    }
    audit_file.write_text(
        json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        f"[done] quotes={len(quotes)} references={len(references)} "
        f"missing_cache={len(missing_cache)} fetch_errors={len(fetch_errors)}",
        flush=True,
    )
    return audit


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Collect 10jqka 进口大豆港口价格汇总 spot quotes (suffix b_port)."
    )
    parser.add_argument(
        "--discover",
        action="store_true",
        help="search 360 month by month and merge new 10jqka URLs into the seed file",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="download missing public seed pages into the local cache",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.0,
        help="seconds between serial HTTP requests (default: 1.0)",
    )
    parser.add_argument(
        "--start-year",
        type=int,
        default=2024,
        help="first discovery year inclusive (default: 2024)",
    )
    parser.add_argument(
        "--end-year",
        type=int,
        default=2026,
        help="last discovery year inclusive (default: 2026)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    audit = collect(
        fetch=args.fetch,
        delay=args.delay,
        discover=args.discover,
        start_year=args.start_year,
        end_year=args.end_year,
    )
    return 0 if (
        audit["quotes_rows"] > 0 or args.fetch or args.discover
    ) else 2


if __name__ == "__main__":
    raise SystemExit(main())
