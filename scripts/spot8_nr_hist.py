#!/usr/bin/env python3
"""Collect historical STR20 Qingdao warehouse spot quotes (suffix nr_hist).

Approved benchmark:
  source = 隆众资讯（我的钢铁网Mysteel转载）
  grade  = 青岛市场 STR20（泰国20号胶）库内现货 人民币参考价 (CNY/t)

The strict page parser from ``scripts/spot8_coastal.py`` is reused.  Default
mode is offline: read ``config/spot8_seeds/nr_hist.txt`` and replay cached pages
under ``data/raw/rolling/spot8/nr_hist/cache/pages/`` to write
``quotes.csv``, ``references.csv``, ``evidence/`` and ``audit.json``.

Optional explicit network modes (serial, ``trust_env=False``, no block bypass):

* ``--scan-list`` reads Mysteel's paginated rubber list pages and merges new
  青岛 / 20号胶 (STR20 / 天然橡胶) article URLs into the seed file.
* ``--discover`` queries 360 search for 2024..2026 and merges matching
  ``nenghua.mysteel.com/a/{date}/{code}.html`` links into the seed file.
* ``--fetch`` downloads missing seed pages into ``cache/pages/`` using a
  deterministic URL-derived filename (UTF-8 with gb18030 fallback).

All evidence paths emitted are project-relative POSIX paths under
``data/raw/rolling/spot8/nr_hist/``.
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
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.spot8_coastal import (  # noqa: E402
    NR_GRADE,
    NR_LOCATION,
    NR_REASON_LABELS,
    NR_SOURCE,
    NR_TAX,
    QUOTE_COLUMNS,
    REFERENCE_COLUMNS,
    atomic_write_json,
    atomic_write_text,
    parse_nr_page,
    write_csv,
)

SUFFIX = "nr_hist"
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / SUFFIX
CACHE_DIR = OUT_DIR / "cache"
LIST_DIR = CACHE_DIR / "list"
PAGES_DIR = CACHE_DIR / "pages"
EVIDENCE_DIR = OUT_DIR / "evidence"
SEED_PATH = PROJECT_ROOT / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
SEED_FILE = SEED_PATH
ACCEPTED_PATH = (
    PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
)
PRIOR_ACCEPTED = ACCEPTED_PATH
RETURNS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
REAL_RETURNS_PATH = RETURNS_PATH
QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
AUDIT_PATH = OUT_DIR / "audit.json"

OWN_EVIDENCE_PREFIX = f"data/raw/rolling/spot8/{SUFFIX}/"
BENCHMARK = (
    "隆众资讯（我的钢铁网Mysteel转载） "
    "青岛市场 STR20（泰国20号胶）库内现货 人民币参考价 (CNY/t)"
)

QUOTE_FIELDS = QUOTE_COLUMNS
REFERENCE_FIELDS = REFERENCE_COLUMNS
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
CUTOFF_TIME = dt.time(18, 0, 0)
BLOCK_STATUSES = frozenset({403, 429, 451, 503})
BLOCK_KEYWORDS = ("captcha", "安全验证", "验证码", "antispider")

LIST_URL_TEMPLATE = (
    "https://nenghua.mysteel.com/list/article/"
    "pa8519a06020105aaaaa{page}.html"
)
SEARCH_URL = "https://www.so.com/s"
DISCOVER_QUERIES = (
    "山东青岛市场20号胶天然橡胶价格行情",
    "山东青岛市场20号胶 site:mysteel.com",
)
SCAN_DELAY_DEFAULT = 0.8
DISCOVER_DELAY_DEFAULT = 2.5
FETCH_DELAY_DEFAULT = 0.8
MAX_LIST_PAGES_DEFAULT = 10

ARTICLE_URL_RE = re.compile(
    r"(?:https?:)?(?://)?nenghua\.mysteel\.com/a/(\d+)/([A-Za-z0-9_]+)\.html"
)
REL_ARTICLE_URL_RE = re.compile(r"/a/(\d+)/([A-Za-z0-9_]+)\.html")
DISCOVER_URL_RE = re.compile(
    r"(?:https?:)?(?://)?nenghua\.mysteel\.com/a/(\d+)/([A-Za-z0-9]+)\.html"
)
TITLE_TAGS = ("20号胶", "STR20", "天然橡胶")

_DEFAULT_PROJECT_ROOT = PROJECT_ROOT
_DEFAULT_OUT_DIR = OUT_DIR
_DEFAULT_CACHE_DIR = CACHE_DIR
_DEFAULT_LIST_DIR = LIST_DIR
_DEFAULT_PAGES_DIR = PAGES_DIR
_DEFAULT_EVIDENCE_DIR = EVIDENCE_DIR
_DEFAULT_SEED_PATH = SEED_PATH
_DEFAULT_SEED_FILE = SEED_FILE
_DEFAULT_ACCEPTED_PATH = ACCEPTED_PATH
_DEFAULT_PRIOR_ACCEPTED = PRIOR_ACCEPTED
_DEFAULT_RETURNS_PATH = RETURNS_PATH
_DEFAULT_REAL_RETURNS_PATH = REAL_RETURNS_PATH
_DEFAULT_QUOTES_PATH = QUOTES_PATH
_DEFAULT_REFERENCES_PATH = REFERENCES_PATH
_DEFAULT_AUDIT_PATH = AUDIT_PATH


# ---------------------------------------------------------------------------
# Path resolution (supports explicit paths and module-global monkeypatching)
# ---------------------------------------------------------------------------
def rel_path(path: Path | str, project_root: Path | str | None = None) -> str:
    p = Path(path)
    root = Path(project_root) if project_root is not None else Path(PROJECT_ROOT)
    try:
        return p.resolve().relative_to(root.resolve()).as_posix()
    except (ValueError, OSError):
        return p.as_posix()


def _infer_root_from_out(out: Path) -> Path | None:
    try:
        parts = out.resolve().parts
    except OSError:
        parts = out.parts
    target = ("data", "raw", "rolling", "spot8", SUFFIX)
    for idx in range(0, len(parts) - len(target) + 1):
        if tuple(parts[idx:idx + len(target)]) == target:
            if idx == 0:
                return Path(out.anchor) if out.anchor else None
            return Path(*parts[:idx])
    return None


def _resolve_out_dir(out_dir: Path | str | None = None) -> Path:
    if out_dir is not None:
        return Path(out_dir)
    if OUT_DIR != _DEFAULT_OUT_DIR:
        return Path(OUT_DIR)
    if PROJECT_ROOT != _DEFAULT_PROJECT_ROOT:
        return Path(PROJECT_ROOT) / "data" / "raw" / "rolling" / "spot8" / SUFFIX
    return Path(_DEFAULT_OUT_DIR)


def _resolve_root(
    project_root: Path | str | None, out: Path | None = None
) -> Path:
    if project_root is not None:
        return Path(project_root)
    root = Path(PROJECT_ROOT)
    if out is not None:
        try:
            out.resolve().relative_to(root.resolve())
        except (ValueError, OSError):
            inferred = _infer_root_from_out(out)
            if inferred is not None:
                return inferred
    return root


def _resolve_pages_dir(
    out: Path,
    pages_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
) -> Path:
    if pages_dir is not None:
        return Path(pages_dir)
    if cache_dir is not None:
        base = Path(cache_dir)
        return base if base.name == "pages" else base / "pages"
    if PAGES_DIR != _DEFAULT_PAGES_DIR:
        return Path(PAGES_DIR)
    return out / "cache" / "pages"


def _resolve_list_dir(out: Path, list_dir: Path | str | None = None) -> Path:
    if list_dir is not None:
        return Path(list_dir)
    if LIST_DIR != _DEFAULT_LIST_DIR:
        return Path(LIST_DIR)
    return out / "cache" / "list"


def _resolve_evidence_dir(
    out: Path, evidence_dir: Path | str | None = None
) -> Path:
    if evidence_dir is not None:
        return Path(evidence_dir)
    if EVIDENCE_DIR != _DEFAULT_EVIDENCE_DIR:
        return Path(EVIDENCE_DIR)
    return out / "evidence"


def _resolve_seed_path(
    seed_path: Path | str | None = None,
    root: Path | None = None,
) -> Path:
    if seed_path is not None:
        return Path(seed_path)
    if SEED_PATH != _DEFAULT_SEED_PATH:
        return Path(SEED_PATH)
    if SEED_FILE != _DEFAULT_SEED_FILE:
        return Path(SEED_FILE)
    if root is not None:
        return root / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
    if PROJECT_ROOT != _DEFAULT_PROJECT_ROOT:
        return Path(PROJECT_ROOT) / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
    return Path(_DEFAULT_SEED_PATH)


def _resolve_accepted_path(
    accepted_path: Path | str | None = None,
    root: Path | None = None,
) -> Path:
    if accepted_path is not None:
        return Path(accepted_path)
    if ACCEPTED_PATH != _DEFAULT_ACCEPTED_PATH:
        return Path(ACCEPTED_PATH)
    if PRIOR_ACCEPTED != _DEFAULT_PRIOR_ACCEPTED:
        return Path(PRIOR_ACCEPTED)
    base = root if root is not None else Path(PROJECT_ROOT)
    return base / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"


def _resolve_returns_path(
    returns_path: Path | str | None = None,
    root: Path | None = None,
) -> Path:
    if returns_path is not None:
        return Path(returns_path)
    if RETURNS_PATH != _DEFAULT_RETURNS_PATH:
        return Path(RETURNS_PATH)
    if REAL_RETURNS_PATH != _DEFAULT_REAL_RETURNS_PATH:
        return Path(REAL_RETURNS_PATH)
    base = root if root is not None else Path(PROJECT_ROOT)
    return base / "data" / "processed" / "rolling" / "real_returns.parquet"


def _resolve_output_path(
    out: Path,
    explicit: Path | str | None,
    global_value: Path,
    default_global: Path,
    filename: str,
) -> Path:
    if explicit is not None:
        return Path(explicit)
    if global_value != default_global:
        return Path(global_value)
    return out / filename


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------
def clean_text(value: str | None) -> str:
    return " ".join((value or "").split())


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
    session.headers.update(
        {"User-Agent": USER_AGENT, "Accept-Language": "zh-CN,zh;q=0.9"}
    )
    return session


def _dedupe_preserve(urls: Iterable[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in urls:
        url = (raw or "").strip()
        if not url or url in seen:
            continue
        seen.add(url)
        out.append(url)
    return out


def is_valid_evidence(evidence: str | None) -> bool:
    if not evidence or "\\" in evidence:
        return False
    if evidence.startswith("/") or re.match(r"^[A-Za-z]:", evidence):
        return False
    if not evidence.startswith(OWN_EVIDENCE_PREFIX):
        return False
    return not any(part in ("", ".", "..") for part in evidence.split("/"))


def load_seeds(seed_path: Path | str | None = None) -> list[str]:
    source = (
        Path(seed_path)
        if seed_path is not None
        else _resolve_seed_path(None, _resolve_root(None, _resolve_out_dir(None)))
    )
    if not source.exists():
        return []
    urls: list[str] = []
    seen: set[str] = set()
    for line in source.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line in seen:
            continue
        seen.add(line)
        urls.append(line)
    return urls


read_url_list = load_seeds


def merge_seed_urls(
    seed_path: Path | str, new_urls: Iterable[str]
) -> list[str]:
    """Append new URLs to the seed file while preserving every existing line."""
    path = Path(seed_path)
    existing_text = path.read_text(encoding="utf-8") if path.exists() else ""
    existing_lines: set[str] = set()
    for line in existing_text.splitlines():
        stripped = line.strip()
        if stripped:
            existing_lines.add(stripped)

    appended: list[str] = []
    for raw in new_urls:
        url = (raw or "").strip()
        if not url or url in existing_lines:
            continue
        appended.append(url)
        existing_lines.add(url)

    if appended:
        text = existing_text
        if text and not text.endswith(("\n", "\r")):
            text += "\n"
        text += "\n".join(appended) + "\n"
        atomic_write_text(path, text)
    return appended


# ---------------------------------------------------------------------------
# URL / cache naming
# ---------------------------------------------------------------------------
def article_key(url: str) -> str:
    """Deterministic per-URL cache key independent of seed order."""
    raw = (url or "").strip()
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    match = re.search(r"/a/(\d+)/([A-Za-z0-9_]+)\.html", raw)
    if match:
        return f"{match.group(1)}_{match.group(2)}_{digest}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def cache_path(
    url: str, pages_dir: Path | str | None = None
) -> Path:
    if pages_dir is None:
        out = _resolve_out_dir(None)
        base = _resolve_pages_dir(out, None)
    else:
        base = Path(pages_dir)
    return base / f"{article_key(url)}.html"


page_cache_path = cache_path
cache_path_for = cache_path


def normalize_article_url(raw: str | None) -> str | None:
    value = html_lib.unescape((raw or "").strip())
    if not value:
        return None
    if value.startswith("//"):
        value = "https:" + value
    match = ARTICLE_URL_RE.search(value)
    if match:
        return (
            f"https://nenghua.mysteel.com/a/{match.group(1)}/"
            f"{match.group(2)}.html"
        )
    if value.startswith("/a/"):
        rel_match = REL_ARTICLE_URL_RE.match(value)
        if rel_match:
            return (
                f"https://nenghua.mysteel.com/a/{rel_match.group(1)}/"
                f"{rel_match.group(2)}.html"
            )
    return None


def normalize_discover_url(raw: str | None) -> str | None:
    value = html_lib.unescape((raw or "").strip())
    if not value:
        return None
    if value.startswith("//"):
        value = "https:" + value
    if value.startswith("/a/"):
        value = "https://nenghua.mysteel.com" + value
    match = DISCOVER_URL_RE.search(value)
    if not match:
        return None
    return (
        f"https://nenghua.mysteel.com/a/{match.group(1)}/"
        f"{match.group(2)}.html"
    )


def is_target_title(title: str) -> bool:
    return "青岛" in title and any(tag in title for tag in TITLE_TAGS)


def _iter_list_anchors(html_text: str) -> Iterable[tuple[str, str]]:
    soup = BeautifulSoup(html_text or "", "html.parser")
    for anchor in soup.find_all("a"):
        href = anchor.get("href")
        if isinstance(href, list):
            href = " ".join(href)
        url = normalize_article_url(href if isinstance(href, str) else "")
        if not url:
            continue
        title_attr = anchor.get("title") or ""
        if isinstance(title_attr, list):
            title_attr = " ".join(title_attr)
        title = clean_text(f"{title_attr} {anchor.get_text(' ', strip=True)}")
        yield url, title


def extract_list_urls(html_text: str) -> list[str]:
    """Extract target article URLs from a Mysteel list page."""
    urls: list[str] = []
    seen: set[str] = set()
    for url, title in _iter_list_anchors(html_text):
        if not is_target_title(title) or url in seen:
            continue
        seen.add(url)
        urls.append(url)
    return urls


extract_scan_list_urls = extract_list_urls


def _list_has_any_article(html_text: str) -> bool:
    return any(True for _ in _iter_list_anchors(html_text))


def extract_discover_urls(html_text: str) -> list[str]:
    """Extract a[data-mdurl] nenghua.mysteel.com article URLs from 360 HTML."""
    soup = BeautifulSoup(html_text or "", "html.parser")
    urls: list[str] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a"):
        raw = anchor.get("data-mdurl")
        if raw is None:
            continue
        if isinstance(raw, list):
            raw = " ".join(raw)
        url = normalize_discover_url(raw if isinstance(raw, str) else "")
        if not url or url in seen:
            continue
        seen.add(url)
        urls.append(url)
    return urls


# ---------------------------------------------------------------------------
# Network modes
# ---------------------------------------------------------------------------
def scan_list_urls(
    max_pages: int = MAX_LIST_PAGES_DEFAULT,
    delay: float = SCAN_DELAY_DEFAULT,
    session: Any | None = None,
    list_dir: Path | str | None = None,
    seed_path: Path | str | None = None,
    out_dir: Path | str | None = None,
    project_root: Path | str | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    out = _resolve_out_dir(out_dir)
    root = _resolve_root(project_root, out)
    target_list_dir = _resolve_list_dir(out, list_dir)
    target_list_dir.mkdir(parents=True, exist_ok=True)
    seed = _resolve_seed_path(seed_path, root)
    sess = session if session is not None else make_session()
    sess.trust_env = False

    stats: dict[str, Any] = {
        "max_list_pages": int(max_pages),
        "pages": 0,
        "requests": 0,
        "statuses": {},
        "errors": [],
        "stopped": False,
        "stop_reason": "",
        "list_cache_files": [],
        "discovered": 0,
        "discovered_urls": [],
        "appended": 0,
        "appended_urls": [],
    }
    raw_urls: list[str] = []
    stop_reason = ""

    for page in range(1, int(max_pages) + 1):
        url = LIST_URL_TEMPLATE.format(page=page)
        stats["requests"] += 1
        try:
            resp = sess.get(url, timeout=timeout)
        except Exception as exc:  # pragma: no cover - network variance
            stop_reason = f"request_error:{type(exc).__name__}:{exc}"
            stats["errors"].append(stop_reason)
            break
        status = int(getattr(resp, "status_code", 0) or 0)
        stats["statuses"][str(status)] = stats["statuses"].get(str(status), 0) + 1
        text = response_text(resp)
        if status in (403, 429):
            stop_reason = f"blocked HTTP {status}: {url}"
            stats["errors"].append(stop_reason)
            break
        if is_blocked_text(text):
            stop_reason = f"blocked challenge: {url}"
            stats["errors"].append(stop_reason)
            break
        if status != 200:
            stop_reason = f"HTTP {status}: {url}"
            stats["errors"].append(stop_reason)
            break
        list_path = target_list_dir / f"p{page:02d}.html"
        atomic_write_text(list_path, text)
        stats["list_cache_files"].append(rel_path(list_path, root))
        stats["pages"] += 1
        if not text or not _list_has_any_article(text):
            stop_reason = "empty"
            break
        raw_urls.extend(extract_list_urls(text))
        if delay and delay > 0:
            time.sleep(delay)

    discovered = _dedupe_preserve(raw_urls)
    appended = merge_seed_urls(seed, discovered)
    stats["discovered"] = len(discovered)
    stats["discovered_urls"] = discovered
    stats["appended"] = len(appended)
    stats["appended_urls"] = appended
    stats["stopped"] = bool(stop_reason)
    stats["stop_reason"] = stop_reason
    return stats


scan_list = scan_list_urls


def build_discover_queries(
    start_year: int = 2024, end_year: int = 2026
) -> list[str]:
    queries: list[str] = []
    for year in range(int(start_year), int(end_year) + 1):
        for term in DISCOVER_QUERIES:
            queries.append(f"{term} {year}")
    return queries


def discover_urls(
    start_year: int = 2024,
    end_year: int = 2026,
    delay: float = DISCOVER_DELAY_DEFAULT,
    seed_path: Path | str | None = None,
    session: Any | None = None,
    timeout: float = 25.0,
    out_dir: Path | str | None = None,
    project_root: Path | str | None = None,
    years: Iterable[int] | None = None,
    max_pages: int = 1,
) -> dict[str, Any]:
    out = _resolve_out_dir(out_dir)
    root = _resolve_root(project_root, out)
    seed = _resolve_seed_path(seed_path, root)
    sess = session if session is not None else make_session()
    sess.trust_env = False

    if years is not None:
        year_list = [int(year) for year in years]
    else:
        year_list = list(range(int(start_year), int(end_year) + 1))

    stats: dict[str, Any] = {
        "start_year": year_list[0] if year_list else int(start_year),
        "end_year": year_list[-1] if year_list else int(end_year),
        "years": year_list,
        "queries": 0,
        "pages": 0,
        "statuses": {},
        "errors": [],
        "stopped": False,
        "stop_reason": "",
        "stopped_reason": "",
        "discovered": 0,
        "discovered_urls": [],
        "appended": 0,
        "appended_urls": [],
    }
    raw_urls: list[str] = []
    stop_reason = ""

    for year in year_list:
        for term in DISCOVER_QUERIES:
            query = f"{term} {year}"
            for page in range(1, int(max_pages) + 1):
                url = f"{SEARCH_URL}?{urllib.parse.urlencode({'q': query, 'pn': page})}"
                stats["queries"] += 1
                try:
                    resp = sess.get(url, timeout=timeout)
                except Exception as exc:  # pragma: no cover - network variance
                    stats["errors"].append(f"{type(exc).__name__}: {url}")
                    if delay and delay > 0:
                        time.sleep(delay)
                    continue
                status = int(getattr(resp, "status_code", 0) or 0)
                stats["statuses"][str(status)] = (
                    stats["statuses"].get(str(status), 0) + 1
                )
                text = response_text(resp)
                if status in BLOCK_STATUSES:
                    stop_reason = f"blocked HTTP {status}: {url}"
                    stats["errors"].append(stop_reason)
                    break
                if is_blocked_text(text):
                    stop_reason = f"blocked challenge: {url}"
                    stats["errors"].append(stop_reason)
                    break
                if status != 200:
                    stats["errors"].append(f"HTTP {status}: {url}")
                    if delay and delay > 0:
                        time.sleep(delay)
                    continue
                stats["pages"] += 1
                raw_urls.extend(extract_discover_urls(text))
                if delay and delay > 0:
                    time.sleep(delay)
            if stop_reason:
                break
        if stop_reason:
            break

    discovered = _dedupe_preserve(raw_urls)
    appended = merge_seed_urls(seed, discovered)
    stats["discovered"] = len(discovered)
    stats["discovered_urls"] = discovered
    stats["appended"] = len(appended)
    stats["appended_urls"] = appended
    stats["stopped"] = bool(stop_reason)
    stats["stop_reason"] = stop_reason
    stats["stopped_reason"] = stop_reason
    return stats


discover = discover_urls


def fetch_missing(
    urls: Iterable[str],
    pages_dir: Path | str | None = None,
    delay: float = FETCH_DELAY_DEFAULT,
    session: Any | None = None,
    timeout: float = 30.0,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
) -> tuple[int, list[str]]:
    """Serially download missing seed pages; stop immediately on block/captcha."""
    out = _resolve_out_dir(out_dir)
    if pages_dir is None and cache_dir is not None:
        target_dir = _resolve_pages_dir(out, None, cache_dir)
    elif pages_dir is not None:
        target_dir = Path(pages_dir)
    else:
        target_dir = _resolve_pages_dir(out, None)
    target_dir.mkdir(parents=True, exist_ok=True)
    sess = session if session is not None else make_session()
    sess.trust_env = False

    fetched = 0
    errors: list[str] = []
    for url in _dedupe_preserve(urls):
        target = target_dir / f"{article_key(url)}.html"
        if target.exists() and target.stat().st_size > 0:
            continue
        try:
            resp = sess.get(url, timeout=timeout)
        except Exception as exc:  # pragma: no cover - network variance
            errors.append(f"{type(exc).__name__}: {url}")
            if delay and delay > 0:
                time.sleep(delay)
            continue
        status = int(getattr(resp, "status_code", 0) or 0)
        text = response_text(resp)
        if status in BLOCK_STATUSES:
            errors.append(f"blocked HTTP {status}: {url}")
            break
        if is_blocked_text(text):
            errors.append(f"blocked challenge: {url}")
            break
        if status != 200:
            errors.append(f"HTTP {status}: {url}")
            if delay and delay > 0:
                time.sleep(delay)
            continue
        if not text:
            errors.append(f"empty_response: {url}")
            if delay and delay > 0:
                time.sleep(delay)
            continue
        atomic_write_text(target, text)
        fetched += 1
        if delay and delay > 0:
            time.sleep(delay)
    return fetched, errors


fetch_pages = fetch_missing


# ---------------------------------------------------------------------------
# Parsing / validation
# ---------------------------------------------------------------------------
def load_cached_pages(
    urls: Iterable[str],
    pages_dir: Path | str,
    root: Path | str,
) -> list[dict[str, Any]]:
    base = Path(pages_dir)
    pages: list[dict[str, Any]] = []
    for index, url in enumerate(urls):
        target = cache_path(url, base)
        exists = target.exists() and target.stat().st_size > 0
        html_text = decode_bytes(target.read_bytes()) if exists else ""
        cache_rel = rel_path(target, root)
        sha256 = (
            hashlib.sha256(html_text.encode("utf-8")).hexdigest()
            if html_text
            else ""
        )
        pages.append(
            {
                "seed_index": index,
                "url": url,
                "cache_path": str(target),
                "cache_rel": cache_rel,
                "html": html_text,
                "html_text": html_text,
                "fetch_error": "" if exists else "cache_missing_offline",
                "from_cache": exists,
                "http_status": None,
                "sha256": sha256,
                "bytes": len(html_text.encode("utf-8")) if html_text else 0,
            }
        )
    return pages


def load_prior_dates(
    accepted_path: Path | str | None = None,
    project_root: Path | str | None = None,
) -> set[str]:
    root = _resolve_root(project_root, None)
    source = (
        Path(accepted_path)
        if accepted_path is not None
        else _resolve_accepted_path(None, root)
    )
    if not source.exists():
        return set()
    dates: set[str] = set()
    with source.open(encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            evidence = (row.get("evidence") or "").strip().replace("\\", "/")
            if evidence.startswith(OWN_EVIDENCE_PREFIX):
                continue
            if (row.get("symbol") or "").strip() != "nr":
                continue
            trade_date = (row.get("trade_date") or "").strip()
            if trade_date:
                dates.add(trade_date)
    return dates


load_accepted = load_prior_dates


def load_trading_days(
    returns_path: Path | str | None = None,
    project_root: Path | str | None = None,
) -> set[str]:
    root = _resolve_root(project_root, None)
    source = (
        Path(returns_path)
        if returns_path is not None
        else _resolve_returns_path(None, root)
    )
    df = pd.read_parquet(source)
    if "symbol" in df.columns:
        df = df.loc[df["symbol"] == "nr"]
    if "trade_date" not in df.columns:
        return set()
    dates = pd.to_datetime(df["trade_date"], errors="coerce").dropna()
    return {timestamp.strftime("%Y-%m-%d") for timestamp in dates}


load_calendar = load_trading_days


def normalize_reason(status: str, parser_reason: str) -> str:
    if status in NR_REASON_LABELS:
        return NR_REASON_LABELS[status]
    return parser_reason or status


def _base_entry(url: str) -> dict[str, Any]:
    return {
        "symbol": "nr",
        "seed_index": -1,
        "url": url,
        "cache_file": "",
        "title": "",
        "published_at": "",
        "publish_dt": None,
        "publish_precision": "",
        "publish_visible_text": "",
        "trade_date": "",
        "status": "",
        "reason": "",
        "spot_price": None,
        "unit": "CNY/t",
        "raw_usd_per_t": None,
        "prev_usd_per_t": None,
        "change_usd_per_t": None,
        "fx_rate": None,
        "note": "",
        "grade": NR_GRADE,
        "location": NR_LOCATION,
        "tax": NR_TAX,
        "source": NR_SOURCE,
        "target_row": None,
        "warnings": [],
    }


def make_reference(
    entry: dict[str, Any],
    status: str,
    reason: str,
    evidence_override: str | None = None,
) -> dict[str, Any]:
    target = entry.get("target_row") or {}
    raw_fields = {
        "title": entry.get("title", ""),
        "published_at_precision": entry.get("publish_precision", ""),
        "publish_visible_text": entry.get("publish_visible_text", ""),
        "status_from_parser": entry.get("status", ""),
        "parser_reason": entry.get("reason", ""),
        "raw_usd_per_t": entry.get("raw_usd_per_t"),
        "prev_usd_per_t": entry.get("prev_usd_per_t"),
        "change_usd_per_t": entry.get("change_usd_per_t"),
        "fx_rate": entry.get("fx_rate"),
        "note": entry.get("note", ""),
        "warnings": entry.get("warnings", []),
        "target_cells": target,
    }
    if entry.get("fetch_error"):
        raw_fields["fetch_error"] = entry.get("fetch_error")
    evidence = (
        evidence_override
        if evidence_override is not None
        else str(entry.get("cache_file", "") or "")
    )
    return {
        "symbol": "nr",
        "trade_date": entry.get("trade_date", ""),
        "status": status,
        "reason": reason,
        "reference_price": entry.get("spot_price"),
        "unit": entry.get("unit", "CNY/t"),
        "published_at": entry.get("published_at", ""),
        "source": entry.get("source", NR_SOURCE),
        "url": entry.get("url", ""),
        "grade": entry.get("grade", NR_GRADE),
        "location": entry.get("location", NR_LOCATION),
        "tax": entry.get("tax", NR_TAX),
        "evidence": evidence,
        "raw_fields": json.dumps(raw_fields, ensure_ascii=False),
    }


def evaluate_pages(
    pages: list[dict[str, Any]],
    prior_dates: set[str],
    trading_days: set[str],
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    references: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []

    for page in pages:
        url = str(page.get("url", ""))
        seed_index = int(page.get("seed_index", -1))
        html_text = page.get("html")
        if html_text is None:
            html_text = page.get("html_text", "")
        html_text = html_text or ""
        cache_rel = str(
            page.get("cache_rel")
            or page.get("cache_file")
            or page.get("evidence")
            or ""
        )
        if not html_text:
            base = _base_entry(url)
            base["seed_index"] = seed_index
            base["fetch_error"] = page.get("fetch_error", "cache_missing")
            references.append(
                make_reference(
                    base,
                    "fetch_failed",
                    page.get("fetch_error", "cache_missing"),
                    evidence_override="",
                )
            )
            continue

        entry = parse_nr_page(html_text, url, seed_index, cache_rel)
        entry["symbol"] = "nr"
        entry["cache_file"] = cache_rel
        if not is_valid_evidence(cache_rel):
            references.append(
                make_reference(
                    entry,
                    "invalid_evidence_path",
                    "evidence path must be a project-relative POSIX path under "
                    f"{OWN_EVIDENCE_PREFIX}: {cache_rel!r}",
                    evidence_override="",
                )
            )
            continue

        if entry.get("status") != "ok" or entry.get("spot_price") is None:
            status = str(entry.get("status", "parse_error"))
            reason = normalize_reason(status, str(entry.get("reason", "")))
            references.append(make_reference(entry, status, reason))
            continue

        trade_date = str(entry.get("trade_date", ""))
        if trade_date in prior_dates:
            references.append(
                make_reference(
                    entry,
                    "excluded_prior_approved_date",
                    "trade_date already present in verified/accepted_rows.csv",
                )
            )
            continue
        if trade_date not in trading_days:
            references.append(
                make_reference(
                    entry,
                    "excluded_not_trading_day",
                    "trade_date absent from nr real_returns calendar",
                )
            )
            continue
        pub_dt = entry.get("publish_dt")
        meta_matches = re.findall(
            r'name=["\'](?:publish|pubdate|updated_time|modified_time)["\'][^>]*'
            r'content=["\'][^"\']*?(20\d{2}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2})',
            html_text,
            re.I,
        )
        for ts_str in meta_matches:
            try:
                meta_dt = dt.datetime.strptime(
                    ts_str.replace("T", " "), "%Y-%m-%d %H:%M:%S"
                )
            except ValueError:
                continue
            if pub_dt is None or meta_dt > pub_dt:
                pub_dt = meta_dt
                entry["publish_dt"] = pub_dt
                entry["published_at"] = pub_dt.strftime("%Y-%m-%d %H:%M:%S")
        if pub_dt is None:
            references.append(
                make_reference(
                    entry,
                    "publish_time_unknown",
                    "published timestamp missing; reference only",
                )
            )
            continue
        if pub_dt.date().isoformat() != trade_date:
            references.append(
                make_reference(
                    entry,
                    "publish_date_mismatch",
                    f"published_at {entry.get('published_at')} date != trade_date {trade_date}",
                )
            )
            continue
        if pub_dt.time() > CUTOFF_TIME:
            references.append(
                make_reference(
                    entry,
                    "publish_after_1800",
                    "published after 18:00 Shanghai; reference only",
                )
            )
            continue

        grade = str(entry.get("grade", ""))
        location = str(entry.get("location", ""))
        source = str(entry.get("source", ""))
        if (
            "STR20" not in grade
            or "泰国20号胶" not in grade
            or "库内现货" not in grade
        ):
            references.append(
                make_reference(
                    entry,
                    "grade_not_target",
                    "not STR20 Thailand 20号胶 库内现货",
                )
            )
            continue
        if "青岛" not in location or "保税" not in location:
            references.append(
                make_reference(
                    entry,
                    "location_not_target",
                    "not Qingdao bonded warehouse",
                )
            )
            continue
        if "隆众" not in source:
            references.append(
                make_reference(
                    entry,
                    "source_not_lunzhong",
                    "source not Lunzhong/Mysteel",
                )
            )
            continue
        if entry.get("unit") != "CNY/t":
            references.append(
                make_reference(
                    entry,
                    "unit_not_cny_per_t",
                    "unit is not CNY/t",
                )
            )
            continue
        candidates.append(entry)

    entries = list(candidates)
    by_date: dict[str, list[dict[str, Any]]] = {}
    for entry in candidates:
        by_date.setdefault(str(entry["trade_date"]), []).append(entry)

    accepted: list[dict[str, Any]] = []
    selection_log: list[dict[str, Any]] = []
    for trade_date, group in sorted(by_date.items()):
        for entry in group:
            entry["_minute"] = entry["publish_dt"].strftime("%Y-%m-%d %H:%M")
        latest = max(entry["_minute"] for entry in group)
        latest_group = [
            entry for entry in group if entry["_minute"] == latest
        ]
        earlier = [entry for entry in group if entry["_minute"] != latest]
        for entry in earlier:
            references.append(
                make_reference(
                    entry,
                    "superseded_earlier_publication_reference_only",
                    f"latest pre-18 publication is {latest}",
                )
            )
        distinct = sorted(
            {round(float(entry["spot_price"]), 6) for entry in latest_group}
        )
        if len(distinct) > 1:
            for entry in latest_group:
                references.append(
                    make_reference(
                        entry,
                        "conflicting_same_date_reference_only",
                        f"conflicting prices {distinct}",
                    )
                )
            selection_log.append(
                {
                    "trade_date": trade_date,
                    "selected": None,
                    "reason": f"conflicting prices {distinct}",
                    "candidates": len(group),
                }
            )
            continue

        def canonical_key(entry: dict[str, Any]) -> tuple[int, int, int]:
            url = str(entry.get("url", ""))
            precision_rank = (
                0 if entry.get("publish_precision") == "second" else 1
            )
            desktop_rank = 0 if "nenghua.m.mysteel" not in url else 1
            return (
                precision_rank,
                desktop_rank,
                int(entry.get("seed_index", 0)),
            )

        latest_sorted = sorted(latest_group, key=canonical_key)
        chosen = latest_sorted[0]
        for entry in latest_sorted[1:]:
            references.append(
                make_reference(
                    entry,
                    "duplicate_same_date_reference_only",
                    f"duplicate same-date quote at {latest} with identical "
                    f"price {chosen['spot_price']:g}; canonical kept",
                )
            )
        accepted.append(chosen)
        selection_log.append(
            {
                "trade_date": trade_date,
                "selected": chosen.get("url", ""),
                "selected_published_at": chosen.get("published_at", ""),
                "selected_price": chosen.get("spot_price"),
                "reason": "latest pre-18 publication; duplicates deduplicated",
                "candidates": len(group),
                "duplicates": len(latest_sorted) - 1,
                "earlier_superseded": len(earlier),
            }
        )

    accepted.sort(key=lambda entry: (entry["trade_date"], entry["url"]))
    references.sort(
        key=lambda ref: (
            ref.get("trade_date", ""),
            ref.get("status", ""),
            ref.get("url", ""),
        )
    )
    return accepted, references, entries, selection_log


evaluate = evaluate_pages


def quote_row(entry: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": "nr",
        "trade_date": entry["trade_date"],
        "spot_price": f"{float(entry['spot_price']):.6g}",
        "unit": "CNY/t",
        "published_at": entry["published_at"],
        "source": entry["source"],
        "url": entry["url"],
        "grade": entry["grade"],
        "location": entry["location"],
        "tax": entry["tax"],
        "evidence": (
            entry.get("cache_file")
            or entry.get("cache_rel")
            or entry.get("evidence")
            or ""
        ),
    }


def write_evidence(
    accepted: list[dict[str, Any]],
    evidence_dir: Path | str | None = None,
    project_root: Path | str | None = None,
) -> list[str]:
    out = _resolve_out_dir(None)
    root = _resolve_root(project_root, out)
    target_dir = (
        Path(evidence_dir)
        if evidence_dir is not None
        else _resolve_evidence_dir(out, None)
    )
    target_dir.mkdir(parents=True, exist_ok=True)
    written: list[str] = []
    for entry in accepted:
        payload = {
            "symbol": "nr",
            "trade_date": entry["trade_date"],
            "spot_price": entry["spot_price"],
            "unit": "CNY/t",
            "published_at": entry["published_at"],
            "published_at_precision": entry.get("publish_precision", ""),
            "source": entry["source"],
            "url": entry["url"],
            "grade": entry["grade"],
            "location": entry["location"],
            "tax": entry["tax"],
            "benchmark": BENCHMARK,
            "evidence_cache_file": entry.get("cache_file", ""),
            "title": entry.get("title", ""),
            "raw_usd_per_t": entry.get("raw_usd_per_t"),
            "prev_usd_per_t": entry.get("prev_usd_per_t"),
            "change_usd_per_t": entry.get("change_usd_per_t"),
            "fx_rate": entry.get("fx_rate"),
            "note": entry.get("note", ""),
            "warnings": entry.get("warnings", []),
            "target_row": entry.get("target_row"),
        }
        path = target_dir / f"nr_{entry['trade_date']}.json"
        atomic_write_json(path, payload)
        rel = rel_path(path, root)
        entry["evidence_json"] = rel
        written.append(rel)
    return written


# ---------------------------------------------------------------------------
# Build outputs
# ---------------------------------------------------------------------------
def collect(
    offline: bool = True,
    fetch: bool = False,
    scan_list: bool = False,
    discover: bool = False,
    max_list_pages: int = MAX_LIST_PAGES_DEFAULT,
    delay: float | None = None,
    start_year: int = 2024,
    end_year: int = 2026,
    project_root: Path | str | None = None,
    out_dir: Path | str | None = None,
    pages_dir: Path | str | None = None,
    list_dir: Path | str | None = None,
    evidence_dir: Path | str | None = None,
    seed_path: Path | str | None = None,
    accepted_path: Path | str | None = None,
    returns_path: Path | str | None = None,
    session: Any | None = None,
    timeout: float = 30.0,
    scan_delay: float | None = None,
    discover_delay: float | None = None,
    fetch_delay: float | None = None,
    quotes_path: Path | str | None = None,
    references_path: Path | str | None = None,
    audit_path: Path | str | None = None,
) -> dict[str, Any]:
    out = _resolve_out_dir(out_dir)
    root = _resolve_root(project_root, out)
    target_pages_dir = _resolve_pages_dir(out, pages_dir)
    target_list_dir = _resolve_list_dir(out, list_dir)
    target_evidence_dir = _resolve_evidence_dir(out, evidence_dir)
    seed = _resolve_seed_path(seed_path, root)
    accepted = _resolve_accepted_path(accepted_path, root)
    returns = _resolve_returns_path(returns_path, root)
    quotes_file = _resolve_output_path(
        out, quotes_path, QUOTES_PATH, _DEFAULT_QUOTES_PATH, "quotes.csv"
    )
    references_file = _resolve_output_path(
        out,
        references_path,
        REFERENCES_PATH,
        _DEFAULT_REFERENCES_PATH,
        "references.csv",
    )
    audit_file = _resolve_output_path(
        out, audit_path, AUDIT_PATH, _DEFAULT_AUDIT_PATH, "audit.json"
    )
    target_pages_dir.mkdir(parents=True, exist_ok=True)
    target_list_dir.mkdir(parents=True, exist_ok=True)

    scan_d = (
        scan_delay
        if scan_delay is not None
        else (delay if delay is not None else SCAN_DELAY_DEFAULT)
    )
    discover_d = (
        discover_delay
        if discover_delay is not None
        else (delay if delay is not None else DISCOVER_DELAY_DEFAULT)
    )
    fetch_d = (
        fetch_delay
        if fetch_delay is not None
        else (delay if delay is not None else FETCH_DELAY_DEFAULT)
    )

    sess = session
    scan_stats: dict[str, Any] | None = None
    discover_stats: dict[str, Any] | None = None
    fetch_stats: dict[str, Any] | None = None

    if scan_list:
        if sess is None:
            sess = make_session()
        scan_stats = scan_list_urls(
            max_pages=max_list_pages,
            delay=scan_d,
            session=sess,
            list_dir=target_list_dir,
            seed_path=seed,
            out_dir=out,
            project_root=root,
            timeout=timeout,
        )
    if discover:
        if sess is None:
            sess = make_session()
        discover_stats = discover_urls(
            start_year=start_year,
            end_year=end_year,
            delay=discover_d,
            session=sess,
            seed_path=seed,
            out_dir=out,
            project_root=root,
            timeout=timeout,
        )

    urls = load_seeds(seed)
    scan_blocked = bool(
        scan_stats
        and str(scan_stats.get("stopped_reason", "")).startswith(
            ("blocked", "challenge", "http_")
        )
    )
    if fetch and scan_blocked:
        fetch_stats = {
            "fetched": 0,
            "errors": [
                f"skipped_after_scan_list_{scan_stats['stopped_reason']}"
            ],
        }
    elif fetch:
        if sess is None:
            sess = make_session()
        fetched, fetch_errors = fetch_missing(
            urls,
            pages_dir=target_pages_dir,
            delay=fetch_d,
            session=sess,
            out_dir=out,
            timeout=timeout,
        )
        fetch_stats = {"fetched": fetched, "errors": fetch_errors}

    pages = load_cached_pages(urls, target_pages_dir, root)
    prior_dates = load_prior_dates(accepted)
    trading_days = load_trading_days(returns)
    accepted_entries, references, _, selection_log = evaluate_pages(
        pages, prior_dates, trading_days
    )
    written_evidence = write_evidence(
        accepted_entries, evidence_dir=target_evidence_dir, project_root=root
    )
    write_csv(
        quotes_file,
        QUOTE_COLUMNS,
        [quote_row(entry) for entry in accepted_entries],
    )
    write_csv(references_file, REFERENCE_COLUMNS, references)

    missing_cache = [page["url"] for page in pages if page["fetch_error"]]
    status_counts: dict[str, int] = {}
    for reference in references:
        status = str(reference.get("status", ""))
        status_counts[status] = status_counts.get(status, 0) + 1

    network_used = bool(scan_list or discover or fetch)
    audit: dict[str, Any] = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(
            timespec="seconds"
        ),
        "suffix": SUFFIX,
        "symbol": "nr",
        "benchmark": BENCHMARK,
        "offline": not network_used,
        "modes": {
            "offline": bool(offline),
            "scan_list": bool(scan_list),
            "discover": bool(discover),
            "fetch": bool(fetch),
        },
        "seed_file": rel_path(seed, root),
        "seed_urls": len(urls),
        "cached_pages_found": sum(1 for page in pages if page["from_cache"]),
        "missing_cache": missing_cache,
        "prior_approved_nr_dates_excluded": len(prior_dates),
        "trading_days": len(trading_days),
        "quotes_rows": len(accepted_entries),
        "references_rows": len(references),
        "accepted": len(accepted_entries),
        "reference_rows": len(references),
        "first_date": (
            accepted_entries[0]["trade_date"] if accepted_entries else ""
        ),
        "last_date": (
            accepted_entries[-1]["trade_date"] if accepted_entries else ""
        ),
        "evidence_files": len(written_evidence),
        "evidence_dir": rel_path(target_evidence_dir, root),
        "quotes_file": rel_path(quotes_file, root),
        "references_file": rel_path(references_file, root),
        "reference_status_counts": dict(sorted(status_counts.items())),
        "status_counts": dict(sorted(status_counts.items())),
        "selection_log": selection_log,
        "fetch_errors": len(missing_cache),
        "scan_list": scan_stats,
        "discover": discover_stats,
        "fetch": fetch_stats,
    }
    atomic_write_json(audit_file, audit)
    return audit


build_dataset = collect
build_outputs = collect


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--offline",
        action="store_true",
        help="parse cached pages only (default mode)",
    )
    parser.add_argument(
        "--parse-only",
        action="store_true",
        help="alias for --offline",
    )
    parser.add_argument(
        "--scan-list",
        action="store_true",
        help="scan Mysteel rubber list pages and merge new seed URLs",
    )
    parser.add_argument(
        "--discover",
        action="store_true",
        help="query 360 search 2024..2026 and merge new seed URLs",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="download missing seed pages into cache/pages/",
    )
    parser.add_argument(
        "--max-list-pages",
        type=int,
        default=MAX_LIST_PAGES_DEFAULT,
        help="maximum Mysteel list pages to scan (default: 10)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=None,
        help=(
            "seconds between serial requests (default: 0.8 scan-list/fetch, "
            "2.5 discover)"
        ),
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
        offline=not (args.scan_list or args.discover or args.fetch),
        fetch=args.fetch,
        scan_list=args.scan_list,
        discover=args.discover,
        max_list_pages=args.max_list_pages,
        delay=args.delay,
        start_year=args.start_year,
        end_year=args.end_year,
    )
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
