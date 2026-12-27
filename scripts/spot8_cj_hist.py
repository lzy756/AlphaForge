"""Worker D suffix ``cj_hist``: strict historical CJ jujube spot collection.

Approved benchmark:

* symbol ``CJ``, unit ``CNY/t``, location ``河北``, tax ``未注明``
* source ``华泰期货_河北一级灰枣早报_按发布日``
* grade ``一级灰枣（未注明采价时刻，可能引用前一日）``

Outputs live under ``data/raw/rolling/spot8/cj_hist/`` and contain
``quotes.csv``, ``references.csv``, ``audit.json`` and cached public pages in
``cache/sina/`` and ``cache/10jqka/``.

Default mode is strictly offline: it reads
``config/spot8_seeds/cj_hist.txt`` plus the local cache and rebuilds the three
output files.  Optional explicit network modes are serial and always use
``trust_env=False``:

* ``--discover`` queries 360 (``https://www.so.com/s``) across 2024..2026
  month/quarter queries for Sina and 10jqka pages and merges new deduplicated
  URLs into the seed file while preserving existing lines.
* ``--fetch`` downloads missing seed pages into ``cache/sina/`` or
  ``cache/10jqka/`` with UTF-8 / gb18030 decoding.

Both network modes stop immediately on HTTP 403/429/451/503 or a
captcha/安全验证/验证码/antispider challenge page.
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

SUFFIX = "cj_hist"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / SUFFIX
CACHE_DIR = OUT_DIR / "cache"
CACHE_SINA_DIR = CACHE_DIR / "sina"
CACHE_10JQKA_DIR = CACHE_DIR / "10jqka"
SEED_PATH = PROJECT_ROOT / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
ACCEPTED_PATH = (
    PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
)
REAL_RETURNS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
AUDIT_PATH = OUT_DIR / "audit.json"

_DEFAULT_PROJECT_ROOT = PROJECT_ROOT
_DEFAULT_OUT_DIR = OUT_DIR
_DEFAULT_CACHE_DIR = CACHE_DIR
_DEFAULT_SEED_PATH = SEED_PATH
_DEFAULT_ACCEPTED_PATH = ACCEPTED_PATH
_DEFAULT_REAL_RETURNS_PATH = REAL_RETURNS_PATH
_DEFAULT_QUOTES_PATH = QUOTES_PATH
_DEFAULT_REFERENCES_PATH = REFERENCES_PATH
_DEFAULT_AUDIT_PATH = AUDIT_PATH

OWN_EVIDENCE_PREFIX = f"data/raw/rolling/spot8/{SUFFIX}/"

QUOTE_FIELDS = [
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
REFERENCE_FIELDS = [
    "symbol",
    "trade_date",
    "spot_price",
    "unit",
    "raw_value",
    "raw_unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "reason",
    "evidence",
]

CJ_SOURCE = "华泰期货_河北一级灰枣早报_按发布日"
CJ_GRADE = "一级灰枣（未注明采价时刻，可能引用前一日）"
CJ_LOCATION = "河北"
CJ_TAX = "未注明"
CJ_UNIT = "CNY/t"
CJ_PHRASE = "河北一级灰枣现货价格"
CJ_RE = re.compile(
    r"(?:现货方面[，,：:]?\s*)?(?:据钢联数据[，,]?\s*)?河北一级灰枣现货价格\s*"
    r"(\d+(?:\.\d+)?)(?:\s*[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/公斤"
)

MISMATCH_TOKENS = (
    "市场一级",
    "交易市场一级",
    "市场级",
    "期货二级",
    "崔尔庄到货",
    "广东批发",
    "周均价",
)

SEARCH_URL = "https://www.so.com/s"
BLOCK_STATUSES = {403, 429, 451, 503}
BLOCK_KEYWORDS = ("captcha", "安全验证", "验证码", "antispider")
DEFAULT_DELAY = 2.5
CHINA_TZ = dt.timezone(dt.timedelta(hours=8))
CUTOFF = dt.time(18, 0, 0)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.5",
}

META_PUBLISH_LABELS = (
    "bytedance:published_time",
    "bytedance:updated_time",
    "article:published_time",
    "article:modified_time",
    "og:published_time",
    "og:updated_time",
    "publishdate",
    "publish_date",
    "pubdate",
    "pub_date",
    "publish-time",
    "publish_time",
    "updated_time",
    "modified_time",
    "weibo:article:create_at",
    "weibo: article:create_at",
    "weibo:article:update_at",
    "weibo: article:update_at",
    "datepublished",
    "datemodified",
    "article:create_at",
    "create_at",
)

EXACT_TS_RE = re.compile(
    r"^(20\d{2})-(\d{1,2})-(\d{1,2})[T ](\d{1,2}):(\d{2}):(\d{2})"
    r"(?:\.\d+)?(Z|[+-]\d{2}:?\d{2})?$"
)
EXACT_TS_SEARCH_RE = re.compile(
    r"(?<!\d)(20\d{2}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}"
    r"(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)(?!\d)"
)
URL_DATE_DASH_RE = re.compile(r"/(20\d{2})-(\d{2})-(\d{2})/")
URL_DATE_COMPACT_RE = re.compile(r"/(20\d{2})(\d{2})(\d{2})/")
ARTICLE_ID_DOC_RE = re.compile(r"/(doc-[A-Za-z0-9]+)\.shtml")
ARTICLE_ID_C_RE = re.compile(r"/(20\d{6})/c(\d+)\.shtml")
ARTICLE_ID_M_RE = re.compile(r"/m(\d+)_futures/?")
SINA_URL_PATH_RE = re.compile(r"^/money/future/.*\.shtml$", re.I)
JQKA_URL_PATH_RE = re.compile(
    r"^/(?:20\d{6}/c\d+\.shtml|m\d+_futures/?)$", re.I
)


def rel_path(path: Path | str, project_root: Path | str | None = None) -> str:
    root = Path(project_root) if project_root is not None else PROJECT_ROOT
    p = Path(path)
    try:
        return p.resolve().relative_to(root.resolve()).as_posix()
    except (ValueError, OSError):
        return p.as_posix()


def is_valid_evidence(evidence: str) -> bool:
    """True for a project-relative POSIX path strictly under cj_hist."""
    if not evidence or "\\" in evidence:
        return False
    if evidence.startswith("/") or re.match(r"^[A-Za-z]:", evidence):
        return False
    if not evidence.startswith(OWN_EVIDENCE_PREFIX):
        return False
    return not any(part in ("", ".", "..") for part in evidence.split("/"))


def sha256_file(path: Path) -> str:
    if not path.exists() or not path.is_file():
        return ""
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
    haystack = (text or "").lower()
    return any(keyword.lower() in haystack for keyword in BLOCK_KEYWORDS)


def make_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.headers.update(HEADERS)
    return session


def norm_text(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    return re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()


def _extract_title(soup: BeautifulSoup) -> str:
    title_el = soup.find("title")
    return re.sub(r"\s+", " ", title_el.get_text(" ", strip=True)) if title_el else ""


def parse_url_date(url: str) -> dt.date | None:
    for pattern in (URL_DATE_DASH_RE, URL_DATE_COMPACT_RE):
        match = pattern.search(url or "")
        if not match:
            continue
        try:
            return dt.date(*(int(value) for value in match.groups()))
        except ValueError:
            return None
    return None


def is_sina_url(url: str) -> bool:
    host = urllib.parse.urlsplit(url or "").netloc.lower()
    return host == "sina.com.cn" or host.endswith(".sina.com.cn")


def is_10jqka_url(url: str) -> bool:
    host = urllib.parse.urlsplit(url or "").netloc.lower()
    return host == "10jqka.com.cn" or host.endswith(".10jqka.com.cn")


def is_discover_match(url: str) -> bool:
    parsed = urllib.parse.urlsplit(url or "")
    host = parsed.netloc.lower()
    path = parsed.path or ""
    if host == "finance.sina.com.cn":
        return bool(SINA_URL_PATH_RE.match(path))
    if host == "10jqka.com.cn" or host.endswith(".10jqka.com.cn"):
        return bool(JQKA_URL_PATH_RE.match(path))
    return False


def article_key(url: str) -> str:
    match = ARTICLE_ID_DOC_RE.search(url or "")
    if match:
        return match.group(1)
    match = ARTICLE_ID_C_RE.search(url or "")
    if match:
        return f"c{match.group(2)}"
    match = ARTICLE_ID_M_RE.search(url or "")
    if match:
        return f"m{match.group(1)}_futures"
    stem = (url or "").rstrip("/").rsplit("/", 1)[-1]
    stem = re.sub(r"\.shtml.*$", "", stem)
    return re.sub(r"[^A-Za-z0-9_-]", "_", stem) or "article"


def cache_path(url: str, cache_dir: Path | str) -> Path:
    base = Path(cache_dir)
    if is_sina_url(url):
        return base / "sina" / f"{article_key(url)}.html"
    if is_10jqka_url(url):
        return base / "10jqka" / f"{article_key(url)}.html"
    raise ValueError(f"unsupported CJ article URL: {url}")


def parse_exact_datetime(raw: Any) -> dt.datetime | None:
    if raw is None:
        return None
    value = str(raw).strip()
    match = EXACT_TS_RE.fullmatch(value)
    if not match:
        return None
    year, month, day, hour, minute, second = (int(x) for x in match.groups()[:6])
    tz_raw = match.group(7)
    try:
        stamp = dt.datetime(year, month, day, hour, minute, second)
    except ValueError:
        return None
    if tz_raw:
        if tz_raw.upper() == "Z":
            tzinfo = dt.timezone.utc
        else:
            sign = 1 if tz_raw[0] == "+" else -1
            digits = tz_raw[1:].replace(":", "")
            try:
                tzinfo = dt.timezone(
                    sign
                    * dt.timedelta(
                        hours=int(digits[:2]),
                        minutes=int(digits[2:4] or 0),
                    )
                )
            except ValueError:
                return None
        stamp = stamp.replace(tzinfo=tzinfo).astimezone(CHINA_TZ).replace(tzinfo=None)
    return stamp.replace(microsecond=0)


def _meta_content_map(soup: BeautifulSoup) -> dict[str, list[str]]:
    mapping: dict[str, list[str]] = {}
    for tag in soup.find_all("meta"):
        content = tag.get("content")
        if not content:
            continue
        for attr in ("property", "name", "itemprop"):
            key = tag.get(attr)
            if key:
                mapping.setdefault(str(key).strip().lower(), []).append(
                    str(content).strip()
                )
    return mapping


def _published_from_meta(soup: BeautifulSoup) -> dt.datetime | None:
    meta = _meta_content_map(soup)
    found: list[dt.datetime] = []
    for label in META_PUBLISH_LABELS:
        for content in meta.get(label, []):
            parsed = parse_exact_datetime(content)
            if parsed is not None:
                found.append(parsed)
    return max(found) if found else None


def _published_from_visible_timestamp(
    text: str, html: str
) -> dt.datetime | None:
    labeled = re.compile(
        r"(?:发布时间|发表时间|时间)\s*[：:]?\s*"
        r"(20\d{2}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}"
        r"(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)"
    )
    for haystack in (text, html):
        match = labeled.search(haystack or "")
        if match:
            parsed = parse_exact_datetime(match.group(1))
            if parsed is not None:
                return parsed
    for haystack in (text, html):
        match = EXACT_TS_SEARCH_RE.search(haystack or "")
        if match:
            parsed = parse_exact_datetime(match.group(1))
            if parsed is not None:
                return parsed
    return None


def _sentence_context(text: str, start: int, end: int) -> str:
    left = 0
    for index in range(start - 1, -1, -1):
        if text[index] in "。；;！？":
            left = index + 1
            break
    right = len(text)
    for index in range(end, len(text)):
        if text[index] in "。；;！？":
            right = index
            break
    return text[left:right].strip()


def _mismatch_tokens(context: str) -> list[str]:
    return [token for token in MISMATCH_TOKENS if token in context]


def _parse_matches(text: str) -> tuple[re.Match[str] | None, list[str]]:
    matches = list(CJ_RE.finditer(text))
    chosen: re.Match[str] | None = None
    chosen_tokens: list[str] = []
    for match in matches:
        context = _sentence_context(text, match.start(), match.end())
        tokens = _mismatch_tokens(context)
        if not tokens:
            return match, []
        if chosen is None:
            chosen = match
            chosen_tokens = tokens
    if chosen is not None:
        return chosen, chosen_tokens
    return None, _mismatch_tokens(text)


def _build_parsed(
    *,
    title: str,
    text: str,
    published_dt: dt.datetime | None,
    url_date: dt.date | None,
    source_kind: str,
) -> dict[str, Any]:
    published_at = (
        published_dt.strftime("%Y-%m-%d %H:%M:%S") if published_dt is not None else ""
    )
    match, mismatch_tokens = _parse_matches(text)
    low = high = midpoint = None
    raw_value = ""
    if match is not None:
        raw_value = match.group(0)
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
        "is_range": bool(match is not None and match.group(2)),
        "raw_value": raw_value,
        "snippet": snippet,
        "has_huatai": "华泰期货" in text,
        "mismatch_tokens": mismatch_tokens,
        "source_kind": source_kind,
    }


def parse_sina_cj(html: str, url: str) -> dict[str, Any]:
    """Mirror spot8_pulse.parse_sina_cj with strict exact-second timestamps."""
    soup = BeautifulSoup(html, "html.parser")
    title = _extract_title(soup)
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()
    published_dt = _published_from_meta(soup)
    if published_dt is None:
        match = re.search(
            r"published at (20\d{2}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", html
        )
        if match:
            published_dt = parse_exact_datetime(match.group(1))
    url_date = parse_url_date(url)
    return _build_parsed(
        title=title,
        text=text,
        published_dt=published_dt,
        url_date=url_date,
        source_kind="sina",
    )


def _canonical_url(html: str) -> str:
    match = re.search(
        r'<link[^>]+rel=["\'][^"\']*canonical[^"\']*["\'][^>]+href=["\']([^"\']+)["\']',
        html,
        re.I,
    ) or re.search(
        r'<link[^>]+href=["\']([^"\']+)["\'][^>]+rel=["\'][^"\']*canonical[^"\']*["\']',
        html,
        re.I,
    )
    return html_lib.unescape(match.group(1)) if match else ""


def parse_10jqka_cj(html: str, url: str) -> dict[str, Any]:
    """Parse 10jqka reprints of HuaTai CJ reports."""
    soup = BeautifulSoup(html, "html.parser")
    title = _extract_title(soup)
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()
    published_dt = _published_from_meta(soup)
    if published_dt is None:
        json_ld = re.search(r'"datePublished"\s*:\s*"([^"]+)"', html)
        if json_ld:
            published_dt = parse_exact_datetime(json_ld.group(1))
    if published_dt is None:
        published_dt = _published_from_visible_timestamp(text, html)
    url_date = parse_url_date(url)
    if url_date is None:
        canonical = _canonical_url(html)
        if canonical and is_10jqka_url(canonical):
            url_date = parse_url_date(canonical)
    return _build_parsed(
        title=title,
        text=text,
        published_dt=published_dt,
        url_date=url_date,
        source_kind="10jqka",
    )


def parse_cj_article(html: str, url: str) -> dict[str, Any]:
    if is_10jqka_url(url):
        return parse_10jqka_cj(html, url)
    return parse_sina_cj(html, url)


def load_calendar(path: Path | str | None = None) -> set[str]:
    source = Path(path) if path is not None else REAL_RETURNS_PATH
    if not source.exists():
        return set()
    try:
        frame = pd.read_parquet(source, columns=["trade_date"])
    except Exception:  # noqa: BLE001
        return set()
    return {
        pd.Timestamp(value).strftime("%Y-%m-%d")
        for value in frame["trade_date"].dropna().unique()
    }


def load_accepted(path: Path | str | None = None) -> set[tuple[str, str]]:
    source = Path(path) if path is not None else ACCEPTED_PATH
    accepted_dates: set[tuple[str, str]] = set()
    if not source.exists():
        return accepted_dates
    with source.open(encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            if (row.get("symbol") or "").strip().upper() != "CJ":
                continue
            trade_date = (row.get("trade_date") or "").strip()
            if not trade_date:
                continue
            evidence = (row.get("evidence") or "").strip().replace("\\", "/")
            if evidence.startswith(OWN_EVIDENCE_PREFIX):
                continue
            accepted_dates.add(("CJ", trade_date))
    return accepted_dates


def make_reference(
    symbol: str,
    url: str,
    evidence: str,
    reason: str,
    **kw: object,
) -> dict[str, str]:
    out = {field: "" for field in REFERENCE_FIELDS}
    out.update(
        {
            "symbol": symbol,
            "trade_date": str(kw.get("trade_date", "")),
            "spot_price": str(kw.get("spot_price", "")),
            "unit": str(kw.get("unit", CJ_UNIT)),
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
        }
    )
    return out


def evaluate_cj(
    url: str,
    html: str,
    evidence: str,
    calendar: set[str],
    accepted_dates: set[tuple[str, str]],
    project_root: Path | str | None = None,
) -> tuple[dict[str, str] | None, dict[str, str] | None, dict[str, Any]]:
    parsed = parse_cj_article(html, url)
    root = Path(project_root) if project_root is not None else PROJECT_ROOT
    pub_dt = parsed["published_dt"]
    url_date: dt.date | None = parsed["url_date"]
    trade_date = (
        pub_dt.date().isoformat()
        if pub_dt is not None
        else (url_date.isoformat() if url_date is not None else "")
    )
    reasons: list[str] = []
    if pub_dt is None or not parsed["published_at"]:
        reasons.append("缺少精确到秒的发布时间（YYYY-MM-DD HH:MM:SS）")
    if url_date is None:
        reasons.append("URL缺少文章日期")
    if pub_dt is not None and url_date is not None and pub_dt.date() != url_date:
        reasons.append("发布时间与URL日期不一致")
    if pub_dt is not None and pub_dt.time() > CUTOFF:
        reasons.append(f"发布时间晚于18:00: {parsed['published_at']}")
    if not parsed["has_huatai"]:
        reasons.append("正文未注明华泰期货来源")
    if parsed["mismatch_tokens"]:
        reasons.append(
            "报价口径不符（拒绝市场级/期货二级/崔尔庄到货/广东批发/周均价混入）: "
            + ",".join(parsed["mismatch_tokens"])
        )
    if not parsed["match"]:
        reasons.append("未匹配现货方面，河北一级灰枣现货价格...元/公斤")
    if not is_valid_evidence(evidence):
        reasons.append(
            "证据路径必须为data/raw/rolling/spot8/cj_hist/下的项目相对POSIX路径"
        )
    if trade_date and trade_date not in calendar:
        reasons.append("非real_returns交易日")
    if trade_date and ("CJ", trade_date) in accepted_dates:
        reasons.append("已在accepted_rows.csv存在CJ同日记录")
    reasons = list(dict.fromkeys(reasons))

    midpoint = parsed["midpoint"]
    price_text = dec_str(midpoint) if midpoint is not None else ""
    raw_value = parsed["snippet"] if not parsed["match"] else parsed["raw_value"]
    sha = sha256_file(root / evidence) if is_valid_evidence(evidence) else ""
    meta: dict[str, Any] = {
        "url": url,
        "trade_date": trade_date,
        "published_at": parsed["published_at"],
        "raw_value": raw_value,
        "raw_unit": "元/公斤",
        "low": dec_str(parsed["low"]) if parsed["low"] is not None else "",
        "high": dec_str(parsed["high"]) if parsed["high"] is not None else "",
        "midpoint": price_text,
        "is_range": parsed["is_range"],
        "title": parsed["title"],
        "url_date": url_date.isoformat() if url_date is not None else "",
        "source_kind": parsed["source_kind"],
        "has_huatai": parsed["has_huatai"],
        "mismatch_tokens": parsed["mismatch_tokens"],
        "snippet": parsed["snippet"],
        "evidence_sha256": sha,
    }
    if reasons:
        ref = make_reference(
            "CJ",
            url,
            evidence,
            "; ".join(reasons),
            trade_date=trade_date,
            spot_price=price_text,
            published_at=parsed["published_at"],
            raw_value=raw_value,
            raw_unit="元/公斤",
            source=CJ_SOURCE,
            grade=CJ_GRADE,
            location=CJ_LOCATION,
            tax=CJ_TAX,
        )
        return None, ref, meta

    grade = CJ_GRADE + ("（区间中点）" if parsed["is_range"] else "")
    quote = {
        "symbol": "CJ",
        "trade_date": trade_date,
        "spot_price": price_text,
        "unit": CJ_UNIT,
        "published_at": parsed["published_at"],
        "source": CJ_SOURCE,
        "url": url,
        "grade": grade,
        "location": CJ_LOCATION,
        "tax": CJ_TAX,
        "evidence": evidence,
    }
    return quote, None, meta


def read_url_list(path: Path | str) -> list[str]:
    source = Path(path)
    if not source.exists():
        return []
    urls: list[str] = []
    seen: set[str] = set()
    try:
        lines = source.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    for line in lines:
        url = line.strip()
        if not url or url.startswith("#"):
            continue
        if not url.startswith(("http://", "https://")):
            continue
        if url not in seen:
            seen.add(url)
            urls.append(url)
    return urls


def extract_search_urls(html: str) -> list[str]:
    soup = BeautifulSoup(html, "html.parser")
    urls: list[str] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a"):
        raw = anchor.get("data-mdurl")
        if raw is None:
            continue
        if isinstance(raw, (list, tuple)):
            raw = " ".join(str(item) for item in raw)
        value = html_lib.unescape(str(raw).strip())
        if not value:
            continue
        if value.startswith("//"):
            value = "https:" + value
        value = value.rstrip(".,;)]}>\"'")
        if not value.startswith(("http://", "https://")):
            continue
        if not is_discover_match(value):
            continue
        if value not in seen:
            seen.add(value)
            urls.append(value)
    return urls


def dedupe_urls_by_key(urls: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    unique: list[str] = []
    for url in urls:
        key = article_key(url)
        if key in seen:
            continue
        seen.add(key)
        unique.append(url)
    return unique


def merge_seed_urls(seed_path: Path | str, new_urls: Iterable[str]) -> list[str]:
    path = Path(seed_path)
    existing_text = path.read_text(encoding="utf-8") if path.exists() else ""
    existing_lines = existing_text.splitlines()
    existing_keys: set[str] = set()
    for line in existing_lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and stripped.startswith("http"):
            existing_keys.add(article_key(stripped))
    additions: list[str] = []
    for url in new_urls:
        key = article_key(url)
        if key in existing_keys:
            continue
        existing_keys.add(key)
        additions.append(url)
    if additions:
        text = existing_text
        if text and not text.endswith(("\n", "\r")):
            text += "\n"
        text += "\n".join(additions) + "\n"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return additions


def build_discover_queries(start_year: int = 2024, end_year: int = 2026) -> list[str]:
    queries: list[str] = []
    for year in range(int(start_year), int(end_year) + 1):
        for month in range(1, 13):
            stem = f"华泰期货果蔬品日报 河北一级灰枣现货价格 {year}年{month}月"
            queries.append(f"{stem} site:finance.sina.com.cn")
            queries.append(f"{stem} site:10jqka.com.cn")
        for quarter in range(1, 5):
            stem = (
                f"华泰期货果蔬品日报 河北一级灰枣现货价格 {year}年第{quarter}季度"
            )
            queries.append(f"{stem} site:finance.sina.com.cn")
            queries.append(f"{stem} site:10jqka.com.cn")
    return queries


def discover_urls(
    start_year: int = 2024,
    end_year: int = 2026,
    delay: float = DEFAULT_DELAY,
    seed_path: Path | str | None = None,
    session: requests.Session | None = None,
    timeout: float = 25.0,
    max_pages: int = 1,
) -> dict[str, Any]:
    seed = Path(seed_path) if seed_path is not None else SEED_PATH
    sess = session if session is not None else make_session()
    sess.trust_env = False
    stats: dict[str, Any] = {
        "start_year": int(start_year),
        "end_year": int(end_year),
        "requests": 0,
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
    queries = build_discover_queries(start_year, end_year)
    for query in queries:
        if stop_reason:
            break
        for page in range(1, max(1, max_pages) + 1):
            if stop_reason:
                break
            url = (
                SEARCH_URL
                + "?"
                + urllib.parse.urlencode({"q": query, "pn": str(page)})
            )
            stats["requests"] += 1
            try:
                resp = sess.get(url, timeout=timeout)
            except requests.RequestException as exc:
                stats["errors"].append(f"{type(exc).__name__}: {url}")
                if delay > 0:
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
                if delay > 0:
                    time.sleep(delay)
                continue
            stats["pages"] += 1
            raw_urls.extend(extract_search_urls(text))
            if delay > 0:
                time.sleep(delay)
        if delay > 0 and not stop_reason:
            time.sleep(delay)
    discovered = dedupe_urls_by_key(raw_urls)
    appended = merge_seed_urls(seed, discovered)
    stats["discovered"] = len(discovered)
    stats["appended"] = len(appended)
    stats["discovered_urls"] = discovered
    stats["appended_urls"] = appended
    stats["stopped"] = bool(stop_reason)
    stats["stop_reason"] = stop_reason
    return stats


def fetch_missing(
    urls: Iterable[str],
    cache_dir: Path | str | None = None,
    *,
    out_dir: Path | str | None = None,
    delay: float = DEFAULT_DELAY,
    session: requests.Session | None = None,
    timeout: float = 25.0,
) -> tuple[int, list[str]]:
    """Serially cache missing seed pages; stop on HTTP block or challenge."""
    if cache_dir is not None:
        cache = Path(cache_dir)
    elif out_dir is not None:
        cache = Path(out_dir) / "cache"
    else:
        cache = CACHE_DIR
    (cache / "sina").mkdir(parents=True, exist_ok=True)
    (cache / "10jqka").mkdir(parents=True, exist_ok=True)
    sess = session if session is not None else make_session()
    sess.trust_env = False
    fetched = 0
    errors: list[str] = []
    for url in urls:
        try:
            target = cache_path(url, cache)
        except ValueError as exc:
            errors.append(str(exc))
            continue
        if target.exists() and target.stat().st_size > 0:
            continue
        try:
            resp = sess.get(url, timeout=timeout)
        except requests.RequestException as exc:
            errors.append(f"{type(exc).__name__}: {url}")
            print(f"[error] fetch {type(exc).__name__} {url}", flush=True)
            if delay > 0:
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
            if delay > 0:
                time.sleep(delay)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        fetched += 1
        print(f"[fetch] {status} {len(text)} chars {url}", flush=True)
        if delay > 0:
            time.sleep(delay)
    return fetched, errors


def _resolve_paths(
    *,
    project_root: Path | str | None = None,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
    seed_path: Path | str | None = None,
    accepted_path: Path | str | None = None,
    returns_path: Path | str | None = None,
    quotes_path: Path | str | None = None,
    references_path: Path | str | None = None,
    audit_path: Path | str | None = None,
) -> dict[str, Path]:
    root = Path(project_root) if project_root is not None else Path(PROJECT_ROOT)
    try:
        root_changed = root.resolve() != _DEFAULT_PROJECT_ROOT.resolve()
    except OSError:
        root_changed = True
    if out_dir is not None:
        out = Path(out_dir)
    elif OUT_DIR != _DEFAULT_OUT_DIR:
        out = Path(OUT_DIR)
    elif root_changed:
        out = root / "data" / "raw" / "rolling" / "spot8" / SUFFIX
    else:
        out = Path(OUT_DIR)
    if project_root is None:
        try:
            out.resolve().relative_to(root.resolve())
        except (ValueError, OSError):
            inferred = _infer_root_from_out(out)
            if inferred is not None:
                root = inferred
                try:
                    root_changed = root.resolve() != _DEFAULT_PROJECT_ROOT.resolve()
                except OSError:
                    root_changed = True
    if cache_dir is not None:
        cache = Path(cache_dir)
    elif CACHE_DIR != _DEFAULT_CACHE_DIR:
        cache = Path(CACHE_DIR)
    else:
        cache = out / "cache"
    if seed_path is not None:
        seed = Path(seed_path)
    elif SEED_PATH != _DEFAULT_SEED_PATH:
        seed = Path(SEED_PATH)
    elif root_changed:
        seed = root / "config" / "spot8_seeds" / f"{SUFFIX}.txt"
    else:
        seed = Path(SEED_PATH)
    if accepted_path is not None:
        accepted = Path(accepted_path)
    elif ACCEPTED_PATH != _DEFAULT_ACCEPTED_PATH:
        accepted = Path(ACCEPTED_PATH)
    elif root_changed:
        accepted = (
            root / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
        )
    else:
        accepted = Path(ACCEPTED_PATH)
    if returns_path is not None:
        returns = Path(returns_path)
    elif REAL_RETURNS_PATH != _DEFAULT_REAL_RETURNS_PATH:
        returns = Path(REAL_RETURNS_PATH)
    elif root_changed:
        returns = root / "data" / "processed" / "rolling" / "real_returns.parquet"
    else:
        returns = Path(REAL_RETURNS_PATH)
    if quotes_path is not None:
        quotes_file = Path(quotes_path)
    elif QUOTES_PATH != _DEFAULT_QUOTES_PATH:
        quotes_file = Path(QUOTES_PATH)
    else:
        quotes_file = out / "quotes.csv"
    references_file = (
        Path(references_path)
        if references_path is not None
        else (
            Path(REFERENCES_PATH)
            if REFERENCES_PATH != _DEFAULT_REFERENCES_PATH
            else out / "references.csv"
        )
    )
    audit_file = (
        Path(audit_path)
        if audit_path is not None
        else (
            Path(AUDIT_PATH) if AUDIT_PATH != _DEFAULT_AUDIT_PATH else out / "audit.json"
        )
    )
    return {
        "root": root,
        "out": out,
        "cache": cache,
        "sina": cache / "sina",
        "jqka": cache / "10jqka",
        "seed": seed,
        "accepted": accepted,
        "returns": returns,
        "quotes": quotes_file,
        "references": references_file,
        "audit": audit_file,
    }


def _write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh, fieldnames=fields, extrasaction="ignore", lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)


def _infer_root_from_out(out: Path) -> Path | None:
    try:
        parts = out.resolve().parts
    except OSError:
        parts = out.parts
    target = ("data", "raw", "rolling", "spot8", SUFFIX)
    for index in range(0, len(parts) - len(target) + 1):
        if tuple(parts[index:index + len(target)]) == target:
            if index == 0:
                return Path(out.anchor) if out.anchor else Path(".")
            return Path(*parts[:index])
    return None


def _reference_from_candidate(
    quote: dict[str, str], meta: dict[str, Any], reason: str
) -> dict[str, str]:
    return make_reference(
        "CJ",
        quote["url"],
        quote["evidence"],
        reason,
        trade_date=quote["trade_date"],
        spot_price=quote["spot_price"],
        published_at=quote["published_at"],
        raw_value=meta.get("raw_value", ""),
        raw_unit="元/公斤",
        source=quote["source"],
        grade=quote["grade"],
        location=quote["location"],
        tax=quote["tax"],
    )


def collect(
    fetch: bool = False,
    delay: float = DEFAULT_DELAY,
    discover: bool = False,
    start_year: int = 2024,
    end_year: int = 2026,
    *,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
    seed_path: Path | str | None = None,
    accepted_path: Path | str | None = None,
    returns_path: Path | str | None = None,
    quotes_path: Path | str | None = None,
    references_path: Path | str | None = None,
    audit_path: Path | str | None = None,
    project_root: Path | str | None = None,
    session: requests.Session | None = None,
    discover_session: requests.Session | None = None,
    timeout: float = 25.0,
    max_pages: int = 1,
) -> dict[str, Any]:
    paths = _resolve_paths(
        project_root=project_root,
        out_dir=out_dir,
        cache_dir=cache_dir,
        seed_path=seed_path,
        accepted_path=accepted_path,
        returns_path=returns_path,
        quotes_path=quotes_path,
        references_path=references_path,
        audit_path=audit_path,
    )
    root = paths["root"]
    out = paths["out"]
    cache = paths["cache"]
    seed = paths["seed"]
    discover_stats: dict[str, Any] = {"enabled": bool(discover)}
    if discover:
        discover_stats = discover_urls(
            start_year=start_year,
            end_year=end_year,
            delay=delay,
            seed_path=seed,
            session=discover_session,
            timeout=timeout,
            max_pages=max_pages,
        )
        discover_stats["enabled"] = True

    seed_urls = read_url_list(seed)
    fetched = 0
    fetch_errors: list[str] = []
    if fetch:
        fetched, fetch_errors = fetch_missing(
            seed_urls,
            cache_dir=cache,
            delay=delay,
            session=session,
            timeout=timeout,
        )

    out.mkdir(parents=True, exist_ok=True)
    paths["sina"].mkdir(parents=True, exist_ok=True)
    paths["jqka"].mkdir(parents=True, exist_ok=True)
    calendar = load_calendar(paths["returns"])
    accepted_dates = load_accepted(paths["accepted"])

    candidates: list[tuple[dict[str, str], dict[str, Any]]] = []
    references: list[dict[str, str]] = []
    missing_cache: list[str] = []
    reason_counts: dict[str, int] = {}

    def bump(reason: str) -> None:
        key = reason.split(":")[0].split(";")[0].strip()
        reason_counts[key] = reason_counts.get(key, 0) + 1

    for url in seed_urls:
        try:
            target = cache_path(url, cache)
        except ValueError:
            missing_cache.append(url)
            continue
        if not target.exists() or target.stat().st_size == 0:
            missing_cache.append(url)
            continue
        html = target.read_text(encoding="utf-8", errors="ignore")
        evidence = rel_path(target, root)
        quote, ref, meta = evaluate_cj(
            url,
            html,
            evidence,
            calendar,
            accepted_dates,
            project_root=root,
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
        items = sorted(
            grouped[trade_date],
            key=lambda item: (item[0]["published_at"], item[0]["url"]),
        )
        prices = sorted({quote["spot_price"] for quote, _ in items}, key=Decimal)
        if len(prices) > 1:
            reason = (
                "同一交易日存在冲突价格（conflict same-day prices）: "
                + ", ".join(prices)
            )
            for quote, meta in items:
                ref = _reference_from_candidate(quote, meta, reason)
                bump(ref["reason"])
                references.append(ref)
            continue
        quote, meta = items[0]
        quotes.append(quote)
        quote_meta.append(meta)
        for duplicate_quote, duplicate_meta in items[1:]:
            ref = _reference_from_candidate(
                duplicate_quote,
                duplicate_meta,
                "同一交易日存在重复同价记录（保留首次出现）",
            )
            bump(ref["reason"])
            references.append(ref)

    quotes.sort(key=lambda row: (row["symbol"], row["trade_date"], row["url"]))
    references.sort(
        key=lambda row: (
            row["symbol"],
            row["trade_date"],
            row["url"],
            row.get("reason", ""),
        )
    )
    quote_meta.sort(key=lambda row: (row.get("trade_date", ""), row.get("url", "")))

    for directory in (
        out,
        paths["quotes"].parent,
        paths["references"].parent,
        paths["audit"].parent,
    ):
        directory.mkdir(parents=True, exist_ok=True)
    _write_csv(paths["quotes"], quotes, QUOTE_FIELDS)
    _write_csv(paths["references"], references, REFERENCE_FIELDS)

    per_symbol = {
        "CJ": {
            "quotes_rows": len(quotes),
            "date_range": (
                [quotes[0]["trade_date"], quotes[-1]["trade_date"]] if quotes else [None, None]
            ),
            "references_rows": len(references),
        }
    }
    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "scope": ["CJ"],
        "suffix": SUFFIX,
        "benchmarks": {
            "CJ": {
                "symbol": "CJ",
                "unit": CJ_UNIT,
                "source": CJ_SOURCE,
                "grade": CJ_GRADE,
                "location": CJ_LOCATION,
                "tax": CJ_TAX,
                "phrase": CJ_PHRASE,
                "regex": CJ_RE.pattern,
                "conversion": "元/公斤 x 1000 -> CNY/t; range uses midpoint",
            }
        },
        "seed_file": rel_path(seed, root),
        "seed_urls": len(seed_urls),
        "cache_dir": rel_path(cache, root),
        "cache_sina": rel_path(paths["sina"], root),
        "cache_10jqka": rel_path(paths["jqka"], root),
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
        "per_symbol": per_symbol,
        "reason_counts": reason_counts,
        "quotes": quote_meta,
        "notes": [
            "Only the exact approved benchmark 河北一级灰枣现货价格 is admitted "
            "(exact regex with optional 现货方面/据钢联数据 prefix); 元/公斤 x1000 -> CNY/t; "
            "ranges use midpoint and append （区间中点） to grade.",
            "Both Sina articles and 10jqka reprints are parsed; 华泰期货 must appear in text.",
            "Published timestamp must be exact YYYY-MM-DD HH:MM:SS, on the URL date, "
            "and <= 18:00:00 Shanghai; trade_date must be in real_returns.parquet.",
            "Market-grade / 期货二级 / 崔尔庄到货 / 广东批发 / 周均价 wording in the matched "
            "sentence is rejected as a benchmark mismatch.",
            "Rows already present by (CJ, trade_date) in verified/accepted_rows.csv are "
            "skipped, except rows whose evidence starts with "
            "data/raw/rolling/spot8/cj_hist/.",
            "Conflicting same-day prices are all routed to references.csv.",
        ],
    }
    paths["audit"].write_text(
        json.dumps(audit, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(
        f"[done] quotes={len(quotes)} references={len(references)} "
        f"missing_cache={len(missing_cache)} fetch_errors={len(fetch_errors)}",
        flush=True,
    )
    return audit


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Collect strict HuaTai 河北一级灰枣 spot quotes (suffix cj_hist)."
        )
    )
    parser.add_argument(
        "--discover",
        action="store_true",
        help=(
            "serially query https://www.so.com/s across 2024..2026 month/quarter "
            "queries and merge new Sina/10jqka URLs into the seed file"
        ),
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="serially download missing public seed pages into cache/sina and cache/10jqka",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_DELAY,
        help=f"seconds between serial HTTP requests (default: {DEFAULT_DELAY})",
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
    parser.add_argument(
        "--max-pages",
        type=int,
        default=1,
        help="maximum search result pages per discover query (default: 1)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=25.0,
        help="HTTP timeout in seconds (default: 25)",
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
        timeout=args.timeout,
        max_pages=args.max_pages,
    )
    return 0 if (audit["quotes_rows"] > 0 or args.fetch or args.discover) else 2


if __name__ == "__main__":
    raise SystemExit(main())
