"""Collect precise spot quotes from lead-curated public market bulletins (Step H).

Scope:
- Only the five lead-curated bulletin URL lists in logs/team-spot8-1227/
  (fallback config/spot8_seeds/):
  qixia (AP), cuier (CJ), huasheng (PK), dadou (b), aosmm (ao).
- The lists are copied verbatim under data/raw/rolling/spot8/bulletins/url_lists/.
- Normal public pages are fetched serially with requests, modest pacing and
  raw-HTML caching.  No other URLs are discovered or followed.
- Only exact, same-benchmark, region/grade-specific quotes with an official
  same-day Shanghai publish timestamp <= 18:00:00 enter quotes.csv.
- Everything else (late releases, grade/unit ambiguity, missing timestamps,
  parse failures, etc.) is retained in references.csv with reasons and raw
  files.  Explicit low-high ranges are emitted as labelled range midpoints,
  with the original low/high retained in range_details.csv and the raw HTML.
- Outputs only under data/raw/rolling/spot8/bulletins/ (plus scratch logs under
  logs/team-spot8-1227/bulletins/ if requested).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
from decimal import Decimal
import hashlib
import json
import os
import random
import re
import time
import uuid
from pathlib import Path
from typing import Any

import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "bulletins"
URL_SRC_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227"
CONFIG_SEED_DIR = PROJECT_ROOT / "config" / "spot8_seeds"
SCRATCH_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227" / "bulletins"

CUTOFF = dt.time(18, 0, 0)
MAX_DATE = dt.date(2026, 12, 25)
MIN_DATE = dt.date(2015, 1, 1)

QUOTES_COLUMNS = [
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
RANGE_COLUMNS = [
    "symbol",
    "trade_date",
    "price_kind",
    "raw_low",
    "raw_high",
    "raw_midpoint",
    "raw_price_text",
    "raw_unit",
    "raw_location_text",
    "raw_grade_text",
    "spot_price",
    "unit",
    "published_at",
    "source",
    "url",
    "evidence",
    "content_excerpt",
]
REFERENCE_COLUMNS = [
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
    "reason",
    "raw_low",
    "raw_high",
    "raw_price_text",
    "raw_unit",
    "price_kind",
    "content_source",
    "actual_date",
    "notes",
    "content_excerpt",
]

SOURCE_SPECS: dict[str, dict[str, Any]] = {
    "qixia": {
        "list_name": "qixia.txt",
        "symbol": "AP",
        "source_name": "mysteel_qixia_apple_bulletin",
        "location": "山东栖霞",
        "grade": "晚富士80#一二级（非半片红、非统货；显式区间以中点计）",
        "benchmark": "山东栖霞产区晚富士80#一二级（regular，非半片红/统货）",
        "unit_factor": 2000.0,
        "raw_unit": "元/斤",
        "normalized_unit": "CNY/t",
        "tax": "未注明",
        "listing_date": "2017-12-22",
    },
    "cuier": {
        "list_name": "cuier.txt",
        "symbol": "CJ",
        "source_name": "mysteel_cuier_jujube_bulletin",
        "location": "河北崔尔庄",
        "grade": "一级灰枣（显式区间以中点计）",
        "benchmark": "河北崔尔庄市场一级灰枣",
        "unit_factor": 1000.0,
        "raw_unit": "元/公斤",
        "normalized_unit": "CNY/t",
        "tax": "未注明",
        "listing_date": "2019-04-30",
    },
    "huasheng": {
        "list_name": "huasheng.txt",
        "symbol": "PK",
        "source_name": "mysteel_henan_peanut_bulletin",
        "location": "河南",
        "grade": "油料米主流成交价（非通货、非合同价；显式区间以中点计）",
        "benchmark": "河南油料花生油料米实际主流成交价（油料米，非合同/统货）",
        "unit_factor": 1.0,
        "raw_unit": "元/吨",
        "normalized_unit": "CNY/t",
        "tax": "未注明",
        "listing_date": "2021-02-01",
    },
    "dadou": {
        "list_name": "dadou.txt",
        "symbol": "b",
        "source_name": "mysteel_qingdao_soybean_bulletin",
        "location": "青岛港",
        "grade": "进口大豆净粮现货价",
        "benchmark": "青岛港进口大豆净粮现货价",
        "unit_factor": 1.0,
        "raw_unit": "元/吨",
        "normalized_unit": "CNY/t",
        "tax": "未注明",
        "listing_date": "2004-12-22",
    },
    "aosmm": {
        "list_name": "aosmm.txt",
        "symbol": "ao",
        "source_name": "smm_alumina_index",
        "location": "全国",
        "grade": "SMM氧化铝指数（全国，非区域指数）",
        "benchmark": "SMM氧化铝指数（全国；不含山东/河南/山西/贵州/广西等区域指数）",
        "unit_factor": 1.0,
        "raw_unit": "元/吨",
        "normalized_unit": "CNY/t",
        "tax": "未注明",
        "listing_date": "2023-06-19",
    },
}
SOURCE_ORDER = ["qixia", "cuier", "huasheng", "dadou", "aosmm"]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
BLOCK_KEYWORDS = (
    "验证码",
    "访问过于频繁",
    "禁止访问",
    "captcha",
    "access denied",
    "人机验证",
    "安全验证",
)
BLOCKED_HTTP_STATUSES = frozenset({401, 403, 411, 429, 451, 503})


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def atomic_write_text(path: Path, text: str, encoding: str = "utf-8") -> None:
    atomic_write_bytes(path, text.encode(encoding))


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2))


def project_rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return str(path)


def normalize_space(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").replace("\xa0", " ")).strip()


def decode_html(raw: bytes, content_type: str = "") -> str:
    """Decode a downloaded HTML page without modifying the cached bytes."""
    if raw.startswith(b"\xef\xbb\xbf"):
        return raw.decode("utf-8-sig", errors="replace")
    charset = ""
    m = re.search(r"charset\s*=\s*['\"]?([A-Za-z0-9_\-]+)", content_type or "", re.I)
    if m:
        charset = m.group(1)
    if not charset:
        head = raw[:4096].decode("ascii", errors="ignore")
        m = re.search(r"<meta[^>]+charset\s*=\s*['\"]?([A-Za-z0-9_\-]+)", head, re.I)
        if m:
            charset = m.group(1)
    if charset:
        try:
            return raw.decode(charset, errors="replace")
        except LookupError:
            pass
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("gb18030", errors="replace")


def is_blocked_page(raw: bytes, content_type: str = "") -> bool:
    """Detect Mysteel/SMM-style WAF/challenge pages, including HTTP-200 shells."""
    if not raw:
        return False
    text = decode_html(raw[:20000], content_type)
    title_m = re.search(r"<title[^>]*>(.*?)</title>", text, re.I | re.S)
    title = normalize_space(BeautifulSoup(title_m.group(1), "lxml").get_text(" ")) if title_m else ""
    hay = (title + "\n" + text[:8000]).lower()
    if "您的访问请求可能对网站造成安全威胁" in hay or "您的请求可能存在威胁" in hay:
        return True
    return any(kw.lower() in hay for kw in BLOCK_KEYWORDS)


def copy_url_lists(out_dir: Path = OUT_DIR, src_dir: Path = URL_SRC_DIR) -> dict[str, list[str]]:
    """Copy the five curated lists into the output tree and return their URLs."""
    dst_dir = out_dir / "url_lists"
    dst_dir.mkdir(parents=True, exist_ok=True)
    lists: dict[str, list[str]] = {}
    for source in SOURCE_ORDER:
        spec = SOURCE_SPECS[source]
        src = src_dir / spec["list_name"]
        dst = dst_dir / spec["list_name"]
        if not src.exists():
            fallback = CONFIG_SEED_DIR / spec["list_name"]
            if fallback.exists():
                src = fallback
        if not src.exists():
            if dst.exists():
                src = dst
            else:
                raise FileNotFoundError(f"missing curated URL list: {src}")
        raw = src.read_bytes()
        if src.resolve() != dst.resolve():
            atomic_write_bytes(dst, raw)
        text = raw.decode("utf-8-sig")
        urls: list[str] = []
        seen: set[str] = set()
        for line in text.splitlines():
            u = line.strip()
            if not u or u.startswith("#"):
                continue
            if u not in seen:
                seen.add(u)
                urls.append(u)
        lists[source] = urls
    return lists


def cache_path_for(out_dir: Path, source: str, index: int, url: str) -> Path:
    slug = hashlib.sha256(url.encode("utf-8")).hexdigest()[:8]
    return out_dir / "evidence" / source / f"{index:03d}_{slug}.html"


def read_manifest(path: Path) -> dict[tuple[str, int, str], dict[str, Any]]:
    if not path.exists():
        return {}
    out: dict[tuple[str, int, str], dict[str, Any]] = {}
    try:
        with path.open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                try:
                    key = (row["source"], int(row["index"]), row["url"])
                except (KeyError, ValueError):
                    continue
                out[key] = row
    except (OSError, csv.Error):
        return {}
    return out


def fetch_all(
    out_dir: Path = OUT_DIR,
    *,
    refresh: bool = False,
    sources: list[str] | None = None,
    delay: float = 1.2,
    jitter: float = 0.4,
    timeout: float = 30.0,
    stop_on_block: bool = True,
) -> list[dict[str, Any]]:
    """Fetch/cache every curated URL serially and write a fetch manifest."""
    lists = copy_url_lists(out_dir)
    manifest_path = out_dir / "fetch_manifest.csv"
    old = read_manifest(manifest_path)
    rows: list[dict[str, Any]] = []
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.6",
        }
    )
    live_requests = 0
    selected_sources = [s for s in SOURCE_ORDER if not sources or s in sources]
    for source in selected_sources:
        spec = SOURCE_SPECS[source]
        source_blocked = False
        for index, url in enumerate(lists[source], start=1):
            cache_path = cache_path_for(out_dir, source, index, url)
            rel_cache = project_rel(cache_path)
            key = (source, index, url)
            prev = old.get(key, {})
            from_cache = False
            fetched_at = utc_now()
            status = "ok"
            error = ""
            http_status: int | str = ""
            final_url = url
            raw: bytes | None = None
            content_type = ""

            if source_blocked:
                # Do not hammer a source after an explicit WAF challenge.
                rows.append(
                    {
                        "source": source,
                        "symbol": spec["symbol"],
                        "index": index,
                        "url": url,
                        "cache_file": "",
                        "http_status": "",
                        "final_url": url,
                        "from_cache": "0",
                        "fetched_at_utc": utc_now(),
                        "sha256": "",
                        "bytes": 0,
                        "status": "skipped_blocked_source",
                        "error": "source previously returned WAF/challenge page",
                    }
                )
                continue

            if cache_path.exists() and not refresh:
                raw = cache_path.read_bytes()
                from_cache = True
                if prev.get("cache_file") == rel_cache and prev.get("sha256") == sha256_bytes(raw):
                    fetched_at = prev.get("fetched_at_utc") or fetched_at
                    http_status = prev.get("http_status", "")
                    final_url = prev.get("final_url") or url
                    content_type = prev.get("content_type", "")
                    if prev.get("error"):
                        status = prev.get("status") or "cached_error"
                        error = prev.get("error", "")
                if raw and is_blocked_page(raw, content_type):
                    status = "blocked_page"
                    error = error or "cached_waf_challenge"
                    source_blocked = True
            else:
                last_error = ""
                for attempt in range(2):
                    try:
                        resp = session.get(url, timeout=(10, timeout), allow_redirects=True)
                        live_requests += 1
                        http_status = resp.status_code
                        final_url = resp.url
                        content_type = resp.headers.get("Content-Type", "")
                        raw = resp.content
                        if resp.status_code in BLOCKED_HTTP_STATUSES or is_blocked_page(raw, content_type):
                            status = "blocked_http"
                            error = f"http_{resp.status_code}"
                            source_blocked = True
                        elif resp.status_code >= 500 and attempt == 0:
                            raise requests.HTTPError(f"http_{resp.status_code}")
                        elif resp.status_code != 200:
                            status = "http_error"
                            error = f"http_{resp.status_code}"
                        else:
                            status = "ok"
                            error = ""
                        break
                    except requests.RequestException as exc:
                        last_error = f"{type(exc).__name__}:{exc}"
                        if attempt == 0:
                            time.sleep(2.0)
                            continue
                        status = "fetch_error"
                        error = last_error
                        raw = None
                if raw is not None:
                    atomic_write_bytes(cache_path, raw)
                # Be deliberately serial and modest with live requests only.
                if delay > 0:
                    time.sleep(delay + random.uniform(0.0, max(0.0, jitter)))

            if raw is not None and not from_cache:
                digest = sha256_bytes(raw)
            elif raw is not None:
                digest = sha256_bytes(raw)
            else:
                digest = ""

            if raw is None:
                # No raw evidence file exists for a failed request.
                rel_cache = ""

            row = {
                "source": source,
                "symbol": spec["symbol"],
                "index": index,
                "url": url,
                "cache_file": rel_cache,
                "http_status": http_status,
                "final_url": final_url,
                "from_cache": "1" if from_cache else "0",
                "fetched_at_utc": fetched_at,
                "sha256": digest,
                "bytes": len(raw) if raw is not None else 0,
                "status": status,
                "error": error,
            }
            rows.append(row)

    # Preserve manifest rows for sources not selected in this invocation.
    selected_set = set(selected_sources)
    present_keys = {(r["source"], int(r["index"]), r["url"]) for r in rows}
    for key, old_row in old.items():
        if key[0] in selected_set or key in present_keys:
            continue
        rows.append(
            {
                "source": old_row.get("source", key[0]),
                "symbol": old_row.get("symbol", SOURCE_SPECS.get(key[0], {}).get("symbol", "")),
                "index": int(old_row.get("index", key[1])),
                "url": old_row.get("url", key[2]),
                "cache_file": old_row.get("cache_file", ""),
                "http_status": old_row.get("http_status", ""),
                "final_url": old_row.get("final_url", key[2]),
                "from_cache": old_row.get("from_cache", "1"),
                "fetched_at_utc": old_row.get("fetched_at_utc", ""),
                "sha256": old_row.get("sha256", ""),
                "bytes": old_row.get("bytes", 0),
                "status": old_row.get("status", ""),
                "error": old_row.get("error", ""),
            }
        )
    rows.sort(key=lambda r: (SOURCE_ORDER.index(r["source"]), int(r["index"])))

    fieldnames = [
        "source",
        "symbol",
        "index",
        "url",
        "cache_file",
        "http_status",
        "final_url",
        "from_cache",
        "fetched_at_utc",
        "sha256",
        "bytes",
        "status",
        "error",
    ]
    tmp = manifest_path.with_name(f".{manifest_path.name}.{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, manifest_path)
    print(
        f"Fetched/cached {len(rows)} curated URLs "
        f"({live_requests} live requests, {len(rows) - live_requests} from cache)."
    )
    return rows


SH_TZ = dt.timezone(dt.timedelta(hours=8))
TARGET_SYMBOL_ORDER = ["AP", "CJ", "PK", "b", "ao"]
NUM_RE = r"(?:\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)"
PRICE_RE = re.compile(
    rf"(?P<low>{NUM_RE})"
    r"(?:\s*(?:-|–|—|~|～|至|到)\s*(?P<high>" + NUM_RE + r"))?"
    r"\s*(?P<unit>元\s*/\s*(?:斤|公斤|千克|kg|KG|吨|t))"
)
PRICE_RE_AFTER_LABEL = PRICE_RE


def parse_iso_datetime(value: str) -> dt.datetime | None:
    s = (value or "").strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        parsed = dt.datetime.fromisoformat(s)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(SH_TZ).replace(tzinfo=None)
    return parsed


def parse_datetime_text(value: str) -> tuple[dt.datetime | None, bool]:
    """Parse YYYY-MM-DD HH:MM[:SS]; return (datetime, had_explicit_seconds)."""
    m = re.search(
        r"(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})[ T]"
        r"(?P<h>\d{2}):(?P<mi>\d{2})(?::(?P<s>\d{2}))?",
        value or "",
    )
    if not m:
        return None, False
    sec = int(m.group("s") or 0)
    try:
        out = dt.datetime(
            int(m.group("y")),
            int(m.group("m")),
            int(m.group("d")),
            int(m.group("h")),
            int(m.group("mi")),
            sec,
        )
    except ValueError:
        return None, False
    return out, m.group("s") is not None


def fmt_dt(value: dt.datetime | None) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S") if value is not None else ""


def canon_unit(unit: str) -> str:
    s = re.sub(r"\s+", "", unit or "")
    mapping = {
        "元/千克": "元/公斤",
        "元/kg": "元/公斤",
        "元/KG": "元/公斤",
        "元/t": "元/吨",
    }
    return mapping.get(s, s)


def decimal_from_text(value: str) -> Decimal:
    return Decimal((value or "").replace(",", ""))


def fmt_decimal(value: Decimal) -> str:
    s = format(value, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def fmt_float(value: float | None) -> str:
    if value is None:
        return ""
    return fmt_decimal(decimal_from_text(f"{value:.10f}"))


def split_segments(text: str) -> list[str]:
    return [s.strip() for s in re.split(r"[，,；;。\n\r]+", text or "") if s.strip()]


def excerpt_around(text: str, start: int, end: int, pad: int = 70, limit: int = 420) -> str:
    return normalize_space(text[max(0, start - pad) : min(len(text), end + pad)])[:limit]


def walk_json(obj: Any):
    if isinstance(obj, dict):
        yield obj
        for val in obj.values():
            yield from walk_json(val)
    elif isinstance(obj, list):
        for val in obj:
            yield from walk_json(val)


def extract_json_ld(soup: BeautifulSoup) -> list[Any]:
    docs: list[Any] = []
    for script in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
        text = script.string or script.get_text()
        if not text or not text.strip():
            continue
        try:
            docs.append(json.loads(text))
        except json.JSONDecodeError:
            continue
    return docs


def json_ld_dates(soup: BeautifulSoup) -> tuple[dt.datetime | None, dt.datetime | None]:
    published = None
    modified = None
    for doc in extract_json_ld(soup):
        for node in walk_json(doc):
            if published is None and node.get("datePublished"):
                published = parse_iso_datetime(str(node["datePublished"]))
            if modified is None and node.get("dateModified"):
                modified = parse_iso_datetime(str(node["dateModified"]))
            if published is not None and modified is not None:
                return published, modified
    return published, modified


def clean_meta_description(desc: str, title: str) -> str:
    desc = normalize_space(desc)
    if title and desc.startswith(title):
        rest = desc[len(title) :].lstrip(" ,，:：-—")
        if rest:
            return rest
    return desc


def _remove_and_text(node: Any, remove_selectors: list[str]) -> str:
    if node is None:
        return ""
    frag = BeautifulSoup(str(node), "lxml")
    for selector in remove_selectors:
        for bad in frag.select(selector):
            bad.decompose()
    for bad in frag.find_all(["script", "style", "noscript"]):
        bad.decompose()
    return normalize_space(frag.get_text("", strip=True))


def extract_mysteel_doc(raw: bytes, url: str, content_type: str = "") -> dict[str, Any]:
    html = decode_html(raw, content_type)
    soup = BeautifulSoup(html, "lxml")
    h1 = soup.select_one("h1.article-tit, #content-title")
    if h1:
        title = normalize_space(h1.get_text(" ", strip=True))
    else:
        meta_title = soup.find("meta", attrs={"name": "detailTit"})
        if meta_title and meta_title.get("content"):
            title = normalize_space(meta_title["content"])
        elif soup.title:
            title = re.sub(r"_我的钢铁网.*$", "", soup.title.get_text(" ", strip=True)).strip()
        else:
            title = ""

    meta_desc_tag = soup.find("meta", attrs={"name": "description"})
    meta_desc = clean_meta_description(
        meta_desc_tag.get("content", "") if meta_desc_tag else "",
        title,
    )
    ai_node = soup.select_one("#articleAiSummaryInner")
    ai_summary = ""
    if ai_node:
        ai_summary = normalize_space(ai_node.get_text("", strip=True))
    if not ai_summary:
        ai_holder = soup.select_one("[data-ai-content-summary]")
        if ai_holder and ai_holder.get("data-ai-content-summary"):
            ai_summary = normalize_space(ai_holder["data-ai-content-summary"])

    body_node = soup.select_one("#text, .content-text, .article-content")
    body_text = _remove_and_text(
        body_node,
        [".ai-summary", ".copyright", ".editorBox", ".share-tool-ai-summary"],
    )
    if body_text:
        content_text = body_text
        content_source = "article_body"
    elif ai_summary:
        content_text = ai_summary
        content_source = "ai_summary"
    else:
        content_text = meta_desc
        content_source = "meta_description"

    meta_pub_tag = soup.find("meta", attrs={"name": "publish"})
    meta_pub = None
    if meta_pub_tag:
        m = re.search(
            r"published at (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})",
            meta_pub_tag.get("content", ""),
        )
        if m:
            meta_pub, _ = parse_datetime_text(m.group(1))
    ld_pub, ld_mod = json_ld_dates(soup)
    ptime_node = soup.select_one(".publish-time")
    visible_raw = normalize_space(ptime_node.get_text(" ", strip=True)) if ptime_node else ""
    visible_dt, _visible_sec = parse_datetime_text(visible_raw)

    timestamp_conflict = False
    timestamp_notes: list[str] = []
    if meta_pub:
        timestamp_notes.append(f"meta_publish={fmt_dt(meta_pub)}")
    if ld_pub:
        timestamp_notes.append(f"ld_datePublished={fmt_dt(ld_pub)}")
    if ld_mod:
        timestamp_notes.append(f"ld_dateModified={fmt_dt(ld_mod)}")
    if visible_raw:
        timestamp_notes.append(f"visible_publish_time={visible_raw}")

    chosen: dt.datetime | None = None
    ts_source = ""
    if ld_pub is not None and visible_dt is not None:
        if ld_pub.strftime("%Y-%m-%d %H:%M") == visible_dt.strftime("%Y-%m-%d %H:%M"):
            chosen = ld_pub
            ts_source = "json_ld_datePublished+visible_publish_time"
        else:
            timestamp_conflict = True
            chosen = visible_dt
            ts_source = "visible_publish_time(timestamp_conflict)"
    elif ld_pub is not None:
        chosen = ld_pub
        ts_source = "json_ld_datePublished"
    elif meta_pub is not None and visible_dt is not None:
        if meta_pub.strftime("%Y-%m-%d %H:%M") == visible_dt.strftime("%Y-%m-%d %H:%M"):
            chosen = meta_pub
            ts_source = "meta_publish+visible_publish_time"
        else:
            chosen = visible_dt
            ts_source = "visible_publish_time_minute"
            timestamp_notes.append("meta_publish_minute_differs")
    elif visible_dt is not None:
        chosen = visible_dt
        ts_source = "visible_publish_time"
    elif meta_pub is not None:
        chosen = meta_pub
        ts_source = "meta_publish"
    if chosen is not None and not ts_source:
        ts_source = "unknown"

    tax_mentions = sorted(set(re.findall(r"不含税|含税|承兑|现金", content_text)))
    return {
        "url": url,
        "title": title,
        "published_dt": chosen,
        "published_at": fmt_dt(chosen),
        "timestamp_source": ts_source,
        "timestamp_conflict": timestamp_conflict,
        "timestamp_notes": "; ".join(timestamp_notes),
        "content_text": content_text,
        "content_source": content_source,
        "body_text": body_text,
        "ai_summary": ai_summary,
        "meta_description": meta_desc,
        "tax_mentions": tax_mentions,
    }


def extract_smm_doc(raw: bytes, url: str, content_type: str = "") -> dict[str, Any]:
    html = decode_html(raw, content_type)
    soup = BeautifulSoup(html, "lxml")
    if soup.title:
        title = soup.title.get_text(" ", strip=True)
        title = re.sub(r"_(?:有色快讯|快讯)?-?上海有色网.*$", "", title).strip()
        title = re.sub(r"_上海有色网.*$", "", title).strip()
    else:
        title = ""
    content_node = soup.select_one('[class*="detail_newsLiveDetailContentText"]')
    if content_node is None:
        content_node = soup.select_one('[class*="detail_newsLiveDetailContent"]')
    content_text = normalize_space(content_node.get_text("", strip=True)) if content_node else ""
    wrapper = soup.select_one('[class*="wrapper-left-content"]')
    wrapper_text = normalize_space(wrapper.get_text(" ", strip=True)) if wrapper else ""
    visible_raw = ""
    m_vis = re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", wrapper_text)
    if m_vis:
        visible_raw = m_vis.group(0)
    visible_dt, _ = parse_datetime_text(visible_raw)
    unix_dt = None
    m_unix = re.search(r'"pubTimestamp"\s*:\s*(\d{10})', html)
    if m_unix:
        unix_dt = dt.datetime.fromtimestamp(int(m_unix.group(1)), SH_TZ).replace(tzinfo=None)

    timestamp_conflict = False
    if visible_dt is not None and unix_dt is not None and visible_dt != unix_dt:
        timestamp_conflict = True
    if visible_dt is not None:
        chosen = visible_dt
        ts_source = "visible_timestamp"
        if unix_dt == visible_dt:
            ts_source = "pubTimestamp+visible_timestamp"
    elif unix_dt is not None:
        chosen = unix_dt
        ts_source = "pubTimestamp"
    else:
        chosen = None
        ts_source = ""
    notes = []
    if visible_dt:
        notes.append(f"visible={fmt_dt(visible_dt)}")
    if unix_dt:
        notes.append(f"pubTimestamp={fmt_dt(unix_dt)}")
    if timestamp_conflict:
        notes.append("visible_and_pubTimestamp_differ")

    tax_mentions = sorted(set(re.findall(r"不含税|含税|承兑|现金", content_text)))
    return {
        "url": url,
        "title": title,
        "published_dt": chosen,
        "published_at": fmt_dt(chosen),
        "timestamp_source": ts_source,
        "timestamp_conflict": timestamp_conflict,
        "timestamp_notes": "; ".join(notes),
        "content_text": content_text,
        "content_source": "smm_detail_content" if content_text else "missing",
        "body_text": content_text,
        "ai_summary": "",
        "meta_description": "",
        "tax_mentions": tax_mentions,
    }


def parse_page_doc(source: str, raw: bytes, url: str) -> dict[str, Any]:
    if source == "aosmm":
        return extract_smm_doc(raw, url)
    return extract_mysteel_doc(raw, url)


def find_date_matches(text: str, default_year: int | None) -> list[dict[str, Any]]:
    matches: list[dict[str, Any]] = []
    full_re = re.compile(
        r"(?P<y>20\d{2})\s*[年/\-.]\s*(?P<m>\d{1,2})\s*[月/\-.]\s*(?P<d>\d{1,2})\s*日?"
    )
    compact_re = re.compile(r"(?<!\d)(?P<y>20\d{2})(?P<m>\d{2})(?P<d>\d{2})(?!\d)")
    md_re = re.compile(r"(?<![\d])(?P<m>\d{1,2})\s*月\s*(?P<d>\d{1,2})\s*日")
    for m in full_re.finditer(text or ""):
        try:
            date_obj = dt.date(int(m.group("y")), int(m.group("m")), int(m.group("d")))
        except ValueError:
            continue
        matches.append(
            {
                "start": m.start(),
                "date": date_obj,
                "raw": m.group(0),
                "explicit_year": True,
            }
        )
    for m in compact_re.finditer(text or ""):
        try:
            date_obj = dt.date(int(m.group("y")), int(m.group("m")), int(m.group("d")))
        except ValueError:
            continue
        matches.append(
            {
                "start": m.start(),
                "date": date_obj,
                "raw": m.group(0),
                "explicit_year": True,
            }
        )
    for m in md_re.finditer(text or ""):
        if default_year is None:
            continue
        try:
            date_obj = dt.date(default_year, int(m.group("m")), int(m.group("d")))
        except ValueError:
            continue
        matches.append(
            {
                "start": m.start(),
                "date": date_obj,
                "raw": m.group(0),
                "explicit_year": False,
            }
        )
    # Prefer a full/compact match when it starts at the same place as a 月日 match.
    matches.sort(key=lambda x: (x["start"], 0 if x["explicit_year"] else 1))
    dedup: list[dict[str, Any]] = []
    seen_starts: set[int] = set()
    for item in matches:
        if item["start"] in seen_starts:
            continue
        seen_starts.add(item["start"])
        dedup.append(item)
    return dedup


def determine_trade_date(
    doc: dict[str, Any],
) -> tuple[dt.date | None, str, bool, str]:
    """Return (actual_date, date_source, has_explicit_year, raw_date_text)."""
    pub_dt: dt.datetime | None = doc.get("published_dt")
    default_year = pub_dt.year if pub_dt else None
    title_matches = find_date_matches(doc.get("title", ""), default_year)
    if title_matches:
        item = title_matches[0]
        return item["date"], "title_date", item["explicit_year"], item["raw"]
    content_matches = find_date_matches(doc.get("content_text", ""), default_year)
    if content_matches:
        item = content_matches[0]
        return item["date"], "content_date", item["explicit_year"], item["raw"]
    return None, "missing", False, ""


def build_candidate(
    source: str,
    price_match: re.Match[str],
    *,
    raw_grade_text: str,
    raw_location_text: str,
    excerpt: str,
    notes: str = "",
) -> dict[str, Any]:
    spec = SOURCE_SPECS[source]
    low_text = price_match.group("low")
    high_text = price_match.group("high")
    try:
        low_d = decimal_from_text(low_text)
        high_d = decimal_from_text(high_text) if high_text else low_d
    except Exception:
        low_d = decimal_from_text("0")
        high_d = decimal_from_text("0")
    raw_unit = normalize_space(price_match.group("unit"))
    raw_price_text = normalize_space(price_match.group(0))
    price_kind = "range_midpoint" if high_text else "point"
    midpoint = (low_d + high_d) / 2
    errors: list[str] = []
    if low_d <= 0 or high_d < low_d:
        errors.append("invalid_price_or_range")
    if canon_unit(raw_unit) != canon_unit(spec["raw_unit"]):
        errors.append(f"unexpected_unit:{raw_unit}")
    normalized = None
    if not errors:
        normalized = float(midpoint) * float(spec["unit_factor"])
    return {
        "raw_low": fmt_decimal(low_d),
        "raw_high": fmt_decimal(high_d),
        "raw_midpoint": fmt_decimal(midpoint),
        "raw_price_text": raw_price_text,
        "raw_unit": raw_unit,
        "raw_grade_text": raw_grade_text,
        "raw_location_text": raw_location_text,
        "price_kind": price_kind,
        "spot_price": normalized,
        "unit": spec["normalized_unit"],
        "extract_reason": ";".join(errors),
        "extract_notes": notes.strip(),
        "excerpt": excerpt,
    }


def choose_single_candidate(
    source: str,
    candidates: list[dict[str, Any]],
    notes: str = "",
) -> tuple[dict[str, Any] | None, str, str]:
    if not candidates:
        return None, "", notes
    unique_keys: list[tuple[Any, ...]] = []
    for cand in candidates:
        key = (
            cand["raw_low"],
            cand["raw_high"],
            canon_unit(cand["raw_unit"]),
            cand["spot_price"],
        )
        if key not in unique_keys:
            unique_keys.append(key)
    if len(unique_keys) > 1:
        texts = " | ".join(dict.fromkeys(c["raw_price_text"] for c in candidates))
        first = candidates[0]
        first["extract_reason"] = "ambiguous_multiple_target_quotes"
        first["extract_notes"] = (first["extract_notes"] + "; " + notes).strip("; ")
        first["raw_price_text"] = texts[:400]
        return first, first["extract_reason"], first["extract_notes"]
    return candidates[0], "", (candidates[0]["extract_notes"] + "; " + notes).strip("; ")


def extract_candidate(source: str, doc: dict[str, Any]) -> tuple[dict[str, Any] | None, str, str]:
    text = doc.get("content_text", "") or ""
    title = doc.get("title", "") or ""
    context = title + " " + text

    if source == "qixia":
        if "栖霞" not in context:
            return None, "location_not_qixia", "正文/标题未出现山东栖霞"
        candidates: list[dict[str, Any]] = []
        saw_target_label = False
        saw_excluded_grade = False
        for seg in split_segments(text):
            if "80#" not in seg and not re.search(r"80\s*#", seg):
                continue
            m_grade = re.search(r"80\s*#\s*一二级", seg)
            if not m_grade:
                if "半片红" in seg or "统货" in seg or re.search(r"80\s*#\s*以上", seg):
                    saw_excluded_grade = True
                continue
            saw_target_label = True
            # Explicitly exclude 半片红/统货 subgrades, even if in the same clause.
            if "半片红" in seg or "统货" in seg:
                saw_excluded_grade = True
                continue
            pm = PRICE_RE.search(seg, m_grade.start())
            if not pm:
                pm = PRICE_RE.search(seg)
            if not pm:
                continue
            cand = build_candidate(
                source,
                pm,
                raw_grade_text="80#一二级",
                raw_location_text="山东栖霞",
                excerpt=excerpt_around(seg, pm.start(), pm.end()),
            )
            candidates.append(cand)
        if not candidates:
            if saw_excluded_grade:
                return None, "target_grade_not_found", "仅见半片红/统货/80#以上等非目标等级"
            if saw_target_label:
                return None, "target_grade_price_not_found", "见80#一二级但未找到对应价格和单位"
            return None, "target_grade_not_found", "未找到80#一二级"
        return choose_single_candidate(source, candidates)

    if source == "cuier":
        if "崔尔庄" not in context:
            return None, "location_not_cuier", "正文/标题未出现河北崔尔庄"
        candidates = []
        saw_other_grade = False
        for seg in split_segments(text):
            if "一级" not in seg:
                if any(g in seg for g in ("特级", "二级", "三级", "四级", "统货")):
                    saw_other_grade = True
                continue
            # Avoid clauses that mix several grades without clause-level separation.
            other_grades = [g for g in ("特级", "二级", "三级", "四级", "统货") if g in seg]
            m_label = re.search(r"一级", seg)
            if not m_label:
                continue
            rest = seg[m_label.end() :]
            pm = PRICE_RE.search(rest)
            if not pm:
                continue
            before_price = rest[: pm.start()]
            if other_grades or any(g in before_price for g in other_grades):
                saw_other_grade = True
                continue
            cand = build_candidate(
                source,
                pm,
                raw_grade_text="一级灰枣",
                raw_location_text="河北崔尔庄",
                excerpt=excerpt_around(seg, m_label.start(), pm.end()),
            )
            candidates.append(cand)
        if not candidates:
            if saw_other_grade:
                return None, "target_grade_not_found", "仅见其他等级或混等多等级报价"
            return None, "target_grade_not_found", "未找到一级灰枣报价"
        return choose_single_candidate(source, candidates)

    if source == "huasheng":
        if "河南" not in context:
            return None, "location_not_henan", "正文/标题未出现河南"
        candidates = []
        saw_contract_only = False
        for m_oil in re.finditer("油料米", text):
            start = m_oil.start()
            end_match = re.search(r"[；;。\n\r]", text[start:])
            end = start + end_match.start() if end_match else len(text)
            chunk = text[start:end]
            if "统货" in chunk:
                continue
            m_main = re.search(r"主流成交价(?:格)?", chunk)
            if not m_main:
                if "合同" in chunk:
                    saw_contract_only = True
                continue
            pm = PRICE_RE.search(chunk, m_main.end())
            if not pm:
                continue
            cand = build_candidate(
                source,
                pm,
                raw_grade_text="油料米主流成交价",
                raw_location_text="河南",
                excerpt=excerpt_around(chunk, m_main.start(), pm.end()),
            )
            candidates.append(cand)
        if not candidates:
            if saw_contract_only:
                return None, "oilseed_contract_only_no_mainstream", "仅见油料米合同价，缺实际主流成交价"
            return None, "oilseed_mainstream_quote_not_found", "未找到油料米实际主流成交价"
        return choose_single_candidate(source, candidates)

    if source == "dadou":
        if "进口大豆" not in context:
            return None, "target_import_soybean_not_found", "正文/标题未出现进口大豆"
        candidates = []
        other_ports = ("天津港", "天津港口", "日照港", "连云港", "董家口", "岚山港", "防城港", "张家港")
        saw_qingdao = False
        for seg in split_segments(text):
            if "青岛港" not in seg:
                continue
            saw_qingdao = True
            if any(p in seg for p in other_ports):
                continue
            if "净粮" not in seg:
                continue
            pm = PRICE_RE.search(seg)
            if not pm:
                continue
            cand = build_candidate(
                source,
                pm,
                raw_grade_text="进口大豆净粮",
                raw_location_text="青岛港",
                excerpt=excerpt_around(seg, pm.start(), pm.end()),
            )
            candidates.append(cand)
        if not candidates:
            if saw_qingdao:
                return None, "qingdao_netgrain_quote_not_found", "见青岛港但缺净粮价格或与其他港口混列"
            return None, "qingdao_port_not_found", "未找到青岛港进口大豆净粮报价"
        return choose_single_candidate(source, candidates)

    if source == "aosmm":
        if "基差日报" in text or ("升水" in text and not re.search(r"指数\s*(?:报|为)?\s*[\d,]", text)):
            return None, "basis_report_not_spot_index", "SMM基差/升水日报不是现货指数报价"
        candidates = []
        nat_re = re.compile(
            r"(?P<label>SMM氧化铝(?:现货)?指数)\s*(?:报|为|均价)?\s*[:：]?\s*"
            r"(?P<price>" + PRICE_RE.pattern + r")"
        )
        for m in nat_re.finditer(text):
            prefix = text[max(0, m.start() - 8) : m.start()]
            if re.search(r"(?:山东|河南|山西|贵州|广西|地区)$", prefix):
                continue
            pm = PRICE_RE.search(m.group("price"))
            if not pm:
                continue
            cand = build_candidate(
                source,
                pm,
                raw_grade_text="SMM氧化铝指数（全国）",
                raw_location_text="全国",
                excerpt=excerpt_around(text, m.start(), m.end()),
            )
            candidates.append(cand)
        if not candidates:
            if "氧化铝指数" in text:
                return None, "target_national_index_not_found", "仅有区域指数或未找到全国SMM氧化铝指数数值"
            return None, "target_national_index_not_found", "未找到SMM氧化铝指数数值"
        return choose_single_candidate(source, candidates)

    raise ValueError(f"unknown source: {source}")


def _load_cache_bytes(cache_file: str, out_dir: Path) -> bytes | None:
    if not cache_file:
        return None
    path = Path(cache_file)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    if not path.exists():
        path = out_dir / cache_file
    if not path.exists():
        return None
    return path.read_bytes()


def evaluate_page(source: str, manifest_row: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    spec = SOURCE_SPECS[source]
    url = manifest_row.get("url", "")
    cache_file = manifest_row.get("cache_file", "") or ""
    fetch_status = manifest_row.get("status", "") or ""
    index = int(manifest_row.get("index", 0) or 0)
    base: dict[str, Any] = {
        "source": source,
        "symbol": spec["symbol"],
        "index": index,
        "url": url,
        "cache_file": cache_file,
        "title": "",
        "published_at": "",
        "published_dt": None,
        "timestamp_source": "",
        "timestamp_notes": "",
        "timestamp_conflict": False,
        "content_text": "",
        "content_source": "",
        "trade_date": "",
        "actual_date": "",
        "date_source": "missing",
        "raw_date_text": "",
        "candidate": None,
        "extract_reason": "",
        "extract_notes": "",
        "status": "reference",
        "reason": "",
        "notes": "",
        "tax_mentions": [],
    }
    if fetch_status != "ok":
        base["reason"] = f"fetch_issue:{fetch_status or 'missing'}"
        base["notes"] = manifest_row.get("error", "")
        return base
    raw = _load_cache_bytes(cache_file, out_dir)
    if raw is None:
        base["reason"] = "missing_cache_file"
        base["notes"] = f"cached evidence not found: {cache_file}"
        return base
    if is_blocked_page(raw):
        base["reason"] = "blocked_waf_or_challenge"
        base["notes"] = "raw cache is a WAF/challenge page, not a bulletin"
        return base
    try:
        doc = parse_page_doc(source, raw, url)
    except Exception as exc:  # pragma: no cover - defensive
        base["reason"] = "page_parse_error"
        base["notes"] = f"{type(exc).__name__}:{exc}"
        return base
    base.update(
        {
            "title": doc.get("title", ""),
            "published_at": doc.get("published_at", ""),
            "published_dt": doc.get("published_dt"),
            "timestamp_source": doc.get("timestamp_source", ""),
            "timestamp_notes": doc.get("timestamp_notes", ""),
            "timestamp_conflict": bool(doc.get("timestamp_conflict")),
            "content_text": doc.get("content_text", ""),
            "content_source": doc.get("content_source", ""),
            "tax_mentions": doc.get("tax_mentions", []),
        }
    )
    actual_date, date_source, _explicit_year, raw_date_text = determine_trade_date(doc)
    date_iso = actual_date.isoformat() if actual_date is not None else ""
    base["trade_date"] = date_iso
    base["actual_date"] = date_iso
    base["date_source"] = date_source
    base["raw_date_text"] = raw_date_text

    candidate, extract_reason, extract_notes = extract_candidate(source, doc)
    base["extract_reason"] = extract_reason
    base["extract_notes"] = extract_notes
    if candidate is not None:
        base["candidate"] = candidate
        base["extract_reason"] = candidate.get("extract_reason", "") or extract_reason
        base["extract_notes"] = candidate.get("extract_notes", "") or extract_notes

    pub_dt: dt.datetime | None = doc.get("published_dt")
    listing_date = dt.date.fromisoformat(spec["listing_date"])
    reason = ""
    notes_parts: list[str] = []
    if candidate is None:
        reason = extract_reason or "target_quote_not_found"
    elif candidate.get("extract_reason"):
        reason = candidate["extract_reason"]
    elif doc.get("timestamp_conflict"):
        reason = "timestamp_conflict"
    elif pub_dt is None:
        reason = "timestamp_missing"
        if actual_date is not None:
            notes_parts.append("release time unknown; actual date only")
    elif actual_date is None:
        reason = "trade_date_missing_or_ambiguous"
    elif pub_dt.date() != actual_date:
        reason = "published_not_on_trade_date"
    elif pub_dt.time() > CUTOFF:
        reason = "late_release_after_1800"
    elif actual_date < listing_date or actual_date < MIN_DATE or actual_date > MAX_DATE:
        reason = "outside_listing_or_date_window"
    else:
        base["status"] = "candidate"
        base["reason"] = ""
        return base

    base["status"] = "reference"
    base["reason"] = reason
    if doc.get("timestamp_notes"):
        notes_parts.append(doc["timestamp_notes"])
    if base.get("extract_notes"):
        notes_parts.append(base["extract_notes"])
    if base.get("tax_mentions"):
        notes_parts.append("tax_text=" + "/".join(base["tax_mentions"]))
    base["notes"] = "; ".join(p for p in notes_parts if p)
    return base


def _write_csv_atomic(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in fieldnames})
    os.replace(tmp, path)


def _candidate_reference_row(ev: dict[str, Any], reason: str, extra_notes: str = "") -> dict[str, Any]:
    spec = SOURCE_SPECS[ev["source"]]
    cand = ev.get("candidate")
    notes_parts: list[str] = []
    for raw_notes in (ev.get("timestamp_notes", ""), ev.get("notes", ""), extra_notes):
        for part in (raw_notes or "").split("; "):
            part = part.strip()
            if part and part not in notes_parts:
                notes_parts.append(part)
    notes = "; ".join(p for p in notes_parts if p)
    if ev.get("reason") == "timestamp_missing" and ev.get("actual_date"):
        if "release time unknown; actual date only" not in notes:
            notes = ("release time unknown; actual date only; " + notes).strip("; ")
    row = {
        "symbol": spec["symbol"],
        "trade_date": ev.get("trade_date", ""),
        "spot_price": fmt_float(cand.get("spot_price")) if cand else "",
        "unit": spec["normalized_unit"] if cand and cand.get("spot_price") is not None else "",
        "published_at": ev.get("published_at", ""),
        "source": spec["source_name"],
        "url": ev.get("url", ""),
        "grade": spec["grade"] if cand else "",
        "location": spec["location"] if cand else "",
        "tax": spec["tax"] if cand else "",
        "evidence": ev.get("cache_file", ""),
        "reason": reason,
        "raw_low": cand.get("raw_low", "") if cand else "",
        "raw_high": cand.get("raw_high", "") if cand else "",
        "raw_price_text": cand.get("raw_price_text", "") if cand else "",
        "raw_unit": cand.get("raw_unit", "") if cand else "",
        "price_kind": cand.get("price_kind", "") if cand else "",
        "content_source": ev.get("content_source", ""),
        "actual_date": ev.get("actual_date", ""),
        "notes": notes,
        "content_excerpt": (
            cand.get("excerpt", "") if cand else normalize_space(ev.get("content_text", ""))[:300]
        ),
    }
    return row


def build_outputs(
    out_dir: Path = OUT_DIR,
    manifest_rows: list[dict[str, Any]] | None = None,
    *,
    write: bool = True,
) -> dict[str, Any]:
    if manifest_rows is None:
        manifest_path = out_dir / "fetch_manifest.csv"
        if not manifest_path.exists():
            raise FileNotFoundError(f"missing fetch manifest: {manifest_path}")
        with manifest_path.open("r", encoding="utf-8", newline="") as fh:
            manifest_rows = list(csv.DictReader(fh))
    manifest_rows = sorted(
        manifest_rows,
        key=lambda r: (
            SOURCE_ORDER.index(r["source"]) if r.get("source") in SOURCE_ORDER else 99,
            int(r.get("index", 0) or 0),
        ),
    )
    evaluated = [evaluate_page(r["source"], r, out_dir) for r in manifest_rows]
    candidates_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ev in evaluated:
        if ev["status"] == "candidate":
            key = (ev["symbol"], ev["trade_date"])
            candidates_by_key.setdefault(key, []).append(ev)

    primary_evs: dict[tuple[str, str], dict[str, Any]] = {}
    duplicate_evs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    conflict_evs: list[tuple[dict[str, Any], str]] = []
    for key, evs in candidates_by_key.items():
        # Distinct normalized prices = genuine conflict; identical values = duplicate feed.
        price_groups: dict[str, list[dict[str, Any]]] = {}
        for ev in evs:
            cand = ev["candidate"]
            price_key = fmt_float(cand.get("spot_price"))
            price_groups.setdefault(price_key, []).append(ev)
        if len(price_groups) > 1:
            detail = ", ".join(
                f"{price}={len(group)}x" for price, group in sorted(price_groups.items())
            )
            for ev in evs:
                conflict_evs.append((ev, detail))
            continue
        ordered = sorted(
            evs,
            key=lambda ev: (
                fmt_dt(ev.get("published_dt")),
                ev.get("index", 0),
                ev.get("url", ""),
            ),
        )
        primary = ordered[0]
        primary_evs[key] = primary
        for dup in ordered[1:]:
            duplicate_evs.append((dup, primary))

    duplicate_ids = {id(ev) for ev, _primary in duplicate_evs}
    conflict_ids = {id(ev) for ev, _detail in conflict_evs}
    quote_rows: list[dict[str, Any]] = []
    range_rows: list[dict[str, Any]] = []
    for key, ev in primary_evs.items():
        spec = SOURCE_SPECS[ev["source"]]
        cand = ev["candidate"]
        quote_row = {
            "symbol": spec["symbol"],
            "trade_date": ev["trade_date"],
            "spot_price": fmt_float(cand["spot_price"]),
            "unit": spec["normalized_unit"],
            "published_at": ev["published_at"],
            "source": spec["source_name"],
            "url": ev["url"],
            "grade": spec["grade"],
            "location": spec["location"],
            "tax": spec["tax"],
            "evidence": ev["cache_file"],
        }
        quote_rows.append(quote_row)
        range_rows.append(
            {
                "symbol": spec["symbol"],
                "trade_date": ev["trade_date"],
                "price_kind": cand["price_kind"],
                "raw_low": cand["raw_low"],
                "raw_high": cand["raw_high"],
                "raw_midpoint": cand["raw_midpoint"],
                "raw_price_text": cand["raw_price_text"],
                "raw_unit": cand["raw_unit"],
                "raw_location_text": cand["raw_location_text"],
                "raw_grade_text": cand["raw_grade_text"],
                "spot_price": fmt_float(cand["spot_price"]),
                "unit": spec["normalized_unit"],
                "published_at": ev["published_at"],
                "source": spec["source_name"],
                "url": ev["url"],
                "evidence": ev["cache_file"],
                "content_excerpt": cand.get("excerpt", ""),
            }
        )
    quote_rows.sort(
        key=lambda r: (
            TARGET_SYMBOL_ORDER.index(r["symbol"]) if r["symbol"] in TARGET_SYMBOL_ORDER else 99,
            r["trade_date"],
            r["source"],
        )
    )
    range_rows.sort(
        key=lambda r: (
            TARGET_SYMBOL_ORDER.index(r["symbol"]) if r["symbol"] in TARGET_SYMBOL_ORDER else 99,
            r["trade_date"],
            r["source"],
        )
    )

    reference_entries: list[tuple[int, dict[str, Any]]] = []
    for ev in evaluated:
        source_rank = SOURCE_ORDER.index(ev["source"]) if ev["source"] in SOURCE_ORDER else 99
        if ev["status"] == "candidate":
            if id(ev) in duplicate_ids:
                primary = next(p for d, p in duplicate_evs if d is ev)
                row = _candidate_reference_row(
                    ev,
                    "duplicate_same_symbol_date_same_price",
                    f"duplicate of primary {primary['url']}",
                )
                reference_entries.append((source_rank, row))
            elif id(ev) in conflict_ids:
                detail = next(d for c, d in conflict_evs if c is ev)
                row = _candidate_reference_row(
                    ev, "conflicting_same_symbol_date_prices", f"same-day price groups: {detail}"
                )
                reference_entries.append((source_rank, row))
            # Primary quote rows are not repeated in references.csv.
            continue
        row = _candidate_reference_row(ev, ev.get("reason", "reference"))
        reference_entries.append((source_rank, row))
    reference_entries.sort(
        key=lambda item: (
            item[0],
            TARGET_SYMBOL_ORDER.index(item[1]["symbol"])
            if item[1]["symbol"] in TARGET_SYMBOL_ORDER
            else 99,
            item[1]["trade_date"] or "9999-99-99",
            item[1]["url"],
        )
    )
    reference_rows = [row for _rank, row in reference_entries]

    # Per-symbol coverage / exclusion summary.
    per_symbol: dict[str, dict[str, Any]] = {}
    for sym in TARGET_SYMBOL_ORDER:
        rows = [r for r in quote_rows if r["symbol"] == sym]
        dates = [r["trade_date"] for r in rows]
        per_symbol[sym] = {
            "quotes": len(rows),
            "min_trade_date": min(dates) if dates else None,
            "max_trade_date": max(dates) if dates else None,
            "range_midpoint_rows": sum(
                1 for r in range_rows if r["symbol"] == sym and r["price_kind"] == "range_midpoint"
            ),
            "point_rows": sum(
                1 for r in range_rows if r["symbol"] == sym and r["price_kind"] == "point"
            ),
        }
    reason_counts: dict[str, int] = {}
    for row in reference_rows:
        reason_counts[row["reason"]] = reason_counts.get(row["reason"], 0) + 1
    content_source_counts: dict[str, int] = {}
    for ev in evaluated:
        cs = ev.get("content_source") or "unavailable"
        content_source_counts[cs] = content_source_counts.get(cs, 0) + 1
    timestamp_source_counts: dict[str, int] = {}
    for ev in evaluated:
        ts = ev.get("timestamp_source") or "missing"
        timestamp_source_counts[ts] = timestamp_source_counts.get(ts, 0) + 1
    audit = {
        "step": "H",
        "scope": "lead-curated public bulletin URLs only",
        "time_lock": {
            "cutoff_shanghai": "18:00:00",
            "requires_publish_date_equal_trade_date": True,
            "unknown_release_time": "references.csv only, actual date only, never invented timestamps",
        },
        "range_policy": (
            "explicit low-high ranges use midpoint in quotes.csv, labelled range midpoint; "
            "low/high/raw unit preserved in range_details.csv and references.csv"
        ),
        "definitions": {
            "AP": {
                "source": "qixia.txt",
                "benchmark": SOURCE_SPECS["qixia"]["benchmark"],
                "raw_unit": "元/斤",
                "factor_to_cny_per_t": 2000,
                "excluded": ["半片红", "统货", "80#以上等非80#一二级等级"],
            },
            "CJ": {
                "source": "cuier.txt",
                "benchmark": SOURCE_SPECS["cuier"]["benchmark"],
                "raw_unit": "元/公斤",
                "factor_to_cny_per_t": 1000,
                "excluded": ["特级", "二级", "三级", "四级", "统货"],
            },
            "PK": {
                "source": "huasheng.txt",
                "benchmark": SOURCE_SPECS["huasheng"]["benchmark"],
                "raw_unit": "元/吨",
                "factor_to_cny_per_t": 1,
                "excluded": ["通货", "统货", "合同价", "无主流成交价"],
            },
            "b": {
                "source": "dadou.txt",
                "benchmark": SOURCE_SPECS["dadou"]["benchmark"],
                "raw_unit": "元/吨",
                "factor_to_cny_per_t": 1,
                "excluded": ["天津港等其他港口", "非净粮", "非进口大豆"],
            },
            "ao": {
                "source": "aosmm.txt",
                "benchmark": SOURCE_SPECS["aosmm"]["benchmark"],
                "raw_unit": "元/吨",
                "factor_to_cny_per_t": 1,
                "excluded": ["山东/河南/山西/贵州/广西等区域指数", "基差升水日报", "无明确交易日期的周度回顾"],
            },
        },
        "url_counts": {
            source: sum(1 for r in manifest_rows if r["source"] == source)
            for source in SOURCE_ORDER
        },
        "fetch_status_counts": {
            status: sum(1 for r in manifest_rows if r.get("status") == status)
            for status in sorted({r.get("status", "") for r in manifest_rows})
        },
        "rows": {
            "manifest_urls": len(manifest_rows),
            "quotes": len(quote_rows),
            "references": len(reference_rows),
            "range_details": len(range_rows),
        },
        "per_symbol": per_symbol,
        "reference_reason_counts": dict(
            sorted(reason_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        ),
        "duplicates_same_price": len(duplicate_evs),
        "conflicts": [
            {
                "symbol": ev["symbol"],
                "trade_date": ev["trade_date"],
                "url": ev["url"],
                "detail": detail,
            }
            for ev, detail in conflict_evs
        ],
        "content_source_counts": content_source_counts,
        "timestamp_source_counts": timestamp_source_counts,
        "tax_policy": (
            "source pages do not state tax basis in the extracted market sentence; "
            "all emitted grade-level benchmarks are labelled 未注明 (never mixed as different tax bases)"
        ),
    }
    if write:
        out_dir.mkdir(parents=True, exist_ok=True)
        _write_csv_atomic(out_dir / "quotes.csv", QUOTES_COLUMNS, quote_rows)
        _write_csv_atomic(out_dir / "range_details.csv", RANGE_COLUMNS, range_rows)
        _write_csv_atomic(out_dir / "references.csv", REFERENCE_COLUMNS, reference_rows)
        atomic_write_json(
            out_dir / "benchmarks.json",
            {
                "step": "H",
                "symbols": {
                    spec["symbol"]: {
                        "source_list": spec["list_name"],
                        "source": spec["source_name"],
                        "benchmark": spec["benchmark"],
                        "grade": spec["grade"],
                        "location": spec["location"],
                        "raw_unit": spec["raw_unit"],
                        "normalized_unit": spec["normalized_unit"],
                        "unit_factor": spec["unit_factor"],
                        "tax": spec["tax"],
                        "listing_date": spec["listing_date"],
                    }
                    for spec in SOURCE_SPECS.values()
                },
                "range_policy": audit["range_policy"],
                "time_lock": audit["time_lock"],
            },
        )
        atomic_write_json(out_dir / "audit.json", audit)
        if SCRATCH_DIR.exists():
            atomic_write_json(SCRATCH_DIR / "last_run_summary.json", audit)
    result = {
        "quotes": quote_rows,
        "references": reference_rows,
        "range_details": range_rows,
        "evaluated": evaluated,
        "audit": audit,
    }
    print(
        f"H bulletins: {len(manifest_rows)} curated URLs -> "
        f"{len(quote_rows)} quotes, {len(reference_rows)} references; "
        + ", ".join(
            f"{sym}={per_symbol[sym]['quotes']} "
            f"[{per_symbol[sym]['min_trade_date'] or '-'}..{per_symbol[sym]['max_trade_date'] or '-'}]"
            for sym in TARGET_SYMBOL_ORDER
        )
    )
    top_reasons = ", ".join(
        f"{reason}={count}"
        for reason, count in list(audit["reference_reason_counts"].items())[:8]
    )
    print(
        f"ranges={sum(1 for r in range_rows if r['price_kind'] == 'range_midpoint')}; "
        f"duplicates={audit['duplicates_same_price']}; conflicts={len(conflict_evs)}; "
        f"fetch={audit['fetch_status_counts']}; top_exclusions: {top_reasons}"
    )
    return result


def run_collection(
    out_dir: Path = OUT_DIR,
    *,
    refresh: bool = False,
    sources: list[str] | None = None,
    delay: float = 1.2,
    jitter: float = 0.4,
    cache_only: bool = False,
    fetch_only: bool = False,
) -> dict[str, Any]:
    if not cache_only:
        fetch_all(
            out_dir,
            refresh=refresh,
            sources=sources,
            delay=delay,
            jitter=jitter,
        )
    if fetch_only:
        return {}
    return build_outputs(out_dir)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fetch-only", action="store_true", help="only fetch/cache curated pages")
    parser.add_argument(
        "--cache-only",
        action="store_true",
        help="parse already-cached pages and rebuild outputs without network access",
    )
    parser.add_argument("--refresh", action="store_true", help="ignore existing raw cache")
    parser.add_argument(
        "--sources",
        default="",
        help="comma-separated subset of qixia,cuier,huasheng,dadou,aosmm",
    )
    parser.add_argument("--delay", type=float, default=1.2)
    parser.add_argument("--jitter", type=float, default=0.4)
    parser.add_argument("--out-dir", default=str(OUT_DIR))
    args = parser.parse_args(argv)
    sources = [s.strip() for s in args.sources.split(",") if s.strip()] or None
    run_collection(
        Path(args.out_dir),
        refresh=args.refresh,
        sources=sources,
        delay=args.delay,
        jitter=args.jitter,
        cache_only=args.cache_only,
        fetch_only=args.fetch_only,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
