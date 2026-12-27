"""Collect public daily spot benchmarks for SHFE ao and DCE b.

Worker suffix: metals. Only writes under:
  data/raw/rolling/spot8/metals/   (cache, quotes.csv, references.csv, audit.json)
  logs/team-spot8-1227/metals/     (runtime scratch)

Sources:
- ao: SMM (上海有色网) public live flashes indexed by news.smm.cn search.
  Benchmark = SMM Shanxi alumina index (SMM山西氧化铝指数), metallurgical-grade
  alumina spot, CNY/t, tax-inclusive per SMM spot convention.
  Time lock: flash pubTimestamp must fall on the same Shanghai trade date and
  at or before 18:00:00.
- b: Pobo (webnewsdx3.pobo.net.cn) public mirror of the National Grain & Oils
  Information Center / National Grain and Strategic Reserves Data Center daily
  "进口大豆港口分销价" bulletin. Benchmark = 山东日照港 交货价格, CNY/t.
  Time lock: page publish timestamp must fall on the title/trade date and at or
  before 18:00:00. Mislabeled tables and after-cutoff items go to references.

No fabrication, no imputation, no forward fill, no futures-as-spot.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import html as html_lib
import json
import math
import os
import random
import re
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "metals"
CACHE_DIR = OUT_DIR / "cache"
SCRATCH_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227" / "metals"

CHINA_TZ = dt.timezone(dt.timedelta(hours=8))
CUTOFF = dt.time(18, 0, 0)
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)

QUOTE_HEADERS = [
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
REF_HEADERS = QUOTE_HEADERS + ["reason", "raw_title"]

BENCHMARKS: dict[str, dict[str, str]] = {
    "ao": {
        "name": "SMM山西氧化铝指数",
        "grade": "氧化铝现货（SMM山西氧化铝指数）",
        "location": "山西",
        "unit": "CNY/t",
        "tax": "未注明（来源未明示）",
        "exchange": "SHFE",
        "listing_date": "2023-06-19",
    },
    "b": {
        "name": "天津港进口大豆港口分销价（交货价格）",
        "grade": "进口大豆（港口分销价，交货价格）",
        "location": "天津港",
        "unit": "CNY/t",
        "tax": "未注明（来源未明示）",
        "exchange": "DCE",
        "listing_date": "2004-12-22",
    },
}


def shanghai_now() -> dt.datetime:
    return dt.datetime.now(CHINA_TZ)


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def make_session() -> requests.Session:
    s = requests.Session()
    # Direct connection avoids proxy-specific SMM anti-bot/challenge pages.
    s.trust_env = False
    s.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})
    return s


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def atomic_write_text(path: Path, text: str) -> None:
    atomic_write_bytes(path, text.encode("utf-8"))


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2))


def rel_project(path: Path) -> str:
    return path.relative_to(PROJECT_ROOT).as_posix()


def strip_tags(text: str | None) -> str:
    if not text:
        return ""
    s = BeautifulSoup(text, "lxml").get_text(" ", strip=True)
    s = html_lib.unescape(s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_ws(text: str) -> str:
    return re.sub(r"\s+", "", text or "")


def fmt_price(value: float) -> str:
    if not math.isfinite(value):
        raise ValueError(f"non-finite price: {value}")
    if abs(value - round(value)) < 1e-9:
        return str(int(round(value)))
    s = f"{value:.6f}".rstrip("0").rstrip(".")
    return s


def is_blocked_text(text: str | None) -> bool:
    if not text:
        return False
    hay = text.lower()
    for kw in ("验证码", "人机验证", "安全验证", "访问过于频繁", "captcha", "access denied"):
        if kw in hay:
            return True
    return False


def _get_with_retry(
    session: requests.Session,
    url: str,
    *,
    timeout: float = 30.0,
    delay: float = 0.6,
) -> requests.Response | None:
    try:
        r = session.get(url, timeout=timeout)
    except requests.RequestException:
        return None
    if r.status_code == 203 or is_blocked_text(r.text[:5000]):
        # Respect the public source: back off once, never solve/bypass challenges.
        time.sleep(max(3.0, delay * 4))
        try:
            r = session.get(url, timeout=timeout)
        except requests.RequestException:
            return None
    return r


# ---------------------------------------------------------------------------
# Pobo / DCE b
# ---------------------------------------------------------------------------

POBO_BASE = "http://webnewsdx3.pobo.net.cn/"
POBO_LIST_URL = (
    "http://webnewsdx3.pobo.net.cn/DAOHANGLIST.ASPX"
    "?KID=ID2_BRANCH1&DIR=FARMING"
)


@dataclass
class PoboItem:
    article_id: str
    title: str
    raw_md: str
    raw_time: str
    url: str


def _abs_pobo(href: str) -> str:
    return urllib.parse.urljoin(POBO_BASE, href.replace("\\", "/"))


def parse_pobo_listing(html_text: str) -> dict[str, Any]:
    """Parse one Pobo branch listing page and its ASP.NET pager state."""
    soup = BeautifulSoup(html_text, "lxml")
    items: list[PoboItem] = []
    seen: set[str] = set()
    for li in soup.find_all("li"):
        a = li.find("a", href=True)
        if not a:
            continue
        href = a["href"]
        if "data/farming/" not in href.lower():
            continue
        m_id = re.search(r"/(\d+)\.html?$", href, re.I)
        if not m_id:
            continue
        aid = m_id.group(1)
        if aid in seen:
            continue
        seen.add(aid)
        li_text = li.get_text(" ", strip=True)
        m_t = re.search(r"(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})", li_text)
        if not m_t:
            continue
        mm, dd, hh, mi = (int(x) for x in m_t.groups())
        items.append(
            PoboItem(
                article_id=aid,
                title=a.get_text(" ", strip=True),
                raw_md=f"{mm:02d}-{dd:02d}",
                raw_time=f"{mm:02d}-{dd:02d} {hh:02d}:{mi:02d}",
                url=_abs_pobo(href),
            )
        )

    next_target: str | None = None
    for a in soup.find_all("a", href=True):
        txt = a.get_text(" ", strip=True)
        if "下一页" not in txt:
            continue
        href = a.get("href", "")
        m_pb = re.search(r"__doPostBack\('([^']+)','([^']*)'\)", href)
        # The pager marks some live postback links with class="disabled";
        # older ASP.NET markup still accepts the postback, so trust doPostBack.
        if m_pb:
            next_target = m_pb.group(1)
        break

    form = soup.find("form")
    form_fields: dict[str, str] = {}
    if form is not None:
        for inp in form.find_all("input"):
            name = inp.get("name")
            if name:
                form_fields[name] = inp.get("value", "")

    return {"items": items, "next_target": next_target, "form_fields": form_fields}


def collect_pobo_target_ids(
    start_date: dt.date,
    end_date: dt.date,
    cache_dir: Path,
    *,
    max_pages: int = 1200,
    delay: float = 0.25,
    jitter: float = 0.15,
    max_age_days: int | None = None,
    offline: bool = False,
) -> dict[str, Any]:
    """Walk Pobo's public ASP.NET listing pages backward to start_date.

    Returns target article ids/titles for the daily port-distribution bulletin.
    Pages are cached; reruns reuse cached pages and only fetch missing ones.
    """
    session = make_session()
    list_cache = cache_dir / "b" / "list"
    list_cache.mkdir(parents=True, exist_ok=True)

    # Initialize cookies/ASP.NET state even when page 1 is cached, unless
    # offline mode is requested (cached pages only, no network).
    first_html = ""
    if not offline:
        first_resp = _get_with_retry(session, POBO_LIST_URL, delay=delay)
        if first_resp is None or first_resp.status_code != 200:
            raise RuntimeError("Pobo listing initial GET failed")
        first_html = first_resp.content.decode("utf-8", errors="replace")

    pages_meta: list[dict[str, Any]] = []
    targets: dict[str, dict[str, Any]] = {}
    current_html: str | None = None
    form_fields: dict[str, str] = {}
    next_target: str | None = None
    year = end_date.year
    prev_month: int | None = None
    stopped_reason = "max_pages"
    cached_pages = 0
    live_pages = 0
    previous_page_ids: tuple[str, ...] | None = None

    for page in range(1, max_pages + 1):
        cpath = list_cache / f"list_p{page:04d}.html"
        from_cache = False
        if cpath.exists():
            html_text = cpath.read_text(encoding="utf-8", errors="replace")
            from_cache = True
            cached_pages += 1
        elif offline:
            stopped_reason = "offline_cache_miss"
            break
        elif page == 1:
            html_text = first_html
            atomic_write_text(cpath, html_text)
            live_pages += 1
        else:
            if current_html is None:
                if page == 1:
                    current_html = first_html
                else:
                    break
            data = dict(form_fields or parse_pobo_listing(current_html)["form_fields"])
            data["__EVENTTARGET"] = next_target or ""
            data["__EVENTARGUMENT"] = ""
            try:
                resp = session.post(
                    POBO_LIST_URL,
                    data=data,
                    timeout=30,
                    headers={"Referer": POBO_LIST_URL},
                )
            except requests.RequestException:
                stopped_reason = "postback_request_error"
                break
            if resp.status_code != 200:
                stopped_reason = f"postback_http_{resp.status_code}"
                break
            html_text = resp.content.decode("utf-8", errors="replace")
            if is_blocked_text(html_text[:5000]):
                stopped_reason = "blocked"
                break
            atomic_write_text(cpath, html_text)
            live_pages += 1

        parsed = parse_pobo_listing(html_text)
        items: list[PoboItem] = parsed["items"]
        if not items:
            stopped_reason = "no_items"
            break
        page_ids = tuple(it.article_id for it in items)
        if previous_page_ids == page_ids:
            stopped_reason = "repeated_page"
            break
        previous_page_ids = page_ids

        dates: list[dt.date] = []
        for it in items:
            mm, dd = (int(x) for x in it.raw_md.split("-"))
            if prev_month is not None and mm > prev_month:
                year -= 1
            prev_month = mm
            try:
                item_date = dt.date(year, mm, dd)
            except ValueError:
                continue
            dates.append(item_date)
            if "进口大豆港口分销价" in normalize_ws(it.title):
                if start_date <= item_date <= end_date:
                    targets.setdefault(
                        it.article_id,
                        {
                            "article_id": it.article_id,
                            "title": it.title,
                            "listing_date": item_date.isoformat(),
                            "listing_time": it.raw_time,
                            "url": it.url,
                        },
                    )

        min_d = min(dates) if dates else None
        max_d = max(dates) if dates else None
        pages_meta.append(
            {
                "page": page,
                "url": POBO_LIST_URL,
                "cache_file": rel_project(cpath),
                "from_cache": from_cache,
                "items": len(items),
                "min_date": min_d.isoformat() if min_d else None,
                "max_date": max_d.isoformat() if max_d else None,
                "target_count": len(targets),
            }
        )

        if min_d is not None and min_d < start_date:
            stopped_reason = "reached_start_date"
            break

        next_target = parsed["next_target"]
        current_html = html_text
        form_fields = parsed["form_fields"]
        if not next_target:
            stopped_reason = "no_next_page"
            break
        if not from_cache:
            time.sleep(delay + random.uniform(0.0, jitter))

    return {
        "targets": sorted(targets.values(), key=lambda x: x["article_id"]),
        "pages": pages_meta,
        "stopped_reason": stopped_reason,
        "cached_pages": cached_pages,
        "live_pages": live_pages,
    }


def parse_pobo_article(html_text: str) -> dict[str, Any]:
    """Strictly parse one Pobo daily port soybean distribution bulletin."""
    soup = BeautifulSoup(html_text, "lxml")
    title_div = soup.find("div", class_="nm_content_all_title")
    time_div = soup.find("div", class_="nm_content_all_time")
    title = title_div.get_text(" ", strip=True) if title_div else ""
    time_text = time_div.get_text(" ", strip=True) if time_div else ""
    full_text = soup.get_text("\n", strip=True)

    m_pub = re.search(
        r"发布时间[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})",
        time_text or full_text,
    )
    if not m_pub:
        return {"ok": False, "reason": "missing_publish_timestamp", "title": title}
    py, pm, pd, ph, pmi = (int(x) for x in m_pub.groups())
    try:
        pub_dt = dt.datetime(py, pm, pd, ph, pmi, 0)
    except ValueError:
        return {"ok": False, "reason": "invalid_publish_timestamp", "title": title}
    pub_iso = pub_dt.strftime("%Y-%m-%d %H:%M:%S")

    m_title = re.search(r"(\d{1,2})月(\d{1,2})日", title)
    if not m_title:
        return {
            "ok": False,
            "reason": "missing_title_trade_date",
            "title": title,
            "published_at": pub_iso,
        }
    tm, td = (int(x) for x in m_title.groups())
    if (tm, td) != (pm, pd):
        return {
            "ok": False,
            "reason": "publication_not_on_trade_date",
            "title": title,
            "published_at": pub_iso,
        }
    trade_date = pub_dt.date()

    if not ("元/吨" in full_text and "进口大豆" in full_text):
        return {
            "ok": False,
            "reason": "missing_unit_or_commodity",
            "title": title,
            "published_at": pub_iso,
        }

    if not (
        "国家粮油信息中心" in full_text
        or "国家粮食和物资储备数据中心" in full_text
    ):
        return {
            "ok": False,
            "reason": "unexpected_source_footer",
            "title": title,
            "published_at": pub_iso,
        }

    # Source label from the bulletin footer.
    src_org = (
        "国家粮食和物资储备数据中心"
        if "国家粮食和物资储备数据中心" in full_text
        else "国家粮油信息中心"
    )

    table = soup.find("table")
    if table is None:
        return {
            "ok": False,
            "reason": "missing_table",
            "title": title,
            "published_at": pub_iso,
        }
    rows = table.find_all("tr")
    if not rows:
        return {
            "ok": False,
            "reason": "empty_table",
            "title": title,
            "published_at": pub_iso,
        }
    headers = [c.get_text(" ", strip=True) for c in rows[0].find_all(["td", "th"])]
    date_variants = {
        f"{trade_date.year}/{trade_date.month}/{trade_date.day}",
        f"{trade_date.year}/{trade_date.month:02d}/{trade_date.day:02d}",
        f"{trade_date.year}-{trade_date.month}-{trade_date.day}",
        f"{trade_date.year}-{trade_date.month:02d}-{trade_date.day:02d}",
    }
    date_col = None
    for idx, h in enumerate(headers):
        if h.replace(" ", "") in {v.replace(" ", "") for v in date_variants}:
            date_col = idx
            break
    if date_col is None:
        return {
            "ok": False,
            "reason": "trade_date_column_missing",
            "title": title,
            "published_at": pub_iso,
            "headers": headers,
        }

    price = None
    raw_row = None
    for tr in rows[1:]:
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
        if len(cells) <= date_col:
            continue
        loc = normalize_ws(cells[0])
        ptype = normalize_ws(cells[1]) if len(cells) > 1 else ""
        if loc in {"天津天津港", "天津港"} and ptype == "交货价格":
            raw_price = cells[date_col].replace(",", "").strip()
            try:
                price = float(raw_price)
            except ValueError:
                return {
                    "ok": False,
                    "reason": "invalid_price_text",
                    "title": title,
                    "published_at": pub_iso,
                    "raw_price": raw_price,
                }
            raw_row = cells
            break
    if price is None:
        return {
            "ok": False,
            "reason": "benchmark_port_row_missing",
            "title": title,
            "published_at": pub_iso,
            "headers": headers,
        }

    # Reject obvious mislabeled rows (e.g. soybean oil ~9910 under soybean title).
    if not (2000.0 <= price <= 7000.0):
        return {
            "ok": False,
            "reason": "price_out_of_plausible_soybean_range",
            "title": title,
            "published_at": pub_iso,
            "price": price,
            "raw_row": raw_row,
        }

    if pub_dt.time() > CUTOFF:
        return {
            "ok": False,
            "reason": "published_after_1800",
            "title": title,
            "published_at": pub_iso,
            "price": price,
            "raw_row": raw_row,
        }

    bm = BENCHMARKS["b"]
    return {
        "ok": True,
        "reason": "",
        "title": title,
        "published_at": pub_iso,
        "trade_date": trade_date.isoformat(),
        "spot_price": price,
        "raw_row": raw_row,
        "source_org": src_org,
        "observation": {
            "symbol": "b",
            "trade_date": trade_date.isoformat(),
            "spot_price": price,
            "unit": bm["unit"],
            "published_at": pub_iso,
            "source": f"pobo_webnewsdx3:{src_org}",
            "url": "",
            "grade": bm["grade"],
            "location": bm["location"],
            "tax": bm["tax"],
            "evidence": "",
        },
    }


CHINAGRAIN_SEARCH_URL = "https://www.chinagrain.cn/liangyou_news.htm"


def collect_chinagrain_search_pages(
    cache_dir: Path,
    *,
    keyword: str = "进口大豆港口分销价",
    max_pages: int = 60,
    delay: float = 0.4,
    offline: bool = False,
) -> dict[str, Any]:
    """Walk the public 粮信网 (chinagrain.cn) statistics search archive."""
    session = make_session()
    cg_cache = cache_dir / "b" / "chinagrain" / "search"
    cg_cache.mkdir(parents=True, exist_ok=True)
    items: list[dict[str, Any]] = []
    pages_meta: list[dict[str, Any]] = []
    total_pages: int | None = None
    cached_pages = 0
    live_pages = 0
    stopped_reason = "max_pages"

    for page in range(1, max_pages + 1):
        params = {
            "pageno": str(page),
            "url": "liangyou_news.htm",
            "title": "粮油统计数据",
            "type": "1041",
            "key": keyword,
            "newsnum": "",
            "producttype": "",
        }
        url = CHINAGRAIN_SEARCH_URL + "?" + urllib.parse.urlencode(params)
        cpath = cg_cache / f"search_p{page:03d}.html"
        from_cache = False
        if cpath.exists():
            html_text = cpath.read_text(encoding="utf-8", errors="replace")
            from_cache = True
            cached_pages += 1
        elif offline:
            stopped_reason = "offline_cache_miss"
            break
        else:
            resp = _get_with_retry(session, url, delay=delay)
            if resp is None or resp.status_code != 200:
                stopped_reason = f"request_error:{None if resp is None else resp.status_code}"
                break
            html_text = resp.content.decode("utf-8", errors="replace")
            atomic_write_text(cpath, html_text)
            live_pages += 1
            time.sleep(delay + random.uniform(0.0, 0.2))

        m_total = re.search(r"totalPages:\s*(\d+)", html_text)
        if m_total:
            total_pages = int(m_total.group(1))
        soup = BeautifulSoup(html_text, "lxml")
        page_items: list[dict[str, Any]] = []
        for li in soup.find_all("li"):
            a = li.find("a", href=True)
            if not a:
                continue
            title = a.get_text(" ", strip=True)
            if keyword not in title:
                continue
            li_text = li.get_text(" ", strip=True)
            m_t = re.search(r"时间[：:]\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", li_text)
            if not m_t:
                continue
            href = urllib.parse.urljoin("https://www.chinagrain.cn/", a["href"].strip())
            page_items.append(
                {
                    "title": title,
                    "published_at": m_t.group(1),
                    "url": href,
                    "is_public": "axfwnh" in href.lower(),
                    "evidence": rel_project(cpath),
                    "search_page": page,
                }
            )
        pages_meta.append(
            {
                "page": page,
                "url": url,
                "cache_file": rel_project(cpath),
                "from_cache": from_cache,
                "items": len(page_items),
            }
        )
        items.extend(page_items)
        if total_pages is not None and page >= total_pages:
            stopped_reason = "last_page_reached"
            break
        if not page_items:
            stopped_reason = "empty_page"
            break

    return {
        "items": items,
        "pages": pages_meta,
        "total_pages": total_pages,
        "stopped_reason": stopped_reason,
        "cached_pages": cached_pages,
        "live_pages": live_pages,
    }


def _extract_tianjin_port_price(full_text: str) -> tuple[float | None, str]:
    """Extract 天津港 current-day port distribution price from article text."""
    lines = [ln.strip() for ln in full_text.splitlines() if ln.strip()]
    for ln in lines:
        if "天津" not in ln or "港" not in ln:
            continue
        if "交货价格" in ln:
            tokens = ln.split()
            loc_idx = next((i for i, t in enumerate(tokens) if "天津" in t and "港" in t), None)
            pt_idx = next((i for i, t in enumerate(tokens) if "交货价格" in t), None)
            if loc_idx is not None and pt_idx is not None:
                rest = tokens[pt_idx + 1 :]
                # Columns are: 涨跌, current price, previous price.  The change
                # column may be "+100", "-", or a bare number; current price is
                # the second token after 交货价格.
                if len(rest) >= 2:
                    clean = rest[1].replace(",", "").strip()
                    if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", clean):
                        return float(clean), ln
        # Older plain-text bulletin: "天津港3260元/吨".
        m = re.search(r"天津(?:天津)?港[^0-9]{0,16}(\d{3,5}(?:\.\d+)?)\s*元/吨", ln)
        if m:
            value = float(m.group(1))
            if 2000.0 <= value <= 7000.0:
                return value, ln
    # Last resort for rows whose cells were collapsed without whitespace.
    m = re.search(
        r"天津(?:天津)?港.{0,20}?交货价格[^0-9+\-]{0,24}([+-]?\d+(?:\.\d+)?)",
        normalize_ws(full_text),
    )
    if m:
        value = float(m.group(1))
        if 2000.0 <= value <= 7000.0:
            return value, m.group(0)
    return None, ""


def parse_chinagrain_article(html_text: str, url: str) -> dict[str, Any]:
    """Parse one public 粮信网 daily imported-soybean port price article."""
    soup = BeautifulSoup(html_text, "lxml")
    page_title = soup.title.get_text(" ", strip=True) if soup.title else ""
    full_text = soup.get_text("\n", strip=True)

    # Article headline and publish timestamp near the top of the body.
    title = ""
    m_title = re.search(
        r"(\d{1,4}年)?(\d{1,2}月\d{1,2}日\s*进口大豆港口分销价[^\n]*)",
        full_text,
    )
    if m_title:
        title = m_title.group(0).strip()
    if not title:
        title = page_title.split("_")[0].strip()

    m_pub = re.search(
        r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})",
        full_text[:4000],
    )
    if not m_pub:
        return {"ok": False, "reason": "missing_publish_timestamp", "title": title}
    pub_dt = dt.datetime.strptime(m_pub.group(1), "%Y-%m-%d %H:%M:%S")
    pub_iso = pub_dt.strftime("%Y-%m-%d %H:%M:%S")

    m_md = re.search(r"(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日", title)
    if not m_md:
        return {
            "ok": False,
            "reason": "missing_title_trade_date",
            "title": title,
            "published_at": pub_iso,
        }
    ty = int(m_md.group(1)) if m_md.group(1) else pub_dt.year
    tm, td = int(m_md.group(2)), int(m_md.group(3))
    try:
        trade_date = dt.date(ty, tm, td)
    except ValueError:
        return {
            "ok": False,
            "reason": "invalid_title_trade_date",
            "title": title,
            "published_at": pub_iso,
        }
    if (trade_date.month, trade_date.day) != (pub_dt.month, pub_dt.day):
        return {
            "ok": False,
            "reason": "publication_not_on_trade_date",
            "title": title,
            "published_at": pub_iso,
        }
    if trade_date != pub_dt.date():
        return {
            "ok": False,
            "reason": "title_year_not_publication_year",
            "title": title,
            "published_at": pub_iso,
        }

    if "元/吨" not in full_text:
        if soup.find("img", src=re.compile(r"jinnong\.cn/attached/image/", re.I)):
            return {
                "ok": False,
                "reason": "body_image_no_parseable_text",
                "title": title,
                "published_at": pub_iso,
            }
        return {
            "ok": False,
            "reason": "missing_unit",
            "title": title,
            "published_at": pub_iso,
        }

    price, raw_line = _extract_tianjin_port_price(full_text)
    if price is None:
        if soup.find("img", src=re.compile(r"jinnong\.cn/attached/image/", re.I)):
            return {
                "ok": False,
                "reason": "body_image_no_parseable_text",
                "title": title,
                "published_at": pub_iso,
            }
        return {
            "ok": False,
            "reason": "tianjin_port_row_missing",
            "title": title,
            "published_at": pub_iso,
        }

    if pub_dt.time() > CUTOFF:
        return {
            "ok": False,
            "reason": "published_after_1800",
            "title": title,
            "published_at": pub_iso,
            "price": price,
            "raw_row": raw_line,
        }

    bm = BENCHMARKS["b"]
    return {
        "ok": True,
        "reason": "",
        "title": title,
        "published_at": pub_iso,
        "trade_date": trade_date.isoformat(),
        "spot_price": price,
        "raw_row": raw_line,
        "observation": {
            "symbol": "b",
            "trade_date": trade_date.isoformat(),
            "spot_price": price,
            "unit": bm["unit"],
            "published_at": pub_iso,
            "source": "chinagrain_liangxinwang",
            "url": url,
            "grade": bm["grade"],
            "location": bm["location"],
            "tax": bm["tax"],
            "evidence": "",
        },
    }


def collect_b_chinagrain(
    start_date: dt.date,
    end_date: dt.date,
    cache_dir: Path,
    *,
    delay: float = 0.2,
    offline: bool = False,
) -> dict[str, Any]:
    scan = collect_chinagrain_search_pages(
        cache_dir, delay=max(0.25, delay), offline=offline
    )
    session = make_session()
    article_cache = cache_dir / "b" / "chinagrain" / "articles"
    article_cache.mkdir(parents=True, exist_ok=True)
    accepted: list[dict[str, Any]] = []
    references: list[dict[str, Any]] = []
    article_meta: list[dict[str, Any]] = []
    fetched_live = 0
    loaded_cache = 0
    bm = BENCHMARKS["b"]

    for idx, target in enumerate(scan["items"], start=1):
        try:
            pub_dt = dt.datetime.strptime(target["published_at"], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
        if not (start_date <= pub_dt.date() <= end_date):
            continue
        url = target["url"]
        if not target["is_public"]:
            references.append(
                {
                    "symbol": "b",
                    "trade_date": pub_dt.date().isoformat(),
                    "spot_price": "",
                    "unit": "",
                    "published_at": target["published_at"],
                    "source": "chinagrain_liangxinwang",
                    "url": url,
                    "grade": bm["grade"],
                    "location": bm["location"],
                    "tax": bm["tax"],
                    "evidence": target["evidence"],
                    "reason": "vip_article_not_public",
                    "raw_title": target["title"],
                }
            )
            continue

        m_id = re.search(r"axfwnh/(\d{4})/(\d{2})/(\d{2})/(\d+)\.shtml", url)
        key = (
            f"{m_id.group(1)}{m_id.group(2)}{m_id.group(3)}_{m_id.group(4)}"
            if m_id
            else str(abs(hash(url)))
        )
        cpath = article_cache / f"{key}.html"
        from_cache = False
        if cpath.exists():
            html_text = cpath.read_text(encoding="utf-8", errors="replace")
            from_cache = True
            loaded_cache += 1
        elif offline:
            continue
        else:
            resp = _get_with_retry(session, url, delay=delay)
            if resp is None or resp.status_code != 200:
                article_meta.append(
                    {
                        "url": url,
                        "title": target["title"],
                        "status": "fetch_failed",
                        "http_status": None if resp is None else resp.status_code,
                    }
                )
                continue
            html_text = resp.content.decode("utf-8", errors="replace")
            atomic_write_text(cpath, html_text)
            fetched_live += 1
            time.sleep(delay + random.uniform(0.0, 0.1))

        parsed = parse_chinagrain_article(html_text, url)
        rel_cache = rel_project(cpath)
        article_meta.append(
            {
                "url": url,
                "title": target["title"],
                "cache_file": rel_cache,
                "from_cache": from_cache,
                "status": "ok" if parsed.get("ok") else "rejected",
                "reason": parsed.get("reason", ""),
            }
        )
        if parsed.get("ok"):
            obs = dict(parsed["observation"])
            obs["evidence"] = rel_cache
            accepted.append(obs)
        else:
            references.append(
                {
                    "symbol": "b",
                    "trade_date": pub_dt.date().isoformat(),
                    "spot_price": (
                        fmt_price(parsed["price"])
                        if isinstance(parsed.get("price"), (int, float))
                        else ""
                    ),
                    "unit": bm["unit"] if parsed.get("price") is not None else "",
                    "published_at": parsed.get("published_at", target["published_at"]),
                    "source": "chinagrain_liangxinwang",
                    "url": url,
                    "grade": bm["grade"],
                    "location": bm["location"],
                    "tax": bm["tax"],
                    "evidence": rel_cache,
                    "reason": parsed.get("reason", "rejected"),
                    "raw_title": parsed.get("title") or target["title"],
                }
            )
        if idx % 50 == 0:
            print(
                f"[b:chinagrain] {idx}/{len(scan['items'])} "
                f"accepted={len(accepted)} refs={len(references)}",
                flush=True,
            )

    return {
        "accepted": accepted,
        "references": references,
        "scan": {
            "stopped_reason": scan["stopped_reason"],
            "search_pages": len(scan["pages"]),
            "total_pages": scan["total_pages"],
            "items": len(scan["items"]),
            "search_pages_from_cache": scan["cached_pages"],
            "search_pages_live": scan["live_pages"],
        },
        "articles": article_meta,
        "articles_loaded_from_cache": loaded_cache,
        "articles_fetched_live": fetched_live,
    }


def collect_b(
    start_date: dt.date,
    end_date: dt.date,
    cache_dir: Path,
    *,
    delay: float = 0.25,
    offline: bool = False,
) -> dict[str, Any]:
    scan = collect_pobo_target_ids(
        start_date, end_date, cache_dir, delay=delay, jitter=0.1, offline=offline
    )
    session = make_session()
    article_cache = cache_dir / "b" / "articles"
    article_cache.mkdir(parents=True, exist_ok=True)

    accepted: list[dict[str, Any]] = []
    references: list[dict[str, Any]] = []
    article_meta: list[dict[str, Any]] = []
    fetched_live = 0
    loaded_cache = 0

    for idx, target in enumerate(scan["targets"], start=1):
        aid = target["article_id"]
        url = f"http://webnewsdx3.pobo.net.cn/Data/FARMING/{aid}.HTML"
        cpath = article_cache / f"{aid}.html"
        from_cache = False
        if cpath.exists():
            html_text = cpath.read_text(encoding="utf-8", errors="replace")
            from_cache = True
            loaded_cache += 1
        elif offline:
            continue
        else:
            resp = _get_with_retry(session, url, delay=delay)
            if resp is None or resp.status_code != 200:
                article_meta.append(
                    {
                        "article_id": aid,
                        "url": url,
                        "status": "fetch_failed",
                        "http_status": None if resp is None else resp.status_code,
                    }
                )
                continue
            html_text = resp.content.decode("utf-8", errors="replace")
            atomic_write_text(cpath, html_text)
            fetched_live += 1
            time.sleep(delay + random.uniform(0.0, 0.1))

        parsed = parse_pobo_article(html_text)
        rel_cache = rel_project(cpath)
        meta = {
            "article_id": aid,
            "url": url,
            "cache_file": rel_cache,
            "from_cache": from_cache,
            "listing_date": target.get("listing_date"),
            "listing_title": target.get("title"),
            "status": "ok" if parsed.get("ok") else "rejected",
            "reason": parsed.get("reason", ""),
        }
        article_meta.append(meta)

        if parsed.get("ok"):
            obs = dict(parsed["observation"])
            obs["url"] = url
            obs["evidence"] = rel_cache
            accepted.append(obs)
        else:
            bm = BENCHMARKS["b"]
            references.append(
                {
                    "symbol": "b",
                    "trade_date": target.get("listing_date", ""),
                    "spot_price": (
                        fmt_price(parsed["price"])
                        if isinstance(parsed.get("price"), (int, float))
                        else ""
                    ),
                    "unit": bm["unit"] if parsed.get("price") is not None else "",
                    "published_at": parsed.get("published_at", ""),
                    "source": "pobo_webnewsdx3",
                    "url": url,
                    "grade": bm["grade"],
                    "location": bm["location"],
                    "tax": bm["tax"],
                    "evidence": rel_cache,
                    "reason": parsed.get("reason", "rejected"),
                    "raw_title": parsed.get("title") or target.get("title", ""),
                }
            )
        if idx % 25 == 0:
            print(
                f"[b] articles {idx}/{len(scan['targets'])} "
                f"accepted={len(accepted)} refs={len(references)}",
                flush=True,
            )

    # The chinagrain archive covers much longer history; public text-table
    # bulletins are accepted, while recent image-only bodies stay references.
    cg = collect_b_chinagrain(
        start_date, end_date, cache_dir, delay=max(0.15, delay), offline=offline
    )
    accepted.extend(cg["accepted"])
    references.extend(cg["references"])

    return {
        "accepted": accepted,
        "references": references,
        "scan": {
            "stopped_reason": scan["stopped_reason"],
            "list_pages": len(scan["pages"]),
            "list_pages_from_cache": scan["cached_pages"],
            "list_pages_live": scan["live_pages"],
            "targets_found": len(scan["targets"]),
            "chinagrain": cg["scan"],
        },
        "articles": article_meta + cg["articles"],
        "articles_loaded_from_cache": loaded_cache + cg["articles_loaded_from_cache"],
        "articles_fetched_live": fetched_live + cg["articles_fetched_live"],
    }


# ---------------------------------------------------------------------------
# SMM / SHFE ao
# ---------------------------------------------------------------------------

SMM_SEARCH_URL = "https://news.smm.cn/search"
SMM_AO_KEYWORD = "SMM山西氧化铝指数"


def parse_smm_search_html(html_text: str) -> dict[str, Any]:
    """Extract __NEXT_DATA__ searchListProps from one public SMM search page."""
    marker = 'id="__NEXT_DATA__"'
    i = html_text.find(marker)
    if i < 0:
        return {"ok": False, "reason": "next_data_missing", "items": [], "length": 0}
    j = html_text.find(">", i) + 1
    k = html_text.find("</script>", j)
    if j <= 0 or k < 0:
        return {"ok": False, "reason": "next_data_broken", "items": [], "length": 0}
    try:
        d = json.loads(html_text[j:k])
        sp = d["props"]["pageProps"]["searchListProps"]
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False,
            "reason": f"next_data_parse_error:{exc!r}",
            "items": [],
            "length": 0,
        }
    return {
        "ok": True,
        "reason": "",
        "items": sp.get("newsListList") or [],
        "length": int(sp.get("length") or 0),
    }


def collect_smm_search_pages(
    cache_dir: Path,
    *,
    keyword: str = SMM_AO_KEYWORD,
    min_date: dt.date = dt.date(2023, 6, 19),
    max_date: dt.date = dt.date(2026, 12, 25),
    max_pages: int = 40,
    delay: float = 1.0,
    offline: bool = False,
) -> dict[str, Any]:
    session = make_session()
    ao_cache = cache_dir / "ao"
    ao_cache.mkdir(parents=True, exist_ok=True)
    pages_meta: list[dict[str, Any]] = []
    items_out: list[dict[str, Any]] = []
    cached_pages = 0
    live_pages = 0
    stopped_reason = "max_pages"

    for page in range(1, max_pages + 1):
        params = {
            "keywords": keyword,
            "type": "94",
            "field": "7",
            "page": str(page),
        }
        url = SMM_SEARCH_URL + "?" + urllib.parse.urlencode(params)
        cpath = ao_cache / f"search_p{page:03d}.html"
        from_cache = False
        if cpath.exists():
            html_text = cpath.read_text(encoding="utf-8", errors="replace")
            from_cache = True
            cached_pages += 1
        elif offline:
            stopped_reason = "offline_cache_miss"
            break
        else:
            resp = _get_with_retry(session, url, delay=delay)
            if resp is None:
                stopped_reason = "request_error"
                break
            if resp.status_code != 200:
                stopped_reason = f"http_{resp.status_code}"
                break
            if is_blocked_text(resp.text[:5000]):
                stopped_reason = "blocked"
                break
            html_text = resp.text
            atomic_write_text(cpath, html_text)
            live_pages += 1
            time.sleep(delay + random.uniform(0.0, 0.25))

        parsed = parse_smm_search_html(html_text)
        if not parsed["ok"]:
            stopped_reason = parsed["reason"]
            break
        items = parsed["items"]
        rel_cache = rel_project(cpath)
        pages_meta.append(
            {
                "page": page,
                "url": url,
                "cache_file": rel_cache,
                "from_cache": from_cache,
                "items": len(items),
                "total_length": parsed["length"],
            }
        )
        for item in items:
            x = dict(item)
            x["_cache_file"] = rel_cache
            x["_page"] = page
            items_out.append(x)

        if not items or page * 10 >= parsed["length"]:
            stopped_reason = "last_page_reached"
            break

    return {
        "items": items_out,
        "pages": pages_meta,
        "stopped_reason": stopped_reason,
        "cached_pages": cached_pages,
        "live_pages": live_pages,
    }


def parse_smm_ao_item(
    item: dict[str, Any],
    *,
    min_date: dt.date = dt.date(2023, 6, 19),
    max_date: dt.date = dt.date(2026, 12, 25),
) -> dict[str, Any]:
    """Parse a SMM live flash item into an ao observation or a rejection."""
    try:
        pub_ts = int(item["pubDate"])
    except (KeyError, TypeError, ValueError):
        return {"ok": False, "reason": "missing_pub_timestamp", "title": str(item.get("title", ""))}
    pub_dt = dt.datetime.fromtimestamp(pub_ts, CHINA_TZ).replace(tzinfo=None)
    pub_iso = pub_dt.strftime("%Y-%m-%d %H:%M:%S")
    trade_date = pub_dt.date()
    title = strip_tags(item.get("title"))
    profile = strip_tags(item.get("profile"))
    news_id = str(item.get("newsId") or "")
    url = f"https://news.smm.cn/live/detail/{news_id}"
    evidence = str(item.get("_cache_file") or "")

    base = {
        "title": title,
        "published_at": pub_iso,
        "trade_date": trade_date.isoformat(),
        "news_id": news_id,
        "url": url,
        "evidence": evidence,
        "profile": profile,
    }
    if trade_date < min_date or trade_date > max_date:
        return {**base, "ok": False, "reason": "outside_target_window"}

    # Verify any explicit date in the title matches the flash's own date.
    # SMM occasionally has year typos (e.g. writing 2025 for 2026); month/day
    # must match the trade date, while such a year-only typo is tolerated.
    m_year_title = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", title)
    if m_year_title:
        _y, mo, d = (int(x) for x in m_year_title.groups())
        if (mo, d) != (trade_date.month, trade_date.day):
            return {**base, "ok": False, "reason": "title_date_mismatch"}
    else:
        m_md_title = re.search(r"(\d{1,2})月(\d{1,2})日", title)
        if m_md_title:
            mo, d = (int(x) for x in m_md_title.groups())
            if (mo, d) != (trade_date.month, trade_date.day):
                return {**base, "ok": False, "reason": "title_date_mismatch"}

    m_year_profile = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", profile)
    if m_year_profile:
        _y, mo, d = (int(x) for x in m_year_profile.groups())
        if (mo, d) != (trade_date.month, trade_date.day):
            return {**base, "ok": False, "reason": "profile_date_mismatch"}

    normalized = normalize_ws(profile)
    m_price = re.search(
        r"SMM山西氧化铝指数报([0-9]+(?:\.[0-9]+)?)元/吨", normalized
    )
    if not m_price:
        return {**base, "ok": False, "reason": "missing_smm_shanxi_index"}
    price = float(m_price.group(1))
    if not math.isfinite(price) or not (1000.0 <= price <= 10000.0):
        return {
            **base,
            "ok": False,
            "reason": "price_out_of_plausible_alumina_range",
            "price": price,
        }

    if pub_dt.time() > CUTOFF:
        return {
            **base,
            "ok": False,
            "reason": "published_after_1800",
            "price": price,
        }

    bm = BENCHMARKS["ao"]
    return {
        **base,
        "ok": True,
        "reason": "",
        "price": price,
        "observation": {
            "symbol": "ao",
            "trade_date": trade_date.isoformat(),
            "spot_price": price,
            "unit": bm["unit"],
            "published_at": pub_iso,
            "source": "SMM_live_flash_search",
            "url": url,
            "grade": bm["grade"],
            "location": bm["location"],
            "tax": bm["tax"],
            "evidence": evidence,
        },
    }


def collect_ao(
    cache_dir: Path,
    *,
    min_date: dt.date = dt.date(2023, 6, 19),
    max_date: dt.date = dt.date(2026, 12, 25),
    offline: bool = False,
) -> dict[str, Any]:
    scan = collect_smm_search_pages(
        cache_dir,
        keyword=SMM_AO_KEYWORD,
        min_date=min_date,
        max_date=max_date,
        offline=offline,
    )
    accepted_by_date: dict[str, list[dict[str, Any]]] = {}
    references: list[dict[str, Any]] = []
    parsed_meta: list[dict[str, Any]] = []
    bm = BENCHMARKS["ao"]

    for item in scan["items"]:
        parsed = parse_smm_ao_item(item, min_date=min_date, max_date=max_date)
        parsed_meta.append(
            {
                "news_id": parsed.get("news_id"),
                "published_at": parsed.get("published_at"),
                "title": parsed.get("title"),
                "ok": parsed.get("ok"),
                "reason": parsed.get("reason"),
            }
        )
        if parsed.get("ok"):
            accepted_by_date.setdefault(parsed["trade_date"], []).append(parsed)
        else:
            references.append(
                {
                    "symbol": "ao",
                    "trade_date": parsed.get("trade_date", ""),
                    "spot_price": (
                        fmt_price(parsed["price"])
                        if isinstance(parsed.get("price"), (int, float))
                        else ""
                    ),
                    "unit": bm["unit"] if parsed.get("price") is not None else "",
                    "published_at": parsed.get("published_at", ""),
                    "source": "SMM_live_flash_search",
                    "url": parsed.get("url", ""),
                    "grade": bm["grade"],
                    "location": bm["location"],
                    "tax": bm["tax"],
                    "evidence": parsed.get("evidence", ""),
                    "reason": parsed.get("reason", "rejected"),
                    "raw_title": parsed.get("title", ""),
                }
            )

    accepted: list[dict[str, Any]] = []
    for trade_date, rows in sorted(accepted_by_date.items()):
        prices = {round(float(r["price"]), 6) for r in rows}
        if len(prices) > 1:
            for r in rows:
                references.append(
                    {
                        "symbol": "ao",
                        "trade_date": trade_date,
                        "spot_price": fmt_price(r["price"]),
                        "unit": bm["unit"],
                        "published_at": r["published_at"],
                        "source": "SMM_live_flash_search",
                        "url": r["url"],
                        "grade": bm["grade"],
                        "location": bm["location"],
                        "tax": bm["tax"],
                        "evidence": r["evidence"],
                        "reason": "conflicting_same_day_shanxi_index",
                        "raw_title": r["title"],
                    }
                )
            continue
        chosen = sorted(rows, key=lambda x: x["published_at"])[0]
        accepted.append(chosen["observation"])

    return {
        "accepted": accepted,
        "references": references,
        "scan": {
            "stopped_reason": scan["stopped_reason"],
            "search_pages": len(scan["pages"]),
            "search_pages_from_cache": scan["cached_pages"],
            "search_pages_live": scan["live_pages"],
            "raw_items": len(scan["items"]),
        },
        "items": parsed_meta,
    }


# ---------------------------------------------------------------------------
# Finalize / write
# ---------------------------------------------------------------------------


def dedupe_quotes(rows: Iterable[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in rows:
        key = (str(r["symbol"]), str(r["trade_date"]))
        by_key.setdefault(key, []).append(r)
    out: list[dict[str, Any]] = []
    conflicts: list[dict[str, Any]] = []
    for key, vals in sorted(by_key.items()):
        prices = {round(float(v["spot_price"]), 6) for v in vals}
        if len(prices) > 1:
            for v in vals:
                conflicts.append(
                    {
                        **v,
                        "reason": "conflicting_same_day_values",
                        "raw_title": v.get("raw_title", ""),
                    }
                )
            continue
        out.append(sorted(vals, key=lambda x: x["published_at"])[0])
    return out, conflicts


def write_csv(path: Path, rows: list[dict[str, Any]], headers: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=headers, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in headers})
    os.replace(tmp, path)


def validate_quotes(rows: list[dict[str, Any]]) -> None:
    seen: set[tuple[str, str]] = set()
    for r in rows:
        key = (r["symbol"], r["trade_date"])
        if key in seen:
            raise ValueError(f"duplicate quote key: {key}")
        seen.add(key)
        if r["symbol"] not in BENCHMARKS:
            raise ValueError(f"unknown symbol: {r['symbol']}")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", r["trade_date"]):
            raise ValueError(f"bad trade_date: {r}")
        if not re.fullmatch(
            r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", r["published_at"]
        ):
            raise ValueError(f"bad published_at: {r}")
        price = float(r["spot_price"])
        if not math.isfinite(price) or price <= 0:
            raise ValueError(f"bad spot_price: {r}")
        if r["published_at"][:10] != r["trade_date"]:
            raise ValueError(f"time lock date violation: {r}")
        if r["published_at"][11:] > "18:00:00":
            raise ValueError(f"time lock cutoff violation: {r}")
        if not r["evidence"].startswith("data/raw/rolling/spot8/metals/"):
            raise ValueError(f"evidence path outside worker area: {r}")
        evidence_path = PROJECT_ROOT / r["evidence"]
        if not evidence_path.exists():
            raise ValueError(f"evidence file missing: {r['evidence']}")


def finalize(
    out_dir: Path,
    *,
    ao_result: dict[str, Any] | None,
    b_result: dict[str, Any] | None,
) -> dict[str, Any]:
    all_quotes: list[dict[str, Any]] = []
    refs: list[dict[str, Any]] = []
    if ao_result:
        all_quotes.extend(ao_result["accepted"])
        refs.extend(ao_result["references"])
    if b_result:
        all_quotes.extend(b_result["accepted"])
        refs.extend(b_result["references"])

    quotes, conflicts = dedupe_quotes(all_quotes)
    refs.extend(conflicts)
    quotes.sort(key=lambda r: (r["symbol"], r["trade_date"]))
    refs.sort(key=lambda r: (str(r.get("symbol", "")), str(r.get("trade_date", "")), str(r.get("published_at", ""))))

    validate_quotes(quotes)
    write_csv(out_dir / "quotes.csv", quotes, QUOTE_HEADERS)
    write_csv(out_dir / "references.csv", refs, REF_HEADERS)

    per_symbol: dict[str, dict[str, Any]] = {}
    for sym in sorted({r["symbol"] for r in quotes} | {r["symbol"] for r in refs}):
        q = [r for r in quotes if r["symbol"] == sym]
        rf = [r for r in refs if r.get("symbol") == sym]
        reason_counts: dict[str, int] = {}
        for r in rf:
            reason = str(r.get("reason", ""))
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
        per_symbol[sym] = {
            "benchmark": BENCHMARKS.get(sym),
            "quotes_rows": len(q),
            "references_rows": len(rf),
            "min_trade_date": q[0]["trade_date"] if q else None,
            "max_trade_date": q[-1]["trade_date"] if q else None,
            "reference_reasons": reason_counts,
        }

    audit = {
        "generated_at_utc": utc_now_iso(),
        "generated_at_shanghai": shanghai_now().strftime("%Y-%m-%d %H:%M:%S"),
        "worker_suffix": "metals",
        "time_lock": "publication must be on trade_date in Shanghai and <=18:00:00",
        "quotes_rows": len(quotes),
        "references_rows": len(refs),
        "per_symbol": per_symbol,
        "ao_scan": ao_result["scan"] if ao_result else None,
        "b_scan": (
            {
                **b_result["scan"],
                "articles_fetched_live": b_result["articles_fetched_live"],
                "articles_loaded_from_cache": b_result["articles_loaded_from_cache"],
            }
            if b_result
            else None
        ),
    }
    atomic_write_json(out_dir / "audit.json", audit)
    return audit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", default="ao,b", help="comma list: ao,b")
    parser.add_argument("--out-dir", default=str(OUT_DIR))
    parser.add_argument("--ao-min-date", default="2023-06-19")
    parser.add_argument("--max-date", default="2026-12-25")
    parser.add_argument("--b-start", default="2015-01-01")
    parser.add_argument("--b-delay", type=float, default=0.2)
    parser.add_argument(
        "--offline",
        action="store_true",
        help="use cached pages/articles only; make no network requests",
    )
    args = parser.parse_args(argv)

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    out_dir = Path(args.out_dir)
    if not out_dir.is_absolute():
        out_dir = PROJECT_ROOT / out_dir
    cache_dir = out_dir / "cache"
    max_date = dt.date.fromisoformat(args.max_date)

    ao_result = None
    b_result = None
    if "ao" in symbols:
        print("[ao] collecting SMM Shanxi alumina index via search cache...", flush=True)
        ao_result = collect_ao(
            cache_dir,
            min_date=dt.date.fromisoformat(args.ao_min_date),
            max_date=max_date,
            offline=args.offline,
        )
        print(
            f"[ao] accepted={len(ao_result['accepted'])} refs={len(ao_result['references'])} "
            f"scan={ao_result['scan']}",
            flush=True,
        )
    if "b" in symbols:
        print("[b] collecting Pobo daily port distribution bulletins...", flush=True)
        b_result = collect_b(
            dt.date.fromisoformat(args.b_start),
            max_date,
            cache_dir,
            delay=args.b_delay,
            offline=args.offline,
        )
        print(
            f"[b] accepted={len(b_result['accepted'])} refs={len(b_result['references'])} "
            f"scan={b_result['scan']} "
            f"articles_cache={b_result['articles_loaded_from_cache']} "
            f"articles_live={b_result['articles_fetched_live']}",
            flush=True,
        )

    audit = finalize(out_dir, ao_result=ao_result, b_result=b_result)
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
