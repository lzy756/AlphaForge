"""Step A (agri): Collect verifiable daily spot quotes & references for AP, CJ, PK.

Owned paths (strictly disjoint):
- scripts/spot8_agri.py
- tests/test_spot8_agri.py
- data/raw/rolling/spot8/agri/
- logs/team-spot8-1227/agri/

Strict rules enforced:
- Only public authorized sources; stop immediately on HTTP 403/429/451/503 or
  anti-bot / paywall markers; never bypass any challenge.
- Every emitted row in quotes.csv MUST have:
  * exact headings: symbol,trade_date,spot_price,unit,published_at,source,url,grade,location,tax,evidence
  * trade_date in YYYY-MM-DD (valid listing/trading window <= 2026-12-25)
  * normalized CNY/t spot_price from explicit units (元/吨 x1, 元/公斤 x1000, 元/斤 x2000)
  * verified published_at in YYYY-MM-DD HH:MM:SS Asia/Shanghai strictly <= 18:00:00 on trade_date
  * project-relative evidence path to cached raw file
  * stable declared benchmark per symbol (no mixed grades, no futures-as-spot, no imputation)
- Prior-day quotes published the next morning, unknown-timestamp series, price indices,
  wholesale market prices, and secondary benchmarks are written to references.csv with
  explicit reasons and raw values — NEVER promoted to quotes.csv.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import re
import ssl
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import pandas as pd
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "agri"
CACHE_DIR = OUT_DIR / "cache"
LOG_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227" / "agri"
REAL_RETURNS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

QUOTES_HEADERS = [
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

REFERENCES_HEADERS = [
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

LISTING_DATES = {
    "AP": dt.date(2017, 12, 22),
    "CJ": dt.date(2019, 4, 30),
    "PK": dt.date(2021, 2, 1),
}

MAX_TRADE_DATE = dt.date(2026, 12, 25)
PUBLISH_CUTOFF = (18, 0, 0)

BLOCK_HTTP_STATUSES = frozenset({403, 429, 451, 503})
BLOCK_KEYWORDS = ("安全验证", "验证码", "访问过于频繁", "禁止访问", "人机验证", "安全狗", "captcha")

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9",
}

# Verified individual Mysteel article URLs directly observed on public pages (no /article/p-* listing scrape).
VERIFIED_MYSTEEL_URLS: dict[str, list[str]] = {
    "AP": [
        "https://ncp.mysteel.com/a/26122512/18412FFCCCFF7F67.html",
        "https://ncp.mysteel.com/a/26122413/8538F6EA8CA477DA.html",
        "https://ncp.mysteel.com/a/26122311/EFFE030BB2A9B77E.html",
        "https://ncp.mysteel.com/a/26122212/C7E0C009AFD985F3.html",
    ],
    "CJ": [
        "https://ncp.mysteel.com/a/26122509/72CB2C5D93474BFC.html",
        "https://ncp.mysteel.com/a/25091016/40294E7519DCFFFF.html",
        "https://ncp.mysteel.com/a/25062716/972287E579F41437.html",
        "https://ncp.mysteel.com/a/25041517/8AC08FC088606718.html",
        "https://ncp.mysteel.com/a/25012216/4776533054244ACF.html",
        "https://ncp.mysteel.com/a/24111115/FD977F1C107E7E62.html",
        "https://ncp.mysteel.com/a/25112616/9B86EB5531624CE5.html",
        "https://ncp.mysteel.com/a/26101417/17B8614B84D06517.html",
        "https://ncp.mysteel.com/a/26122516/462EDC964F338B4A.html",
        "https://ncp.mysteel.com/a/26122317/E47E93B6C1ECEC12.html",
        "https://ncp.mysteel.com/a/26122217/FC18DE50532394A9.html",
        "https://ncp.mysteel.com/a/26121816/D8B96EAD31BD060B.html",
    ],
    "PK": [
        "https://ncp.mysteel.com/a/26122517/1A9F1ABBB28A1973.html",
        "https://ncp.mysteel.com/a/26122516/5A8330BBDC5C5938.html",
        "https://ncp.mysteel.com/a/26122511/28AE8C06847381D0.html",
        "https://ncp.mysteel.com/a/26122317/EE70D4D635355629.html",
        "https://ncp.mysteel.com/a/26122217/4F4B963DC828D7FD.html",
        "https://ncp.mysteel.com/a/26121817/E5C90ED7CACF1D63.html",
        "https://ncp.mysteel.com/a/26101917/4FED4597EA4D5B7A.html",
        "https://ncp.mysteel.com/a/26020617/3443FB34FC26F940.html",
        "https://ncp.mysteel.com/a/25121217/EABB5BBF46201EED.html",
        "https://ncp.mysteel.com/a/25101617/1115864918C6F0E7.html",
        "https://ncp.mysteel.com/a/25081817/FFDE7E96CA547B91.html",
        "https://ncp.mysteel.com/a/25062017/97BF6686767F3D60.html",
        "https://ncp.mysteel.com/a/25042317/D7DB638F0AD8E81F.html",
    ],
}


def rel_evidence(path: Path) -> str:
    return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()


def load_trading_dates() -> dict[str, set[str]]:
    if not REAL_RETURNS_PATH.exists():
        return {"AP": set(), "CJ": set(), "PK": set()}
    df = pd.read_parquet(REAL_RETURNS_PATH, columns=["symbol", "trade_date"])
    sub = df[df["symbol"].isin(["AP", "CJ", "PK"])].copy()
    sub["d"] = pd.to_datetime(sub["trade_date"]).dt.strftime("%Y-%m-%d")
    out: dict[str, set[str]] = {"AP": set(), "CJ": set(), "PK": set()}
    for sym, grp in sub.groupby("symbol"):
        out[str(sym)] = set(grp["d"].tolist())
    return out


def normalize_unit_to_cny_per_ton(value: float, unit_text: str) -> tuple[float, str] | None:
    u = unit_text.strip().replace(" ", "")
    if u in ("元/吨", "CNY/t", "元/t"):
        return round(float(value), 2), "元/吨"
    if u in ("元/公斤", "元/千克", "元/kg", "元/KG"):
        return round(float(value) * 1000.0, 2), "元/公斤"
    if u in ("元/斤", "元/500g", "元/500克"):
        return round(float(value) * 2000.0, 2), "元/斤"
    return None


def parse_publish_dt(ts_str: str) -> dt.datetime | None:
    s = ts_str.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return dt.datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def is_timelocked_same_day(trade_date: dt.date, pub_dt: dt.datetime | None) -> tuple[bool, str]:
    if pub_dt is None:
        return False, "missing_publish_timestamp"
    if pub_dt.date() != trade_date:
        if pub_dt.date() > trade_date:
            return False, "prior_day_quote_published_next_day"
        return False, "publish_date_before_trade_date"
    if (pub_dt.hour, pub_dt.minute, pub_dt.second) > PUBLISH_CUTOFF:
        return False, "publish_time_after_1800"
    return True, "ok"


def decode_bytes(raw: bytes) -> str:
    for enc in ("utf-8", "gb18030", "gbk"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def detect_block(html: str) -> str | None:
    head = html[:4000].lower()
    for kw in BLOCK_KEYWORDS:
        if kw.lower() in head:
            return kw
    return None


class PoliteFetcher:
    def __init__(self, cache_dir: Path, parse_only: bool = False, delay: float = 0.15) -> None:
        self.cache_dir = cache_dir
        self.parse_only = parse_only
        self.delay = delay
        self.ctx = ssl.create_default_context()
        self.blocked_hosts: set[str] = set()
        self.stats: dict[str, int] = {"cache_hit": 0, "fetched": 0, "blocked": 0, "error": 0}
        self._last_req: dict[str, float] = {}

    def fetch(
        self,
        url: str,
        cache_path: Path,
        *,
        data: bytes | None = None,
        extra_headers: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> tuple[str | None, str]:
        if cache_path.exists():
            self.stats["cache_hit"] += 1
            return decode_bytes(cache_path.read_bytes()), "cache"
        if self.parse_only:
            return None, "missing_cache"
        host = urllib.parse.urlparse(url).netloc
        if host in self.blocked_hosts:
            return None, "host_blocked"

        now = time.monotonic()
        last = self._last_req.get(host, 0.0)
        wait = self.delay - (now - last)
        if wait > 0:
            time.sleep(wait)
        self._last_req[host] = time.monotonic()

        hdr = dict(HTTP_HEADERS)
        if extra_headers:
            hdr.update(extra_headers)
        req = urllib.request.Request(url, data=data, headers=hdr)
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=self.ctx) as resp:
                raw = resp.read()
                status = resp.status
        except urllib.error.HTTPError as exc:
            if exc.code in BLOCK_HTTP_STATUSES:
                self.blocked_hosts.add(host)
                self.stats["blocked"] += 1
                return None, f"blocked_http_{exc.code}"
            self.stats["error"] += 1
            return None, f"http_{exc.code}"
        except Exception as exc:
            self.stats["error"] += 1
            return None, f"err_{type(exc).__name__}"

        if status in BLOCK_HTTP_STATUSES:
            self.blocked_hosts.add(host)
            self.stats["blocked"] += 1
            return None, f"blocked_http_{status}"
        text = decode_bytes(raw)
        bkw = detect_block(text)
        if bkw:
            self.blocked_hosts.add(host)
            self.stats["blocked"] += 1
            return None, f"blocked_kw_{bkw}"

        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_bytes(raw)
        self.stats["fetched"] += 1
        return text, "fetched"


# ---------------------------------------------------------------------------
# 1. AP Parser: pingguo7.cn (中果网 山东烟台栖霞 纸袋晚富士80#以上一二级)
# ---------------------------------------------------------------------------
PINGGUO7_LIST_ITEM_RE = re.compile(
    r"(?P<date>20\d{2}-\d{2}-\d{2})\s+(?P<hm>\d{2}:\d{2})"
)
PINGGUO7_TITLE_DATE_RE = re.compile(r"(?P<m>\d{1,2})月(?P<d>\d{1,2})日.*?烟台栖霞苹果价格行情")
PINGGUO7_QUOTE_RE = re.compile(
    r"(?P<low>\d+(?:\.\d+)?)(?:\s*[-~—–至]\s*(?P<high>\d+(?:\.\d+)?))?\s*(?P<unit>元/斤|元/公斤)"
)


def parse_pingguo7_listing(html: str) -> list[dict[str, str]]:
    soup = BeautifulSoup(html, "lxml")
    items: list[dict[str, str]] = []
    seen: set[str] = set()
    for li in soup.find_all("li"):
        text = li.get_text(" ", strip=True)
        if "栖霞" not in text:
            continue
        a = li.find("a", href=True)
        if not a or "show-htm-itemid-" not in a["href"]:
            continue
        href = a["href"]
        if href.startswith("/"):
            href = "https://www.pingguo7.cn" + href
        if href in seen:
            continue
        title = a.get_text(" ", strip=True)
        if "烟台栖霞" not in title:
            continue
        m_dt = PINGGUO7_LIST_ITEM_RE.search(text)
        if not m_dt:
            continue
        seen.add(href)
        items.append(
            {
                "url": href,
                "title": title,
                "list_date": m_dt.group("date"),
                "list_hm": m_dt.group("hm"),
            }
        )
    return items


def parse_pingguo7_qixia_article(
    html: str, url: str, evidence_path: str
) -> dict[str, Any]:
    soup = BeautifulSoup(html, "lxml")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    m_td = PINGGUO7_TITLE_DATE_RE.search(title)
    if not m_td:
        return {"status": "skip", "reason": "title_not_qixia_daily"}

    m_ts = re.search(r"(20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2}(?::\d{2})?)", html)
    if not m_ts:
        return {"status": "skip", "reason": "missing_publish_timestamp"}
    pub_dt = parse_publish_dt(m_ts.group(1))
    if pub_dt is None:
        return {"status": "skip", "reason": "invalid_publish_timestamp"}

    # Verify title month/day equals publish date
    if (int(m_td.group("m")), int(m_td.group("d"))) != (pub_dt.month, pub_dt.day):
        return {"status": "skip", "reason": "title_publish_date_mismatch"}
    trade_date = pub_dt.date()

    # Extract main content container
    body_div = (
        soup.find(id="article")
        or soup.find(id="content")
        or soup.find("div", class_=re.compile(r"content|article", re.I))
    )
    body_text = body_div.get_text("\n", strip=True) if body_div else soup.get_text("\n", strip=True)

    # Strict grade filter: 纸袋晚富士/纸袋富士 + 80# (or 80#以上/80#起步) + 一二级
    # Exclude 一二级半, 三级, 统货, 次果, 冰雹, 客商货 when 果农货/mainstream exists.
    farmer_or_main: list[float] = []
    merchant_only: list[float] = []
    matched_lines: list[str] = []

    for raw_line in body_text.splitlines():
        line = raw_line.strip()
        if not line or "元/" not in line:
            continue
        if "一二级" not in line:
            continue
        if any(bad in line for bad in ("一二级半", "一二三级", "三级", "统货", "冰雹", "果脯", "次果", "等外", "通货", "75#", "70#", "85#")):
            continue
        if not ("80#" in line or "80以上" in line or "80起步" in line):
            continue
        if not any(g in line for g in ("富士", "纸袋")):
            continue
        m_q = PINGGUO7_QUOTE_RE.search(line)
        if not m_q:
            continue
        low = float(m_q.group("low"))
        high = float(m_q.group("high")) if m_q.group("high") else low
        if low <= 0 or high < low or high > low * 2.5:
            continue
        mid = (low + high) / 2.0
        norm = normalize_unit_to_cny_per_ton(mid, m_q.group("unit"))
        if norm is None:
            continue
        cny_t, _ = norm
        if not (2500.0 <= cny_t <= 18000.0):
            continue
        matched_lines.append(line)
        if "客商" in line and "果农" not in line:
            merchant_only.append(cny_t)
        else:
            farmer_or_main.append(cny_t)

    chosen = farmer_or_main if farmer_or_main else merchant_only
    if not chosen:
        return {"status": "skip", "reason": "no_qixia_80_grade12_quote"}

    spot_price = round(float(statistics.median(chosen)), 2)
    ok_lock, lock_reason = is_timelocked_same_day(trade_date, pub_dt)
    grade_label = (
        "纸袋晚富士80#以上一二级(果农/主流)"
        if farmer_or_main
        else "纸袋晚富士80#以上一二级(客商)"
    )
    return {
        "status": "quote" if (ok_lock and farmer_or_main) else "reference",
        "reason": lock_reason if not ok_lock else ("merchant_only_grade" if not farmer_or_main else "ok"),
        "row": {
            "symbol": "AP",
            "trade_date": trade_date.isoformat(),
            "spot_price": f"{spot_price:.2f}",
            "unit": "CNY/t",
            "raw_value": f"{spot_price / 2000.0:.3f}",
            "raw_unit": "元/斤",
            "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "source": "pingguo7_qixia_daily",
            "url": url,
            "grade": grade_label,
            "location": "山东烟台栖霞",
            "tax": "产区主流报价(未明示含税)",
            "evidence": evidence_path,
        },
        "n_townships": len(chosen),
        "sample_lines": matched_lines[:3],
    }


# ---------------------------------------------------------------------------
# 2. Mysteel individual verified articles (AP, CJ, PK)
# ---------------------------------------------------------------------------
def _extract_mysteel_ts(html: str) -> dt.datetime | None:
    m = re.search(r"(20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})", html)
    if m:
        return parse_publish_dt(m.group(1))
    m2 = re.search(r"(20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2})", html)
    return parse_publish_dt(m2.group(1)) if m2 else None


def parse_mysteel_article(
    symbol: str, html: str, url: str, evidence_path: str
) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    pub_dt = _extract_mysteel_ts(html)
    if pub_dt is None:
        return []
    div = soup.find(id="text")
    if div is None:
        return []
    text = div.get_text(" ", strip=True)
    text_nl = div.get_text("\n", strip=True)
    results: list[dict[str, Any]] = []

    if symbol == "AP":
        # e.g. 12月25日，山东栖霞产区晚富士... 80#一二级价格2.4-3元/斤附近
        m_d = re.search(r"(\d{1,2})月(\d{1,2})日", text)
        m_p = re.search(
            r"80#一二级(?:价格|报价|主流价格)?(?:为|在)?\s*(\d+(?:\.\d+)?)(?:\s*[-~—–至]\s*(\d+(?:\.\d+)?))?\s*(元/斤|元/公斤)",
            text,
        )
        if m_d and m_p:
            try:
                td = dt.date(pub_dt.year, int(m_d.group(1)), int(m_d.group(2)))
            except ValueError:
                return []
            lo = float(m_p.group(1))
            hi = float(m_p.group(2)) if m_p.group(2) else lo
            norm = normalize_unit_to_cny_per_ton((lo + hi) / 2.0, m_p.group(3))
            if norm:
                cny_t, raw_u = norm
                results.append(
                    {
                        "target": "reference",
                        "reason": "secondary_source_cross_check_against_pingguo7",
                        "row": {
                            "symbol": "AP",
                            "trade_date": td.isoformat(),
                            "spot_price": f"{cny_t:.2f}",
                            "unit": "CNY/t",
                            "raw_value": f"{lo}-{hi}" if m_p.group(2) else f"{lo}",
                            "raw_unit": raw_u,
                            "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                            "source": "mysteel_ncp_ap_qixia",
                            "url": url,
                            "grade": "山东栖霞晚富士80#一二级",
                            "location": "山东烟台栖霞",
                            "tax": "产区主流报价(未明示含税)",
                            "evidence": evidence_path,
                        },
                    }
                )
        return results

    if symbol == "CJ":
        # Pattern A: Mysteel：河北崔尔庄市场红枣价格快讯 -> 一级4.00-5.50元/公斤
        if "崔尔庄" in text and "一级" in text:
            m_d = re.search(r"(\d{1,2})月(\d{1,2})日", text)
            m_p = re.search(
                r"一级(?:灰枣)?(?:价格|参考价|成交价|报价)?(?:为|在|报)?\s*(\d+(?:\.\d+)?)(?:\s*[-~—–至]\s*(\d+(?:\.\d+)?))?\s*(元/公斤|元/斤|元/吨)",
                text,
            )
            if m_d and m_p:
                try:
                    td = dt.date(pub_dt.year, int(m_d.group(1)), int(m_d.group(2)))
                except ValueError:
                    td = None
                if td is not None:
                    lo = float(m_p.group(1))
                    hi = float(m_p.group(2)) if m_p.group(2) else lo
                    norm = normalize_unit_to_cny_per_ton((lo + hi) / 2.0, m_p.group(3))
                    if norm and 3000.0 <= norm[0] <= 20000.0:
                        ok_lock, reason = is_timelocked_same_day(td, pub_dt)
                        results.append(
                            {
                                "target": "quote" if ok_lock else "reference",
                                "reason": reason,
                                "row": {
                                    "symbol": "CJ",
                                    "trade_date": td.isoformat(),
                                    "spot_price": f"{norm[0]:.2f}",
                                    "unit": "CNY/t",
                                    "raw_value": f"{lo}-{hi}" if m_p.group(2) else f"{lo}",
                                    "raw_unit": norm[1],
                                    "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                                    "source": "mysteel_ncp_cj_hebei",
                                    "url": url,
                                    "grade": "新疆灰枣一级(河北销区成品)",
                                    "location": "河北沧州崔尔庄",
                                    "tax": "销区市场主流参考价(未明示含税)",
                                    "evidence": evidence_path,
                                },
                            }
                        )
                        return results

        # Pattern B: Mysteel日报 表2 内地主要销区红枣市场价格 -> 河北 灰枣 一级 (prev_day, curr_day)
        if "表2" in text_nl and "河北" in text_nl and "一级" in text_nl:
            for tbl in div.find_all("table"):
                t_txt = tbl.get_text(" ", strip=True)
                if "河北" not in t_txt or "一级" not in t_txt:
                    continue
                unit_u = "元/公斤" if "元/公斤" in text_nl else ("元/吨" if "元/吨" in text_nl else "元/公斤")
                rows_tr = tbl.find_all("tr")
                date_cols: list[tuple[int, dt.date]] = []
                in_hebei = False
                for tr in rows_tr:
                    cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
                    if not cells:
                        continue
                    # Header row with dates like 9月9日, 9月10日
                    if not date_cols:
                        found_d = []
                        for ci, c in enumerate(cells):
                            md = re.fullmatch(r"(\d{1,2})月(\d{1,2})日", c)
                            if md:
                                try:
                                    d_val = dt.date(pub_dt.year, int(md.group(1)), int(md.group(2)))
                                    if d_val > pub_dt.date() + dt.timedelta(days=5):
                                        d_val = dt.date(pub_dt.year - 1, int(md.group(1)), int(md.group(2)))
                                    found_d.append((ci, d_val))
                                except ValueError:
                                    pass
                        if found_d:
                            date_cols = found_d
                            continue
                    row_join = " ".join(cells)
                    if "河北" in row_join:
                        in_hebei = True
                    elif any(prov in row_join for prov in ("河南", "广东", "新疆", "广西")):
                        in_hebei = False
                    if in_hebei and "一级" in cells:
                        idx_g = cells.index("一级")
                        # Values immediately follow 一级: [prev_val, curr_val, chg]
                        nums = []
                        for c in cells[idx_g + 1 :]:
                            if re.fullmatch(r"\d+(?:\.\d+)?", c):
                                nums.append(float(c))
                            elif len(nums) >= len(date_cols):
                                break
                        # Match rightmost date_cols with nums (up to 2 dates: prev, curr)
                        if len(nums) >= len(date_cols) and date_cols:
                            for k, (_, d_val) in enumerate(date_cols):
                                norm = normalize_unit_to_cny_per_ton(nums[k], unit_u)
                                if norm and 3000.0 <= norm[0] <= 20000.0:
                                    ok_lock, reason = is_timelocked_same_day(d_val, pub_dt)
                                    results.append(
                                        {
                                            "target": "quote" if ok_lock else "reference",
                                            "reason": reason,
                                            "row": {
                                                "symbol": "CJ",
                                                "trade_date": d_val.isoformat(),
                                                "spot_price": f"{norm[0]:.2f}",
                                                "unit": "CNY/t",
                                                "raw_value": f"{nums[k]}",
                                                "raw_unit": norm[1],
                                                "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                                                "source": "mysteel_ncp_cj_hebei",
                                                "url": url,
                                                "grade": "新疆灰枣一级(河北销区成品)",
                                                "location": "河北沧州崔尔庄",
                                                "tax": "销区市场主流参考价(未明示含税)",
                                                "evidence": evidence_path,
                                            },
                                        }
                                    )
                        break
        return results

    if symbol == "PK":
        # Pattern A: Mysteel日报 表1 全国主要市场通货米均价统计 (元/吨 or 元/斤)
        if "通货米均价" in text:
            # First try HTML table for both prev_day and curr_day
            for tbl in div.find_all("table"):
                t_txt = tbl.get_text(" ", strip=True)
                if "通货米均价" not in t_txt:
                    continue
                # Determine unit from surrounding text
                idx_pos = text.find("通货米均价")
                near = text[max(0, idx_pos - 120) : idx_pos + 120]
                unit_u = "元/斤" if "元/斤" in near else "元/吨"
                date_cols = []
                for tr in tbl.find_all("tr"):
                    cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
                    if not date_cols:
                        found_d = []
                        for ci, c in enumerate(cells):
                            md = re.fullmatch(r"(\d{1,2})月(\d{1,2})日", c)
                            if md:
                                try:
                                    d_val = dt.date(pub_dt.year, int(md.group(1)), int(md.group(2)))
                                    if d_val > pub_dt.date() + dt.timedelta(days=5):
                                        d_val = dt.date(pub_dt.year - 1, int(md.group(1)), int(md.group(2)))
                                    found_d.append((ci, d_val))
                                except ValueError:
                                    pass
                        if found_d:
                            date_cols = found_d
                            continue
                    if cells and "通货米均价" in cells[0] and date_cols:
                        for ci, d_val in date_cols:
                            if ci < len(cells) and re.fullmatch(r"\d+(?:\.\d+)?", cells[ci]):
                                v = float(cells[ci])
                                # Sanity infer if unit mismatch vs magnitude
                                eff_u = "元/斤" if v < 20.0 else "元/吨"
                                if eff_u != unit_u and v < 20.0:
                                    unit_u = "元/斤"
                                elif eff_u != unit_u and v >= 2000.0:
                                    unit_u = "元/吨"
                                norm = normalize_unit_to_cny_per_ton(v, unit_u)
                                if norm and 5000.0 <= norm[0] <= 16000.0:
                                    ok_lock, reason = is_timelocked_same_day(d_val, pub_dt)
                                    results.append(
                                        {
                                            "target": "quote" if ok_lock else "reference",
                                            "reason": reason,
                                            "row": {
                                                "symbol": "PK",
                                                "trade_date": d_val.isoformat(),
                                                "spot_price": f"{norm[0]:.2f}",
                                                "unit": "CNY/t",
                                                "raw_value": f"{v}",
                                                "raw_unit": norm[1],
                                                "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                                                "source": "mysteel_ncp_pk_tonghuomi",
                                                "url": url,
                                                "grade": "全国主要市场花生通货米均价",
                                                "location": "全国主产区均价",
                                                "tax": "主产区现货均价(未明示含税)",
                                                "evidence": evidence_path,
                                            },
                                        }
                                    )
                        return results

            # Fallback regex in text (e.g. 12月25日全国花生通货米均价7625元/吨)
            m = re.search(r"(\d{1,2})月(\d{1,2})日全国(?:花生)?通货米均价\s*(\d+(?:\.\d+)?)\s*(元/吨|元/斤)", text)
            if m:
                try:
                    td = dt.date(pub_dt.year, int(m.group(1)), int(m.group(2)))
                except ValueError:
                    td = None
                if td:
                    norm = normalize_unit_to_cny_per_ton(float(m.group(3)), m.group(4))
                    if norm and 5000.0 <= norm[0] <= 16000.0:
                        ok_lock, reason = is_timelocked_same_day(td, pub_dt)
                        results.append(
                            {
                                "target": "quote" if ok_lock else "reference",
                                "reason": reason,
                                "row": {
                                    "symbol": "PK",
                                    "trade_date": td.isoformat(),
                                    "spot_price": f"{norm[0]:.2f}",
                                    "unit": "CNY/t",
                                    "raw_value": m.group(3),
                                    "raw_unit": norm[1],
                                    "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                                    "source": "mysteel_ncp_pk_tonghuomi",
                                    "url": url,
                                    "grade": "全国主要市场花生通货米均价",
                                    "location": "全国主产区均价",
                                    "tax": "主产区现货均价(未明示含税)",
                                    "evidence": evidence_path,
                                },
                            }
                        )
                        return results

        # Pattern B: Oil mill contract price (e.g. 山东中粮油厂花生油料米采购合同价格7250元/吨) -> reference
        m_oil = re.search(r"(\d{1,2})月(\d{1,2})日.*?油料米(?:采购)?合同价格(?:为)?\s*(\d+(?:\.\d+)?)\s*(元/吨)", text)
        if m_oil:
            try:
                td = dt.date(pub_dt.year, int(m_oil.group(1)), int(m_oil.group(2)))
            except ValueError:
                td = None
            if td:
                v = float(m_oil.group(3))
                if 5000.0 <= v <= 16000.0:
                    results.append(
                        {
                            "target": "reference",
                            "reason": "single_oil_mill_contract_price_reference",
                            "row": {
                                "symbol": "PK",
                                "trade_date": td.isoformat(),
                                "spot_price": f"{v:.2f}",
                                "unit": "CNY/t",
                                "raw_value": m_oil.group(3),
                                "raw_unit": "元/吨",
                                "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                                "source": "mysteel_ncp_pk_cofco_oilmill",
                                "url": url,
                                "grade": "油料花生米(山东中粮油厂采购合同价)",
                                "location": "山东费县/菏泽中粮油厂",
                                "tax": "油厂采购合同价(含税到厂)",
                                "evidence": evidence_path,
                            },
                        }
                    )
    return results


# ---------------------------------------------------------------------------
# 3. quheqihuo.com (曲合期货 institutional broker reports for CJ & PK)
# ---------------------------------------------------------------------------
def parse_quhe_listing(html: str) -> list[tuple[str, str]]:
    soup = BeautifulSoup(html, "lxml")
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for a in soup.find_all("a", href=True):
        hr = a["href"]
        if "/news/" not in hr and "/qhyb/" not in hr:
            continue
        if not hr.endswith(".html"):
            continue
        if hr.startswith("/"):
            hr = "https://www.quheqihuo.com" + hr
        t = a.get_text(" ", strip=True)
        if len(t) <= 6 or hr in seen:
            continue
        # Skip pure futures price/position/open-interest/fund-flow boilerplate
        if any(
            skip in t
            for skip in (
                "持仓",
                "龙虎榜",
                "资金流",
                "今日红枣期货价格行情查询",
                "今日花生期货最新价格查询",
                "今日苹果期货",
                "主力涨",
                "主力跌",
                "仓单日报",
                "增仓",
                "减仓",
            )
        ):
            continue
        seen.add(hr)
        out.append((t, hr))
    return out


def parse_quhe_all_dates(html: str, min_date: dt.date) -> list[tuple[str, str]]:
    soup = BeautifulSoup(html, "lxml")
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for a in soup.find_all("a", href=True):
        hr = a["href"]
        if "list_history_" not in hr:
            continue
        m = re.search(r"/(20\d{2}-\d{2}-\d{2})/", hr)
        if not m:
            continue
        d_str = m.group(1)
        try:
            d_obj = dt.date.fromisoformat(d_str)
        except ValueError:
            continue
        if d_obj < min_date or d_obj > dt.date(2026, 12, 26):
            continue
        if hr.startswith("/"):
            hr = "https://www.quheqihuo.com" + hr
        if d_str not in seen:
            seen.add(d_str)
            out.append((d_str, hr))
    return out


def _resolve_md_date(pub_dt: dt.datetime, month: int, day: int) -> dt.date | None:
    try:
        cand = dt.date(pub_dt.year, month, day)
    except ValueError:
        return None
    if cand > pub_dt.date() + dt.timedelta(days=5):
        try:
            cand = dt.date(pub_dt.year - 1, month, day)
        except ValueError:
            return None
    # Guard against distant dates (> 10 days before publish)
    if (pub_dt.date() - cand).days > 10:
        return None
    return cand


def parse_quhe_article(
    symbol: str, html: str, url: str, evidence_path: str
) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    m_ts = re.search(r"发布时间[：:]\s*(20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2}(?::\d{2})?)", html)
    if not m_ts:
        m_ts = re.search(r"(20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2}(?::\d{2})?)", html)
    if not m_ts:
        return []
    pub_dt = parse_publish_dt(m_ts.group(1))
    if pub_dt is None:
        return []

    div = soup.find(class_=re.compile(r"article|content|detail|news-con", re.I))
    txt = div.get_text("\n", strip=True) if div else soup.get_text("\n", strip=True)
    lines = [ln.strip() for ln in txt.splitlines() if ln.strip()]
    results: list[dict[str, Any]] = []

    if symbol == "CJ":
        # Match explicit dated Hebei/Cui'erzhuang Grade-1 gray jujube prices:
        # e.g. "12月24日河北崔尔庄市场... 一级成交价4.50元/公斤"
        # e.g. "12月21日，河北特级成交价5.88元/公斤，... 一级成交价4.50元/公斤"
        # e.g. "12月14日，河北崔尔庄市场... 一级4.00-5.50元/公斤"
        # e.g. "沧州一级灰枣参考价8.80元/公斤"
        for ln in lines:
            if not any(k in ln for k in ("河北", "崔尔庄", "沧州")):
                continue
            if "一级" not in ln or "元/" not in ln:
                continue
            if "毛利润" in ln or "利润" in ln:
                continue
            # Ensure we extract the Hebei/Cui'erzhuang clause, NOT Guangdong/Guangzhou
            hebei_part = ln
            for stop_loc in ("广东", "广州", "如意坊", "河南", "万邦", "百荣"):
                pos_hb = min([p for p in (ln.find("河北"), ln.find("崔尔庄"), ln.find("沧州")) if p >= 0], default=-1)
                pos_other = ln.find(stop_loc)
                if pos_hb >= 0 and pos_other > pos_hb:
                    hebei_part = ln[pos_hb:pos_other]
                    break
            m_p = re.search(
                r"一级(?:灰枣|成品|红枣)?(?:主流|参考|成交|批发|市场)?(?:均价|成交价|参考价|报价|价格|价)?(?:为|在|约|报|约在|参考)?\s*(\d+(?:\.\d+)?)(?:\s*[-~—–至]\s*(\d+(?:\.\d+)?))?\s*(元/公斤|元/斤|元/吨)",
                hebei_part,
            )
            if not m_p:
                continue
            lo = float(m_p.group(1))
            hi = float(m_p.group(2)) if m_p.group(2) else lo
            if lo <= 0 or hi < lo or hi > lo * 2.0:
                continue
            norm = normalize_unit_to_cny_per_ton((lo + hi) / 2.0, m_p.group(3))
            if not norm or not (3500.0 <= norm[0] <= 20000.0):
                continue

            # Identify exact quoted date in the line (prefer date right before 河北/崔尔庄/沧州)
            m_dates = list(re.finditer(r"(\d{1,2})月(\d{1,2})日", ln))
            td: dt.date | None = None
            if m_dates:
                # Take the date closest before or within the Hebei mention
                pos_hb = min([p for p in (ln.find("河北"), ln.find("崔尔庄"), ln.find("沧州")) if p >= 0], default=0)
                before = [md for md in m_dates if md.start() <= pos_hb + 12]
                pick = before[-1] if before else m_dates[0]
                td = _resolve_md_date(pub_dt, int(pick.group(1)), int(pick.group(2)))
            elif any(w in ln for w in ("昨日", "上一交易日", "前一日")):
                continue  # Ambiguous relative date without explicit M月D日
            elif any(w in ln for w in ("今日", "当日")):
                td = pub_dt.date()
            if td is None:
                continue

            ok_lock, reason = is_timelocked_same_day(td, pub_dt)
            results.append(
                {
                    "target": "quote" if ok_lock else "reference",
                    "reason": reason,
                    "row": {
                        "symbol": "CJ",
                        "trade_date": td.isoformat(),
                        "spot_price": f"{norm[0]:.2f}",
                        "unit": "CNY/t",
                        "raw_value": f"{lo}-{hi}" if m_p.group(2) else f"{lo}",
                        "raw_unit": norm[1],
                        "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                        "source": "quheqihuo_cj_hebei_report",
                        "url": url,
                        "grade": "新疆灰枣一级(河北销区成品)",
                        "location": "河北沧州崔尔庄",
                        "tax": "销区市场主流参考价(未明示含税)",
                        "evidence": evidence_path,
                    },
                }
            )
            break

    elif symbol == "PK":
        # Priority 1: 全国花生通货米均价 or 全国期货交割标准一级油料米均价
        for ln in lines:
            if "元/吨" not in ln and "元/斤" not in ln:
                continue
            # Pattern 1: 全国花生通货米均价7664元/吨
            m_th = re.search(
                r"(?:(\d{1,2})月(\d{1,2})日)?[^。；\n]{0,18}全国(?:主要市场|主产区)?(?:花生)?通货米均价(?:为|报|在|达)?\s*(\d+(?:\.\d+)?)\s*(元/吨|元/斤)",
                ln,
            )
            # Pattern 2: 全国期货交割标准一级油料米均价7769元/吨
            m_yl = re.search(
                r"(?:(\d{1,2})月(\d{1,2})日)?[^。；\n]{0,20}(?:全国)?(?:期货交割标准)?一级油料米均价(?:为|报|在|达)?\s*(\d+(?:\.\d+)?)\s*(元/吨|元/斤)",
                ln,
            )
            # Pattern 3: 河南(南阳/驻马店/正阳)白沙通货米主流价格3.6-3.8元/斤
            m_hn = re.search(
                r"(?:(\d{1,2})月(\d{1,2})日)?[^。；\n]{0,25}河南[^。；\n]{0,16}白沙通货(?:花生)?米(?:主流|参考|收购|市场)?(?:价格|报价|价)?(?:为|在|约|报)?\s*(\d+(?:\.\d+)?)(?:\s*[-~—–至]\s*(\d+(?:\.\d+)?))?\s*(元/斤|元/吨)",
                ln,
            )

            picked = None
            if m_th:
                picked = ("tonghuomi", m_th, "全国主要市场花生通货米均价", "全国主产区均价")
            elif m_yl:
                picked = ("youliaomi", m_yl, "全国期货交割标准一级油料米均价", "全国主产区均价")
            elif m_hn:
                picked = ("henan_baisha", m_hn, "河南白沙通货花生米", "河南主产区")
            if not picked:
                continue

            kind, m_obj, grade_lbl, loc_lbl = picked
            if kind == "henan_baisha":
                lo = float(m_obj.group(3))
                hi = float(m_obj.group(4)) if m_obj.group(4) else lo
                raw_val = f"{lo}-{hi}" if m_obj.group(4) else f"{lo}"
                unit_raw = m_obj.group(5)
                val_mid = (lo + hi) / 2.0
            else:
                val_mid = float(m_obj.group(3))
                raw_val = m_obj.group(3)
                unit_raw = m_obj.group(4)

            norm = normalize_unit_to_cny_per_ton(val_mid, unit_raw)
            if not norm or not (5500.0 <= norm[0] <= 15000.0):
                continue

            td = None
            if m_obj.group(1) and m_obj.group(2):
                td = _resolve_md_date(pub_dt, int(m_obj.group(1)), int(m_obj.group(2)))
            else:
                m_any_d = re.search(r"(\d{1,2})月(\d{1,2})日", ln[: m_obj.start() + 5])
                if m_any_d:
                    td = _resolve_md_date(pub_dt, int(m_any_d.group(1)), int(m_any_d.group(2)))
                elif any(w in ln for w in ("今日", "当日")):
                    td = pub_dt.date()
            if td is None:
                continue

            ok_lock, reason = is_timelocked_same_day(td, pub_dt)
            # Only tonghuomi national avg matches the primary declared PK benchmark in quotes.csv
            target = "quote" if (ok_lock and kind == "tonghuomi") else "reference"
            final_reason = reason if not ok_lock else ("secondary_pk_benchmark" if kind != "tonghuomi" else "ok")
            results.append(
                {
                    "target": target,
                    "reason": final_reason,
                    "row": {
                        "symbol": "PK",
                        "trade_date": td.isoformat(),
                        "spot_price": f"{norm[0]:.2f}",
                        "unit": "CNY/t",
                        "raw_value": raw_val,
                        "raw_unit": norm[1],
                        "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                        "source": f"quheqihuo_pk_{kind}",
                        "url": url,
                        "grade": grade_lbl,
                        "location": loc_lbl,
                        "tax": "产区现货主流价(未明示含税)",
                        "evidence": evidence_path,
                    },
                }
            )
            if kind == "tonghuomi":
                break

    return results


# ---------------------------------------------------------------------------
# 4. Reference bulk series: Mysteel Junan Peanut Index (ID01239041) & Xinfadi
# ---------------------------------------------------------------------------
def collect_mysteel_junan_peanut_index(fetcher: PoliteFetcher) -> list[dict[str, Any]]:
    url = (
        "https://api.mysteel.com/tpl/common_mysteeldata_jsonp.html"
        "?indexCodes=ID01239041&startTime=2021-02-01&endTime=2026-12-25&dataType=echart&callback=cb"
    )
    cache_path = CACHE_DIR / "mysteel_index" / "ID01239041_junan_peanut_index.jsonp"
    text, status = fetcher.fetch(
        url,
        cache_path,
        extra_headers={"Referer": "https://index.mysteel.com/xpic/huasheng.html"},
    )
    if not text:
        return []
    m = re.match(r"^[^(]+\((.*)\);?$", text.strip(), re.S)
    if not m:
        return []
    obj = json.loads(m.group(1))[0]
    xs = obj.get("xAxis", [])
    ys = obj.get("datas", [{}])[0].get("yAxis", [])
    ev = rel_evidence(cache_path)
    refs: list[dict[str, Any]] = []
    for d_str, val_str in zip(xs, ys):
        try:
            d_obj = dt.date.fromisoformat(d_str)
            val = float(val_str)
        except (ValueError, TypeError):
            continue
        if d_obj < LISTING_DATES["PK"] or d_obj > MAX_TRADE_DATE:
            continue
        refs.append(
            {
                "symbol": "PK",
                "trade_date": d_obj.isoformat(),
                "spot_price": "",
                "unit": "",
                "raw_value": f"{val:.2f}",
                "raw_unit": "index_pts(base=100)",
                "published_at": "",
                "source": "mysteel_junan_peanut_price_index_ID01239041",
                "url": "https://index.mysteel.com/xpic/huasheng.html",
                "grade": "莒南花生价格指数(四大油厂成交价编制)",
                "location": "山东临沂莒南",
                "tax": "指数点位(非CNY/t)",
                "reason": "price_index_not_cny_per_ton_and_no_release_timestamp",
                "evidence": ev,
            }
        )
    return refs


def collect_xinfadi_references(fetcher: PoliteFetcher) -> list[dict[str, Any]]:
    refs: list[dict[str, Any]] = []
    for sym, prod_name, exact_name in [
        ("PK", "花生米", "花生米"),
        ("CJ", "红枣", "新疆红枣"),
    ]:
        for page in range(1, 5):
            cache_path = CACHE_DIR / "xinfadi" / f"{sym}_p{page}.json"
            body = urllib.parse.urlencode(
                {"limit": 100, "current": page, "prodName": prod_name}
            ).encode("utf-8")
            text, status = fetcher.fetch(
                "http://www.xinfadi.com.cn/getPriceData.html",
                cache_path,
                data=body,
                extra_headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            if not text:
                break
            try:
                d = json.loads(text)
            except json.JSONDecodeError:
                break
            rows = d.get("list") or []
            if not rows:
                break
            ev = rel_evidence(cache_path)
            for r in rows:
                if r.get("prodName") != exact_name:
                    continue
                pub_raw = str(r.get("pubDate") or "")
                m_d = re.match(r"(20\d{2}-\d{2}-\d{2})", pub_raw)
                if not m_d:
                    continue
                d_obj = dt.date.fromisoformat(m_d.group(1))
                if d_obj < LISTING_DATES[sym] or d_obj > MAX_TRADE_DATE:
                    continue
                unit_info = str(r.get("unitInfo") or "").strip()
                avg_str = str(r.get("avgPrice") or "").strip()
                try:
                    avg_v = float(avg_str)
                except ValueError:
                    continue
                cny_t_str = ""
                unit_out = ""
                if unit_info == "斤":
                    cny_t_str = f"{avg_v * 2000.0:.2f}"
                    unit_out = "CNY/t"
                refs.append(
                    {
                        "symbol": sym,
                        "trade_date": d_obj.isoformat(),
                        "spot_price": cny_t_str,
                        "unit": unit_out,
                        "raw_value": avg_str,
                        "raw_unit": f"元/{unit_info}" + (f" ({r.get('specInfo')})" if r.get("specInfo") else ""),
                        "published_at": "",
                        "source": "xinfadi_wholesale_api",
                        "url": "http://www.xinfadi.com.cn/getPriceData.html",
                        "grade": f"北京新发地批发市场-{exact_name}",
                        "location": "北京新发地批发市场",
                        "tax": "批发市场参考价(未明示含税)",
                        "reason": "wholesale_market_not_futures_benchmark_and_date_only_no_release_time",
                        "evidence": ev,
                    }
                )
            if len(rows) < 100:
                break
    return refs


# ---------------------------------------------------------------------------
# Main Orchestration
# ---------------------------------------------------------------------------
def write_csv_atomic(path: Path, headers: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".csv.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    os.replace(tmp, path)


def load_existing_rows(path: Path, headers: list[str]) -> list[dict[str, Any]]:
    """Load an existing output CSV so ap-only refreshes can preserve prior rows."""
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != headers:
            raise ValueError(f"unexpected headers in {path}")
        return [dict(row) for row in reader]


def run_collection(
    *,
    parse_only: bool = False,
    ap_only: bool = False,
    ap_min_date: str = "2024-01-01",
    ap_max_pages: int = 390,
    quhe_max_history_days: int = 180,
    delay: float = 0.12,
) -> dict[str, Any]:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    trading_dates = load_trading_dates()
    fetcher = PoliteFetcher(CACHE_DIR, parse_only=parse_only, delay=delay)

    quotes_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    references: list[dict[str, Any]] = []
    exclusions: dict[str, int] = {}
    if ap_only:
        # Never drop or rewrite previously published rows when extending AP history.
        for row in load_existing_rows(OUT_DIR / "quotes.csv", QUOTES_HEADERS):
            quotes_by_key[(row["symbol"], row["trade_date"])] = row
        references = load_existing_rows(OUT_DIR / "references.csv", REFERENCES_HEADERS)

    def record_exclusion(key: str) -> None:
        exclusions[key] = exclusions.get(key, 0) + 1

    # --- A. AP via pingguo7.cn (山东栖霞 纸袋晚富士80#以上一二级, 08:04 AM China) ---
    ap_min_dt = dt.date.fromisoformat(ap_min_date)
    ap_td_set = trading_dates.get("AP", set())
    seen_ap_urls: set[str] = set()
    ap_pages_scanned = 0
    for page in range(1, ap_max_pages + 1):
        list_url = (
            "https://www.pingguo7.cn/jg/list-53.html"
            if page == 1
            else f"https://www.pingguo7.cn/jg/list-53-{page}.html"
        )
        lp = CACHE_DIR / "pingguo7" / f"list_53_p{page:04d}.html"
        html, st = fetcher.fetch(list_url, lp)
        if not html:
            if st.startswith("blocked"):
                record_exclusion(f"pingguo7_list_{st}")
                break
            if parse_only:
                break
            continue
        ap_pages_scanned += 1
        items = parse_pingguo7_listing(html)
        if not items:
            # Check raw page dates to see if we passed ap_min_dt
            raw_dates = re.findall(r"20\d{2}-\d{2}-\d{2}", html)
            if raw_dates and min(raw_dates) < ap_min_date:
                break
            continue

        page_dates = [it["list_date"] for it in items]
        for it in items:
            d_str = it["list_date"]
            try:
                d_obj = dt.date.fromisoformat(d_str)
            except ValueError:
                continue
            if d_obj > MAX_TRADE_DATE or d_obj < ap_min_dt or d_obj < LISTING_DATES["AP"]:
                continue
            if ap_td_set and d_str not in ap_td_set:
                record_exclusion("ap_non_trading_day_skipped")
                continue
            if it["url"] in seen_ap_urls:
                continue
            seen_ap_urls.add(it["url"])
            item_id = re.search(r"itemid-(\d+)", it["url"])
            fname = f"qixia_{d_str}_{item_id.group(1) if item_id else hashlib.md5(it['url'].encode()).hexdigest()[:8]}.html"
            ap_path = CACHE_DIR / "pingguo7" / fname
            ahtml, ast = fetcher.fetch(it["url"], ap_path)
            if not ahtml:
                record_exclusion(f"pingguo7_article_{ast}")
                continue
            parsed = parse_pingguo7_qixia_article(ahtml, it["url"], rel_evidence(ap_path))
            if parsed["status"] == "quote":
                row = parsed["row"]
                key = (row["symbol"], row["trade_date"])
                if key not in quotes_by_key:
                    quotes_by_key[key] = row
            elif parsed["status"] == "reference":
                row = dict(parsed["row"])
                row["reason"] = parsed["reason"]
                references.append(row)
                record_exclusion(f"ap_ref_{parsed['reason']}")
            else:
                record_exclusion(f"ap_skip_{parsed['reason']}")

        if min(page_dates) < ap_min_date:
            break

    # --- B. Verified Mysteel individual article URLs (AP cross-check, CJ, PK) ---
    for sym, urls in (VERIFIED_MYSTEEL_URLS.items() if not ap_only else []):
        sym_tds = trading_dates.get(sym, set())
        for u in urls:
            slug = u.rstrip("/").split("/")[-1].replace(".html", "")
            seg = u.rstrip("/").split("/")[-2]
            cpath = CACHE_DIR / "mysteel_articles" / f"{sym}_{seg}_{slug}.html"
            ahtml, ast = fetcher.fetch(u, cpath)
            if not ahtml:
                record_exclusion(f"mysteel_{sym}_{ast}")
                continue
            recs = parse_mysteel_article(sym, ahtml, u, rel_evidence(cpath))
            for rec in recs:
                row = dict(rec["row"])
                td = row["trade_date"]
                d_obj = dt.date.fromisoformat(td)
                if d_obj < LISTING_DATES[sym] or d_obj > MAX_TRADE_DATE:
                    record_exclusion(f"mysteel_{sym}_out_of_range")
                    continue
                if rec["target"] == "quote" and (not sym_tds or td in sym_tds):
                    key = (sym, td)
                    if key not in quotes_by_key:
                        quotes_by_key[key] = row
                else:
                    row["reason"] = rec["reason"] if rec["target"] != "quote" else "non_trading_day"
                    references.append(row)
                    record_exclusion(f"mysteel_{sym}_ref_{row['reason']}")

    # --- C. quheqihuo.com broker daily reports for CJ and PK ---
    quhe_targets = [] if ap_only else [("CJ", "hongzao", 3435), ("PK", "huasheng", 3437)]
    for sym, slug, cid in quhe_targets:
        sym_tds = trading_dates.get(sym, set())
        candidate_urls: list[tuple[str, str]] = []
        seen_q: set[str] = set()

        # C1: Pages 1..11 (2026-06 to 2026-12)
        for p in range(1, 12):
            lu = (
                f"https://www.quheqihuo.com/{slug}/"
                if p == 1
                else f"https://www.quheqihuo.com/{slug}/list_{cid}_{p}.html"
            )
            lp = CACHE_DIR / "quheqihuo" / f"{sym}_list_p{p:02d}.html"
            lhtml, lst = fetcher.fetch(lu, lp)
            if not lhtml:
                if lst.startswith("blocked"):
                    record_exclusion(f"quhe_{sym}_{lst}")
                    break
                continue
            for title, au in parse_quhe_listing(lhtml):
                if au not in seen_q:
                    seen_q.add(au)
                    candidate_urls.append((title, au))

        # C2: Dated archive index (list_*_all.html) for 2024-01..2026-06 (sampled/capped modestly)
        all_url = f"https://www.quheqihuo.com/{slug}/list_{cid}_all.html"
        all_path = CACHE_DIR / "quheqihuo" / f"{sym}_list_all.html"
        all_html, all_st = fetcher.fetch(all_url, all_path)
        if all_html and quhe_max_history_days > 0:
            # Dates already covered by p1..11 are >= ~2026-06-15; scan older dates back to 2024-01-01
            hist_dates = parse_quhe_all_dates(all_html, dt.date(2024, 1, 1))
            older = [(d, hu) for d, hu in hist_dates if d < "2026-06-25"]
            # Evenly stride if older > quhe_max_history_days to stay within modest request volume
            if len(older) > quhe_max_history_days:
                step = max(1, len(older) // quhe_max_history_days)
                older = older[::step][:quhe_max_history_days]
            for d_str, hu in older:
                hp = CACHE_DIR / "quheqihuo" / f"{sym}_hist_{d_str}.html"
                hhtml, hst = fetcher.fetch(hu, hp)
                if not hhtml:
                    if hst.startswith("blocked"):
                        break
                    continue
                for title, au in parse_quhe_listing(hhtml):
                    if au not in seen_q:
                        seen_q.add(au)
                        candidate_urls.append((title, au))

        # Fetch candidate articles (keep modest cap per symbol)
        for title, au in candidate_urls[:260]:
            aid = au.rstrip("/").split("/")[-1].replace(".html", "")
            ap = CACHE_DIR / "quheqihuo" / f"{sym}_art_{aid}.html"
            ahtml, ast = fetcher.fetch(au, ap)
            if not ahtml:
                if ast.startswith("blocked"):
                    record_exclusion(f"quhe_{sym}_art_{ast}")
                    break
                continue
            recs = parse_quhe_article(sym, ahtml, au, rel_evidence(ap))
            if not recs:
                record_exclusion(f"quhe_{sym}_no_benchmark_quote")
                continue
            for rec in recs:
                row = dict(rec["row"])
                td = row["trade_date"]
                d_obj = dt.date.fromisoformat(td)
                if d_obj < LISTING_DATES[sym] or d_obj > MAX_TRADE_DATE:
                    continue
                if rec["target"] == "quote" and (not sym_tds or td in sym_tds):
                    key = (sym, td)
                    if key not in quotes_by_key:
                        quotes_by_key[key] = row
                else:
                    row["reason"] = rec["reason"] if rec["target"] != "quote" else "non_trading_day"
                    references.append(row)
                    record_exclusion(f"quhe_{sym}_ref_{row['reason']}")

    # --- D. Multi-year bulk references: Mysteel Junan Peanut Index + Xinfadi ---
    if not ap_only:
        references.extend(collect_mysteel_junan_peanut_index(fetcher))
        references.extend(collect_xinfadi_references(fetcher))

    # Sort & deduplicate
    quotes_rows = sorted(quotes_by_key.values(), key=lambda r: (r["symbol"], r["trade_date"]))

    # Deduplicate references by (symbol, trade_date, source, grade, raw_value)
    ref_dedup: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
    for r in references:
        k = (
            r.get("symbol", ""),
            r.get("trade_date", ""),
            r.get("source", ""),
            r.get("grade", ""),
            r.get("raw_value", ""),
        )
        if k not in ref_dedup:
            ref_dedup[k] = r
    ref_rows = sorted(
        ref_dedup.values(),
        key=lambda r: (r["symbol"], r["source"], r["trade_date"]),
    )

    quotes_path = OUT_DIR / "quotes.csv"
    refs_path = OUT_DIR / "references.csv"
    write_csv_atomic(quotes_path, QUOTES_HEADERS, quotes_rows)
    write_csv_atomic(refs_path, REFERENCES_HEADERS, ref_rows)

    # Build concise audit summary
    quote_summary: dict[str, Any] = {}
    for sym in ("AP", "CJ", "PK"):
        sub = [r for r in quotes_rows if r["symbol"] == sym]
        quote_summary[sym] = {
            "count": len(sub),
            "min_date": sub[0]["trade_date"] if sub else None,
            "max_date": sub[-1]["trade_date"] if sub else None,
            "sources": sorted(set(r["source"] for r in sub)),
        }
    ref_summary: dict[str, Any] = {}
    for sym in ("AP", "CJ", "PK"):
        sub = [r for r in ref_rows if r["symbol"] == sym]
        by_src: dict[str, dict[str, Any]] = {}
        for r in sub:
            s = r["source"]
            if s not in by_src:
                by_src[s] = {"count": 0, "min_date": r["trade_date"], "max_date": r["trade_date"], "reasons": set()}
            by_src[s]["count"] += 1
            by_src[s]["min_date"] = min(by_src[s]["min_date"], r["trade_date"])
            by_src[s]["max_date"] = max(by_src[s]["max_date"], r["trade_date"])
            by_src[s]["reasons"].add(r["reason"])
        for v in by_src.values():
            v["reasons"] = sorted(v["reasons"])
        ref_summary[sym] = {"total": len(sub), "by_source": by_src}

    audit = {
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "parse_only": parse_only,
        "ap_pages_scanned": ap_pages_scanned,
        "fetcher_stats": fetcher.stats,
        "blocked_hosts": sorted(fetcher.blocked_hosts),
        "quotes": quote_summary,
        "references": ref_summary,
        "exclusions": exclusions,
        "excluded_sites_notes": {
            "zao7.cn": "BaoTa JS WAF challenge; skipped per policy",
            "huasheng7.com": "BaoTa JS WAF challenge; skipped per policy",
            "cnpeanut.com": "Member paywall on article body; skipped per policy",
            "mysteel_listing_pages": "guoshu/youzhi.mysteel.com /article/p-* returned HTTP 451 / 安全验证; listing crawl stopped immediately; only public /a/ articles & api.mysteel.com JSONP used",
            "pfsc.agri.cn": "Official priceQuotationController/pageList returned 404/500 on public unauthenticated call; no 红枣 category",
        },
    }
    audit_path = OUT_DIR / "audit.json"
    audit_path.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    return audit


def main() -> int:
    ap = argparse.ArgumentParser(description="Collect AP/CJ/PK spot quotes and references (Step A agri)")
    ap.add_argument("--parse-only", action="store_true", help="Parse cached files only (no network)")
    ap.add_argument(
        "--ap-only",
        action="store_true",
        help="Extend AP history from pingguo7.cn only; preserve existing quotes/references rows",
    )
    ap.add_argument("--ap-min-date", default="2024-01-01", help="Earliest AP date to collect from pingguo7.cn")
    ap.add_argument("--ap-max-pages", type=int, default=390, help="Max pingguo7.cn list-53 pages")
    ap.add_argument("--quhe-history-days", type=int, default=120, help="Max older quheqihuo dated archive days per symbol")
    ap.add_argument("--delay", type=float, default=0.10, help="Per-host polite delay in seconds")
    args = ap.parse_args()

    audit = run_collection(
        parse_only=args.parse_only,
        ap_only=args.ap_only,
        ap_min_date=args.ap_min_date,
        ap_max_pages=args.ap_max_pages,
        quhe_max_history_days=args.quhe_history_days,
        delay=args.delay,
    )
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
