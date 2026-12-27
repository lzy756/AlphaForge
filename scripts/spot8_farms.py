"""Collect/parse farm-product spot quotes from public Sina finance/broker articles.

Step I ("farms") owns AP, CJ, b and PK.  The local archive under
``data/raw/rolling/spot8/farms/cache`` contains the original public HTML pages
from the seed lists in ``logs/team-spot8-1227/s_*.txt`` (fallback
``config/spot8_seeds/``).  By default this
script parses only that local archive (no network); ``--fetch`` is available
for explicitly requesting missing pages with ordinary, serial HTTP requests.

Rules implemented here:
* Only fresh, same-product spot quotes go to ``quotes.csv``.
* Quotes carrying stale/dated wording (昨日/上周/周末/explicit date), weekly or
  monthly averages, a publication timestamp after the 18:00 Shanghai cutoff,
  or an ambiguous date are kept in ``references.csv`` with the reason.
* A price range is accepted only for the exact matched product/grade; its
  midpoint is written to CSV and both bounds are preserved in
  ``raw_metadata.json``.
* Futures prices are never converted into spot prices.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import re
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Iterable

import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SEED_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227"
CONFIG_SEED_DIR = PROJECT_ROOT / "config" / "spot8_seeds"
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "farms"
CACHE_DIR = OUT_DIR / "cache"
QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
METADATA_PATH = OUT_DIR / "raw_metadata.json"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.5",
}

SEED_LISTS = {
    "AP": "s_ap.txt",
    "CJ": "s_cj.txt",
    "b": "s_b.txt",
    "PK": "s_pk.txt",
}

QUOTE_FIELDS = [
    "symbol", "trade_date", "spot_price", "unit", "published_at", "source",
    "url", "grade", "location", "tax", "evidence",
]
REFERENCE_FIELDS = [
    "symbol", "trade_date", "spot_price", "unit", "published_at", "source",
    "url", "grade", "location", "tax", "evidence", "reason", "raw_text",
]

# Stable benchmark declaration for each symbol (kept next to the output).
BENCHMARKS = {
    "AP": {
        "grade": "80#一二级晚富士",
        "location": "山东栖霞",
        "unit": "CNY/t",
        "tax": "未注明",
    },
    "CJ": {
        "grade": "一级灰枣",
        "location": "河北崔尔庄",
        "unit": "CNY/t",
        "tax": "未注明",
        "note": (
            "Broker summary lines state 河北一级灰枣现货价格; 河北崔尔庄 is the "
            "declared spot/delivery benchmark. Early 2024 reports label spot "
            "一级 as 期货二级; that mapping is preserved in the row grade."
        ),
    },
    "b": {
        "grade": "进口大豆净粮",
        "location": "天津、青岛港",
        "unit": "CNY/t",
        "tax": "未注明",
        "note": (
            "Source quote is 天津、青岛港进口大豆净粮 at the same price; the "
            "requested 青岛港 benchmark is explicitly included."
        ),
    },
    "PK": {
        "grade": "全国期货交割标准一级油料米均价",
        "location": "全国",
        "unit": "CNY/t",
        "tax": "未注明",
    },
}

# Exact benchmark patterns.  Whitespace is allowed inside the product name.
AP_PRICE_RE = re.compile(
    r"山东栖霞\s*80#\s*(?:起步)?\s*一二级晚富士价格\s*(?:为)?\s*"
    r"(\d+(?:\.\d+)?)\s*(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/斤"
)
CJ_SPOT_RE = re.compile(
    r"河北一级灰枣(现货价格|均价)\s*(\d+(?:\.\d+)?)\s*"
    r"(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/公斤"
)
# Early broker reports label spot 一级 as "一级（期货二级）".
CJ_CUER_RE = re.compile(
    r"一级（期货二级）价格\s*(?:在)?\s*(\d+(?:\.\d+)?)\s*"
    r"(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/公斤"
)
# Detailed Cuierzhuang 一级 quote, used as a reference when the article has no
# fresh benchmark summary line (weekly/daily commentary).
CJ_DETAIL_RE = re.compile(
    r"(?<!特)一级\s*(?:为|参考价?|价格|成交价)?\s*(?:为)?\s*"
    r"(\d+(?:\.\d+)?)\s*(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/公斤"
)
B_PORT_RE = re.compile(
    r"(?:天津、)?青岛港进口大豆净粮(?:报价|价)\s*"
    r"(\d+(?:\.\d+)?)\s*(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/吨"
)
PK_RE = re.compile(
    r"全国期货交割标准一级油料米均价\s*(\d+(?:\.\d+)?)\s*"
    r"(?:[-—–~至]\s*(\d+(?:\.\d+)?))?\s*元/吨"
)

# Markers that make a candidate stale, weekly/monthly or date-ambiguous.
STALE_RE = re.compile(
    r"昨日|上周|周末|前日|上一个?交易日|本周|本月|"
    r"截至|截止|\d{4}年\d{1,2}月\d{1,2}日|\d{1,2}月\d{1,2}日"
)
CUTOFF_TIME = dt.time(18, 0)


@dataclass(frozen=True)
class Seed:
    symbol: str
    url: str


def seed_urls() -> list[Seed]:
    seeds: list[Seed] = []
    for symbol, filename in SEED_LISTS.items():
        path = SEED_DIR / filename
        if not path.exists():
            path = CONFIG_SEED_DIR / filename
            if not path.exists():
                continue
        for line in path.read_text(encoding="utf-8").splitlines():
            url = line.strip()
            if url and url.startswith("http"):
                seeds.append(Seed(symbol, url))
    return seeds


def url_key(url: str) -> str:
    # Sina article ids are unique; the trailing basename is filesystem-safe.
    stem = url.rstrip("/").rsplit("/", 1)[-1]
    stem = re.sub(r"[^A-Za-z0-9_.-]", "_", stem)
    return stem or hashlib.sha1(url.encode()).hexdigest()[:16]


def cache_path(seed: Seed) -> Path:
    return CACHE_DIR / seed.symbol / f"{url_key(seed.url)}.html"


def fetch_all(delay: float, timeout: float, limit: int | None = None) -> None:
    """Fetch only missing seed pages, serially and with modest pacing."""
    seeds = seed_urls()
    if limit is not None:
        seeds = seeds[:limit]
    session = requests.Session()
    session.headers.update(HEADERS)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    fetched = 0
    for i, seed in enumerate(seeds, 1):
        target = cache_path(seed)
        if target.exists() and target.stat().st_size > 1000:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                resp = session.get(seed.url, timeout=timeout)
                resp.raise_for_status()
                if not resp.encoding or resp.encoding.lower() == "iso-8859-1":
                    resp.encoding = resp.apparent_encoding or "utf-8"
                html = resp.text
                target.write_text(html, encoding="utf-8")
                print(f"[fetch] {i}/{len(seeds)} {seed.symbol} {resp.status_code} "
                      f"{len(resp.content)}B {seed.url}", flush=True)
                fetched += 1
                last_exc = None
                break
            except Exception as exc:  # pragma: no cover - network diagnostics
                last_exc = exc
                time.sleep(1.5 * (attempt + 1))
        if last_exc is not None:
            print(f"[fetch-failed] {seed.symbol} {seed.url}: {last_exc}", flush=True)
        time.sleep(delay)
    print(f"[fetch] done, new={fetched}, total_seeds={len(seeds)}", flush=True)


def html_to_text(node) -> str:
    text = node.get_text("\n", strip=True)
    text = text.replace("\u3000", " ")
    text = re.sub(r"[ \t]+", " ", text)
    return text


def parse_article(html: str) -> dict | None:
    soup = BeautifulSoup(html, "html.parser")
    body = soup.select_one("#artibody")
    if body is None:
        return None
    title_el = soup.select_one(".second-title")
    date_el = soup.select_one(".date-source .date")
    source_el = soup.select_one(".date-source .ent-source, .date-source a")
    published = None
    raw_date = date_el.get_text(" ", strip=True) if date_el else ""
    m = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})", raw_date)
    if m:
        y, mo, d, hh, mm = map(int, m.groups())
        published = dt.datetime(y, mo, d, hh, mm)
    return {
        "title": title_el.get_text(" ", strip=True) if title_el else "",
        "published": published,
        "raw_date": raw_date,
        "source": source_el.get_text(" ", strip=True) if source_el else "",
        "text": html_to_text(body),
    }


def fmt_dt(value: dt.datetime | None) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S") if value else ""


def fmt_price(value: Decimal) -> str:
    value = value.quantize(Decimal("0.01"))
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def parse_bounds(match: re.Match, first_group: int = 1) -> tuple[Decimal, Decimal]:
    low = Decimal(match.group(first_group))
    high_text = match.group(first_group + 1)
    high = Decimal(high_text) if high_text else low
    if high < low:
        low, high = high, low
    return low, high


def evidence_rel(path: Path) -> str:
    return path.resolve().relative_to(PROJECT_ROOT).as_posix()


def stale_prefix(text: str, start: int) -> re.Match | None:
    return STALE_RE.search(text[:start])


def classify_freshness(
    article: dict,
    prefix: str,
    extra_reason: str | None = None,
) -> str | None:
    """Return None for a fresh quote, otherwise an exclusion reason."""
    if extra_reason:
        return extra_reason
    published = article.get("published")
    if published is None:
        return "missing/unparseable article publication timestamp"
    if published.time() > CUTOFF_TIME:
        return f"published at {published.strftime('%H:%M')} after 18:00 Shanghai time-lock cutoff"
    stale = stale_prefix(prefix, len(prefix))
    if stale:
        return f"stale/dated quote marker in text: {stale.group(0)}"
    return None


def infer_reference_trade_date(prefix: str, published: dt.datetime | None) -> str:
    if published is None:
        return ""
    # Preceding-day wording such as "昨日".
    if "昨日" in prefix or "前日" in prefix:
        return (published.date() - dt.timedelta(days=1)).isoformat()
    m = re.search(r"(?:截止|截至)\s*(\d{1,2})月(\d{1,2})日", prefix)
    if m:
        mo, day = int(m.group(1)), int(m.group(2))
        year = published.year
        try:
            candidate = dt.date(year, mo, day)
        except ValueError:
            candidate = None
        if candidate and candidate > published.date():
            try:
                candidate = dt.date(year - 1, mo, day)
            except ValueError:
                candidate = None
        if candidate:
            return candidate.isoformat()
    return published.date().isoformat()


def article_date_from_url(url: str) -> str:
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", url)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else ""


def snippet(text: str, limit: int = 480) -> str:
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


def first_line_with(text: str, needle: str, limit: int = 480) -> str:
    for line in text.splitlines():
        if needle in line:
            return snippet(line, limit)
    return ""


def build_from_archive() -> dict:
    seeds = seed_urls()
    quote_candidates: list[dict] = []
    references: list[dict] = []
    quote_meta: dict[str, dict] = {}
    reference_meta: list[dict] = []
    seen_cache: set[Path] = set()

    def add_quote(cand: dict, meta: dict) -> None:
        quote_candidates.append(cand)
        quote_meta[cand["_dedupe_key"]] = meta

    def add_reference(row: dict, meta: dict) -> None:
        references.append(row)
        reference_meta.append(meta)

    def build_row(symbol: str, trade_date: str, price: Decimal,
                  published: dt.datetime | None, source: str, url: str,
                  grade: str, location: str, tax: str, evidence: str) -> dict:
        bench = BENCHMARKS[symbol]
        return {
            "symbol": symbol,
            "trade_date": trade_date,
            "spot_price": fmt_price(price),
            "unit": bench["unit"],
            "published_at": fmt_dt(published),
            "source": source,
            "url": url,
            "grade": grade or bench["grade"],
            "location": location or bench["location"],
            "tax": tax or bench["tax"],
            "evidence": evidence,
        }

    for seed in seeds:
        cpath = cache_path(seed)
        if cpath in seen_cache:
            continue
        seen_cache.add(cpath)
        ev = evidence_rel(cpath)
        if not cpath.exists():
            row = build_row(seed.symbol, article_date_from_url(seed.url), Decimal(0),
                            None, "", seed.url, BENCHMARKS[seed.symbol]["grade"],
                            BENCHMARKS[seed.symbol]["location"],
                            BENCHMARKS[seed.symbol]["tax"], ev)
            row["spot_price"] = ""
            row.update({"reason": "cached page missing from local archive",
                        "raw_text": ""})
            add_reference(row, {"symbol": seed.symbol, "url": seed.url,
                                "evidence": ev, "reason": row["reason"]})
            continue

        article = parse_article(cpath.read_text(encoding="utf-8"))
        if article is None:
            row = build_row(seed.symbol, article_date_from_url(seed.url), Decimal(0),
                            None, "", seed.url, BENCHMARKS[seed.symbol]["grade"],
                            BENCHMARKS[seed.symbol]["location"],
                            BENCHMARKS[seed.symbol]["tax"], ev)
            row["spot_price"] = ""
            row.update({
                "reason": "cached page is not a parseable article; no spot quote",
                "raw_text": "NO ARTICLE",
            })
            add_reference(row, {"symbol": seed.symbol, "url": seed.url,
                                "evidence": ev, "reason": row["reason"]})
            continue

        published = article.get("published")
        source = article.get("source", "")
        title = article.get("title", "")
        lines = article["text"].splitlines()
        found_for_symbol = {sym: False for sym in SEED_LISTS}

        def emit_candidate(symbol: str, seed_symbol: str, match: re.Match,
                           prefix: str, line: str, bounds_group: int,
                           grade: str, location: str, multiplier: Decimal,
                           extra_reason: str | None = None,
                           raw_unit: str = "元/斤") -> None:
            found_for_symbol[symbol] = True
            low_native, high_native = parse_bounds(match, bounds_group)
            midpoint_native = (low_native + high_native) / Decimal(2)
            price = midpoint_native * multiplier
            reason = classify_freshness(article, prefix, extra_reason)
            meta = {
                "symbol": symbol,
                "article_title": title,
                "article_source": source,
                "url": seed.url,
                "evidence": ev,
                "raw_text": snippet(line),
                "native_low": fmt_price(low_native),
                "native_high": fmt_price(high_native),
                "native_unit": raw_unit,
                "multiplier": fmt_price(multiplier),
                "low": fmt_price(low_native * multiplier),
                "high": fmt_price(high_native * multiplier),
                "midpoint": fmt_price(price),
                "is_range": low_native != high_native,
                "measurement_time_note": (
                    "quote observation time not stated in article; publication "
                    "timestamp used per task rule"
                ),
            }
            if reason is None:
                trade_date = published.date().isoformat()
                row = build_row(symbol, trade_date, price, published, source,
                                seed.url, grade, location, "",
                                ev)
                row["_seed_symbol"] = seed_symbol
                row["_published"] = published
                row["_dedupe_key"] = f"{symbol}|{trade_date}|{seed.url}|{ev}"
                meta["trade_date"] = trade_date
                add_quote(row, meta)
            else:
                trade_date = infer_reference_trade_date(prefix, published)
                row = build_row(symbol, trade_date, price, published, source,
                                seed.url, grade, location, "", ev)
                row["reason"] = reason
                row["raw_text"] = snippet(line)
                meta["trade_date"] = trade_date
                meta["reason"] = reason
                add_reference(row, meta)

        # AP and CJ can appear together in a combined broker report.
        if seed.symbol in ("AP", "CJ"):
            for line in lines:
                for m in AP_PRICE_RE.finditer(line):
                    spot_idx = line.rfind("现货方面", 0, m.start())
                    if spot_idx < 0:
                        continue
                    prefix = line[spot_idx:m.start()]
                    emit_candidate("AP", seed.symbol, m, prefix, line, 1,
                                   "80#一二级晚富士", "山东栖霞",
                                   Decimal(2000), raw_unit="元/斤")

                for m in CJ_SPOT_RE.finditer(line):
                    spot_idx = line.rfind("现货方面", 0, m.start())
                    if spot_idx < 0:
                        continue
                    prefix = line[spot_idx:m.start()]
                    after = line[m.end():m.end() + 160]
                    grade = "一级灰枣"
                    location = "河北崔尔庄"
                    extra = None
                    if m.group(1) == "均价" or re.search(
                        r"较上周|较上月|较\d{1,2}月|本月|截至|截止", after
                    ):
                        extra = ("weekly/monthly average, not a same-day spot "
                                 "quote")
                    emit_candidate("CJ", seed.symbol, m, prefix, line, 2,
                                   grade, location, Decimal(1000),
                                   extra_reason=extra, raw_unit="元/公斤")

                if "崔尔庄" in line:
                    for m in CJ_CUER_RE.finditer(line):
                        prefix = line[:m.start()]
                        emit_candidate(
                            "CJ", seed.symbol, m, prefix, line, 1,
                            "一级灰枣（现货一级；报告标注期货二级）",
                            "河北崔尔庄", Decimal(1000), raw_unit="元/公斤")

            # Fallback for articles without a summary benchmark line: keep a
            # detailed Cuierzhuang 一级 quote as a clearly dated/ambiguous
            # reference (never as a fresh quote).
            if seed.symbol == "CJ" and not found_for_symbol["CJ"]:
                for line in lines:
                    if "崔尔庄" not in line:
                        continue
                    for m in CJ_DETAIL_RE.finditer(line):
                        prefix = line[:m.start()]
                        # This fallback only sees non-summary commentary; keep
                        # it as a reference and name the date context when it
                        # is explicitly present.
                        if re.search(r"(?:截止|截至)\s*\d{1,2}月\d{1,2}日", prefix):
                            marker = re.search(
                                r"(?:截止|截至)\s*\d{1,2}月\d{1,2}日", prefix
                            ).group(0)
                            extra = (f"preceding-day/explicit dated detailed "
                                     f"quote ({marker}); not a fresh daily "
                                     f"summary quote")
                        elif "本周" in prefix:
                            extra = ("weekly detailed quote ('本周'), not a "
                                     "same-day spot quote; observation date "
                                     "ambiguous")
                        elif "昨日" in prefix or "周末" in prefix:
                            extra = ("stale/dated detailed quote (昨日/周末); "
                                     "not a fresh summary quote")
                        else:
                            extra = ("detailed Cuierzhuang quote without fresh "
                                     "daily summary line; observation date "
                                     "ambiguous")
                        emit_candidate(
                            "CJ", seed.symbol, m, prefix, line, 1,
                            "一级灰枣", "河北崔尔庄", Decimal(1000),
                            extra_reason=extra, raw_unit="元/公斤")
                        break
                    if found_for_symbol["CJ"]:
                        break

        elif seed.symbol == "b":
            for line in lines:
                for m in B_PORT_RE.finditer(line):
                    prefix = line[:m.start()]
                    emit_candidate(
                        "b", seed.symbol, m, prefix, line, 1,
                        "进口大豆净粮", "天津、青岛港", Decimal(1),
                        raw_unit="元/吨")

        elif seed.symbol == "PK":
            for line in lines:
                for m in PK_RE.finditer(line):
                    prefix = line[:m.start()]
                    emit_candidate(
                        "PK", seed.symbol, m, prefix, line, 1,
                        "全国期货交割标准一级油料米均价", "全国", Decimal(1),
                        raw_unit="元/吨")

        # If the article had no exact benchmark candidate at all, keep a
        # reference audit row with source excerpt rather than dropping it.
        sym = seed.symbol
        if found_for_symbol.get(sym):
            continue
        ex = ""
        needles = {
            "AP": ["栖霞", "晚富士", "苹果"],
            "CJ": ["崔尔庄", "灰枣", "红枣"],
            "b": ["青岛港", "进口大豆", "大豆"],
            "PK": ["油料米", "花生"],
        }[sym]
        for needle in needles:
            ex = first_line_with(article["text"], needle)
            if ex:
                break
        row = build_row(sym, published.date().isoformat() if published else "",
                        Decimal(0), published, source, seed.url,
                        BENCHMARKS[sym]["grade"], BENCHMARKS[sym]["location"],
                        BENCHMARKS[sym]["tax"], ev)
        row["spot_price"] = ""
        row["reason"] = ("no numerical exact-benchmark spot quote found in "
                         "article")
        row["raw_text"] = ex or title
        add_reference(row, {
            "symbol": sym,
            "article_title": title,
            "article_source": source,
            "url": seed.url,
            "evidence": ev,
            "reason": row["reason"],
            "raw_text": row["raw_text"],
            "trade_date": row["trade_date"],
        })

    # Deduplicate same symbol/trade_date quotes.  Prefer articles from the
    # symbol's own seed list, then the earliest publication.
    grouped: dict[tuple[str, str], list[dict]] = {}
    for cand in quote_candidates:
        grouped.setdefault((cand["symbol"], cand["trade_date"]), []).append(cand)

    quotes: list[dict] = []
    final_quote_meta: list[dict] = []
    deduplicated: list[dict] = []
    for key in sorted(grouped, key=lambda k: (list(SEED_LISTS).index(k[0]), k[1])):
        group = sorted(
            grouped[key],
            key=lambda r: (0 if r["_seed_symbol"] == r["symbol"] else 1,
                           r["_published"], r["evidence"]),
        )
        prices = {r["spot_price"] for r in group}
        if len(prices) > 1:
            # Conflicting same-day quotes: do not guess; keep all as references.
            for r in group:
                meta = quote_meta[r["_dedupe_key"]]
                ref = dict(r)
                ref["reason"] = "conflicting same-day spot quotes for benchmark"
                ref["raw_text"] = meta.get("raw_text", "")
                refs = {k: ref[k] for k in REFERENCE_FIELDS if k in ref}
                add_reference(refs, {**meta, "reason": ref["reason"]})
            continue
        chosen = group[0]
        clean = {k: chosen[k] for k in QUOTE_FIELDS}
        quotes.append(clean)
        final_quote_meta.append(quote_meta[chosen["_dedupe_key"]])
        for dup in group[1:]:
            meta = quote_meta[dup["_dedupe_key"]]
            meta["reason"] = "duplicate same-day quote with identical price"
            deduplicated.append(meta)

    return {
        "quotes": quotes,
        "references": references,
        "quote_meta": final_quote_meta,
        "reference_meta": reference_meta,
        "deduplicated": deduplicated,
    }


def write_outputs(result: dict) -> dict:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with QUOTES_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=QUOTE_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(result["quotes"])

    with REFERENCES_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REFERENCE_FIELDS,
                                lineterminator="\n")
        writer.writeheader()
        for row in result["references"]:
            writer.writerow({k: row.get(k, "") for k in REFERENCE_FIELDS})

    meta_payload = {
        "benchmarks": BENCHMARKS,
        "quotes": result["quote_meta"],
        "references": result["reference_meta"],
        "deduplicated": result["deduplicated"],
    }
    METADATA_PATH.write_text(
        json.dumps(meta_payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return meta_payload


def summarize(result: dict) -> None:
    quotes = result["quotes"]
    refs = result["references"]
    print(f"[build] quotes={len(quotes)} references={len(refs)} "
          f"deduplicated={len(result['deduplicated'])}")
    for sym in SEED_LISTS:
        rows = [r for r in quotes if r["symbol"] == sym]
        if rows:
            dates = sorted(r["trade_date"] for r in rows)
            print(f"[build] {sym}: quotes={len(rows)} "
                  f"{dates[0]}..{dates[-1]} prices={rows[0]['spot_price']}.."
                  f"{rows[-1]['spot_price']}")
        else:
            print(f"[build] {sym}: quotes=0")
    print(f"[build] wrote {evidence_rel(QUOTES_PATH)}, "
          f"{evidence_rel(REFERENCES_PATH)}, {evidence_rel(METADATA_PATH)}")


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fetch", action="store_true",
                        help="fetch missing seed pages before parsing (network)")
    parser.add_argument("--fetch-only", action="store_true",
                        help="fetch missing seed pages and stop")
    parser.add_argument("--delay", type=float, default=0.9)
    parser.add_argument("--timeout", type=float, default=25.0)
    parser.add_argument("--limit", type=int, default=None)
    args = parser.parse_args(argv)

    if args.fetch or args.fetch_only:
        fetch_all(delay=args.delay, timeout=args.timeout, limit=args.limit)
        if args.fetch_only:
            return 0
    result = build_from_archive()
    write_outputs(result)
    summarize(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
