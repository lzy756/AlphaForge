#!/usr/bin/env python3
"""Collect coastal spot benchmarks for INE nr and lu (Step G, 2026-12-27).

Sources:
- nr: Mysteel/Lunzhong daily ``山东青岛市场20号胶天然橡胶价格行情`` pages.
  Only the ``青岛市场 STR20（泰国20号胶）库内现货`` row is used.  The normalized
  spot price is the page's own RMB reference price (元/吨); the original
  USD/t value, previous-day value, change, FX note and all table rows are
  kept in ``raw_nr_table_rows.csv`` / evidence JSON.  CIF, SMR20, SIR20,
  near-month cargo and futures are never substituted.
- lu: Sina reposts of 浙江国际大宗商品交易中心 ``中国舟山·燃料油保税船供报价``.
  Only the official low-sulfur SELLER quote (``低硫卖方报价为...元/吨``) is
  used; high-sulfur, buyer bid and the LU spread are kept as raw fields in
  ``raw_lu_quotes.csv``.  The quote is explicitly labeled as a seller ask and
  as formula pricing (LU settlement reference + spread, i.e. induced by the
  futures settlement price).  Only articles published <= 18:00 Shanghai on
  the quote date enter quotes.csv; later posts stay reference-only.

Writes ONLY under data/raw/rolling/spot8/coastal/ (cache, evidence, raw
reference files, quotes.csv, references.csv, audit.json) and optional scratch
logs/team-spot8-1227/coastal/.  Never invents timestamps, never fills gaps and
never bypasses login-gated/truncated article previews.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any

import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "coastal"
SCRATCH_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227" / "coastal"
CACHE_DIR = OUT_DIR / "cache"
EVIDENCE_DIR = OUT_DIR / "evidence"
SEEDS_OUT_DIR = OUT_DIR / "seeds"
CONFIG_SEED_DIR = PROJECT_ROOT / "config" / "spot8_seeds"

SEED_SOURCE_FILES = {
    "nr": PROJECT_ROOT / "logs" / "team-spot8-1227" / "nr.txt",
    "lu": PROJECT_ROOT / "logs" / "team-spot8-1227" / "lu.txt",
}

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

CUTOFF_TIME = dt.time(18, 0, 0)
REQUEST_DELAY_SECONDS = 0.45

QUOTE_COLUMNS = [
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

REFERENCE_COLUMNS = [
    "symbol",
    "trade_date",
    "status",
    "reason",
    "reference_price",
    "unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "evidence",
    "raw_fields",
]

RAW_NR_COLUMNS = [
    "symbol",
    "seed_index",
    "trade_date",
    "published_at",
    "url",
    "evidence",
    "row_index",
    "market",
    "grade_type",
    "price_type",
    "is_delivery",
    "date1_label",
    "date2_label",
    "current_usd_per_t",
    "prev_usd_per_t",
    "change_usd_per_t",
    "rmb_reference_cny_per_t",
    "unit_usd",
    "unit_rmb",
    "cells_json",
]

RAW_LU_COLUMNS = [
    "symbol",
    "seed_index",
    "trade_date",
    "published_at",
    "status",
    "reason",
    "url",
    "evidence",
    "source",
    "quote_date_text",
    "seller_low_cny_per_t",
    "seller_low_contract",
    "seller_low_spread_signed_cny_per_t",
    "seller_low_spread_raw",
    "buyer_low_cny_per_t",
    "buyer_low_contract",
    "buyer_low_spread_signed_cny_per_t",
    "buyer_low_spread_raw",
    "seller_high_cny_per_t",
    "seller_high_contract",
    "seller_high_spread_signed_cny_per_t",
    "seller_high_spread_raw",
    "buyer_high_cny_per_t",
    "buyer_high_contract",
    "buyer_high_spread_signed_cny_per_t",
    "buyer_high_spread_raw",
    "pricing_note",
    "raw_fields",
]

NR_SOURCE = "隆众资讯（我的钢铁网Mysteel转载）"
NR_GRADE = "STR20（泰国20号胶）青岛市场库内现货 人民币参考价"
NR_LOCATION = "山东青岛（保税库内现货）"
NR_TAX = (
    "保税库内（未清关；原文未注明税费；人民币参考价按原文汇率折算，仅供参考）"
)
LU_SOURCE = "浙江国际大宗商品交易中心（新浪财经转载）"
LU_GRADE = (
    "低硫燃料油（0.5%硫）保税船供卖方报价（ask，公式定价：LU结算参考价+升贴水）"
)
LU_LOCATION = "中国舟山（保税船供）"
LU_TAX = "保税船供（原文标注保税；未注明税费）"


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_text(text, encoding="utf-8", newline="")
    os.replace(tmp, path)


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(
        path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    )


def write_csv(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in columns})
    os.replace(tmp, path)


def rel_project(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def clean_text(value: str) -> str:
    return " ".join(value.split())


def parse_number(value: str) -> float | None:
    text = clean_text(value).replace(",", "")
    if not re.fullmatch(r"[+-]?(?:\d+(?:\.\d+)?|\.\d+)", text):
        return None
    number = float(text)
    return number if math.isfinite(number) else None


def parse_signed_int(value: str) -> int | None:
    text = clean_text(value).replace(",", "")
    if not re.fullmatch(r"[+-]?\d+", text):
        return None
    return int(text)


def load_seeds(symbol: str) -> list[str]:
    out_seed = SEEDS_OUT_DIR / f"{symbol}.txt"
    if out_seed.exists():
        source = out_seed
    else:
        source = SEED_SOURCE_FILES[symbol]
        if not source.exists():
            fallback = CONFIG_SEED_DIR / f"{symbol}.txt"
            if fallback.exists():
                source = fallback
        out_seed.parent.mkdir(parents=True, exist_ok=True)
        out_seed.write_text(
            source.read_text(encoding="utf-8"), encoding="utf-8"
        )
    urls: list[str] = []
    for line in source.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            urls.append(line)
    return urls


def fetch_seed_pages(
    symbol: str,
    urls: list[str],
    offline: bool = False,
    delay: float = REQUEST_DELAY_SECONDS,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch seed URLs into a stable cache; load cache when present."""
    cache_dir = CACHE_DIR / symbol
    cache_dir.mkdir(parents=True, exist_ok=True)
    pages: list[dict[str, Any]] = []
    manifest: list[dict[str, Any]] = []
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept-Language": "zh-CN,zh;q=0.9"})

    for index, url in enumerate(urls):
        cache_path = cache_dir / f"{symbol}_{index:03d}.html"
        from_cache = cache_path.exists()
        fetch_error = ""
        http_status: int | None = None
        fetched_at_utc = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        html_text = ""

        if from_cache:
            html_text = cache_path.read_text(encoding="utf-8")
        elif offline:
            fetch_error = "cache_missing_offline"
        else:
            try:
                response = session.get(url, timeout=30)
                http_status = response.status_code
                response.encoding = "utf-8"
                if response.status_code != 200:
                    fetch_error = f"http_{response.status_code}"
                else:
                    html_text = response.text
                    atomic_write_text(cache_path, html_text)
                    from_cache = True
            except Exception as exc:  # pragma: no cover - network errors
                fetch_error = f"request_error:{type(exc).__name__}:{exc}"
            time.sleep(delay)

        cache_rel = rel_project(cache_path) if cache_path.exists() else ""
        sha256 = (
            hashlib.sha256(html_text.encode("utf-8")).hexdigest()
            if html_text
            else ""
        )
        pages.append(
            {
                "symbol": symbol,
                "seed_index": index,
                "url": url,
                "cache_path": str(cache_path),
                "cache_rel": cache_rel,
                "html_text": html_text,
                "fetch_error": fetch_error,
                "from_cache": from_cache,
                "fetched_at_utc": fetched_at_utc,
                "http_status": http_status,
                "sha256": sha256,
                "bytes": len(html_text.encode("utf-8")) if html_text else 0,
            }
        )
        manifest.append(
            {
                "symbol": symbol,
                "seed_index": index,
                "url": url,
                "cache_file": cache_rel,
                "sha256": sha256,
                "bytes": len(html_text.encode("utf-8")) if html_text else 0,
                "http_status": http_status,
                "from_cache": from_cache,
                "fetched_at_utc": fetched_at_utc,
                "fetch_error": fetch_error,
            }
        )
    return pages, manifest


def _extract_nr_publish(
    soup: BeautifulSoup,
) -> tuple[dt.datetime | None, str, str, bool]:
    visible_text = ""
    for selector in (
        ".publish-time",
        ".page-article-info-time",
        ".article-content-info .source",
        ".page-article-info .source",
        ".source",
    ):
        for visible_el in soup.select(selector):
            candidate = clean_text(visible_el.get_text(" ", strip=True))
            if re.search(r"20\d{2}-\d{2}-\d{2} \d{2}:\d{2}", candidate):
                visible_text = candidate
                break
        if visible_text:
            break
    if not visible_text:
        # Fallback: first text node carrying a full publish timestamp near the top.
        for node in soup.find_all(string=re.compile(r"20\d{2}-\d{2}-\d{2} \d{2}:\d{2}")):
            candidate = clean_text(str(node))
            if len(candidate) <= 40:
                visible_text = candidate
                break
    visible_dt: dt.datetime | None = None
    match = re.search(r"(20\d{2}-\d{2}-\d{2} \d{2}:\d{2})", visible_text)
    if match:
        visible_dt = dt.datetime.strptime(match.group(1), "%Y-%m-%d %H:%M")

    meta_dt: dt.datetime | None = None
    for meta in soup.find_all("meta"):
        if meta.get("name") == "publish":
            content = meta.get("content", "") or ""
            mm = re.search(
                r"published at (20\d{2}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", content
            )
            if mm:
                meta_dt = dt.datetime.strptime(mm.group(1), "%Y-%m-%d %H:%M:%S")
                break

    mismatch = False
    if visible_dt is not None and meta_dt is not None:
        mismatch = visible_dt.replace(second=0) != meta_dt.replace(second=0)

    if meta_dt is not None and not mismatch:
        return meta_dt, "second", visible_text, False
    if visible_dt is not None:
        return visible_dt.replace(second=0), "minute", visible_text, mismatch
    if meta_dt is not None:
        return meta_dt, "second", visible_text, False
    return None, "unknown", visible_text, False


def _extract_nr_title(soup: BeautifulSoup) -> str:
    for selector in ("h1.content-title", "h2.page-article-title"):
        el = soup.select_one(selector)
        if el:
            text = clean_text(el.get_text(" ", strip=True))
            if text:
                return text
    meta = soup.find("meta", attrs={"name": "detailTit"})
    if meta and meta.get("content"):
        return clean_text(str(meta["content"]))
    return clean_text(soup.title.get_text(" ", strip=True)) if soup.title else ""


def _table_rows(soup: BeautifulSoup) -> list[list[str]]:
    rows: list[list[str]] = []
    for tr in soup.find_all("tr"):
        cells = tr.find_all(["td", "th"])
        if not cells:
            continue
        values = [clean_text(c.get_text(" ", strip=True)) for c in cells]
        while values and values[-1] == "":
            values.pop()
        if values:
            rows.append(values)
    return rows


def _parse_nr_header(row: list[str]) -> dict[str, Any]:
    header = {
        "market_idx": None,
        "grade_idx": None,
        "price_type_idx": None,
        "is_delivery_idx": None,
        "date_cols": [],
        "change_idx": None,
        "usd_unit_idx": None,
        "rmb_value_idx": None,
        "rmb_unit_idx": None,
    }
    unit_indices: list[int] = []
    for idx, cell in enumerate(row):
        if ("市场类型" in cell or "市场名称" in cell) and header["market_idx"] is None:
            header["market_idx"] = idx
        elif (
            "胶种类型" in cell or "规格" in cell
        ) and header["grade_idx"] is None:
            header["grade_idx"] = idx
        elif "价格类型" in cell:
            header["price_type_idx"] = idx
        elif "是否交割品" in cell:
            header["is_delivery_idx"] = idx
        elif "涨跌" in cell:
            header["change_idx"] = idx
        elif "人民币价" in cell or "人民币参考价" in cell:
            header["rmb_value_idx"] = idx
        elif "单位" in cell:
            unit_indices.append(idx)
        elif re.search(r"\d{1,2}\s*月\s*\d{1,2}\s*日", cell):
            header["date_cols"].append(idx)
    # First unit column after the date/change columns is USD/t; last is RMB/t.
    after_date = [i for i in unit_indices if i > (header["price_type_idx"] or 0)]
    if after_date:
        header["usd_unit_idx"] = after_date[0]
        header["rmb_unit_idx"] = after_date[-1]
    return header


def _left_column_name(header_cell: str) -> str | None:
    if "市场类型" in header_cell or "市场名称" in header_cell:
        return "market"
    if "胶种类型" in header_cell or "规格" in header_cell:
        return "grade_type"
    if "价格类型" in header_cell:
        return "price_type"
    if "是否交割品" in header_cell:
        return "is_delivery"
    return None


def _cell_matches_left_column(cell: str, name: str) -> bool:
    if name == "market":
        return "市场" in cell
    if name == "grade_type":
        return any(tag in cell for tag in ("STR20", "SMR20", "SIR20", "号胶"))
    if name == "price_type":
        return any(
            tag in cell
            for tag in ("CIF", "库内", "现货", "船货", "近港", "远月", "人民币")
        )
    if name == "is_delivery":
        return "交割品" in cell
    return False


def _parse_nr_table(soup: BeautifulSoup) -> dict[str, Any]:
    raw_rows = _table_rows(soup)
    header_index: int | None = None
    header_info: dict[str, Any] | None = None
    header_cells: list[str] = []
    for idx, row in enumerate(raw_rows):
        joined = " ".join(row)
        has_market = "市场类型" in joined or "市场名称" in joined
        has_grade = "胶种类型" in joined or "规格" in joined
        if has_market and has_grade and "价格类型" in joined:
            header_index = idx
            header_cells = row
            header_info = _parse_nr_header(row)
            break

    date_labels: list[str] = []
    if header_info is not None:
        date_labels = [_date_label(header_cells[i]) for i in header_info["date_cols"]]

    structured: list[dict[str, Any]] = []
    raw_records: list[dict[str, Any]] = []
    if header_index is not None and header_info is not None:
        required = [
            "market_idx",
            "grade_idx",
            "price_type_idx",
            "change_idx",
            "usd_unit_idx",
            "rmb_value_idx",
            "rmb_unit_idx",
        ]
        if all(header_info[k] is not None for k in required) and header_info["date_cols"]:
            header_len = len(header_cells)
            first_date_col = min(header_info["date_cols"])
            tail_len = header_len - first_date_col
            left_names = [
                _left_column_name(header_cells[i]) for i in range(first_date_col)
            ]
            carries = {
                "market": "",
                "grade_type": "",
                "price_type": "",
                "is_delivery": "",
            }
            for offset, row in enumerate(raw_rows[header_index + 1 :], start=header_index + 1):
                joined = " ".join(row)
                if not joined or joined.startswith("注：") or "人民币参考价=" in joined:
                    continue
                raw_records.append(
                    {
                        "row_index": offset,
                        "cells": row,
                        "cells_json": json.dumps(row, ensure_ascii=False),
                    }
                )
                if len(row) < tail_len:
                    continue
                tail = row[-tail_len:]
                prefix = row[:-tail_len]
                mapped: dict[str, str] = {}
                p = 0
                for name in left_names:
                    if name is None:
                        continue
                    if p < len(prefix) and _cell_matches_left_column(prefix[p], name):
                        value = prefix[p]
                        p += 1
                    else:
                        value = carries.get(name, "")
                    mapped[name] = value
                    if name in carries and value:
                        carries[name] = value
                market = mapped.get("market", "")
                grade_type = mapped.get("grade_type", "")
                price_type = mapped.get("price_type", "")
                is_delivery = mapped.get("is_delivery", "")
                tail_by_col = {
                    col: tail[col - first_date_col] for col in range(first_date_col, header_len)
                }
                date1_idx = header_info["date_cols"][0]
                date2_idx = (
                    header_info["date_cols"][1]
                    if len(header_info["date_cols"]) > 1
                    else None
                )
                cur = parse_number(tail_by_col[date1_idx])
                prev = (
                    parse_number(tail_by_col[date2_idx])
                    if date2_idx is not None
                    else None
                )
                change = parse_number(tail_by_col[header_info["change_idx"]])
                unit_usd = tail_by_col[header_info["usd_unit_idx"]]
                rmb = parse_number(tail_by_col[header_info["rmb_value_idx"]])
                unit_rmb = tail_by_col[header_info["rmb_unit_idx"]]
                if (
                    "美元/吨" not in unit_usd
                    or "元/吨" not in unit_rmb
                    or cur is None
                    or rmb is None
                    or not market
                    or not grade_type
                    or not price_type
                ):
                    continue
                structured.append(
                    {
                        "row_index": offset,
                        "market": market,
                        "grade_type": grade_type,
                        "price_type": price_type,
                        "is_delivery": is_delivery,
                        "date1_label": date_labels[0] if date_labels else "",
                        "date2_label": date_labels[1] if len(date_labels) > 1 else "",
                        "current_usd_per_t": cur,
                        "prev_usd_per_t": prev,
                        "change_usd_per_t": change,
                        "rmb_reference_cny_per_t": rmb,
                        "unit_usd": unit_usd,
                        "unit_rmb": unit_rmb,
                        "cells_json": json.dumps(row, ensure_ascii=False),
                    }
                )

    return {
        "raw_rows": raw_rows,
        "raw_records": raw_records,
        "structured_rows": structured,
        "header_index": header_index,
        "header_cells": header_cells,
        "date_labels": date_labels,
    }


def _date_label(cell: str) -> str:
    match = re.search(r"(\d{1,2})\s*月\s*(\d{1,2})\s*日", cell)
    if not match:
        return clean_text(cell)
    return f"{int(match.group(1))}月{int(match.group(2))}日"


def _date_label_month_day(label: str) -> tuple[int, int] | None:
    match = re.search(r"(\d{1,2})\s*月\s*(\d{1,2})\s*日", label)
    if not match:
        return None
    return int(match.group(1)), int(match.group(2))


def _extract_nr_note(text: str) -> tuple[str, float | None]:
    note = ""
    for line in text.splitlines():
        line = clean_text(line)
        if line.startswith("注：") and "人民币参考价" in line:
            note = line
            break
    fx_rate = None
    match = re.search(r"美元兑人民币汇率[（(]([\d.]+)[）)]", note)
    if match:
        fx_rate = float(match.group(1))
    return note, fx_rate


def _nr_status_after_row(
    publish_dt: dt.datetime,
    title_md: tuple[int, int] | None,
    header_md: tuple[int, int] | None,
    source_ok: bool,
) -> tuple[str, str]:
    if title_md is not None and title_md != (publish_dt.month, publish_dt.day):
        return (
            "title_publish_date_mismatch",
            f"title date {title_md} != publish date {(publish_dt.month, publish_dt.day)}",
        )
    if header_md is not None and header_md != (publish_dt.month, publish_dt.day):
        return (
            "table_header_publish_date_mismatch",
            f"table date column {header_md} != publish date {(publish_dt.month, publish_dt.day)}",
        )
    if not source_ok:
        return "source_not_lunzhong", "page does not show 来源：隆众资讯"
    if publish_dt > dt.datetime.combine(publish_dt.date(), CUTOFF_TIME):
        return (
            "publish_after_1800",
            f"published_at {publish_dt.strftime('%Y-%m-%d %H:%M:%S')} > 18:00 Shanghai",
        )
    return "ok", ""


def parse_nr_page(
    html_text: str,
    url: str,
    seed_index: int = -1,
    cache_rel: str = "",
) -> dict[str, Any]:
    soup = BeautifulSoup(html_text, "lxml")
    title = _extract_nr_title(soup)
    text = soup.get_text("\n", strip=True)
    publish_dt, precision, visible_text, pub_mismatch = _extract_nr_publish(soup)

    result: dict[str, Any] = {
        "symbol": "nr",
        "seed_index": seed_index,
        "url": url,
        "cache_file": cache_rel,
        "title": title,
        "published_at": publish_dt.strftime("%Y-%m-%d %H:%M:%S") if publish_dt else "",
        "publish_dt": publish_dt,
        "publish_precision": precision,
        "publish_visible_text": visible_text,
        "publish_meta_mismatch": pub_mismatch,
        "trade_date": publish_dt.strftime("%Y-%m-%d") if publish_dt else "",
        "status": "parse_error",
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
        "table": {"raw_rows": [], "raw_records": [], "structured_rows": []},
        "target_row": None,
        "warnings": [],
    }

    table = _parse_nr_table(soup)
    result["table"] = table

    title_is_target = "山东青岛市场20号胶" in title and "价格行情" in title
    if not title_is_target:
        result["status"] = "title_not_target"
        result["reason"] = "title is not 山东青岛市场20号胶天然橡胶价格行情"
        return result

    if publish_dt is None:
        result["status"] = "publish_time_unknown"
        result["reason"] = "could not find published timestamp on page"
        return result

    title_match = re.search(r"(\d{1,2})月(\d{1,2})日", title)
    title_md = (
        (int(title_match.group(1)), int(title_match.group(2)))
        if title_match
        else None
    )
    header_md = (
        _date_label_month_day(table["date_labels"][0])
        if table["date_labels"]
        else None
    )
    source_ok = "隆众资讯" in text

    target_rows = [
        row
        for row in table["structured_rows"]
        if "青岛市场" in row["market"]
        and "STR20" in row["grade_type"]
        and "泰国20号胶" in row["grade_type"]
        and "库内现货" in row["price_type"]
        and "SMR20" not in row["grade_type"]
    ]

    if not target_rows:
        if (
            not table["raw_rows"]
            and "20号胶市场报盘价格统计" in text
        ) or "article-content-login" in html_text or "app-login-content.js" in html_text:
            result["status"] = "login_gated_truncated_preview"
            result["reason"] = (
                "article preview truncated before the 青岛市场 STR20 库内现货 price; "
                "full table is login-gated, so no comparable price is visible"
            )
            if publish_dt is not None:
                result["status"] = (
                    "login_gated_truncated_preview_after_1800"
                    if publish_dt > dt.datetime.combine(publish_dt.date(), CUTOFF_TIME)
                    else "login_gated_truncated_preview"
                )
            return result
        if "是否交割品" in text or "近港" in text or "（上午）" in title:
            result["status"] = "nonstandard_morning_or_intraday_schema"
            result["reason"] = (
                "morning/intraday report uses 是否交割品/近港/现货 schema and quotes "
                "the prior session; not the standard afternoon 库内现货 series"
            )
            return result
        result["status"] = "missing_target_row"
        result["reason"] = "no unique 青岛市场 STR20（泰国20号胶）库内现货 row found"
        return result

    if len(target_rows) != 1:
        result["status"] = "ambiguous_target_row"
        result["reason"] = f"found {len(target_rows)} matching 青岛市场 STR20 库内现货 rows"
        return result

    target = target_rows[0]
    result["target_row"] = target
    result["spot_price"] = target["rmb_reference_cny_per_t"]
    result["raw_usd_per_t"] = target["current_usd_per_t"]
    result["prev_usd_per_t"] = target["prev_usd_per_t"]
    result["change_usd_per_t"] = target["change_usd_per_t"]

    note, fx_rate = _extract_nr_note(text)
    result["note"] = note
    result["fx_rate"] = fx_rate
    if note:
        if fx_rate is not None and target["current_usd_per_t"] is not None:
            expected_rmb = fx_rate * target["current_usd_per_t"]
            if abs(expected_rmb - target["rmb_reference_cny_per_t"]) > 1.5:
                result["warnings"].append(
                    "rmb_reference_not_consistent_with_fx_usd:"
                    f"fx={fx_rate},usd={target['current_usd_per_t']},"
                    f"rmb={target['rmb_reference_cny_per_t']}"
                )

    prev_usd = target["prev_usd_per_t"]
    change_usd = target["change_usd_per_t"]
    if (
        prev_usd is not None
        and change_usd is not None
        and abs((prev_usd + change_usd) - target["current_usd_per_t"]) > 0.01
    ):
        result["warnings"].append(
            "usd_change_inconsistent:"
            f"prev={prev_usd},change={change_usd},cur={target['current_usd_per_t']}"
        )

    status, reason = _nr_status_after_row(
        publish_dt, title_md, header_md, source_ok
    )
    result["status"] = status
    result["reason"] = reason
    if pub_mismatch:
        result["warnings"].append(
            f"meta_publish_minute_differs_from_visible:{visible_text}"
        )
    return result


def _extract_lu_publish(text: str) -> tuple[dt.datetime | None, str]:
    head = text[:2000]
    match = re.search(
        r"(20\d{2})年(\d{1,2})月(\d{1,2})日\s+(\d{1,2}):(\d{2})", head
    )
    if not match:
        return None, ""
    year, month, day, hour, minute = (int(g) for g in match.groups())
    return dt.datetime(year, month, day, hour, minute), match.group(0)


def _extract_lu_components(text: str) -> list[dict[str, Any]]:
    norm = re.sub(r"\s+", " ", text)
    pattern = re.compile(
        r"(?P<sulfur>低硫|高硫)燃料油保税船供(?P<side>卖方|买方)报价较"
        r"(?P<exchange>LU|FU)(?P<contract>\d+)结算参考价升贴水"
        r"(?P<spread>[+-]?[\d,]+)元/吨[，,]?\s*"
        r"(?:(?:中国舟山)?(?P<sulfur2>低硫|高硫)(?:燃料油)?(?:保税船供)?"
        r"(?P<side2>卖方|买方)报价为)?"
        r"(?P<price>[\d,]+)元/吨"
    )
    components: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for match in pattern.finditer(norm):
        sulfur = match.group("sulfur")
        side = match.group("side")
        if not match.group("price"):
            continue
        # Prefer the explicit official phrasing; reject mismatched duplicate labels.
        if match.group("sulfur2") and match.group("sulfur2") != sulfur:
            continue
        if match.group("side2") and match.group("side2") != side:
            continue
        key = (sulfur, side)
        if key in seen:
            continue
        price = parse_number(match.group("price"))
        spread_raw = match.group("spread")
        spread_signed = parse_signed_int(spread_raw)
        if price is None or spread_signed is None:
            continue
        seen.add(key)
        components.append(
            {
                "sulfur": sulfur,
                "side": side,
                "side_label": "seller ask" if side == "卖方" else "buyer bid",
                "contract": match.group("exchange") + match.group("contract"),
                "spread_signed_cny_per_t": spread_signed,
                "spread_raw": spread_raw,
                "price_cny_per_t": price,
                "snippet": match.group(0),
            }
        )
    return components


def _component(components: list[dict[str, Any]], sulfur: str, side: str) -> dict[str, Any] | None:
    for comp in components:
        if comp["sulfur"] == sulfur and comp["side"] == side:
            return comp
    return None


def parse_lu_page(
    html_text: str,
    url: str,
    seed_index: int = -1,
    cache_rel: str = "",
) -> dict[str, Any]:
    soup = BeautifulSoup(html_text, "lxml")
    title = (
        clean_text(soup.title.get_text(" ", strip=True)) if soup.title else ""
    )
    text = soup.get_text("\n", strip=True)
    norm = re.sub(r"\s+", " ", text)
    publish_dt, publish_raw = _extract_lu_publish(text)

    result: dict[str, Any] = {
        "symbol": "lu",
        "seed_index": seed_index,
        "url": url,
        "cache_file": cache_rel,
        "title": title,
        "published_at": publish_dt.strftime("%Y-%m-%d %H:%M:%S") if publish_dt else "",
        "publish_dt": publish_dt,
        "publish_precision": "minute",
        "publish_visible_text": publish_raw,
        "trade_date": publish_dt.strftime("%Y-%m-%d") if publish_dt else "",
        "status": "parse_error",
        "reason": "",
        "spot_price": None,
        "unit": "CNY/t",
        "grade": LU_GRADE,
        "location": LU_LOCATION,
        "tax": LU_TAX,
        "source": LU_SOURCE,
        "components": [],
        "seller_low": None,
        "pricing_note": "",
        "quote_date_text": "",
    }

    if "中国舟山" not in title or "燃料油保税船供报价" not in title:
        result["status"] = "title_not_target"
        result["reason"] = "title is not 中国舟山·燃料油保税船供报价"
        return result
    if publish_dt is None:
        result["status"] = "publish_time_unknown"
        result["reason"] = "could not find visible published timestamp on page"
        return result
    if "浙江国际大宗商品交易中心" not in text:
        result["status"] = "source_not_zj_exchange"
        result["reason"] = "page does not identify 浙江国际大宗商品交易中心 as source"
        return result

    components = _extract_lu_components(text)
    result["components"] = components
    seller_low = _component(components, "低硫", "卖方")
    if seller_low is None:
        result["status"] = "missing_low_sulfur_seller_quote"
        result["reason"] = "no official 低硫卖方报价 matching formula quote found"
        return result
    result["seller_low"] = seller_low

    quote_date_match = re.search(
        r"(20\d{2})/(\d{1,2})/(\d{1,2})\s+中国舟山燃料油保税船供卖方报价", norm
    )
    quote_dt: dt.datetime | None = None
    if quote_date_match:
        result["quote_date_text"] = (
            f"{quote_date_match.group(1)}/{quote_date_match.group(2)}/"
            f"{quote_date_match.group(3)}"
        )
        quote_dt = dt.datetime(
            int(quote_date_match.group(1)),
            int(quote_date_match.group(2)),
            int(quote_date_match.group(3)),
        )
    else:
        # Fallback: look for any date just before the seller section.
        quote_date_match = re.search(
            r"(20\d{2})/(\d{1,2})/(\d{1,2})", norm
        )
        if quote_date_match:
            result["quote_date_text"] = quote_date_match.group(0)
            quote_dt = dt.datetime(
                int(quote_date_match.group(1)),
                int(quote_date_match.group(2)),
                int(quote_date_match.group(3)),
            )

    result["spot_price"] = seller_low["price_cny_per_t"]
    result["pricing_note"] = (
        "中国舟山低硫燃料油保税船供卖方报价(ask)为公式定价："
        f"LU结算参考价(合约{seller_low['contract']}) + 升贴水"
        f"{seller_low['spread_raw']}元/吨 = {seller_low['price_cny_per_t']:g}元/吨；"
        "属期货结算参考价引致的报价(induced derivative pricing)，非成交价；"
        "仅采用官方低硫卖方报价，未采用高硫、买方报价或升贴水作为价格。"
    )

    if quote_dt is not None:
        if quote_dt.date() != publish_dt.date():
            result["status"] = "quote_date_publish_date_mismatch"
            result["reason"] = (
                f"quote date {quote_dt.date().isoformat()} != publish date "
                f"{publish_dt.date().isoformat()}"
            )
            return result

    if publish_dt > dt.datetime.combine(publish_dt.date(), CUTOFF_TIME):
        result["status"] = "publish_after_1800"
        result["reason"] = (
            f"published_at {publish_dt.strftime('%Y-%m-%d %H:%M:%S')} > 18:00 Shanghai; "
            "reference only"
        )
        return result

    result["status"] = "ok"
    result["reason"] = ""
    return result


def _entry_to_reference(entry: dict[str, Any], status: str, reason: str) -> dict[str, Any]:
    is_lu = entry["symbol"] == "lu"
    raw_fields = {
        "title": entry.get("title", ""),
        "published_at_precision": entry.get("publish_precision", ""),
        "publish_visible_text": entry.get("publish_visible_text", ""),
        "status_from_parser": entry.get("status", ""),
        "parser_reason": entry.get("reason", ""),
    }
    if is_lu:
        seller_low = entry.get("seller_low")
        raw_fields.update(
            {
                "seller_low": seller_low,
                "pricing_note": entry.get("pricing_note", ""),
                "quote_date_text": entry.get("quote_date_text", ""),
                "components": entry.get("components", []),
                "unit": "CNY/t (bonded ship-supply seller ask; formula from LU settlement + spread)",
            }
        )
    else:
        target = entry.get("target_row") or {}
        raw_fields.update(
            {
                "raw_usd_per_t": entry.get("raw_usd_per_t"),
                "prev_usd_per_t": entry.get("prev_usd_per_t"),
                "change_usd_per_t": entry.get("change_usd_per_t"),
                "fx_rate": entry.get("fx_rate"),
                "note": entry.get("note", ""),
                "warnings": entry.get("warnings", []),
                "component_series_count": len(
                    (entry.get("table") or {}).get("structured_rows", [])
                ),
            }
        )
        if target:
            raw_fields["target_cells"] = target
    return {
        "symbol": entry["symbol"],
        "trade_date": entry.get("trade_date", ""),
        "status": status,
        "reason": reason,
        "reference_price": entry.get("spot_price"),
        "unit": entry.get("unit", "CNY/t"),
        "published_at": entry.get("published_at", ""),
        "source": entry.get("source", ""),
        "url": entry.get("url", ""),
        "grade": entry.get("grade", ""),
        "location": entry.get("location", ""),
        "tax": entry.get("tax", ""),
        "evidence": entry.get("cache_file", ""),
        "raw_fields": json.dumps(raw_fields, ensure_ascii=False),
    }


NR_REASON_LABELS = {
    "login_gated_truncated_preview": (
        "login-gated/truncated article preview: price table cut off after 库内现货; "
        "not used (no bypass attempted)"
    ),
    "login_gated_truncated_preview_after_1800": (
        "login-gated/truncated article preview and published after 18:00; "
        "not used (no bypass attempted)"
    ),
    "nonstandard_morning_or_intraday_schema": (
        "nonstandard morning/intraday schema (是否交割品/近港/现货) quoting prior session; "
        "not the afternoon 库内现货 benchmark"
    ),
    "missing_target_row": "target 青岛市场 STR20（泰国20号胶）库内现货 row not found",
    "title_publish_date_mismatch": "title date does not match published date",
    "table_header_publish_date_mismatch": "table header date does not match published date",
    "source_not_lunzhong": "page source is not 隆众资讯",
    "publish_after_1800": "published after 18:00 Shanghai; reference only",
    "publish_time_unknown": "published timestamp not shown; reference only",
    "title_not_target": "page title is not the target series",
    "ambiguous_target_row": "multiple matching target rows; not used",
}


def _normalize_reason(symbol: str, status: str, parser_reason: str) -> str:
    if symbol == "nr" and status in NR_REASON_LABELS:
        return NR_REASON_LABELS[status]
    return parser_reason or status


def select_quotes_and_references(
    entries: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Select the latest pre-18 publication per symbol/date; dedup and document all rejects."""
    accepted: list[dict[str, Any]] = []
    references: list[dict[str, Any]] = []
    selection_log: list[dict[str, Any]] = []

    valid = [e for e in entries if e.get("status") == "ok" and e.get("spot_price") is not None]
    invalid = [e for e in entries if e not in valid]

    for entry in invalid:
        status = entry.get("status", "unknown")
        reason = _normalize_reason(entry["symbol"], status, entry.get("reason", ""))
        references.append(_entry_to_reference(entry, status, reason))

    by_date: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for entry in valid:
        by_date.setdefault((entry["symbol"], entry["trade_date"]), []).append(entry)

    for (symbol, trade_date), group in sorted(by_date.items()):
        # Group by minute; choose latest published minute first.
        for entry in group:
            pub_dt: dt.datetime = entry["publish_dt"]
            entry["_pub_minute"] = pub_dt.strftime("%Y-%m-%d %H:%M")
        latest_minute = max(e["_pub_minute"] for e in group)
        latest_group = [e for e in group if e["_pub_minute"] == latest_minute]
        earlier = [e for e in group if e["_pub_minute"] != latest_minute]
        for entry in earlier:
            references.append(
                _entry_to_reference(
                    entry,
                    "superseded_earlier_publication_reference_only",
                    f"same-date earlier publication at {entry['published_at']}; "
                    f"latest pre-18 publication is {latest_minute}",
                )
            )

        distinct_prices = sorted({round(float(e["spot_price"]), 6) for e in latest_group})
        if len(distinct_prices) > 1:
            for entry in latest_group:
                references.append(
                    _entry_to_reference(
                        entry,
                        "conflicting_same_date_reference_only",
                        f"conflicting prices at latest publication minute {latest_minute}: "
                        f"{distinct_prices}",
                    )
                )
            selection_log.append(
                {
                    "symbol": symbol,
                    "trade_date": trade_date,
                    "selected": None,
                    "reason": f"conflicting prices {distinct_prices}",
                    "candidates": len(group),
                }
            )
            continue

        # Prefer exact-second metadata from desktop pages, then desktop URL, then seed order.
        def canonical_key(entry: dict[str, Any]) -> tuple[int, int, int]:
            url = str(entry.get("url", ""))
            precision_rank = 0 if entry.get("publish_precision") == "second" else 1
            desktop_rank = 0 if "nenghua.mmysteel" not in url and "nenghua.m.mysteel" not in url else 1
            return (precision_rank, desktop_rank, int(entry.get("seed_index", 0)))

        latest_group_sorted = sorted(latest_group, key=canonical_key)
        chosen = latest_group_sorted[0]
        for entry in latest_group_sorted[1:]:
            references.append(
                _entry_to_reference(
                    entry,
                    "duplicate_same_date_reference_only",
                    f"duplicate same-date/mobile-or-desktop quote at {latest_minute} "
                    f"with identical price {chosen['spot_price']:g}; canonical kept",
                )
            )
        accepted.append(chosen)
        selection_log.append(
            {
                "symbol": symbol,
                "trade_date": trade_date,
                "selected": chosen["url"],
                "selected_published_at": chosen["published_at"],
                "selected_price": chosen["spot_price"],
                "reason": "latest pre-18 publication; same-date duplicates deduplicated",
                "candidates": len(group),
                "duplicates": len(latest_group_sorted) - 1,
                "earlier_superseded": len(earlier),
            }
        )

    accepted.sort(key=lambda e: (e["symbol"], e["trade_date"], e["url"]))
    references.sort(key=lambda r: (r["symbol"], r["trade_date"], r["status"], r["url"]))
    return accepted, references, selection_log


def _quote_row(entry: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": entry["symbol"],
        "trade_date": entry["trade_date"],
        "spot_price": f"{entry['spot_price']:.6g}",
        "unit": "CNY/t",
        "published_at": entry["published_at"],
        "source": entry["source"],
        "url": entry["url"],
        "grade": entry["grade"],
        "location": entry["location"],
        "tax": entry["tax"],
        "evidence": entry["cache_file"],
    }


def _raw_nr_rows(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for entry in sorted(
        (e for e in entries if e["symbol"] == "nr"),
        key=lambda e: int(e.get("seed_index", 0)),
    ):
        if not entry.get("published_at"):
            continue
        if entry.get("status") == "title_not_target":
            continue
        table = entry.get("table") or {}
        for record in table.get("raw_records", []):
            cells = record["cells"]
            # Find a matching structured row by row_index.
            structured = next(
                (
                    r
                    for r in table.get("structured_rows", [])
                    if r["row_index"] == record["row_index"]
                ),
                None,
            )
            base = {
                "symbol": "nr",
                "seed_index": entry.get("seed_index", -1),
                "trade_date": entry.get("trade_date", ""),
                "published_at": entry.get("published_at", ""),
                "url": entry.get("url", ""),
                "evidence": entry.get("cache_file", ""),
                "row_index": record["row_index"],
                "cells_json": record["cells_json"],
            }
            if structured:
                base.update(
                    {
                        "market": structured["market"],
                        "grade_type": structured["grade_type"],
                        "price_type": structured["price_type"],
                        "is_delivery": structured["is_delivery"],
                        "date1_label": structured["date1_label"],
                        "date2_label": structured["date2_label"],
                        "current_usd_per_t": structured["current_usd_per_t"],
                        "prev_usd_per_t": structured["prev_usd_per_t"],
                        "change_usd_per_t": structured["change_usd_per_t"],
                        "rmb_reference_cny_per_t": structured[
                            "rmb_reference_cny_per_t"
                        ],
                        "unit_usd": structured["unit_usd"],
                        "unit_rmb": structured["unit_rmb"],
                    }
                )
            else:
                base["market"] = ""
                base["grade_type"] = ""
                base["price_type"] = ""
                base["cells_json"] = json.dumps(cells, ensure_ascii=False)
            rows.append(base)
    return rows


def _raw_lu_rows(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for entry in sorted(
        (e for e in entries if e["symbol"] == "lu"),
        key=lambda e: int(e.get("seed_index", 0)),
    ):
        components = entry.get("components") or []
        seller_low = _component(components, "低硫", "卖方")
        buyer_low = _component(components, "低硫", "买方")
        seller_high = _component(components, "高硫", "卖方")
        buyer_high = _component(components, "高硫", "买方")

        def fields(comp: dict[str, Any] | None, prefix: str) -> dict[str, Any]:
            if comp is None:
                return {
                    f"{prefix}_cny_per_t": None,
                    f"{prefix}_contract": "",
                    f"{prefix}_spread_signed_cny_per_t": None,
                    f"{prefix}_spread_raw": "",
                }
            return {
                f"{prefix}_cny_per_t": comp["price_cny_per_t"],
                f"{prefix}_contract": comp["contract"],
                f"{prefix}_spread_signed_cny_per_t": comp["spread_signed_cny_per_t"],
                f"{prefix}_spread_raw": comp["spread_raw"],
            }

        row = {
            "symbol": "lu",
            "seed_index": entry.get("seed_index", -1),
            "trade_date": entry.get("trade_date", ""),
            "published_at": entry.get("published_at", ""),
            "status": entry.get("status", ""),
            "reason": _normalize_reason(
                "lu", entry.get("status", ""), entry.get("reason", "")
            ),
            "url": entry.get("url", ""),
            "evidence": entry.get("cache_file", ""),
            "source": entry.get("source", ""),
            "quote_date_text": entry.get("quote_date_text", ""),
            "pricing_note": entry.get("pricing_note", ""),
            "raw_fields": json.dumps(
                {
                    "title": entry.get("title", ""),
                    "published_at_precision": entry.get("publish_precision", ""),
                    "publish_visible_text": entry.get("publish_visible_text", ""),
                    "components": components,
                },
                ensure_ascii=False,
            ),
        }
        row.update(fields(seller_low, "seller_low"))
        row.update(fields(buyer_low, "buyer_low"))
        row.update(fields(seller_high, "seller_high"))
        row.update(fields(buyer_high, "buyer_high"))
        rows.append(row)
    return rows


def write_evidence_files(accepted: list[dict[str, Any]]) -> list[dict[str, Any]]:
    written: list[dict[str, Any]] = []
    for entry in accepted:
        payload = {
            "symbol": entry["symbol"],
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
            "evidence_cache_file": entry.get("cache_file", ""),
            "title": entry.get("title", ""),
        }
        if entry["symbol"] == "nr":
            payload.update(
                {
                    "raw_usd_per_t": entry.get("raw_usd_per_t"),
                    "prev_usd_per_t": entry.get("prev_usd_per_t"),
                    "change_usd_per_t": entry.get("change_usd_per_t"),
                    "fx_rate_note": entry.get("fx_rate"),
                    "note": entry.get("note", ""),
                    "warnings": entry.get("warnings", []),
                    "target_row": entry.get("target_row"),
                    "selection_note": (
                        "Spot price is the page's RMB reference price (元/吨), "
                        "computed by the publisher as FX × USD/t rounded; preserved "
                        "raw USD/t is in raw_nr_table_rows.csv."
                    ),
                }
            )
        else:
            seller_low = entry.get("seller_low") or {}
            payload.update(
                {
                    "pricing_note": entry.get("pricing_note", ""),
                    "quote_date_text": entry.get("quote_date_text", ""),
                    "seller_low_contract": seller_low.get("contract", ""),
                    "seller_low_spread_signed_cny_per_t": seller_low.get(
                        "spread_signed_cny_per_t"
                    ),
                    "seller_low_spread_raw": seller_low.get("spread_raw", ""),
                    "buyer_bid_reference": _component(
                        entry.get("components") or [], "低硫", "买方"
                    ),
                    "high_sulfur_reference": [
                        c
                        for c in entry.get("components") or []
                        if c.get("sulfur") == "高硫"
                    ],
                    "selection_note": (
                        "Low-sulfur seller ask (ask, not trade); formula pricing from "
                        "LU settlement reference + spread (induced derivative pricing)."
                    ),
                }
            )
        target = EVIDENCE_DIR / entry["symbol"] / f"{entry['trade_date'].replace('-', '')}.json"
        atomic_write_json(target, payload)
        written.append({"symbol": entry["symbol"], "trade_date": entry["trade_date"], "file": rel_project(target)})
    return written


def build_outputs(
    pages_by_symbol: dict[str, list[dict[str, Any]]],
    offline: bool = False,
) -> dict[str, Any]:
    entries: list[dict[str, Any]] = []
    manifest: list[dict[str, Any]] = []
    for symbol in ("nr", "lu"):
        pages, manifest_rows = fetch_seed_pages(
            symbol, pages_by_symbol[symbol], offline=offline
        )
        manifest.extend(manifest_rows)
        parser = parse_nr_page if symbol == "nr" else parse_lu_page
        for page in pages:
            if page["fetch_error"] or not page["html_text"]:
                entry = {
                    "symbol": symbol,
                    "seed_index": page["seed_index"],
                    "url": page["url"],
                    "cache_file": page["cache_rel"],
                    "title": "",
                    "published_at": "",
                    "publish_dt": None,
                    "trade_date": "",
                    "status": "fetch_error",
                    "reason": page["fetch_error"],
                    "spot_price": None,
                    "unit": "CNY/t",
                    "source": NR_SOURCE if symbol == "nr" else LU_SOURCE,
                    "grade": NR_GRADE if symbol == "nr" else LU_GRADE,
                    "location": NR_LOCATION if symbol == "nr" else LU_LOCATION,
                    "tax": NR_TAX if symbol == "nr" else LU_TAX,
                    "table": {"raw_rows": [], "raw_records": [], "structured_rows": []},
                    "components": [],
                }
            else:
                entry = parser(
                    page["html_text"],
                    page["url"],
                    seed_index=page["seed_index"],
                    cache_rel=page["cache_rel"],
                )
            entries.append(entry)

    accepted, references, selection_log = select_quotes_and_references(entries)

    # Raw reference files (all rows/components, including non-target grades)
    raw_nr = _raw_nr_rows(entries)
    raw_lu = _raw_lu_rows(entries)
    write_csv(OUT_DIR / "raw_nr_table_rows.csv", RAW_NR_COLUMNS, raw_nr)
    write_csv(OUT_DIR / "raw_lu_quotes.csv", RAW_LU_COLUMNS, raw_lu)

    quotes_rows = [_quote_row(entry) for entry in accepted]
    write_csv(OUT_DIR / "quotes.csv", QUOTE_COLUMNS, quotes_rows)
    write_csv(OUT_DIR / "references.csv", REFERENCE_COLUMNS, references)

    evidence_written = write_evidence_files(accepted)
    atomic_write_json(
        OUT_DIR / "manifest.json",
        {"fetched_pages": manifest, "offline": offline},
    )
    (OUT_DIR / "manifest.jsonl").write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in manifest) + "\n",
        encoding="utf-8",
    )

    # Audit summary
    status_counts: dict[str, int] = {}
    for entry in entries:
        status_counts[entry["status"]] = status_counts.get(entry["status"], 0) + 1
    per_symbol: dict[str, Any] = {}
    for symbol in ("nr", "lu"):
        sym_entries = [e for e in entries if e["symbol"] == symbol]
        sym_accepted = [e for e in accepted if e["symbol"] == symbol]
        sym_refs = [r for r in references if r["symbol"] == symbol]
        per_symbol[symbol] = {
            "seed_urls": len(pages_by_symbol[symbol]),
            "parsed_ok_pre18_rows": len(sym_accepted),
            "min_trade_date": min((e["trade_date"] for e in sym_accepted), default=None),
            "max_trade_date": max((e["trade_date"] for e in sym_accepted), default=None),
            "unique_trade_dates": sorted({e["trade_date"] for e in sym_accepted}),
            "reference_rows": len(sym_refs),
            "status_counts": {},
            "reference_status_counts": {},
        }
        for e in sym_entries:
            st = e["status"]
            per_symbol[symbol]["status_counts"][st] = (
                per_symbol[symbol]["status_counts"].get(st, 0) + 1
            )
        for r in sym_refs:
            st = r["status"]
            per_symbol[symbol]["reference_status_counts"][st] = (
                per_symbol[symbol]["reference_status_counts"].get(st, 0) + 1
            )

    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "focus": "Step G coastal: nr (STR20 Qingdao warehouse spot RMB reference), lu (Zhoushan low-sulfur bonded bunker seller ask)",
        "quote_columns": QUOTE_COLUMNS,
        "time_lock": "Only published_at <= 18:00:00 Asia/Shanghai on trade_date enters quotes.csv; after-18 or unknown-time items stay in references.csv.",
        "unit_rules": {
            "nr": "quotes.csv spot_price = page's 元/吨 RMB reference price for 青岛市场 STR20（泰国20号胶）库内现货; raw USD/t preserved in raw_nr_table_rows.csv and evidence",
            "lu": "quotes.csv spot_price = official 低硫卖方报价 元/吨 (CNY/t), bonded ship-supply seller ask; pricing is formula-based on LU settlement + spread (induced derivative pricing) recorded in raw_lu_quotes.csv and evidence",
        },
        "dedup_rule": "Per symbol/date keep latest pre-18 publication minute; mobile/desktop duplicates with same price collapse to one canonical row (prefer exact-second metadata/desktop); earlier or duplicate rows go to references.csv.",
        "tax_notes": {"nr": NR_TAX, "lu": LU_TAX},
        "totals": {
            "seed_pages": len(entries),
            "quotes_rows": len(quotes_rows),
            "reference_rows": len(references),
            "raw_nr_rows": len(raw_nr),
            "raw_lu_rows": len(raw_lu),
            "evidence_files": len(evidence_written),
        },
        "status_counts": status_counts,
        "per_symbol": per_symbol,
        "selection_log": selection_log,
        "references_file": rel_project(OUT_DIR / "references.csv"),
        "raw_files": {
            "nr_table_rows": rel_project(OUT_DIR / "raw_nr_table_rows.csv"),
            "lu_quotes": rel_project(OUT_DIR / "raw_lu_quotes.csv"),
            "manifest": rel_project(OUT_DIR / "manifest.jsonl"),
        },
        "seeds": {
            sym: rel_project(SEEDS_OUT_DIR / f"{sym}.txt") for sym in ("nr", "lu")
        },
    }
    atomic_write_json(OUT_DIR / "audit.json", audit)
    return {
        "quotes_rows": quotes_rows,
        "references_rows": references,
        "audit": audit,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Use cached HTML only; fail on missing cache entries.",
    )
    args = parser.parse_args(argv)

    seeds = {symbol: load_seeds(symbol) for symbol in ("nr", "lu")}
    summary = build_outputs(seeds, offline=args.offline)
    audit = summary["audit"]
    print(
        f"coastal quotes={audit['totals']['quotes_rows']} "
        f"references={audit['totals']['reference_rows']} "
        f"raw_nr={audit['totals']['raw_nr_rows']} raw_lu={audit['totals']['raw_lu_rows']}"
    )
    for symbol in ("nr", "lu"):
        info = audit["per_symbol"][symbol]
        print(
            f"  {symbol}: quotes={info['parsed_ok_pre18_rows']} "
            f"range={info['min_trade_date']}..{info['max_trade_date']} "
            f"refs={info['reference_rows']} statuses={info['status_counts']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
