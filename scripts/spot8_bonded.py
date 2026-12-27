"""Step C (bonded): Collect verified bonded spot benchmarks and references for INE sc, lu, nr.

Owns strictly:
- scripts/spot8_bonded.py
- tests/test_spot8_bonded.py
- data/raw/rolling/spot8/bonded/ (quotes.csv, references.csv, audit.json, cache/)
- logs/team-spot8-1227/bonded/

Policy:
- ZME Zhoushan low-sulfur fuel oil buyer and seller quotes are BOTH official
  LU active futures settlement reference + physical differential (升贴水)
  basis quotes, not independent outright spot. They are exported separately
  to lu_spreads.csv and never written to quotes.csv, references.csv or
  project_basis.
- Never accept LU futures settlement + differential quotes as independent spot.
- Do not repeat coastal worker datasets (ZME Zhoushan LSFO, Mysteel Qingdao NR).
- Never substitute WTI/Brent for SC, domestic ru for NR, or 380 HSFO for LU.
- Never invent timestamps or backfill missing values.

Outputs:
- data/raw/rolling/spot8/bonded/quotes.csv
  Exact headings:
  symbol,trade_date,spot_price,unit,published_at,source,url,grade,location,tax,evidence
  Contains ONLY strictly verified independent comparable same-day bonded spot
  observations with documented Asia/Shanghai publish timestamps <= 18:00:00
  and local evidence.
- data/raw/rolling/spot8/bonded/references.csv
  Genuine related physical spot / index / formula-priced exchange series
  (SHPGX Shanghai bonded LSFO formula reference, MOEAEA daily Dubai FOB &
  monthly Taiwan CIF crude, SHPGX+GACC weekly China crude CIF index,
  CRIA+OilChem weekly Qingdao bonded STR20 MIX, World Bank monthly TSR20 &
  Dubai) with full provenance, native units, local pre-cutoff FX conversions,
  and explicit exclusion reasons.
- data/raw/rolling/spot8/bonded/lu_spreads.csv
  ZME Zhoushan bonded LSFO bid (zsjgbdlList) and ask (zsjgsdlList) basis
  quotes: outright quoted price, physical differential, fbrq timestamp,
  unambiguous reference settlement when both sides imply the same reference,
  location, URLs, evidence. Filtered to published_at <= 18:00:00 China and
  trade dates present in local real_returns for lu.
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
import time
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any

import openpyxl
import pandas as pd
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "bonded"
DEFAULT_CACHE_DIR = DEFAULT_OUT_DIR / "cache"
DEFAULT_MACRO_ANCHORS = PROJECT_ROOT / "data" / "processed" / "rolling" / "alt" / "macro_anchors.parquet"
DEFAULT_REAL_RETURNS = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

LISTING_DATES: dict[str, str] = {
    "sc": "2018-03-26",
    "nr": "2019-08-12",
    "lu": "2020-06-22",
}
MAX_TRADE_DATE = "2026-12-25"
CUTOFF_HMS = "18:00:00"

QUOTES_FIELDS = [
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

REFERENCES_FIELDS = [
    "symbol",
    "ref_series",
    "trade_date",
    "period_start",
    "period_end",
    "frequency",
    "raw_price",
    "raw_unit",
    "currency",
    "fx_usdcny",
    "fx_date",
    "converted_cny_price",
    "converted_unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "trade_terms",
    "freight_tax",
    "onshore_or_bonded",
    "exclusion_reason",
    "evidence",
]

LU_SPREADS_FIELDS = [
    "symbol",
    "trade_date",
    "side",
    "price",
    "differential",
    "reference_settlement",
    "ref_settlement_unambiguous",
    "fbrq",
    "published_at",
    "unit",
    "location",
    "source",
    "url",
    "api_url",
    "formula_url",
    "evidence",
]

ZME_API_URL = "https://ibms.zme.com.cn/api/eweb/jgzs/jgzszsjg/jGZSZsjg/webshow"
ZME_PAGE_URL = "https://www.zme.com.cn/zsjg/index.htm"
ZME_BUY_PAGE_URL = "https://www.zme.com.cn/mfjg/index.htm"
ZME_REFERER_URL = "https://ibms.zme.com.cn/official/officalWeb/zsjgSalePrice"
ZME_FORMULA_URL = "https://obor.nea.gov.cn/detail2/17755.html"

SHPGX_LIST2_URL = "https://www.shpgx.com/eplatform/shcr/shcrindex/list2"
SHPGX_LIST3_URL = "https://www.shpgx.com/eplatform/shcr/shcrindex/list3"
SHPGX_BUNKER_PAGE_URL = "https://www.shpgx.com/html/zgshrlybscgbj.html"
SHPGX_XYZX_BASE = "https://www.shpgx.com/html/xyzx/"

MOEAEA_RANGE_URL = "https://www2.moeaea.gov.tw/oil111/CrudeOil/GetRangePrice"
MOEAEA_PRICE_PAGE = "https://www2.moeaea.gov.tw/oil111/CrudeOil/Price"
MOEAEA_CIF_URL = "https://www2.moeaea.gov.tw/oil111/CrudeOil/GetRangeCIF"
MOEAEA_CIF_PAGE = "https://www2.moeaea.gov.tw/oil111/CrudeOil/CIF"

CRIA_LIST_BASE = "https://www.cria.org.cn/c/id/1760911756342902785"
CRIA_HOST = "https://www.cria.org.cn"

WORLDBANK_CMO_URL = (
    "https://thedocs.worldbank.org/en/doc/"
    "74e8be41ceb20fa0da750cda2f6b9e4e-0050012026/related/CMO-Historical-Data-Monthly.xlsx"
)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def rel_evidence(path: Path, root: Path = PROJECT_ROOT) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.resolve().as_posix()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def atomic_write_text(path: Path, text: str) -> None:
    atomic_write_bytes(path, text.encode("utf-8"))


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def http_fetch_bytes(
    url: str,
    data: bytes | None = None,
    extra_headers: dict[str, str] | None = None,
    timeout: float = 25.0,
) -> bytes:
    ctx = ssl.create_default_context()
    hdrs = {"User-Agent": USER_AGENT}
    if extra_headers:
        hdrs.update(extra_headers)
    req = urllib.request.Request(url, data=data, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
        return resp.read()


def fetch_or_load_cache(
    cache_path: Path,
    url: str,
    *,
    data: bytes | None = None,
    extra_headers: dict[str, str] | None = None,
    parse_only: bool = False,
    refresh: bool = False,
    delay: float = 0.0,
    timeout: float = 25.0,
) -> bytes:
    if cache_path.exists() and not refresh:
        return cache_path.read_bytes()
    if parse_only:
        raise FileNotFoundError(f"cache missing in --parse-only mode: {cache_path}")
    if delay > 0:
        time.sleep(delay)
    raw = http_fetch_bytes(url, data=data, extra_headers=extra_headers, timeout=timeout)
    atomic_write_bytes(cache_path, raw)
    return raw


def load_fx_table(macro_path: Path = DEFAULT_MACRO_ANCHORS) -> pd.DataFrame:
    """Load local pre-cutoff USD/CNY series (trade_date -> usdcny)."""
    if not macro_path.exists():
        return pd.DataFrame(columns=["trade_date", "usdcny"])
    df = pd.read_parquet(macro_path, columns=["trade_date", "usdcny"]).dropna()
    df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.strftime("%Y-%m-%d")
    return df.sort_values("trade_date").reset_index(drop=True)


def lookup_fx_on_or_before(
    fx_dates: list[str], fx_vals: list[float], target_date: str
) -> tuple[float | None, str]:
    """Return latest local FX on or before target_date (never look ahead)."""
    if not fx_dates:
        return None, ""
    import bisect

    idx = bisect.bisect_right(fx_dates, target_date) - 1
    if idx < 0:
        return None, ""
    return float(fx_vals[idx]), fx_dates[idx]


def is_valid_timestamp_on_date(published_at: str, trade_date: str, cutoff_hms: str = CUTOFF_HMS) -> bool:
    """Verify published_at == YYYY-MM-DD HH:MM:SS on trade_date and <= cutoff."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", published_at):
        return False
    pub_date, pub_hms = published_at.split(" ")
    return pub_date == trade_date and pub_hms <= cutoff_hms


def audit_zme_webshow_excluded(
    payload: dict[str, Any],
    evidence_path: str,
    *,
    min_date: str = LISTING_DATES["lu"],
    max_date: str = MAX_TRADE_DATE,
) -> dict[str, Any]:
    """Audit cached ZME Zhoushan Bonded LSFO payload and confirm exclusion.

    ZME Zhoushan bonded bunker quotes (中国舟山·燃料油保税船供报价) are formula-priced
    as INE LU active futures settlement reference price + differential (stsbj),
    and the same underlying Zhoushan ZME series is already covered in coastal.
    Therefore ZME emits ZERO rows to quotes.csv and ZERO rows to references.csv.
    """
    websave = {
        str(x.get("name") or "").strip(): x
        for x in (payload.get("websaveList") or [])
    }
    lu_ref_item = websave.get("低硫燃料油活跃合约结算参考价") or {}
    lu_ref_val = None
    try:
        lu_ref_val = float(str(lu_ref_item.get("value") or "").strip())
    except ValueError:
        lu_ref_val = None

    offer_rows = payload.get("zsjgsdlList") or []
    bid_rows = payload.get("zsjgbdlList") or []
    offer_dates: list[str] = []
    offer_with_stsbj = 0
    for item in offer_rows:
        fbrq = str(item.get("fbrq") or "").strip()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", fbrq):
            continue
        d = fbrq[:10]
        if d < min_date or d > max_date:
            continue
        offer_dates.append(d)
        if str(item.get("stsbj") or "").strip() != "":
            offer_with_stsbj += 1

    formula_check: dict[str, Any] = {}
    latest_offer = (payload.get("zsjgsdl") or [None])[0]
    if isinstance(latest_offer, dict) and lu_ref_val is not None:
        try:
            zsjg = float(str(latest_offer.get("zsjg") or ""))
            stsbj = float(str(latest_offer.get("stsbj") or ""))
            formula_check = {
                "date": str(latest_offer.get("fbrq") or "")[:10],
                "lu_settlement_ref": lu_ref_val,
                "stsbj_differential": stsbj,
                "zsjg_offer": zsjg,
                "equals_lu_settlement_plus_differential": abs((lu_ref_val + stsbj) - zsjg) < 1e-6,
            }
        except ValueError:
            pass

    return {
        "status": "excluded_not_emitted",
        "exclusion_reason": (
            "lu_futures_settlement_plus_differential_formula_not_independent_spot_"
            "and_overlaps_coastal_zme_zhoushan"
        ),
        "emitted_quotes_rows": 0,
        "emitted_reference_rows": 0,
        "cached_offer_rows_in_window": len(offer_dates),
        "cached_offer_rows_with_stsbj": offer_with_stsbj,
        "cached_bid_rows_total": len(bid_rows),
        "cached_min_date": min(offer_dates) if offer_dates else None,
        "cached_max_date": max(offer_dates) if offer_dates else None,
        "formula_verification": formula_check,
        "evidence": evidence_path,
    }


def load_lu_trade_dates(real_returns_path: Path = DEFAULT_REAL_RETURNS) -> set[str]:
    """Load local lu trade dates from real_returns for publication-date validation."""
    if not real_returns_path.exists():
        return set()
    df = pd.read_parquet(real_returns_path, columns=["trade_date", "symbol"])
    lu = df[df["symbol"].astype(str).str.lower() == "lu"]
    return set(pd.to_datetime(lu["trade_date"]).dt.strftime("%Y-%m-%d"))


def parse_zme_lu_spreads(
    payload: dict[str, Any],
    evidence_path: str,
    valid_trade_dates: set[str] | None = None,
    *,
    min_date: str = LISTING_DATES["lu"],
    max_date: str = MAX_TRADE_DATE,
    cutoff_hms: str = CUTOFF_HMS,
    source_url: str = ZME_PAGE_URL,
    api_url: str = ZME_API_URL,
    formula_url: str = ZME_FORMULA_URL,
    location: str = "舟山",
    unit: str = "CNY/t",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse ZME Zhoushan bonded LSFO bid/ask settlement+differential basis quotes.

    Both buyer (zsjgbdlList) and seller (zsjgsdlList) quotes are legitimate
    basis quotes anchored to the LU active futures settlement reference price
    plus a physical differential (stsbj): price == reference + stsbj.
    They are NOT independent outright spot. The reference settlement is
    emitted only when both bid and ask on the same trade date imply the same
    reference (price - differential). Rows are kept only when fbrq is on a
    local real_returns lu trade date, within the listing window, and
    published_at <= 18:00:00 China time.
    """
    if valid_trade_dates is None:
        valid_trade_dates = load_lu_trade_dates()

    candidates: list[dict[str, Any]] = []
    excluded_after_cutoff = 0
    excluded_not_in_real_returns = 0
    excluded_out_of_window = 0
    excluded_bad_value = 0
    for side, key in (("bid", "zsjgbdlList"), ("ask", "zsjgsdlList")):
        for item in payload.get(key) or []:
            fbrq = str(item.get("fbrq") or "").strip()
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", fbrq):
                excluded_bad_value += 1
                continue
            d = fbrq[:10]
            if d < min_date or d > max_date:
                excluded_out_of_window += 1
                continue
            if fbrq[11:] > cutoff_hms:
                excluded_after_cutoff += 1
                continue
            if d not in valid_trade_dates:
                excluded_not_in_real_returns += 1
                continue
            try:
                price = float(str(item.get("zsjg") or "").strip())
                diff = float(str(item.get("stsbj") or "").strip())
            except ValueError:
                excluded_bad_value += 1
                continue
            if price <= 0:
                excluded_bad_value += 1
                continue
            candidates.append(
                {
                    "side": side,
                    "trade_date": d,
                    "price": price,
                    "differential": diff,
                    "implied_reference": round(price - diff, 4),
                    "fbrq": fbrq,
                }
            )

    by_date: dict[str, dict[str, set[float]]] = {}
    for c in candidates:
        by_date.setdefault(c["trade_date"], {}).setdefault(c["side"], set()).add(
            c["implied_reference"]
        )

    ref_by_date: dict[str, float | None] = {}
    for d, sides in by_date.items():
        values: set[float] = set()
        for s in ("bid", "ask"):
            values.update(sides.get(s, set()))
        has_both = bool(sides.get("bid")) and bool(sides.get("ask"))
        ref_by_date[d] = next(iter(values)) if has_both and len(values) == 1 else None

    rows: list[dict[str, Any]] = []
    for c in sorted(
        candidates, key=lambda x: (x["trade_date"], 0 if x["side"] == "bid" else 1)
    ):
        ref = ref_by_date.get(c["trade_date"])
        side_cn = "买方" if c["side"] == "bid" else "卖方"
        rows.append(
            {
                "symbol": "lu",
                "trade_date": c["trade_date"],
                "side": c["side"],
                "price": f"{c['price']:.2f}",
                "differential": f"{c['differential']:.2f}",
                "reference_settlement": f"{ref:.2f}" if ref is not None else "",
                "ref_settlement_unambiguous": "true" if ref is not None else "false",
                "fbrq": c["fbrq"],
                "published_at": c["fbrq"],
                "unit": unit,
                "location": location,
                "source": f"浙江国际油气交易中心（ZME）舟山保税低硫燃料油船供报价-{side_cn}",
                "url": source_url,
                "api_url": api_url,
                "formula_url": formula_url,
                "evidence": evidence_path,
            }
        )

    both_dates = [d for d, sides in by_date.items() if sides.get("bid") and sides.get("ask")]
    unambiguous_dates = [d for d in both_dates if ref_by_date.get(d) is not None]
    mismatch_dates = sorted(d for d in both_dates if ref_by_date.get(d) is None)
    dates = sorted(by_date)
    stats = {
        "status": "exported_separately_as_basis_spreads",
        "formula": "zsjg_quoted_price = lu_active_settlement_reference + stsbj_physical_differential",
        "formula_url": formula_url,
        "location": location,
        "unit": unit,
        "rows_emitted": len(rows),
        "bid_rows": sum(1 for r in rows if r["side"] == "bid"),
        "ask_rows": sum(1 for r in rows if r["side"] == "ask"),
        "unique_trade_dates": len(dates),
        "dates_with_both_sides": len(both_dates),
        "dates_with_unambiguous_reference": len(unambiguous_dates),
        "dates_with_mismatched_or_missing_reference": mismatch_dates,
        "excluded_after_cutoff_rows": excluded_after_cutoff,
        "excluded_not_in_real_returns_rows": excluded_not_in_real_returns,
        "excluded_out_of_window_rows": excluded_out_of_window,
        "excluded_bad_value_rows": excluded_bad_value,
        "min_date": dates[0] if dates else None,
        "max_date": dates[-1] if dates else None,
        "emitted_quotes_rows": 0,
        "emitted_reference_rows": 0,
        "evidence": evidence_path,
    }
    return rows, stats


def compute_lu_spread_unified_crosscheck(
    spread_rows: list[dict[str, Any]],
    unified_quotes_path: Path | None = None,
) -> dict[str, Any]:
    """Cross-check ZME buyer (bid) prices vs existing unified/quotes.csv lu if present."""
    if unified_quotes_path is None:
        unified_quotes_path = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "unified" / "quotes.csv"
    if not spread_rows or not unified_quotes_path.exists():
        return {"status": "unified_quotes_or_spreads_missing"}
    with unified_quotes_path.open("r", encoding="utf-8", newline="") as fh:
        unified = {
            row["trade_date"]: row
            for row in csv.DictReader(fh)
            if str(row.get("symbol") or "").lower() == "lu"
        }
    bid_rows = {
        r["trade_date"]: r for r in spread_rows if r["side"] == "bid"
    }
    details: list[dict[str, Any]] = []
    for d in sorted(set(unified) & set(bid_rows)):
        try:
            u_price = float(unified[d]["spot_price"])
            z_price = float(bid_rows[d]["price"])
        except (TypeError, ValueError):
            continue
        diff = round(z_price - u_price, 4)
        details.append(
            {
                "trade_date": d,
                "unified_lu_spot": u_price,
                "zme_bid_price": z_price,
                "bid_minus_unified": diff,
                "matches": abs(diff) < 1e-6,
                "unified_evidence": unified[d].get("evidence", ""),
                "zme_fbrq": bid_rows[d]["fbrq"],
            }
        )
    return {
        "status": "compared_bid_vs_unified_lu",
        "unified_quotes": rel_evidence(unified_quotes_path),
        "matched_trade_dates": len(details),
        "all_matched": bool(details) and all(x["matches"] for x in details),
        "max_abs_diff": max((abs(x["bid_minus_unified"]) for x in details), default=None),
        "details": details,
    }


def parse_shpgx_bunker(
    list2_payload: dict[str, Any],
    evidence_path: str,
    *,
    list3_payload: dict[str, Any] | None = None,
    min_date: str = LISTING_DATES["lu"],
    max_date: str = MAX_TRADE_DATE,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse SHPGX Shanghai Bonded Bunker Offer Price (reference only: LU settlement + diff)."""
    times = [t.strip() for t in str(list2_payload.get("time") or "").split(",") if t.strip()]
    pr1 = [x.strip() for x in str(list2_payload.get("pr1") or "").split(",")]
    pr3 = [x.strip() for x in str(list2_payload.get("pr3") or "").split(",")]

    diff_map: dict[str, str] = {}
    if list3_payload:
        t3 = [t.strip() for t in str(list3_payload.get("time") or "").split(",") if t.strip()]
        d3 = [x.strip() for x in str(list3_payload.get("pr3") or "").split(",")]
        for d_s, b_s in zip(t3, d3):
            diff_map[d_s] = b_s

    refs: list[dict[str, Any]] = []
    seen: set[str] = set()
    n = min(len(times), len(pr1), len(pr3))
    latest_formula_check: dict[str, Any] = {}
    for i in range(n):
        d = times[i]
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", d) or d < min_date or d > max_date or d in seen:
            continue
        seen.add(d)
        # pr3 = 低硫最终价 (LU settlement + differential; exact per-day timestamp not in JSON)
        # pr1 = 低硫指引价 (intraday guidance; LU reference + differential; no per-day timestamp)
        for series_name, val_str, reason in [
            (
                "shpgx_shanghai_lsfo_final",
                pr3[i],
                "lu_futures_settlement_plus_differential_formula_not_independent_spot_and_no_per_day_timestamp",
            ),
            (
                "shpgx_shanghai_lsfo_guidance",
                pr1[i],
                "lu_futures_settlement_plus_differential_intraday_guidance_and_no_per_day_timestamp",
            ),
        ]:
            try:
                p = float(val_str)
            except ValueError:
                continue
            if p <= 0:
                continue
            refs.append(
                {
                    "symbol": "lu",
                    "ref_series": series_name,
                    "trade_date": d,
                    "period_start": d,
                    "period_end": d,
                    "frequency": "daily",
                    "raw_price": f"{p:.2f}",
                    "raw_unit": "CNY/t",
                    "currency": "CNY",
                    "fx_usdcny": "",
                    "fx_date": "",
                    "converted_cny_price": f"{p:.2f}",
                    "converted_unit": "CNY/t",
                    "published_at": "",
                    "source": "shpgx_shanghai_bonded_bunker_offer",
                    "url": SHPGX_BUNKER_PAGE_URL,
                    "grade": "LSFO 380cst (<=0.5% S)",
                    "location": "上海港保税锚地 (Shanghai Port)",
                    "trade_terms": "bunker_offer_formula_lu_settlement_plus_differential",
                    "freight_tax": "bonded_tax_exclusive_incl_anchorage_bunkering",
                    "onshore_or_bonded": "bonded",
                    "exclusion_reason": reason,
                    "evidence": evidence_path,
                }
            )
            if series_name == "shpgx_shanghai_lsfo_final" and d in diff_map:
                try:
                    diff_v = float(diff_map[d])
                    latest_formula_check = {
                        "date": d,
                        "final_price": p,
                        "differential_pr3": diff_v,
                        "implied_lu_settlement": round(p - diff_v, 2),
                    }
                except ValueError:
                    pass

    stats = {
        "shpgx_dates": len(seen),
        "shpgx_ref_rows": len(refs),
        "shpgx_min_date": min(seen) if seen else None,
        "shpgx_max_date": max(seen) if seen else None,
        "latest_formula_check": latest_formula_check,
    }
    return refs, stats


def parse_moeaea_dubai_daily(
    payload: dict[str, Any],
    evidence_path: str,
    fx_dates: list[str],
    fx_vals: list[float],
    *,
    min_date: str = LISTING_DATES["sc"],
    max_date: str = MAX_TRADE_DATE,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse Taiwan MOEAEA official daily Dubai crude oil spot series (sc reference)."""
    rows = (payload.get("data") or {}).get("crudeoil") or []
    refs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in rows:
        raw_d = str(item.get("SurDate") or "").strip().replace("/", "-")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw_d):
            continue
        if raw_d < min_date or raw_d > max_date or raw_d in seen:
            continue
        val = item.get("Dubit")
        if val is None or val == "" or str(val).upper() == "N/A":
            continue
        try:
            price_usd = float(val)
        except (TypeError, ValueError):
            continue
        if price_usd <= 0:
            continue
        seen.add(raw_d)
        fx_rate, fx_dt = lookup_fx_on_or_before(fx_dates, fx_vals, raw_d)
        cny_price = f"{price_usd * fx_rate:.2f}" if fx_rate is not None else ""
        refs.append(
            {
                "symbol": "sc",
                "ref_series": "moeaea_dubai_spot_daily",
                "trade_date": raw_d,
                "period_start": raw_d,
                "period_end": raw_d,
                "frequency": "daily",
                "raw_price": f"{price_usd:.2f}",
                "raw_unit": "USD/bbl",
                "currency": "USD",
                "fx_usdcny": f"{fx_rate:.4f}" if fx_rate is not None else "",
                "fx_date": fx_dt,
                "converted_cny_price": cny_price,
                "converted_unit": "CNY/bbl" if cny_price else "",
                "published_at": "",
                "source": "taiwan_moeaea_oil111_dubai_spot",
                "url": MOEAEA_PRICE_PAGE,
                "grade": "Dubai Crude (INE SC par deliverable grade, API>=30 S<=2.8%, diff=0)",
                "location": "Middle East FOB (Fateh)",
                "trade_terms": "FOB_spot",
                "freight_tax": "tax_exclusive_excl_vlcc_freight_and_china_bonded_port_diff",
                "onshore_or_bonded": "offshore_fob",
                "exclusion_reason": "offshore_fob_lacks_cfr_freight_and_shanghai_bonded_diff_and_no_1800_timestamp",
                "evidence": evidence_path,
            }
        )
    refs.sort(key=lambda r: r["trade_date"])
    stats = {
        "moeaea_dubai_rows": len(refs),
        "moeaea_dubai_min_date": refs[0]["trade_date"] if refs else None,
        "moeaea_dubai_max_date": refs[-1]["trade_date"] if refs else None,
    }
    return refs, stats


def parse_moeaea_cif_monthly(
    payload: dict[str, Any],
    evidence_path: str,
    fx_dates: list[str],
    fx_vals: list[float],
    *,
    min_date: str = LISTING_DATES["sc"],
    max_date: str = MAX_TRADE_DATE,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse Taiwan MOEAEA monthly imported crude oil CIF average price (sc reference)."""
    rows = (payload.get("data") or {}).get("crudeoil") or []
    refs: list[dict[str, Any]] = []
    seen: set[str] = set()
    min_ym = min_date[:7]
    max_ym = max_date[:7]
    for item in rows:
        raw_d = str(item.get("SurDate") or item.get("Date") or "").strip().replace("/", "-")
        m = re.match(r"^(\d{4})-(\d{2})", raw_d)
        if not m:
            continue
        ym = f"{m.group(1)}-{m.group(2)}"
        if ym < min_ym or ym > max_ym or ym in seen:
            continue
        # CIF average USD/bbl field (MOEAEA uses UnitUSD)
        price_val = None
        for k in ("UnitUSD", "AvgPrice", "CIF", "Price", "UnitPrice", "Avg", "CifPrice"):
            if k in item and item[k] not in (None, "", "N/A"):
                try:
                    v = float(item[k])
                    if 10.0 <= v <= 300.0:
                        price_val = v
                        break
                except (TypeError, ValueError):
                    pass
        if price_val is None:
            continue
        seen.add(ym)
        year, month = int(m.group(1)), int(m.group(2))
        next_m = dt.date(year + (month // 12), (month % 12) + 1, 1)
        last_day = (next_m - dt.timedelta(days=1)).isoformat()
        period_start = f"{ym}-01"
        fx_rate, fx_dt = lookup_fx_on_or_before(fx_dates, fx_vals, min(last_day, max_date))
        cny_price = f"{price_val * fx_rate:.2f}" if fx_rate is not None else ""
        refs.append(
            {
                "symbol": "sc",
                "ref_series": "moeaea_taiwan_import_crude_cif_monthly",
                "trade_date": min(last_day, max_date),
                "period_start": period_start,
                "period_end": last_day,
                "frequency": "monthly",
                "raw_price": f"{price_val:.2f}",
                "raw_unit": "USD/bbl",
                "currency": "USD",
                "fx_usdcny": f"{fx_rate:.4f}" if fx_rate is not None else "",
                "fx_date": fx_dt,
                "converted_cny_price": cny_price,
                "converted_unit": "CNY/bbl" if cny_price else "",
                "published_at": "",
                "source": "taiwan_moeaea_oil111_import_cif",
                "url": MOEAEA_CIF_PAGE,
                "grade": "Imported Crude Oil Basket CIF East Asia (Taiwan Customs)",
                "location": "Taiwan Ports CIF",
                "trade_terms": "CIF_monthly_customs_avg",
                "freight_tax": "tax_exclusive_incl_cif_freight_insurance",
                "onshore_or_bonded": "offshore_cif",
                "exclusion_reason": "monthly_taiwan_customs_cif_average_not_daily_shanghai_bonded_spot",
                "evidence": evidence_path,
            }
        )
    refs.sort(key=lambda r: r["trade_date"])
    return refs, {
        "moeaea_cif_monthly_rows": len(refs),
        "moeaea_cif_min_date": refs[0]["trade_date"] if refs else None,
        "moeaea_cif_max_date": refs[-1]["trade_date"] if refs else None,
    }


def parse_cria_article_html(
    html_text: str,
    article_url: str,
    evidence_path: str,
    *,
    min_date: str = LISTING_DATES["nr"],
    max_date: str = MAX_TRADE_DATE,
) -> dict[str, Any] | None:
    """Extract Qingdao Bonded Zone STR20 MIX weekly average from a CRIA+OilChem HTML table."""
    soup = BeautifulSoup(html_text, "lxml")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    body_text = soup.get_text(" ", strip=True)

    # Extract publication date YYYY/MM/DD or YYYY-MM-DD
    m_pub = re.search(r"发布时间[：:]\s*(\d{4})[/-](\d{1,2})[/-](\d{1,2})", body_text)
    if not m_pub:
        return None
    pub_y, pub_m, pub_d = int(m_pub.group(1)), int(m_pub.group(2)), int(m_pub.group(3))
    pub_date = dt.date(pub_y, pub_m, pub_d)

    # Extract week window from title e.g. (12月14日~12月20日)
    m_win = re.search(
        r"(\d{1,2})月(\d{1,2})日\s*[~～\-—至]\s*(\d{1,2})月(\d{1,2})日", title + " " + body_text[:1000]
    )
    if not m_win:
        return None
    sm, sd, em, ed = int(m_win.group(1)), int(m_win.group(2)), int(m_win.group(3)), int(m_win.group(4))
    end_year = pub_y - 1 if (em == 12 and pub_m == 1) else pub_y
    start_year = end_year - 1 if (sm == 12 and em == 1) else end_year
    try:
        period_start = dt.date(start_year, sm, sd).isoformat()
        period_end = dt.date(end_year, em, ed).isoformat()
    except ValueError:
        return None

    if period_end < min_date or period_end > max_date:
        return None

    # Find the exact STR20 MIX 青岛保税区 row
    for tr in soup.find_all("tr"):
        cols = [td.get_text(" ", strip=True) for td in tr.find_all(["td", "th"])]
        if len(cols) < 4:
            continue
        joined = " ".join(cols)
        if "STR20 MIX" in joined.upper() and "青岛" in joined:
            # Expected columns: 产品名称, 牌号/规格, 参考地区, 平均价, 最高价, 最低价
            avg_str = cols[3].replace(",", "").strip()
            try:
                avg_price = float(avg_str)
            except ValueError:
                continue
            if avg_price <= 0:
                continue
            return {
                "symbol": "nr",
                "ref_series": "cria_oilchem_qingdao_str20_mix_weekly",
                "trade_date": period_end,
                "period_start": period_start,
                "period_end": period_end,
                "frequency": "weekly",
                "raw_price": f"{avg_price:.2f}",
                "raw_unit": "CNY/t",
                "currency": "CNY",
                "fx_usdcny": "",
                "fx_date": "",
                "converted_cny_price": f"{avg_price:.2f}",
                "converted_unit": "CNY/t",
                "published_at": pub_date.isoformat(),
                "source": "cria_oilchem_weekly_market_price",
                "url": article_url,
                "grade": "STR20 MIX (泰国20号混合胶, 干胶)",
                "location": cols[2] if len(cols) > 2 else "青岛保税区",
                "trade_terms": "qingdao_bonded_warehouse_rmb_weekly_avg",
                "freight_tax": "tax_inclusive_13pct_vat_0pct_tariff_mix_rubber",
                "onshore_or_bonded": "bonded_zone_rmb_tax_inclusive",
                "exclusion_reason": "weekly_average_and_tax_inclusive_str20_mix_not_daily_bonded_tax_exclusive_str20",
                "evidence": evidence_path,
            }
    return None


def parse_shpgx_crude_index_page(
    html_text: str,
    page_url: str,
    evidence_path: str,
    *,
    min_date: str = LISTING_DATES["sc"],
    max_date: str = MAX_TRADE_DATE,
) -> list[dict[str, Any]]:
    """Parse weekly SHPGX+GACC China Crude Oil Comprehensive Import CIF Price Index from xyzx list HTML."""
    soup = BeautifulSoup(html_text, "lxml")
    out: list[dict[str, Any]] = []
    pat = re.compile(
        r"(?:(?P<sy>\d{4})年)?(?P<sm>\d{1,2})月(?P<sd>\d{1,2})日[-—至~](?:(?P<em_m>\d{1,2})月)?(?P<ed>\d{1,2})日"
        r".*?中国原油综合进口到岸价格指数为(?P<val>\d+(?:\.\d+)?)点"
    )
    url_date_pat = re.compile(r"/(\d{4})(\d{2})(\d{2})/")

    for a in soup.find_all("a", href=True):
        title = a.get_text(" ", strip=True)
        if "中国原油综合进口到岸价格指数" not in title:
            continue
        m = pat.search(title)
        if not m:
            continue
        href = a["href"].strip()
        full_url = href if href.startswith("http") else f"https://www.shpgx.com{href}"
        mu = url_date_pat.search(href)
        if not mu:
            continue
        pub_y, pub_m, pub_d = int(mu.group(1)), int(mu.group(2)), int(mu.group(3))
        pub_date = dt.date(pub_y, pub_m, pub_d)
        sm = int(m.group("sm"))
        sd = int(m.group("sd"))
        em = int(m.group("em_m")) if m.group("em_m") else sm
        ed = int(m.group("ed"))
        end_y = pub_y - 1 if (em == 12 and pub_m == 1) else pub_y
        start_y = int(m.group("sy")) if m.group("sy") else (end_y - 1 if (sm == 12 and em == 1) else end_y)
        try:
            period_start = dt.date(start_y, sm, sd).isoformat()
            period_end = dt.date(end_y, em, ed).isoformat()
        except ValueError:
            continue
        if period_end < min_date or period_end > max_date:
            continue
        val = float(m.group("val"))
        out.append(
            {
                "symbol": "sc",
                "ref_series": "shpgx_gacc_china_crude_cif_index_weekly",
                "trade_date": period_end,
                "period_start": period_start,
                "period_end": period_end,
                "frequency": "weekly",
                "raw_price": f"{val:.2f}",
                "raw_unit": "index_points",
                "currency": "INDEX",
                "fx_usdcny": "",
                "fx_date": "",
                "converted_cny_price": "",
                "converted_unit": "",
                "published_at": pub_date.isoformat(),
                "source": "shpgx_gacc_china_crude_cif_index",
                "url": full_url,
                "grade": "China Imported Crude Oil Comprehensive CIF Index (2018-01-01=100)",
                "location": "China Customs Ports CIF",
                "trade_terms": "CIF_weekly_customs_index",
                "freight_tax": "tax_exclusive_cif_index_points",
                "onshore_or_bonded": "bonded_import_cif",
                "exclusion_reason": "weekly_composite_index_points_not_daily_cny_per_bbl_spot",
                "evidence": evidence_path,
            }
        )
    return out


def parse_worldbank_pinksheet(
    xlsx_path: Path,
    evidence_path: str,
    fx_dates: list[str],
    fx_vals: list[float],
    *,
    max_date: str = MAX_TRADE_DATE,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse World Bank Pink Sheet monthly TSR20 (nr ref) and Dubai crude (sc ref)."""
    wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
    ws = wb["Monthly Prices"]
    rows_iter = ws.iter_rows(values_only=True)
    header_rows = [next(rows_iter) for _ in range(6)]
    names = header_rows[4]
    dubai_idx = None
    tsr20_idx = None
    for idx, name in enumerate(names):
        if name is None:
            continue
        low = str(name).lower()
        if "crude oil, dubai" in low:
            dubai_idx = idx
        elif "rubber, tsr20" in low:
            tsr20_idx = idx

    refs: list[dict[str, Any]] = []
    counts = {"nr": 0, "sc": 0}
    ym_pat = re.compile(r"^(\d{4})M(\d{2})$")

    for row in rows_iter:
        if not row or not row[0]:
            continue
        m = ym_pat.match(str(row[0]).strip())
        if not m:
            continue
        year, month = int(m.group(1)), int(m.group(2))
        next_m = dt.date(year + (month // 12), (month % 12) + 1, 1)
        period_start = dt.date(year, month, 1).isoformat()
        period_end = (next_m - dt.timedelta(days=1)).isoformat()
        trade_date = min(period_end, max_date)

        # NR: World Bank Rubber, TSR20 ($/kg -> USD/t)
        if tsr20_idx is not None and period_end >= LISTING_DATES["nr"] and period_start <= max_date:
            v = row[tsr20_idx]
            if isinstance(v, (int, float)) and v > 0:
                usd_per_t = float(v) * 1000.0
                fx_rate, fx_dt = lookup_fx_on_or_before(fx_dates, fx_vals, trade_date)
                cny_price = f"{usd_per_t * fx_rate:.2f}" if fx_rate is not None else ""
                refs.append(
                    {
                        "symbol": "nr",
                        "ref_series": "worldbank_tsr20_monthly",
                        "trade_date": trade_date,
                        "period_start": period_start,
                        "period_end": period_end,
                        "frequency": "monthly",
                        "raw_price": f"{float(v):.4f}",
                        "raw_unit": "USD/kg",
                        "currency": "USD",
                        "fx_usdcny": f"{fx_rate:.4f}" if fx_rate is not None else "",
                        "fx_date": fx_dt,
                        "converted_cny_price": cny_price,
                        "converted_unit": "CNY/t" if cny_price else "",
                        "published_at": "",
                        "source": "worldbank_cmo_pink_sheet_tsr20",
                        "url": WORLDBANK_CMO_URL,
                        "grade": "Rubber, TSR20 (Technically Specified Rubber 20)",
                        "location": "SE Asia / Singapore physical benchmark",
                        "trade_terms": "FOB_monthly_avg",
                        "freight_tax": "tax_exclusive_excl_freight_to_qingdao",
                        "onshore_or_bonded": "offshore_fob",
                        "exclusion_reason": "monthly_offshore_tsr20_not_daily_qingdao_bonded_str20",
                        "evidence": evidence_path,
                    }
                )
                counts["nr"] += 1

        # SC: World Bank Crude oil, Dubai ($/bbl)
        if dubai_idx is not None and period_end >= LISTING_DATES["sc"] and period_start <= max_date:
            v = row[dubai_idx]
            if isinstance(v, (int, float)) and v > 0:
                fx_rate, fx_dt = lookup_fx_on_or_before(fx_dates, fx_vals, trade_date)
                cny_price = f"{float(v) * fx_rate:.2f}" if fx_rate is not None else ""
                refs.append(
                    {
                        "symbol": "sc",
                        "ref_series": "worldbank_dubai_monthly",
                        "trade_date": trade_date,
                        "period_start": period_start,
                        "period_end": period_end,
                        "frequency": "monthly",
                        "raw_price": f"{float(v):.2f}",
                        "raw_unit": "USD/bbl",
                        "currency": "USD",
                        "fx_usdcny": f"{fx_rate:.4f}" if fx_rate is not None else "",
                        "fx_date": fx_dt,
                        "converted_cny_price": cny_price,
                        "converted_unit": "CNY/bbl" if cny_price else "",
                        "published_at": "",
                        "source": "worldbank_cmo_pink_sheet_dubai",
                        "url": WORLDBANK_CMO_URL,
                        "grade": "Crude oil, Dubai (Medium Sour, INE SC par deliverable grade)",
                        "location": "Middle East FOB (Fateh)",
                        "trade_terms": "FOB_monthly_avg",
                        "freight_tax": "tax_exclusive_excl_vlcc_freight_and_china_bonded_port_diff",
                        "onshore_or_bonded": "offshore_fob",
                        "exclusion_reason": "monthly_offshore_fob_dubai_cross_check_not_daily_shanghai_bonded",
                        "evidence": evidence_path,
                    }
                )
                counts["sc"] += 1

    wb.close()
    return refs, {"worldbank_nr_months": counts["nr"], "worldbank_sc_months": counts["sc"]}


def write_csv_atomic(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in fieldnames})
    os.replace(tmp, path)


def compute_lu_basis_crosscheck(
    quotes: list[dict[str, Any]], real_returns_path: Path = DEFAULT_REAL_RETURNS
) -> dict[str, Any]:
    """Cross-check collected lu quotes against local real_returns close_raw (audit only)."""
    if not quotes or not real_returns_path.exists():
        return {}
    rr = pd.read_parquet(real_returns_path, columns=["trade_date", "symbol", "close_raw"])
    lu_rr = rr[rr["symbol"] == "lu"].copy()
    lu_rr["trade_date"] = pd.to_datetime(lu_rr["trade_date"]).dt.strftime("%Y-%m-%d")
    qdf = pd.DataFrame([{"trade_date": r["trade_date"], "spot": float(r["spot_price"])} for r in quotes])
    m = qdf.merge(lu_rr, on="trade_date", how="inner")
    if m.empty:
        return {}
    # Project convention: dom_basis = futures - spot, basis_rate = futures / spot - 1
    m["dom_basis"] = m["close_raw"] - m["spot"]
    m["basis_rate"] = m["close_raw"] / m["spot"] - 1.0
    m24 = m[m["trade_date"] >= "2024-01-01"]
    return {
        "matched_trading_days": int(len(m)),
        "matched_2024_plus": int(len(m24)),
        "total_2024_plus_lu_days": int((lu_rr["trade_date"] >= "2024-01-01").sum()),
        "spot_min": round(float(m["spot"].min()), 2),
        "spot_max": round(float(m["spot"].max()), 2),
        "dom_basis_median_cny_t": round(float(m["dom_basis"].median()), 2),
        "basis_rate_median": round(float(m["basis_rate"].median()), 4),
        "basis_rate_min": round(float(m["basis_rate"].min()), 4),
        "basis_rate_max": round(float(m["basis_rate"].max()), 4),
    }


def collect_all(
    out_dir: Path = DEFAULT_OUT_DIR,
    *,
    parse_only: bool = False,
    refresh: bool = False,
    cria_max_pages: int = 8,
    shpgx_xyzx_max_pages: int = 25,
    delay: float = 0.12,
) -> dict[str, Any]:
    cache_dir = out_dir / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)

    fx_df = load_fx_table()
    fx_dates = fx_df["trade_date"].tolist()
    fx_vals = fx_df["usdcny"].tolist()

    quotes_rows: list[dict[str, Any]] = []
    ref_rows: list[dict[str, Any]] = []
    audit: dict[str, Any] = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "scope": ["sc", "lu", "nr"],
        "policy": {
            "lu_settlement_plus_differential_accepted": False,
            "lu_settlement_plus_differential_emitted_to_lu_spreads": True,
            "repeat_coastal_data": False,
            "eligible_quotes_require_independent_same_day_bonded_spot_le_1800": True,
        },
        "sources": {},
        "investigated_and_excluded": {
            "zme_zhoushan_bonded_lsfo": (
                "Both buyer (zsjgbdlList) and seller (zsjgsdlList) are official LU active "
                "futures settlement reference + physical differential (stsbj) basis quotes, "
                "not independent outright spot, and Zhoushan ZME overlaps coastal. Kept out "
                "of quotes.csv, references.csv and project_basis; exported separately to "
                "lu_spreads.csv with the official formula link, fbrq timestamps <=18:00, "
                "real_returns trade-date validation and unambiguous reference settlement."
            ),
            "shpgx_shanghai_bonded_lsfo": (
                "Excluded from quotes.csv (kept in references.csv only): verified list2.pr3 - "
                "list3.pr3 == LU active futures settlement reference, plus no per-day publish "
                "timestamp in JSON."
            ),
            "coastal_mysteel_qingdao_nr": "Owned by coastal worker; not duplicated here.",
            "qinrex_qingdao_bonded_nr": "VIP member login required (destoon_userid=0); access control respected, not bypassed.",
            "oilchem_nr_and_oman_shengli": "Commercial subscription paywall (400-658-1688); access control respected, not bypassed.",
            "shipandbunker_zhoushan_vlsfo": "Public URL returned HTTP 404; commercial history paywalled.",
            "lgm_malaysian_rubber_board": "Network connection closed / SSL EOF from local host.",
            "myrubbercouncil_smr20": "Anti-bot security verification gate; respected, not bypassed.",
            "thainr_fob_str20": "HTTP 403 Forbidden; respected, not bypassed.",
            "ine_subpages_ineprice_spotindex": "Web application firewall JS challenge; respected, not bypassed.",
            "nanhua_futures_rubber_daily": "Daily closing reports quote onshore SCRWF (ru) and BR (br), not bonded TSR20/STR20 (nr).",
            "wti_brent_ru_380hsfo": "Explicitly prohibited outright substitutions per PLAN.md.",
        },
    }

    # 1. ZME Zhoushan Bonded LSFO bid/ask settlement+differential basis quotes.
    #    Never emitted to quotes.csv/references.csv; exported to lu_spreads.csv only.
    zme_cache = cache_dir / "zme_webshow.json"
    zme_bytes = fetch_or_load_cache(
        zme_cache,
        ZME_API_URL,
        extra_headers={"Referer": ZME_REFERER_URL},
        parse_only=parse_only,
        refresh=refresh,
        delay=delay,
    )
    zme_json = json.loads(zme_bytes.decode("utf-8"))
    zme_audit = audit_zme_webshow_excluded(zme_json, rel_evidence(zme_cache))
    lu_spread_rows, lu_spread_stats = parse_zme_lu_spreads(
        zme_json, rel_evidence(zme_cache)
    )
    audit["sources"]["zme_zhoushan_lsfo_excluded"] = {
        **zme_audit,
        **lu_spread_stats,
        "lu_spreads_rows_emitted": len(lu_spread_rows),
        "lu_spreads_file": rel_evidence(out_dir / "lu_spreads.csv"),
        "sha256": sha256_file(zme_cache),
    }

    # 2. SHPGX Shanghai Bonded Bunker Offer Price (lu reference only: LU settlement + differential)
    shpgx_l2_cache = cache_dir / "shpgx_bunker_list2.json"
    shpgx_l3_cache = cache_dir / "shpgx_bunker_list3.json"
    shpgx_l2_bytes = fetch_or_load_cache(
        shpgx_l2_cache,
        SHPGX_LIST2_URL,
        data=b"",
        extra_headers={"Referer": SHPGX_BUNKER_PAGE_URL},
        parse_only=parse_only,
        refresh=refresh,
        delay=delay,
    )
    shpgx_l3_bytes = fetch_or_load_cache(
        shpgx_l3_cache,
        SHPGX_LIST3_URL,
        data=b"",
        extra_headers={"Referer": SHPGX_BUNKER_PAGE_URL},
        parse_only=parse_only,
        refresh=refresh,
        delay=delay,
    )
    shpgx_refs, shpgx_stats = parse_shpgx_bunker(
        json.loads(shpgx_l2_bytes.decode("utf-8")),
        rel_evidence(shpgx_l2_cache),
        list3_payload=json.loads(shpgx_l3_bytes.decode("utf-8")),
    )
    ref_rows.extend(shpgx_refs)
    audit["sources"]["shpgx_shanghai_lsfo"] = {
        **shpgx_stats,
        "evidence_list2": rel_evidence(shpgx_l2_cache),
        "evidence_list3": rel_evidence(shpgx_l3_cache),
        "sha256_list2": sha256_file(shpgx_l2_cache),
        "sha256_list3": sha256_file(shpgx_l3_cache),
    }

    # 3. Taiwan MOEAEA Daily Dubai Crude Spot (sc daily reference)
    moeaea_cache = cache_dir / "moeaea_dubai_daily_2018_2026.json"
    moeaea_bytes = fetch_or_load_cache(
        moeaea_cache,
        MOEAEA_RANGE_URL,
        data=urllib.parse.urlencode(
            {"unit": "day", "start": "2018/03/26", "end": "2026/12/25"}
        ).encode("utf-8"),
        extra_headers={"Referer": MOEAEA_PRICE_PAGE},
        parse_only=parse_only,
        refresh=refresh,
        delay=delay,
    )
    moeaea_refs, moeaea_stats = parse_moeaea_dubai_daily(
        json.loads(moeaea_bytes.decode("utf-8")),
        rel_evidence(moeaea_cache),
        fx_dates,
        fx_vals,
    )
    ref_rows.extend(moeaea_refs)
    audit["sources"]["moeaea_dubai_daily"] = {
        **moeaea_stats,
        "evidence": rel_evidence(moeaea_cache),
        "sha256": sha256_file(moeaea_cache),
    }

    # 4. Taiwan MOEAEA Monthly Imported Crude Oil CIF (sc monthly CIF reference)
    moeaea_cif_cache = cache_dir / "moeaea_cif_monthly_2018_2026.json"
    try:
        moeaea_cif_bytes = fetch_or_load_cache(
            moeaea_cif_cache,
            MOEAEA_CIF_URL,
            data=urllib.parse.urlencode(
                {"unit": "month", "start": "2018/03", "end": "2026/12"}
            ).encode("utf-8"),
            extra_headers={"Referer": MOEAEA_CIF_PAGE},
            parse_only=parse_only,
            refresh=refresh,
            delay=delay,
        )
        cif_refs, cif_stats = parse_moeaea_cif_monthly(
            json.loads(moeaea_cif_bytes.decode("utf-8")),
            rel_evidence(moeaea_cif_cache),
            fx_dates,
            fx_vals,
        )
        ref_rows.extend(cif_refs)
        audit["sources"]["moeaea_cif_monthly"] = {
            **cif_stats,
            "evidence": rel_evidence(moeaea_cif_cache),
            "sha256": sha256_file(moeaea_cif_cache),
        }
    except Exception as exc:
        audit["sources"]["moeaea_cif_monthly"] = {"error": repr(exc), "moeaea_cif_monthly_rows": 0}

    # 5. CRIA + OilChem Weekly Qingdao Bonded STR20 MIX (nr weekly reference)
    cria_dir = cache_dir / "cria"
    cria_dir.mkdir(parents=True, exist_ok=True)
    cria_article_urls: list[tuple[str, str]] = []
    seen_aid: set[str] = set()
    for page in range(1, cria_max_pages + 1):
        list_cache = cria_dir / f"list_page_{page}.html"
        list_url = f"{CRIA_LIST_BASE}?page={page}"
        try:
            html_bytes = fetch_or_load_cache(
                list_cache,
                list_url,
                parse_only=parse_only,
                refresh=refresh,
                delay=delay,
            )
        except Exception:
            break
        soup = BeautifulSoup(html_bytes.decode("utf-8", errors="replace"), "lxml")
        page_hits = 0
        for a in soup.find_all("a", href=True):
            t = a.get_text(" ", strip=True)
            href = a["href"].strip()
            if "市场价格信息" in t and "/a/" in href:
                aid = href.rstrip("/").split("/")[-1]
                if aid not in seen_aid:
                    seen_aid.add(aid)
                    full_u = href if href.startswith("http") else f"{CRIA_HOST}{href}"
                    cria_article_urls.append((aid, full_u))
                    page_hits += 1
        if page_hits == 0:
            break

    cria_refs: list[dict[str, Any]] = []
    cria_seen_periods: set[str] = set()
    cria_errors = 0
    for aid, art_url in cria_article_urls:
        art_cache = cria_dir / f"article_{aid}.html"
        try:
            art_bytes = fetch_or_load_cache(
                art_cache,
                art_url,
                parse_only=parse_only,
                refresh=refresh,
                delay=delay,
            )
            parsed = parse_cria_article_html(
                art_bytes.decode("utf-8", errors="replace"),
                art_url,
                rel_evidence(art_cache),
            )
            if parsed and parsed["period_end"] not in cria_seen_periods:
                cria_seen_periods.add(parsed["period_end"])
                cria_refs.append(parsed)
        except Exception:
            cria_errors += 1
    cria_refs.sort(key=lambda r: r["trade_date"])
    ref_rows.extend(cria_refs)
    audit["sources"]["cria_qingdao_str20_mix_weekly"] = {
        "articles_discovered": len(cria_article_urls),
        "rows_extracted": len(cria_refs),
        "errors": cria_errors,
        "min_date": cria_refs[0]["trade_date"] if cria_refs else None,
        "max_date": cria_refs[-1]["trade_date"] if cria_refs else None,
    }

    # 6. SHPGX + GACC Weekly China Crude Oil CIF Index (sc weekly reference)
    shpgx_dir = cache_dir / "shpgx_xyzx"
    shpgx_dir.mkdir(parents=True, exist_ok=True)
    shpgx_crude_refs: list[dict[str, Any]] = []
    seen_crude_periods: set[str] = set()
    pages_fetched = 0
    for p in range(1, shpgx_xyzx_max_pages + 1):
        p_cache = shpgx_dir / f"xyzx_page_{p}.html"
        p_url = f"{SHPGX_XYZX_BASE}index.html" if p == 1 else f"{SHPGX_XYZX_BASE}index_{p}.html"
        try:
            p_bytes = fetch_or_load_cache(
                p_cache,
                p_url,
                parse_only=parse_only,
                refresh=refresh,
                delay=delay,
            )
            pages_fetched += 1
        except Exception:
            break
        items = parse_shpgx_crude_index_page(
            p_bytes.decode("utf-8", errors="replace"),
            p_url,
            rel_evidence(p_cache),
        )
        for item in items:
            if item["period_end"] not in seen_crude_periods:
                seen_crude_periods.add(item["period_end"])
                shpgx_crude_refs.append(item)
    shpgx_crude_refs.sort(key=lambda r: r["trade_date"])
    ref_rows.extend(shpgx_crude_refs)
    audit["sources"]["shpgx_china_crude_cif_index_weekly"] = {
        "pages_fetched": pages_fetched,
        "rows_extracted": len(shpgx_crude_refs),
        "min_date": shpgx_crude_refs[0]["trade_date"] if shpgx_crude_refs else None,
        "max_date": shpgx_crude_refs[-1]["trade_date"] if shpgx_crude_refs else None,
    }

    # 7. World Bank Pink Sheet Monthly TSR20 (nr ref) & Dubai Crude (sc ref)
    wb_cache = cache_dir / "worldbank_cmo_monthly.xlsx"
    wb_bytes = fetch_or_load_cache(
        wb_cache,
        WORLDBANK_CMO_URL,
        parse_only=parse_only,
        refresh=refresh,
        delay=delay,
        timeout=30.0,
    )
    wb_refs, wb_stats = parse_worldbank_pinksheet(
        wb_cache, rel_evidence(wb_cache), fx_dates, fx_vals
    )
    ref_rows.extend(wb_refs)
    audit["sources"]["worldbank_pink_sheet"] = {
        **wb_stats,
        "bytes": len(wb_bytes),
        "evidence": rel_evidence(wb_cache),
        "sha256": sha256_file(wb_cache),
    }

    # Deduplicate and sort outputs deterministically
    quotes_rows.sort(key=lambda r: (r["symbol"], r["trade_date"]))
    ref_rows.sort(key=lambda r: (r["symbol"], r["ref_series"], r["trade_date"]))

    quotes_path = out_dir / "quotes.csv"
    refs_path = out_dir / "references.csv"
    spreads_path = out_dir / "lu_spreads.csv"
    audit_path = out_dir / "audit.json"

    write_csv_atomic(quotes_path, QUOTES_FIELDS, quotes_rows)
    write_csv_atomic(refs_path, REFERENCES_FIELDS, ref_rows)
    write_csv_atomic(spreads_path, LU_SPREADS_FIELDS, lu_spread_rows)

    lu_xcheck = compute_lu_basis_crosscheck(quotes_rows)
    lu_spread_unified_xcheck = compute_lu_spread_unified_crosscheck(lu_spread_rows)
    audit["sources"]["zme_lu_spreads"] = {
        **lu_spread_stats,
        "file": rel_evidence(spreads_path),
        "unified_buyer_crosscheck": lu_spread_unified_xcheck,
    }
    audit["summary"] = {
        "quotes_total_rows": len(quotes_rows),
        "quotes_by_symbol": {
            sym: sum(1 for r in quotes_rows if r["symbol"] == sym) for sym in ["sc", "lu", "nr"]
        },
        "references_total_rows": len(ref_rows),
        "references_by_symbol": {
            sym: sum(1 for r in ref_rows if r["symbol"] == sym) for sym in ["sc", "lu", "nr"]
        },
        "lu_spreads_total_rows": len(lu_spread_rows),
        "lu_spreads_by_side": {
            side: sum(1 for r in lu_spread_rows if r["side"] == side)
            for side in ["bid", "ask"]
        },
        "lu_spreads_dates": lu_spread_stats.get("unique_trade_dates", 0),
        "lu_spreads_unambiguous_ref_dates": lu_spread_stats.get(
            "dates_with_unambiguous_reference", 0
        ),
        "lu_spreads_unified_buyer_crosscheck": lu_spread_unified_xcheck,
        "references_by_series": {},
        "lu_basis_crosscheck": lu_xcheck,
    }
    for r in ref_rows:
        s_key = f"{r['symbol']}:{r['ref_series']}"
        audit["summary"]["references_by_series"][s_key] = (
            audit["summary"]["references_by_series"].get(s_key, 0) + 1
        )

    atomic_write_text(audit_path, json.dumps(audit, ensure_ascii=False, indent=2))
    return audit


def main() -> int:
    parser = argparse.ArgumentParser(description="Collect INE bonded spot benchmarks/references (sc, lu, nr).")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--parse-only", action="store_true", help="Only parse existing local cache.")
    parser.add_argument("--refresh", action="store_true", help="Re-fetch remote sources even if cached.")
    parser.add_argument("--cria-max-pages", type=int, default=8)
    parser.add_argument("--shpgx-max-pages", type=int, default=25)
    parser.add_argument("--delay", type=float, default=0.12)
    args = parser.parse_args()

    audit = collect_all(
        out_dir=args.out_dir,
        parse_only=args.parse_only,
        refresh=args.refresh,
        cria_max_pages=args.cria_max_pages,
        shpgx_xyzx_max_pages=args.shpgx_max_pages,
        delay=args.delay,
    )
    print(json.dumps(audit["summary"], ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
