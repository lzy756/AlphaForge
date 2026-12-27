"""Build Phase 3 rolling spot and project-dominant basis candidates.

Only writes candidate files under ``data/raw/rolling/basis_built/``.

Sources:
- Preserved 2015-2023 history: ``data/processed/alt/spot_basis.parquet``
  (the 42 originally covered baseline symbols are copied byte-value unchanged).
- Additional 2015-2023 symbols: ``data/raw/basis_supplement/raw_html``
  (re-parsed only for symbols absent from the preserved 42-symbol history).
- 2024+ observations: ``data/raw/rolling/cache/basis/YYYYMMDD.html`` collected
  by the separate acquisition step.
- Project dominant leg: ``data/processed/rolling/real_returns.parquet``
  (``dominant_contract`` and unadjusted ``close_raw``).

No forward fill, synthetic zero, browser access or canonical-folder writes.
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import math
import re
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from alphaforge.config import (  # noqa: E402
    get_research_symbols,
    load_universe,
)
from alphaforge.data.schemas import (  # noqa: E402
    SPOT_BASIS_PK,
    SPOT_BASIS_SCHEMA,
    empty_dataframe,
    enforce_schema,
    normalize_symbol_code,
    write_parquet_atomic,
)

DEFAULT_OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "basis_built"
DEFAULT_OLD_PARQUET = PROJECT_ROOT / "data" / "processed" / "alt" / "spot_basis.parquet"
DEFAULT_OLD_HTML_DIR = PROJECT_ROOT / "data" / "raw" / "basis_supplement" / "raw_html"
DEFAULT_CACHE_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "cache" / "basis"
DEFAULT_REAL_RETURNS = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
DEFAULT_OLD_CALENDAR = PROJECT_ROOT / "data" / "raw" / "trading_calendar.parquet"
DEFAULT_ROLLING_RB = PROJECT_ROOT / "data" / "raw" / "rolling" / "daily" / "rb.parquet"

SPOT_SOURCE = "100ppi_sf_day"
PROJECT_BASIS_SOURCE = "100ppi_sf_day+rolling_real_returns_close_raw"
TARGET_START = pd.Timestamp("2015-01-05")
OLD_END = pd.Timestamp("2023-12-29")
ROLLING_START = pd.Timestamp("2024-01-01")
UNIT_CROSSCHECK_TOL = 2.0

EXCHANGE_HEADERS = {
    "上海期货交易所": "SHFE",
    "郑州商品交易所": "CZCE",
    "大连商品交易所": "DCE",
    "广州期货交易所": "GFEX",
    "上海国际能源交易中心": "INE",
}

BLOCK_KEYWORDS = (
    "验证码",
    "访问过于频繁",
    "禁止访问",
    "captcha",
    "access denied",
    "waf",
    "人机验证",
    "安全验证",
)

# Exact 100ppi Chinese label -> canonical universe symbol.  The first block is
# the mapping used by the audited 2015-2023 source; the second block adds all
# Phase 3 expansion symbols that can appear on 100ppi (plus safe aliases).
CN_TO_SYMBOL: dict[str, str] = {
    # ferrous
    "螺纹钢": "rb",
    "热轧卷板": "hc",
    "热卷": "hc",
    "玻璃": "FG",
    "纯碱": "SA",
    "锰硅": "SM",
    "硅铁": "SF",
    "铁矿石": "i",
    "焦煤": "jm",
    "焦炭": "j",
    # energy_chem
    "PTA": "TA",
    "精对苯二甲酸": "TA",
    "甲醇": "MA",
    "甲醇MA": "MA",
    "尿素": "UR",
    "涤纶短纤": "PF",
    "短纤": "PF",
    "聚氯乙烯": "v",
    "PVC": "v",
    "聚乙烯": "l",
    "塑料": "l",
    "LLDPE": "l",
    "聚丙烯": "pp",
    "PP": "pp",
    "乙二醇": "eg",
    "苯乙烯": "eb",
    "燃料油": "fu",
    "石油沥青": "bu",
    "沥青": "bu",
    "纸浆": "sp",
    "低硫燃料油": "lu",
    "丁二烯橡胶": "br",
    "合成橡胶": "br",
    "顺丁橡胶": "br",
    "天然橡胶": "ru",
    "橡胶": "ru",
    "液化石油气": "pg",
    "LPG": "pg",
    "原油": "sc",
    # oilseeds
    "豆粕": "m",
    "菜籽粕": "RM",
    "菜粕": "RM",
    "花生": "PK",
    "豆油": "y",
    "棕榈油": "p",
    "菜籽油": "OI",
    "菜籽油OI": "OI",
    "菜油": "OI",
    # grains_agri
    "玉米": "c",
    "玉米淀粉": "cs",
    "淀粉": "cs",
    "鸡蛋": "jd",
    "苹果": "AP",
    "生猪": "lh",
    # softs
    "白糖": "SR",
    "棉花": "CF",
    # nonferrous & new_energy
    "工业硅": "si",
    "碳酸锂": "lc",
    "氧化铝": "ao",
    "铜": "cu",
    "沪铜": "cu",
    "电解铜": "cu",
    "铝": "al",
    "沪铝": "al",
    "锌": "zn",
    "沪锌": "zn",
    "镍": "ni",
    "沪镍": "ni",
    # precious
    "黄金": "au",
    "沪金": "au",
    "白银": "ag",
    "沪银": "ag",
    # Phase 3 expansion symbols observed on 100ppi
    "不锈钢": "ss",
    "铅": "pb",
    "沪铅": "pb",
    "锡": "sn",
    "沪锡": "sn",
    "豆一": "a",
    "黄大豆1号": "a",
    "豆二": "b",
    "黄大豆2号": "b",
    "PX": "PX",
    "对二甲苯": "PX",
    "烧碱": "SH",
    "瓶片": "PR",
    "瓶级聚酯切片": "PR",
    "丙烯": "PL",
    "纯苯": "bz",
    "多晶硅": "ps",
    "红枣": "CJ",
    "灰枣": "CJ",
    "20号胶": "nr",
}

NEW_SYMBOLS = frozenset(
    {"ss", "SH", "PX", "PR", "PL", "bz", "nr", "a", "b", "CJ", "pb", "sn", "ps"}
)

# Unit conversion factors to align 100ppi spot_price with domestic futures price.
# Verified from the page header (单位:元/吨), the printed footnote and the
# printed 现期差 = converted_spot - futures cross-check on every row.
SPOT_UNIT_FACTOR: dict[str, tuple[float, str, str, str]] = {
    "FG": (80.0, "元/平方米", "元/吨", "玻璃现货为元/平方米"),
    "jd": (500.0, "元/公斤", "元/500千克", "鸡蛋现货为元/公斤，鸡蛋期货为元/500千克"),
    "lh": (1000.0, "元/公斤", "元/吨", "生猪现货为元/公斤"),
    "au": (1.0, "元/克", "元/克", "黄金为元/克"),
    "ag": (1.0, "元/千克", "元/千克", "白银为元/千克"),
    # SH spot is 32% liquid caustic soda; futures are 100% pure dry-ton
    # (折百价): 100 / 32 = 3.125.
    "SH": (100.0 / 32.0, "32%液碱", "100%纯烧碱干吨折百价", "烧碱现货是32%液碱，期货为100%纯烧碱（干吨，折百价）"),
}

STANDARD_UNIT_NOTE_RE = re.compile(
    r"黄金为元/克，白银为元/千克，玻璃现货为元/平方米，"
    r"鸡蛋现货为元/公斤，鸡蛋期货为元/500千克，其余元/吨"
)
SH_UNIT_NOTE_RE = re.compile(
    r"烧碱现货价格是[:：]32%液碱，烧碱期货价格是[:：]"
    r"100%纯烧碱（干吨，折百价）"
)


def _parse_float(text: str) -> float:
    cleaned = str(text).strip().replace(",", "")
    if not cleaned or cleaned in {"-", "--", "暂无", "N/A"}:
        return float("nan")
    try:
        value = float(cleaned)
        return value if math.isfinite(value) else float("nan")
    except ValueError:
        return float("nan")


def _extract_first_number(text: str) -> float:
    match = re.search(r"-?\d+(?:\.\d+)?", str(text).replace(",", ""))
    if not match:
        return float("nan")
    try:
        value = float(match.group(0))
        return value if math.isfinite(value) else float("nan")
    except ValueError:
        return float("nan")


def _format_contract(raw_code: str, symbol: str, exchange: str) -> str:
    text = str(raw_code).strip()
    if not text:
        return ""
    match = re.search(r"(\d{3,4})$", text)
    if not match:
        return text
    digits = match.group(1)
    if exchange == "CZCE":
        return f"{symbol}{digits[-3:]}"
    return f"{symbol}{digits}"


def _finalize_leg(
    symbol: str,
    exchange: str,
    raw_code: str,
    raw_price: float,
    spot_price: float,
) -> tuple[str | None, float, float, float]:
    contract = _format_contract(raw_code, symbol, exchange)
    expected_len = 3 if exchange == "CZCE" else 4
    digits_match = re.search(r"(\d+)$", contract)
    digits = digits_match.group(1) if digits_match else ""
    valid = (
        bool(contract)
        and contract == f"{symbol}{digits}"
        and len(digits) == expected_len
        and digits[-2:].isdigit()
        and 1 <= int(digits[-2:]) <= 12
        and math.isfinite(raw_price)
        and raw_price > 0
        and math.isfinite(spot_price)
        and spot_price > 0
    )
    if not valid:
        return None, float("nan"), float("nan"), float("nan")
    basis = raw_price - spot_price
    rate = raw_price / spot_price - 1.0
    return contract, float(raw_price), float(basis), float(rate)


def parse_basis_html(
    content: bytes | str,
    expected_date: pd.Timestamp | dt.date | str,
    universe: dict[str, Any],
    research_set: set[str],
) -> dict[str, Any]:
    """Parse one dated 100ppi daily basis page without any filling."""
    day = pd.Timestamp(expected_date).normalize()
    day_str = day.strftime("%Y-%m-%d")
    empty_result: dict[str, Any] = {
        "status": "parse_error",
        "error": "",
        "page_date": "",
        "page_publish_time": "",
        "page_unit_header": "",
        "total_commodity_rows": 0,
        "rows": [],
        "unmapped_names": [],
        "exchange_mismatches": [],
        "unit_mismatches": [],
        "invalid_spot_rows": [],
        "unverified_unit_rows": [],
        "unit_note_standard": False,
        "unit_note_sh": False,
    }

    if isinstance(content, bytes):
        try:
            html_text = content.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            return {**empty_result, "error": f"utf8_decode_error:{exc}"}
    else:
        html_text = str(content)

    lowered = html_text.lower()
    for keyword in BLOCK_KEYWORDS:
        if keyword in html_text or keyword in lowered:
            return {
                **empty_result,
                "status": "blocked",
                "error": f"anti_bot_keyword:{keyword}",
            }

    soup = BeautifulSoup(html_text, "lxml")
    tables = soup.find_all("table")
    if len(tables) < 2:
        return {
            **empty_result,
            "error": f"expected>=2_tables_got_{len(tables)}",
        }

    header_text = tables[0].get_text(" ", strip=True)
    header_match = re.search(
        r"(\d{4})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})",
        header_text,
    )
    if not header_match:
        return {
            **empty_result,
            "status": "date_mismatch",
            "error": "missing_page_date_or_publish_time",
        }
    page_date = dt.date(
        int(header_match.group(1)),
        int(header_match.group(2)),
        int(header_match.group(3)),
    ).isoformat()
    page_publish_time = (
        f"{page_date} {int(header_match.group(4)):02d}:{header_match.group(5)}"
    )
    unit_match = re.search(r"单位\s*[:：]\s*([^\s<]+)", header_text)
    page_unit_header = unit_match.group(1) if unit_match else ""

    base = {
        **empty_result,
        "page_date": page_date,
        "page_publish_time": page_publish_time,
        "page_unit_header": page_unit_header,
    }
    if page_date != day_str:
        return {
            **base,
            "status": "date_mismatch",
            "error": f"expected_{day_str}_got_{page_date}",
        }
    publish_ts = pd.Timestamp(page_publish_time)
    if (
        publish_ts.normalize() != day
        or publish_ts > day + pd.Timedelta(hours=18)
    ):
        return {
            **base,
            "status": "timestamp_invalid",
            "error": f"publish_time_out_of_lock:{page_publish_time}",
        }
    if page_unit_header != "元/吨":
        return {
            **base,
            "status": "unit_header_invalid",
            "error": f"unexpected_unit_header:{page_unit_header or 'empty'}",
        }

    full_text = soup.get_text("\n", strip=True)
    compact_text = re.sub(r"\s+", "", full_text)
    unit_note_standard = bool(STANDARD_UNIT_NOTE_RE.search(compact_text))
    unit_note_sh = bool(SH_UNIT_NOTE_RE.search(compact_text))
    base["unit_note_standard"] = unit_note_standard
    base["unit_note_sh"] = unit_note_sh
    if not unit_note_standard:
        return {
            **base,
            "status": "unit_note_missing",
            "error": "missing_standard_unit_footnote",
        }

    main_table = tables[1]
    table_text = main_table.get_text(" ", strip=True)
    if "商品" not in table_text or "现货" not in table_text:
        return {
            **base,
            "status": "parse_error",
            "error": "missing_main_table_header",
        }
    if "暂无数据" in table_text:
        return {**base, "status": "no_data"}

    wanted_labels = research_set | set(NEW_SYMBOLS)
    parsed_rows: list[dict[str, Any]] = []
    unmapped_names: list[str] = []
    exchange_mismatches: list[dict[str, Any]] = []
    unit_mismatches: list[dict[str, Any]] = []
    invalid_spot_rows: list[dict[str, Any]] = []
    unverified_unit_rows: list[dict[str, Any]] = []
    current_exchange = ""
    total_commodity_rows = 0

    for tr in main_table.find_all("tr"):
        if tr.find_parent("table") != main_table:
            continue
        tds = tr.find_all(["th", "td"], recursive=False)
        vals = [td.get_text(" ", strip=True) for td in tds]
        if not vals:
            continue
        if len(vals) == 1:
            if vals[0] in EXCHANGE_HEADERS:
                current_exchange = EXCHANGE_HEADERS[vals[0]]
            continue
        first = vals[0].strip()
        if first in {"商品", "价格", ""}:
            continue
        if len(vals) < 7:
            continue
        total_commodity_rows += 1
        raw_name = first
        sym = CN_TO_SYMBOL.get(raw_name)
        if sym is None:
            cn_only = "".join(re.findall(r"[\u4e00-\u9fa5A-Za-z]+", raw_name))
            sym = CN_TO_SYMBOL.get(cn_only)
        if sym is None or sym not in wanted_labels:
            unmapped_names.append(f"{current_exchange}:{raw_name}")
            continue
        if sym not in universe:
            unmapped_names.append(f"{current_exchange}:{raw_name}")
            continue
        canonical_sym = normalize_symbol_code(sym, universe)
        if canonical_sym not in research_set:
            unmapped_names.append(f"{current_exchange}:{raw_name}")
            continue
        spec = universe[canonical_sym]
        if current_exchange != spec.exchange:
            exchange_mismatches.append(
                {
                    "trade_date": day_str,
                    "raw_name": raw_name,
                    "symbol": canonical_sym,
                    "page_exchange": current_exchange,
                    "expected_exchange": spec.exchange,
                }
            )
            continue
        raw_spot = _parse_float(vals[1])
        if not math.isfinite(raw_spot) or raw_spot <= 0:
            invalid_spot_rows.append(
                {"trade_date": day_str, "symbol": canonical_sym, "raw_spot": vals[1]}
            )
            continue
        near_code_raw = vals[2].strip()
        near_price = _parse_float(vals[3])
        printed_diff1 = _extract_first_number(vals[4]) if len(vals) > 4 else float("nan")
        dom_code_raw = vals[5].strip()
        dom_price = _parse_float(vals[6])
        printed_diff2 = _extract_first_number(vals[7]) if len(vals) > 7 else float("nan")

        factor, raw_unit, fut_unit, factor_note = SPOT_UNIT_FACTOR.get(
            canonical_sym, (1.0, "元/吨", "元/吨", "其余元/吨")
        )
        if canonical_sym == "SH" and not unit_note_sh:
            unit_mismatches.append(
                {
                    "trade_date": day_str,
                    "symbol": canonical_sym,
                    "raw_name": raw_name,
                    "reason": "missing_sh_dry_basis_footnote",
                    "raw_spot": raw_spot,
                    "factor": factor,
                }
            )
            continue
        spot_price = raw_spot * factor

        checked_units = 0
        row_mismatch = False
        for leg, price, printed in (
            ("near", near_price, printed_diff1),
            ("dom", dom_price, printed_diff2),
        ):
            if math.isfinite(price) and price > 0 and math.isfinite(printed):
                checked_units += 1
                calc = spot_price - price
                residual = abs(calc - printed)
                if residual > UNIT_CROSSCHECK_TOL:
                    row_mismatch = True
                    unit_mismatches.append(
                        {
                            "trade_date": day_str,
                            "symbol": canonical_sym,
                            "raw_name": raw_name,
                            "reason": f"{leg}_printed_diff_mismatch",
                            "raw_spot": raw_spot,
                            "factor": factor,
                            "spot_price": spot_price,
                            f"{leg}_price": price,
                            f"calc_diff_{leg}": calc,
                            f"printed_diff_{leg}": printed,
                            "residual": residual,
                        }
                    )
        if row_mismatch:
            continue
        if checked_units == 0:
            unverified_unit_rows.append(
                {
                    "trade_date": day_str,
                    "symbol": canonical_sym,
                    "raw_name": raw_name,
                    "reason": "no_valid_printed_diff_to_crosscheck",
                }
            )

        near_contract, near_price_v, near_basis, near_rate = _finalize_leg(
            canonical_sym, spec.exchange, near_code_raw, near_price, spot_price
        )
        dom_contract, dom_price_v, dom_basis, dom_rate = _finalize_leg(
            canonical_sym, spec.exchange, dom_code_raw, dom_price, spot_price
        )
        parsed_rows.append(
            {
                "trade_date": day,
                "symbol": canonical_sym,
                "raw_symbol": raw_name,
                "spot_price": float(spot_price),
                "near_contract": near_contract,
                "near_price": float(near_price_v),
                "dom_contract": dom_contract,
                "dom_price": float(dom_price_v),
                "near_basis": float(near_basis),
                "dom_basis": float(dom_basis),
                "near_basis_rate": float(near_rate),
                "dom_basis_rate": float(dom_rate),
                "available_at": day + pd.Timedelta(hours=18),
                "source": SPOT_SOURCE,
            }
        )

    return {
        **base,
        "status": "ok" if parsed_rows else ("empty_table" if total_commodity_rows else "no_data"),
        "error": "",
        "total_commodity_rows": total_commodity_rows,
        "rows": parsed_rows,
        "unmapped_names": sorted(set(unmapped_names)),
        "exchange_mismatches": exchange_mismatches,
        "unit_mismatches": unit_mismatches,
        "invalid_spot_rows": invalid_spot_rows,
        "unverified_unit_rows": unverified_unit_rows,
    }


def _rows_to_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return empty_dataframe(SPOT_BASIS_SCHEMA)
    frame = pd.DataFrame.from_records(rows)
    return enforce_schema(frame, SPOT_BASIS_SCHEMA)


def load_calendars(
    old_calendar_path: Path = DEFAULT_OLD_CALENDAR,
    rolling_rb_path: Path = DEFAULT_ROLLING_RB,
    target_end: pd.Timestamp | None = None,
) -> tuple[pd.DatetimeIndex, pd.DatetimeIndex]:
    old_df = pd.read_parquet(old_calendar_path)
    old_col = old_df.columns[0]
    old_dates = pd.to_datetime(old_df[old_col], errors="coerce").dropna()
    old_dates = pd.DatetimeIndex(sorted(set(old_dates.dt.normalize())))
    rb_df = pd.read_parquet(rolling_rb_path)
    rb_dates = pd.to_datetime(rb_df["trade_date"], errors="coerce").dropna()
    rolling_dates = pd.DatetimeIndex(
        sorted(
            {
                d.normalize()
                for d in rb_dates
                if d.normalize() >= ROLLING_START
            }
        )
    )
    if target_end is not None:
        rolling_dates = rolling_dates[rolling_dates <= pd.Timestamp(target_end).normalize()]
    return old_dates, rolling_dates


def _missing_ranges(
    all_dates: list[pd.Timestamp],
    present_dates: set[pd.Timestamp],
) -> list[list[str]]:
    # Runs are contiguous on the trading-day sequence, not calendar days.
    runs: list[list[str]] = []
    i = 0
    while i < len(all_dates):
        if all_dates[i] in present_dates:
            i += 1
            continue
        j = i
        while j + 1 < len(all_dates) and all_dates[j + 1] not in present_dates:
            j += 1
        runs.append(
            [
                all_dates[i].strftime("%Y-%m-%d"),
                all_dates[j].strftime("%Y-%m-%d"),
            ]
        )
        i = j + 1
    return runs


def _validate_contract_series(
    frame: pd.DataFrame,
    universe: dict[str, Any],
) -> pd.Series:
    exchanges = frame["symbol"].map({s: spec.exchange for s, spec in universe.items()})
    expected_len = frame["symbol"].map(
        {s: 3 if spec.exchange == "CZCE" else 4 for s, spec in universe.items()}
    )
    text = frame["dominant_contract"].fillna("").astype(str).str.strip()
    parts = text.str.extract(r"^([A-Za-z]+)\.([A-Za-z]+)(\d+)$")
    prefix = parts[0].str.upper()
    sym_part = parts[1]
    digits = parts[2]
    month = pd.to_numeric(digits.str[-2:], errors="coerce")
    valid = (
        prefix.fillna("").eq(exchanges.fillna(""))
        & sym_part.fillna("").eq(frame["symbol"].astype(str))
        & digits.fillna("").str.len().eq(expected_len)
        & month.between(1, 12)
    )
    return valid.fillna(False)


def build_spot_basis(
    old_parquet: Path = DEFAULT_OLD_PARQUET,
    old_html_dir: Path = DEFAULT_OLD_HTML_DIR,
    cache_dir: Path = DEFAULT_CACHE_DIR,
    old_calendar: pd.DatetimeIndex | None = None,
    rolling_calendar: pd.DatetimeIndex | None = None,
    universe: dict[str, Any] | None = None,
    research_symbols: list[str] | None = None,
    target_end: pd.Timestamp | None = None,
    evidence_path: Path | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    started = time.monotonic()
    if universe is None:
        universe = load_universe()
    if research_symbols is None:
        research_symbols = get_research_symbols(universe)
    research_set = set(research_symbols)
    if old_calendar is None or rolling_calendar is None:
        loaded_old, loaded_rolling = load_calendars(target_end=target_end)
        if old_calendar is None:
            old_calendar = loaded_old
        if rolling_calendar is None:
            rolling_calendar = loaded_rolling
    old_cal_set = set(pd.DatetimeIndex(old_calendar))
    rolling_cal_set = set(pd.DatetimeIndex(rolling_calendar))
    if target_end is not None:
        target_end = pd.Timestamp(target_end).normalize()

    old_df = pd.read_parquet(old_parquet)
    missing_old_cols = [c for c in SPOT_BASIS_SCHEMA if c not in old_df.columns]
    if missing_old_cols:
        raise ValueError(f"Preserved history missing columns: {missing_old_cols}")
    old_df = old_df[list(SPOT_BASIS_SCHEMA)].copy()
    if old_df.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("Preserved history has duplicate primary keys")
    old_symbols = set(old_df["symbol"].astype(str).unique())
    if not old_symbols <= research_set:
        raise ValueError("Preserved history contains symbols outside research set")
    if not old_df.empty:
        if not old_df["available_at"].eq(
            old_df["trade_date"] + pd.Timedelta(hours=18)
        ).all():
            raise ValueError("Preserved history violates 18:00 availability lock")
        if not old_df["source"].eq(SPOT_SOURCE).all():
            raise ValueError("Preserved history has unexpected source")

    evidence_fh = None
    if evidence_path is not None:
        evidence_path = Path(evidence_path)
        evidence_path.parent.mkdir(parents=True, exist_ok=True)
        evidence_fh = evidence_path.open("w", encoding="utf-8")

    def _write_evidence(entry: dict[str, Any]) -> None:
        if evidence_fh is not None:
            evidence_fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    old_page_status: dict[str, int] = {}
    old_rejected: list[dict[str, Any]] = []
    old_unmapped: dict[str, int] = {}
    old_exchange_mismatch: list[dict[str, Any]] = []
    old_unit_mismatches: list[dict[str, Any]] = []
    old_invalid_spots: list[dict[str, Any]] = []
    old_unverified_units: list[dict[str, Any]] = []
    old_publish_times: dict[str, int] = {}
    old_unit_headers: dict[str, int] = {}
    new_old_rows: list[dict[str, Any]] = []
    old_files_seen = 0
    old_files_parsed = 0
    old_standard_note_pages = 0
    old_sh_note_pages = 0

    if old_html_dir.is_dir():
        old_files = sorted(old_html_dir.rglob("day-*.html.gz"))
    else:
        old_files = []
    for path in old_files:
        old_files_seen += 1
        match = re.match(r"^day-(\d{4}-\d{2}-\d{2})\.html\.gz$", path.name)
        if not match:
            old_rejected.append(
                {"file": str(path), "phase": "old_html", "status": "bad_filename"}
            )
            continue
        day = pd.Timestamp(match.group(1))
        if old_cal_set and day not in old_cal_set:
            old_rejected.append(
                {
                    "file": path.name,
                    "phase": "old_html",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": "date_not_in_old_calendar",
                    "error": "",
                }
            )
            continue
        try:
            content_bytes = gzip.decompress(path.read_bytes())
        except OSError as exc:
            old_rejected.append(
                {
                    "file": path.name,
                    "phase": "old_html",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": "gzip_error",
                    "error": repr(exc),
                }
            )
            continue
        parsed = parse_basis_html(content_bytes, day, universe, research_set)
        old_files_parsed += 1
        old_page_status[parsed["status"]] = old_page_status.get(parsed["status"], 0) + 1
        if parsed.get("page_publish_time"):
            t_part = parsed["page_publish_time"].split(" ")[-1]
            old_publish_times[t_part] = old_publish_times.get(t_part, 0) + 1
        if parsed.get("page_unit_header"):
            h = parsed["page_unit_header"]
            old_unit_headers[h] = old_unit_headers.get(h, 0) + 1
        if parsed.get("unit_note_standard"):
            old_standard_note_pages += 1
        if parsed.get("unit_note_sh"):
            old_sh_note_pages += 1
        for name in parsed.get("unmapped_names", []):
            old_unmapped[name] = old_unmapped.get(name, 0) + 1
        old_exchange_mismatch.extend(
            [
                item
                for item in parsed.get("exchange_mismatches", [])
                if item.get("symbol") not in old_symbols
            ]
        )
        old_invalid_spots.extend(
            [
                item
                for item in parsed.get("invalid_spot_rows", [])
                if item.get("symbol") not in old_symbols
            ]
        )
        old_unverified_units.extend(
            [
                item
                for item in parsed.get("unverified_unit_rows", [])
                if item.get("symbol") not in old_symbols
            ]
        )
        kept_rows = [
            row for row in parsed.get("rows", []) if row["symbol"] not in old_symbols
        ]
        kept_symbols = {row["symbol"] for row in kept_rows}
        old_unit_mismatches.extend(
            [
                item
                for item in parsed.get("unit_mismatches", [])
                if item.get("symbol") not in old_symbols
            ]
        )
        new_old_rows.extend(kept_rows)
        _write_evidence(
            {
                "phase": "old_html",
                "file": path.as_posix(),
                "trade_date": day.strftime("%Y-%m-%d"),
                "page_date": parsed.get("page_date", ""),
                "publish_time": parsed.get("page_publish_time", ""),
                "unit_header": parsed.get("page_unit_header", ""),
                "unit_note_standard": bool(parsed.get("unit_note_standard")),
                "unit_note_sh": bool(parsed.get("unit_note_sh")),
                "status": parsed["status"],
                "error": parsed.get("error", ""),
                "sha256": hashlib.sha256(content_bytes).hexdigest(),
                "bytes": len(content_bytes),
                "total_commodity_rows": parsed.get("total_commodity_rows", 0),
                "parsed_rows": len(parsed.get("rows", [])),
                "kept_rows": len(kept_rows),
                "kept_symbols": sorted(kept_symbols),
                "unit_mismatches": len(parsed.get("unit_mismatches", [])),
                "unmapped_names": parsed.get("unmapped_names", []),
            }
        )
        if parsed["status"] != "ok":
            old_rejected.append(
                {
                    "file": path.name,
                    "phase": "old_html",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": parsed["status"],
                    "error": parsed.get("error", ""),
                }
            )

    cache_files_seen = 0
    cache_rejected: list[dict[str, Any]] = []
    cache_ignored_filenames: list[str] = []
    cache_unmapped: dict[str, int] = {}
    cache_exchange_mismatch: list[dict[str, Any]] = []
    cache_unit_mismatches: list[dict[str, Any]] = []
    cache_invalid_spots: list[dict[str, Any]] = []
    cache_unverified_units: list[dict[str, Any]] = []
    cache_publish_times: dict[str, int] = {}
    cache_unit_headers: dict[str, int] = {}
    cache_rows: list[dict[str, Any]] = []
    cache_page_status: dict[str, int] = {}
    cache_accepted_dates: set[pd.Timestamp] = set()
    cache_standard_note_pages = 0
    cache_sh_note_pages = 0
    cache_files_found = 0

    if cache_dir.is_dir():
        cache_entries = sorted(cache_dir.iterdir(), key=lambda p: p.name)
    else:
        cache_entries = []
    for path in cache_entries:
        if not path.is_file() or path.suffix != ".html":
            continue
        match = re.match(r"^(\d{8})\.html$", path.name)
        if not match:
            cache_ignored_filenames.append(path.name)
            continue
        cache_files_seen += 1
        try:
            day = pd.Timestamp(dt.datetime.strptime(match.group(1), "%Y%m%d").date())
        except ValueError:
            cache_rejected.append(
                {
                    "file": path.name,
                    "phase": "cache",
                    "status": "bad_date_filename",
                    "error": "",
                }
            )
            continue
        if day in old_cal_set or day <= OLD_END:
            cache_rejected.append(
                {
                    "file": path.name,
                    "phase": "cache",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": "overlaps_preserved_history",
                    "error": "",
                }
            )
            continue
        if rolling_cal_set and day not in rolling_cal_set:
            cache_rejected.append(
                {
                    "file": path.name,
                    "phase": "cache",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": "date_not_in_rolling_calendar",
                    "error": "",
                }
            )
            continue
        if target_end is not None and day > target_end:
            cache_rejected.append(
                {
                    "file": path.name,
                    "phase": "cache",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": "after_target_end",
                    "error": "",
                }
            )
            continue
        try:
            content_bytes = path.read_bytes()
        except OSError as exc:
            cache_rejected.append(
                {
                    "file": path.name,
                    "phase": "cache",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": "read_error",
                    "error": repr(exc),
                }
            )
            continue
        cache_files_found += 1
        parsed = parse_basis_html(content_bytes, day, universe, research_set)
        cache_page_status[parsed["status"]] = (
            cache_page_status.get(parsed["status"], 0) + 1
        )
        if parsed.get("page_publish_time"):
            t_part = parsed["page_publish_time"].split(" ")[-1]
            cache_publish_times[t_part] = cache_publish_times.get(t_part, 0) + 1
        if parsed.get("page_unit_header"):
            h = parsed["page_unit_header"]
            cache_unit_headers[h] = cache_unit_headers.get(h, 0) + 1
        if parsed.get("unit_note_standard"):
            cache_standard_note_pages += 1
        if parsed.get("unit_note_sh"):
            cache_sh_note_pages += 1
        for name in parsed.get("unmapped_names", []):
            cache_unmapped[name] = cache_unmapped.get(name, 0) + 1
        cache_exchange_mismatch.extend(parsed.get("exchange_mismatches", []))
        cache_invalid_spots.extend(parsed.get("invalid_spot_rows", []))
        cache_unverified_units.extend(parsed.get("unverified_unit_rows", []))
        cache_unit_mismatches.extend(parsed.get("unit_mismatches", []))
        kept_rows = [
            row
            for row in parsed.get("rows", [])
            if row["symbol"] in research_set and row["trade_date"] <= day
        ]
        cache_rows.extend(kept_rows)
        if kept_rows:
            cache_accepted_dates.add(day)
        _write_evidence(
            {
                "phase": "cache",
                "file": path.as_posix(),
                "trade_date": day.strftime("%Y-%m-%d"),
                "page_date": parsed.get("page_date", ""),
                "publish_time": parsed.get("page_publish_time", ""),
                "unit_header": parsed.get("page_unit_header", ""),
                "unit_note_standard": bool(parsed.get("unit_note_standard")),
                "unit_note_sh": bool(parsed.get("unit_note_sh")),
                "status": parsed["status"],
                "error": parsed.get("error", ""),
                "sha256": hashlib.sha256(content_bytes).hexdigest(),
                "bytes": len(content_bytes),
                "total_commodity_rows": parsed.get("total_commodity_rows", 0),
                "parsed_rows": len(parsed.get("rows", [])),
                "kept_rows": len(kept_rows),
                "kept_symbols": sorted({row["symbol"] for row in kept_rows}),
                "unit_mismatches": len(parsed.get("unit_mismatches", [])),
                "unmapped_names": parsed.get("unmapped_names", []),
            }
        )
        if parsed["status"] != "ok":
            cache_rejected.append(
                {
                    "file": path.name,
                    "phase": "cache",
                    "trade_date": day.strftime("%Y-%m-%d"),
                    "status": parsed["status"],
                    "error": parsed.get("error", ""),
                }
            )

    if evidence_fh is not None:
        evidence_fh.close()

    new_old_df = _rows_to_frame(new_old_rows)
    cache_df = _rows_to_frame(cache_rows)
    if new_old_df.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("Duplicate new-symbol history keys")
    if cache_df.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("Duplicate cached basis keys")
    new_old_keys = set(
        map(tuple, new_old_df[SPOT_BASIS_PK].itertuples(index=False, name=None))
    )
    old_keys = set(map(tuple, old_df[SPOT_BASIS_PK].itertuples(index=False, name=None)))
    if new_old_keys & old_keys:
        raise ValueError("New-symbol history overlaps preserved history")
    cache_keys = set(map(tuple, cache_df[SPOT_BASIS_PK].itertuples(index=False, name=None)))
    if cache_keys & (old_keys | new_old_keys):
        raise ValueError("Cached rows overlap preserved or old history")

    combined = pd.concat([old_df, new_old_df, cache_df], ignore_index=True)
    combined = combined.drop_duplicates(subset=SPOT_BASIS_PK, keep="first")
    combined = combined.sort_values(
        by=SPOT_BASIS_PK, kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    combined = enforce_schema(combined, SPOT_BASIS_SCHEMA)

    # Guarantee every preserved historical row is unchanged.
    if not old_df.empty:
        old_sorted = old_df.sort_values(
            by=SPOT_BASIS_PK, kind="mergesort", na_position="last"
        ).reset_index(drop=True)
        preserved = combined[combined["trade_date"].le(OLD_END)].copy()
        preserved = preserved[
            preserved["symbol"].isin(old_symbols)
        ].reset_index(drop=True)
        if len(preserved) != len(old_sorted):
            raise ValueError("Preserved history row count changed")
        try:
            pd.testing.assert_frame_equal(
                preserved,
                old_sorted,
                check_dtype=True,
                check_exact=True,
                check_names=True,
            )
        except AssertionError as exc:
            raise ValueError(f"Preserved history rows changed: {exc}") from exc

    if not combined.empty:
        if not combined["available_at"].eq(
            combined["trade_date"] + pd.Timedelta(hours=18)
        ).all():
            raise ValueError("Spot basis availability lock violated")
        if not combined["source"].eq(SPOT_SOURCE).all():
            raise ValueError("Spot basis source violated")
        if not combined["spot_price"].gt(0).all() or not np.isfinite(
            combined["spot_price"]
        ).all():
            raise ValueError("Invalid spot price")
        for leg in ("near", "dom"):
            contract = combined[f"{leg}_contract"]
            price = combined[f"{leg}_price"]
            has_price = price.notna()
            if contract.isna().ne(price.isna()).any():
                raise ValueError(f"Inconsistent {leg} contract/price nulls")
            if has_price.any():
                if not price[has_price].gt(0).all() or not np.isfinite(
                    price[has_price]
                ).all():
                    raise ValueError(f"Invalid {leg} price")
                if not np.allclose(
                    price[has_price] - combined.loc[has_price, "spot_price"],
                    combined.loc[has_price, f"{leg}_basis"],
                ):
                    raise ValueError(f"Inconsistent {leg} basis")
                if not np.allclose(
                    price[has_price] / combined.loc[has_price, "spot_price"] - 1.0,
                    combined.loc[has_price, f"{leg}_basis_rate"],
                ):
                    raise ValueError(f"Inconsistent {leg} basis rate")

    def _symbol_summary(frame: pd.DataFrame) -> dict[str, Any]:
        if frame.empty:
            return {}
        grouped = frame.groupby("symbol")["trade_date"].agg(["count", "min", "max"])
        out: dict[str, Any] = {}
        for sym, rec in grouped.iterrows():
            out[str(sym)] = {
                "count": int(rec["count"]),
                "min": pd.Timestamp(rec["min"]).strftime("%Y-%m-%d"),
                "max": pd.Timestamp(rec["max"]).strftime("%Y-%m-%d"),
            }
        return out

    cache_missing_ranges = _missing_ranges(
        [d for d in sorted(rolling_cal_set) if target_end is None or d <= target_end],
        cache_accepted_dates,
    )
    audit: dict[str, Any] = {
        "source": SPOT_SOURCE,
        "rows": int(len(combined)),
        "unique_symbols": int(combined["symbol"].nunique()) if not combined.empty else 0,
        "unique_dates": int(combined["trade_date"].nunique()) if not combined.empty else 0,
        "min_trade_date": (
            combined["trade_date"].min().strftime("%Y-%m-%d")
            if not combined.empty
            else None
        ),
        "max_trade_date": (
            combined["trade_date"].max().strftime("%Y-%m-%d")
            if not combined.empty
            else None
        ),
        "preserved_history": {
            "rows": int(len(old_df)),
            "symbols": len(old_symbols),
            "symbol_list": sorted(old_symbols),
            "unchanged": True,
            "min": (
                old_df["trade_date"].min().strftime("%Y-%m-%d")
                if not old_df.empty
                else None
            ),
            "max": (
                old_df["trade_date"].max().strftime("%Y-%m-%d")
                if not old_df.empty
                else None
            ),
            "invalid_leg_counts": {
                leg: int(old_df[f"{leg}_contract"].isna().sum())
                for leg in ("near", "dom")
            },
        },
        "new_symbol_history": {
            "rows": int(len(new_old_df)),
            "by_symbol": _symbol_summary(new_old_df),
        },
        "cache": {
            "files_seen": cache_files_seen,
            "files_parsed": cache_files_found,
            "rows": int(len(cache_df)),
            "dates_with_rows": len(cache_accepted_dates),
            "by_symbol": _symbol_summary(cache_df),
            "page_status_counts": dict(sorted(cache_page_status.items())),
            "rejected_files": cache_rejected,
            "ignored_filenames": cache_ignored_filenames,
            "missing_date_ranges": cache_missing_ranges,
        },
        "old_html_reparse": {
            "files_seen": old_files_seen,
            "files_parsed": old_files_parsed,
            "page_status_counts": dict(sorted(old_page_status.items())),
            "standard_unit_note_pages": old_standard_note_pages,
            "sh_unit_note_pages": old_sh_note_pages,
            "rejected_pages": old_rejected,
            "unmapped_names": dict(
                sorted(old_unmapped.items(), key=lambda kv: (-kv[1], kv[0]))
            ),
            "exchange_mismatches": old_exchange_mismatch[:100],
            "exchange_mismatch_count": len(old_exchange_mismatch),
            "invalid_spot_rows": old_invalid_spots[:100],
            "invalid_spot_count": len(old_invalid_spots),
            "unverified_unit_rows": old_unverified_units[:100],
            "unverified_unit_count": len(old_unverified_units),
            "unit_mismatches": old_unit_mismatches[:100],
            "unit_mismatch_count": len(old_unit_mismatches),
        },
        "unit_validation": {
            "page_unit_headers_old": old_unit_headers,
            "page_unit_headers_cache": cache_unit_headers,
            "standard_note_pages_old": old_standard_note_pages,
            "standard_note_pages_cache": cache_standard_note_pages,
            "sh_note_pages_old": old_sh_note_pages,
            "sh_note_pages_cache": cache_sh_note_pages,
            "crosscheck_tolerance": UNIT_CROSSCHECK_TOL,
            "factors": {
                sym: {
                    "factor": factor,
                    "raw_spot_unit": raw_unit,
                    "futures_unit": fut_unit,
                    "basis": note,
                }
                for sym, (factor, raw_unit, fut_unit, note) in SPOT_UNIT_FACTOR.items()
            },
            "new_symbol_units": {
                sym: {
                    "factor": SPOT_UNIT_FACTOR.get(
                        sym, (1.0, "元/吨", "元/吨", "其余元/吨")
                    )[0],
                    "raw_spot_unit": SPOT_UNIT_FACTOR.get(
                        sym, (1.0, "元/吨", "元/吨", "其余元/吨")
                    )[1],
                    "futures_unit": SPOT_UNIT_FACTOR.get(
                        sym, (1.0, "元/吨", "元/吨", "其余元/吨")
                    )[2],
                    "history_rows": int(
                        len(new_old_df[new_old_df["symbol"] == sym])
                    ),
                    "cache_rows": int(len(cache_df[cache_df["symbol"] == sym])),
                    "observed_rows": int(
                        len(combined[combined["symbol"] == sym])
                        - len(old_df[old_df["symbol"] == sym])
                    ),
                    "unit_mismatches": len(
                        [
                            m
                            for m in (old_unit_mismatches + cache_unit_mismatches)
                            if m.get("symbol") == sym
                        ]
                    ),
                }
                for sym in sorted(NEW_SYMBOLS)
            },
            "cache_unit_mismatches": cache_unit_mismatches[:100],
            "cache_unit_mismatch_count": len(cache_unit_mismatches),
            "cache_exchange_mismatches": cache_exchange_mismatch[:100],
            "cache_exchange_mismatch_count": len(cache_exchange_mismatch),
            "cache_invalid_spot_rows": cache_invalid_spots[:100],
            "cache_invalid_spot_count": len(cache_invalid_spots),
            "cache_unverified_unit_rows": cache_unverified_units[:100],
            "cache_unverified_unit_count": len(cache_unverified_units),
            "cache_unmapped_names": dict(
                sorted(cache_unmapped.items(), key=lambda kv: (-kv[1], kv[0]))
            ),
        },
        "timestamp_evidence": {
            "available_at_rule": "trade_date + 18:00 Asia/Shanghai wall clock",
            "old_observed_publish_times": old_publish_times,
            "cache_observed_publish_times": cache_publish_times,
            "evidence_file": (
                str(evidence_path.as_posix()) if evidence_path is not None else None
            ),
        },
        "elapsed_sec": round(time.monotonic() - started, 2),
    }
    return combined, audit


def build_project_basis(
    spot_df: pd.DataFrame,
    real_returns: pd.DataFrame,
    universe: dict[str, Any] | None = None,
    research_symbols: list[str] | None = None,
    target_end: pd.Timestamp | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    if universe is None:
        universe = load_universe()
    if research_symbols is None:
        research_symbols = get_research_symbols(universe)
    research_set = set(research_symbols)
    spot = enforce_schema(spot_df, SPOT_BASIS_SCHEMA).copy()
    spot["trade_date"] = pd.to_datetime(spot["trade_date"]).dt.normalize()
    if target_end is None:
        target_end = pd.to_datetime(real_returns["trade_date"]).max().normalize()
    else:
        target_end = pd.Timestamp(target_end).normalize()
    spot_before = len(spot)
    spot = spot[
        spot["trade_date"].le(target_end)
        & spot["symbol"].isin(research_set)
        & spot["trade_date"].ge(TARGET_START)
    ].copy()
    dropped_outside_target = spot_before - len(spot)
    if spot.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("Spot basis has duplicate keys")

    rr = real_returns.copy()
    rr["trade_date"] = pd.to_datetime(rr["trade_date"]).dt.normalize()
    if rr.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("real_returns has duplicate keys")
    rr = rr[rr["symbol"].isin(research_set) & rr["trade_date"].le(target_end)].copy()
    rr["dominant_contract"] = rr["dominant_contract"].astype("string")
    rr["close_raw"] = pd.to_numeric(rr["close_raw"], errors="coerce")
    rr["_valid_contract"] = _validate_contract_series(rr, universe)
    rr["_valid_close"] = np.isfinite(rr["close_raw"]) & rr["close_raw"].gt(0)
    rr["_return_status"] = (
        rr["return_status"].astype("string")
        if "return_status" in rr.columns
        else pd.Series(pd.NA, index=rr.index, dtype="string")
    )

    merged = spot.merge(
        rr[
            [
                "trade_date",
                "symbol",
                "dominant_contract",
                "close_raw",
                "_valid_contract",
                "_valid_close",
                "_return_status",
            ]
        ],
        on=SPOT_BASIS_PK,
        how="left",
        suffixes=("", "_rr"),
        indicator=True,
    )
    in_rr = merged["_merge"].eq("both")
    valid_contract = merged["_valid_contract"].fillna(False).astype(bool)
    valid_close = merged["_valid_close"].fillna(False).astype(bool)
    accepted = in_rr & valid_contract & valid_close

    reason = pd.Series("", index=merged.index, dtype="object")
    reason.loc[~in_rr] = "missing_real_returns"
    no_rr_reason = []
    for idx in merged.index[in_rr & ~accepted]:
        flags = []
        if not bool(valid_contract.loc[idx]):
            flags.append("invalid_dominant_contract")
        if not bool(valid_close.loc[idx]):
            flags.append("invalid_close_raw")
        no_rr_reason.append((idx, "+".join(flags)))
    for idx, text in no_rr_reason:
        reason.loc[idx] = text

    accepted_rows = merged.loc[accepted].copy()
    out = pd.DataFrame(
        {
            "trade_date": accepted_rows["trade_date"].reset_index(drop=True),
            "symbol": accepted_rows["symbol"].reset_index(drop=True),
            "raw_symbol": accepted_rows["raw_symbol"].reset_index(drop=True),
            "spot_price": accepted_rows["spot_price"].reset_index(drop=True),
            "near_contract": pd.Series(
                [pd.NA] * len(accepted_rows), dtype="string"
            ),
            "near_price": np.full(len(accepted_rows), np.nan, dtype="float64"),
            "dom_contract": accepted_rows["dominant_contract"]
            .reset_index(drop=True)
            .astype("string"),
            "dom_price": accepted_rows["close_raw"]
            .reset_index(drop=True)
            .astype("float64"),
            "near_basis": np.full(len(accepted_rows), np.nan, dtype="float64"),
            "dom_basis": (
                accepted_rows["close_raw"].to_numpy(dtype="float64")
                - accepted_rows["spot_price"].to_numpy(dtype="float64")
            ),
            "near_basis_rate": np.full(
                len(accepted_rows), np.nan, dtype="float64"
            ),
            "dom_basis_rate": (
                accepted_rows["close_raw"].to_numpy(dtype="float64")
                / accepted_rows["spot_price"].to_numpy(dtype="float64")
                - 1.0
            ),
            "available_at": (
                accepted_rows["trade_date"].reset_index(drop=True)
                + pd.Timedelta(hours=18)
            ),
            "source": pd.Series(
                [PROJECT_BASIS_SOURCE] * len(accepted_rows), dtype="string"
            ),
        }
    )
    out = enforce_schema(out, SPOT_BASIS_SCHEMA)
    out = out.sort_values(
        by=SPOT_BASIS_PK, kind="mergesort", na_position="last"
    ).reset_index(drop=True)

    if not out.empty:
        if out.duplicated(subset=SPOT_BASIS_PK).any():
            raise ValueError("Project basis has duplicate keys")
        if not out["available_at"].eq(
            out["trade_date"] + pd.Timedelta(hours=18)
        ).all():
            raise ValueError("Project basis availability lock violated")
        if not out["dom_price"].gt(0).all() or not np.isfinite(
            out["dom_price"]
        ).all():
            raise ValueError("Invalid project dominant price")
        if not out["spot_price"].gt(0).all() or not np.isfinite(
            out["spot_price"]
        ).all():
            raise ValueError("Invalid project spot price")
        if not np.allclose(
            out["dom_price"] - out["spot_price"], out["dom_basis"]
        ):
            raise ValueError("Inconsistent project dom basis")
        if not np.allclose(
            out["dom_price"] / out["spot_price"] - 1.0, out["dom_basis_rate"]
        ):
            raise ValueError("Inconsistent project dom basis rate")
        if not out["near_contract"].isna().all() or out["near_price"].notna().any():
            raise ValueError("Project basis near leg must remain missing")
        if not out["source"].eq(PROJECT_BASIS_SOURCE).all():
            raise ValueError("Project basis source violated")
        # Same spot observations as spot_basis (on the accepted keys).
        check = out[["trade_date", "symbol", "spot_price", "raw_symbol"]].merge(
            spot[["trade_date", "symbol", "spot_price", "raw_symbol"]],
            on=SPOT_BASIS_PK,
            suffixes=("", "_spot"),
            validate="one_to_one",
        )
        if len(check) != len(out) or not np.allclose(
            check["spot_price"], check["spot_price_spot"]
        ) or not check["raw_symbol"].eq(check["raw_symbol_spot"]).all():
            raise ValueError("Project basis spot price differs from spot basis")

    excluded = merged.loc[~accepted].copy()
    excluded["_reason"] = reason.loc[~accepted].to_numpy()
    excluded_by_reason = (
        excluded["_reason"].value_counts().sort_index().to_dict()
        if not excluded.empty
        else {}
    )
    excluded_by_symbol_reason: dict[str, dict[str, int]] = {}
    for sym, grp in excluded.groupby("symbol"):
        counts = grp["_reason"].value_counts().sort_index().to_dict()
        excluded_by_symbol_reason[str(sym)] = {
            str(k): int(v) for k, v in counts.items()
        }
    excluded_samples = [
        {
            "trade_date": pd.Timestamp(row["trade_date"]).strftime("%Y-%m-%d"),
            "symbol": str(row["symbol"]),
            "reason": str(row["_reason"]),
        }
        for _, row in excluded.sort_values(["trade_date", "symbol"])
        .head(100)
        .iterrows()
    ]
    excluded_by_symbol: dict[str, Any] = {}
    if not excluded.empty:
        for sym, grp in excluded.groupby("symbol"):
            excluded_by_symbol[str(sym)] = {
                "count": int(len(grp)),
                "min": pd.Timestamp(grp["trade_date"].min()).strftime("%Y-%m-%d"),
                "max": pd.Timestamp(grp["trade_date"].max()).strftime("%Y-%m-%d"),
            }
    accepted_status = (
        accepted_rows["_return_status"]
        .fillna("<missing>")
        .value_counts()
        .sort_index()
        .to_dict()
        if not accepted_rows.empty
        else {}
    )
    audit: dict[str, Any] = {
        "source": PROJECT_BASIS_SOURCE,
        "rows": int(len(out)),
        "unique_symbols": int(out["symbol"].nunique()) if not out.empty else 0,
        "unique_dates": int(out["trade_date"].nunique()) if not out.empty else 0,
        "min_trade_date": (
            out["trade_date"].min().strftime("%Y-%m-%d") if not out.empty else None
        ),
        "max_trade_date": (
            out["trade_date"].max().strftime("%Y-%m-%d") if not out.empty else None
        ),
        "target_end": target_end.strftime("%Y-%m-%d"),
        "spot_rows_considered": int(len(spot)),
        "spot_rows_dropped_outside_target": int(dropped_outside_target),
        "contract_field": "real_returns.dominant_contract (exact instrument id)",
        "price_field": "real_returns.close_raw (unadjusted dominant close)",
        "near_fields": "missing (project series carries only the local dominant leg)",
        "time_lock": "available_at = trade_date 18:00 Asia/Shanghai",
        "accepted_return_status": {
            str(k): int(v) for k, v in accepted_status.items()
        },
        "excluded_rows": int(len(excluded)),
        "excluded_by_reason": {str(k): int(v) for k, v in excluded_by_reason.items()},
        "excluded_by_symbol": excluded_by_symbol,
        "excluded_by_symbol_reason": excluded_by_symbol_reason,
        "excluded_samples": excluded_samples,
    }
    return out, audit


def build_all(
    out_dir: Path = DEFAULT_OUT_DIR,
    old_parquet: Path = DEFAULT_OLD_PARQUET,
    old_html_dir: Path = DEFAULT_OLD_HTML_DIR,
    cache_dir: Path = DEFAULT_CACHE_DIR,
    real_returns_path: Path = DEFAULT_REAL_RETURNS,
    old_calendar_path: Path = DEFAULT_OLD_CALENDAR,
    rolling_rb_path: Path = DEFAULT_ROLLING_RB,
) -> dict[str, Any]:
    started = time.monotonic()
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    universe = load_universe()
    research_symbols = get_research_symbols(universe)
    research_set = set(research_symbols)
    real_returns = pd.read_parquet(real_returns_path)
    real_returns["trade_date"] = pd.to_datetime(real_returns["trade_date"]).dt.normalize()
    target_end = real_returns["trade_date"].max().normalize()
    old_calendar, rolling_calendar = load_calendars(
        old_calendar_path=old_calendar_path,
        rolling_rb_path=rolling_rb_path,
        target_end=target_end,
    )
    all_dates = list(old_calendar) + list(rolling_calendar)
    all_dates = sorted({d for d in all_dates if TARGET_START <= d <= target_end})
    if not all_dates:
        raise ValueError("Empty target trading calendar")
    for required in (TARGET_START, target_end):
        if required not in set(all_dates):
            raise ValueError(f"Target boundary {required.date()} not in calendar")
    if set(pd.DatetimeIndex(real_returns["trade_date"].unique())) != set(all_dates):
        # real_returns is the market symbol/date availability contract; require
        # every target calendar day to be present in it.
        missing = sorted(set(all_dates) - set(real_returns["trade_date"].unique()))
        extra = sorted(set(real_returns["trade_date"].unique()) - set(all_dates))
        raise ValueError(
            f"Calendar mismatch with real_returns: missing={missing[:3]} "
            f"extra={extra[:3]}"
        )

    evidence_path = out_dir / "page_evidence.jsonl"
    spot, spot_audit = build_spot_basis(
        old_parquet=old_parquet,
        old_html_dir=old_html_dir,
        cache_dir=cache_dir,
        old_calendar=old_calendar,
        rolling_calendar=rolling_calendar,
        universe=universe,
        research_symbols=research_symbols,
        target_end=target_end,
        evidence_path=evidence_path,
    )
    project, project_audit = build_project_basis(
        spot,
        real_returns,
        universe=universe,
        research_symbols=research_symbols,
        target_end=target_end,
    )
    spot_path = out_dir / "spot_basis.parquet"
    project_path = out_dir / "project_basis.parquet"
    write_parquet_atomic(spot, spot_path, SPOT_BASIS_SCHEMA)
    write_parquet_atomic(project, project_path, SPOT_BASIS_SCHEMA)

    spot_present_by_symbol = {
        sym: set(pd.DatetimeIndex(grp["trade_date"]).normalize())
        for sym, grp in spot.groupby("symbol")
    }
    project_present_by_symbol = {
        sym: set(pd.DatetimeIndex(grp["trade_date"]).normalize())
        for sym, grp in project.groupby("symbol")
    }
    spot_coverage: list[dict[str, Any]] = []
    project_coverage: list[dict[str, Any]] = []
    for sym in sorted(research_symbols):
        spec = universe[sym]
        sp_dates = spot_present_by_symbol.get(sym, set())
        pr_dates = project_present_by_symbol.get(sym, set())
        spot_coverage.append(
            {
                "symbol": sym,
                "exchange": spec.exchange,
                "rows": int(
                    len(spot[spot["symbol"] == sym]) if not spot.empty else 0
                ),
                "min": (
                    spot.loc[spot["symbol"] == sym, "trade_date"].min().strftime(
                        "%Y-%m-%d"
                    )
                    if not spot.empty and (spot["symbol"] == sym).any()
                    else None
                ),
                "max": (
                    spot.loc[spot["symbol"] == sym, "trade_date"].max().strftime(
                        "%Y-%m-%d"
                    )
                    if not spot.empty and (spot["symbol"] == sym).any()
                    else None
                ),
                "missing_days": len(all_dates) - len(sp_dates),
                "missing_ranges": _missing_ranges(all_dates, sp_dates),
            }
        )
        project_coverage.append(
            {
                "symbol": sym,
                "exchange": spec.exchange,
                "rows": int(
                    len(project[project["symbol"] == sym])
                    if not project.empty
                    else 0
                ),
                "min": (
                    project.loc[
                        project["symbol"] == sym, "trade_date"
                    ].min().strftime("%Y-%m-%d")
                    if not project.empty and (project["symbol"] == sym).any()
                    else None
                ),
                "max": (
                    project.loc[
                        project["symbol"] == sym, "trade_date"
                    ].max().strftime("%Y-%m-%d")
                    if not project.empty and (project["symbol"] == sym).any()
                    else None
                ),
                "missing_days": len(all_dates) - len(pr_dates),
                "missing_ranges": _missing_ranges(all_dates, pr_dates),
                "project_excluded": project_audit["excluded_by_symbol"].get(
                    sym, {"count": 0}
                )["count"],
            }
        )

    grid_pairs = len(all_dates) * len(research_symbols)
    spot_covered_pairs = int(len(spot))
    project_covered_pairs = int(len(project))
    audit: dict[str, Any] = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "target": {
            "start": TARGET_START.strftime("%Y-%m-%d"),
            "end": target_end.strftime("%Y-%m-%d"),
            "calendar_days": len(all_dates),
            "research_symbols": len(research_symbols),
            "grid_pairs": grid_pairs,
        },
        "outputs": {
            "spot_basis": spot_path.as_posix(),
            "project_basis": project_path.as_posix(),
            "page_evidence": evidence_path.as_posix(),
        },
        "spot_basis": spot_audit,
        "project_basis": project_audit,
        "coverage": {
            "spot": {
                "covered_pairs": spot_covered_pairs,
                "missing_pairs": grid_pairs - spot_covered_pairs,
                "covered_symbols": sorted(
                    set(spot["symbol"]) if not spot.empty else set()
                ),
                "uncovered_symbols": sorted(
                    research_set - set(spot["symbol"] if not spot.empty else [])
                ),
                "by_symbol": spot_coverage,
            },
            "project": {
                "covered_pairs": project_covered_pairs,
                "missing_pairs": grid_pairs - project_covered_pairs,
                "covered_symbols": sorted(
                    set(project["symbol"]) if not project.empty else set()
                ),
                "uncovered_symbols": sorted(
                    research_set
                    - set(project["symbol"] if not project.empty else [])
                ),
                "by_symbol": project_coverage,
            },
        },
        "elapsed_sec": round(time.monotonic() - started, 2),
    }
    audit_path = out_dir / "basis_audit.json"
    audit_path.write_text(
        json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    audit["outputs"]["audit"] = audit_path.as_posix()
    return audit


def _print_summary(audit: dict[str, Any]) -> None:
    spot_audit = audit["spot_basis"]
    project_audit = audit["project_basis"]
    coverage = audit["coverage"]
    summary = {
        "target": audit["target"],
        "outputs": audit["outputs"],
        "spot_basis": {
            "rows": spot_audit["rows"],
            "symbols": spot_audit["unique_symbols"],
            "dates": spot_audit["unique_dates"],
            "min": spot_audit["min_trade_date"],
            "max": spot_audit["max_trade_date"],
            "preserved_history_rows": spot_audit["preserved_history"]["rows"],
            "preserved_history_symbols": spot_audit["preserved_history"]["symbols"],
            "preserved_history_unchanged": spot_audit["preserved_history"][
                "unchanged"
            ],
            "new_symbol_history_rows": spot_audit["new_symbol_history"]["rows"],
            "cache_rows": spot_audit["cache"]["rows"],
            "cache_files_seen": spot_audit["cache"]["files_seen"],
            "cache_page_status": spot_audit["cache"]["page_status_counts"],
            "cache_rejected_files": len(spot_audit["cache"]["rejected_files"]),
            "cache_missing_date_ranges": spot_audit["cache"][
                "missing_date_ranges"
            ],
            "unit_mismatch_count": (
                spot_audit["unit_validation"]["cache_unit_mismatch_count"]
                + spot_audit["old_html_reparse"]["unit_mismatch_count"]
            ),
            "sh_note_pages": (
                spot_audit["unit_validation"]["sh_note_pages_old"],
                spot_audit["unit_validation"]["sh_note_pages_cache"],
            ),
        },
        "project_basis": {
            "rows": project_audit["rows"],
            "symbols": project_audit["unique_symbols"],
            "dates": project_audit["unique_dates"],
            "min": project_audit["min_trade_date"],
            "max": project_audit["max_trade_date"],
            "source": project_audit["source"],
            "excluded_rows": project_audit["excluded_rows"],
            "excluded_by_reason": project_audit["excluded_by_reason"],
            "accepted_return_status": project_audit[
                "accepted_return_status"
            ],
        },
        "coverage": {
            "spot_covered_pairs": coverage["spot"]["covered_pairs"],
            "spot_missing_pairs": coverage["spot"]["missing_pairs"],
            "spot_uncovered_symbols": coverage["spot"]["uncovered_symbols"],
            "project_covered_pairs": coverage["project"]["covered_pairs"],
            "project_missing_pairs": coverage["project"]["missing_pairs"],
            "project_uncovered_symbols": coverage["project"][
                "uncovered_symbols"
            ],
        },
        "elapsed_sec": audit["elapsed_sec"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build rolling spot_basis and project_basis candidates."
    )
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--old-parquet", type=Path, default=DEFAULT_OLD_PARQUET)
    parser.add_argument("--old-html-dir", type=Path, default=DEFAULT_OLD_HTML_DIR)
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    parser.add_argument("--real-returns", type=Path, default=DEFAULT_REAL_RETURNS)
    parser.add_argument("--old-calendar", type=Path, default=DEFAULT_OLD_CALENDAR)
    parser.add_argument("--rolling-rb", type=Path, default=DEFAULT_ROLLING_RB)
    args = parser.parse_args(argv)
    audit = build_all(
        out_dir=args.out_dir,
        old_parquet=args.old_parquet,
        old_html_dir=args.old_html_dir,
        cache_dir=args.cache_dir,
        real_returns_path=args.real_returns,
        old_calendar_path=args.old_calendar,
        rolling_rb_path=args.rolling_rb,
    )
    _print_summary(audit)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
