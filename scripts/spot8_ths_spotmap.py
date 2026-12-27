#!/usr/bin/env python3
"""Collect THS Futures spot-map JSON history (suffix ``ths_spotmap``).

Outputs live under ``data/raw/rolling/spot8/ths_spotmap/``:

* ``cache/basis_configs.json`` and ``cache/city_{symbol}_{index_id}.json``
* ``references.csv`` -- every valid API date/value row, always with empty
  ``published_at`` and reason ``api_date_only_no_row_timestamp``
* ``candidate_series.csv`` -- clean deduplicated candidate series with an
  explicit ``in_2024_2026_calendar`` flag
* ``overlap_audit.json`` -- per-symbol comparison against
  ``data/raw/rolling/spot8/verified/accepted_rows.csv``
* ``audit.json`` -- per-symbol counts, date ranges and validation checks
* ``approved_project_basis.parquet`` / ``approved_audit.json`` -- written only
  when the explicit opt-in ``--build-approved-basis`` flag is passed

Time-lock discipline
--------------------
The public unauthenticated 同花顺期货通 spot-map API returns daily
``date`` + ``value`` observations without per-row ``HH:MM:SS`` timestamps.
This collector therefore *never* invents a publication time, never writes
``quotes.csv`` and never auto-publishes into the rolling basis tables.  All
rows stay in ``references.csv`` / ``candidate_series.csv`` for manual review.

Default mode is strictly offline and only reads local cache JSON files.  The
explicit ``--fetch`` mode serial downloads ``basis_configs`` and each
configured ``get_city_spot`` response (serial, ``trust_env=False``, delay
default 0.5s), stops immediately on non-200, non-zero API code or captcha, and
writes cache files atomically.

All evidence paths emitted are project-relative POSIX paths under
``data/raw/rolling/spot8/ths_spotmap/cache/``.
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
import sys
import time
import urllib.parse
import uuid
from collections import Counter
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd
import requests

SUFFIX = "ths_spotmap"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    SPOT_BASIS_PK,
    SPOT_BASIS_SCHEMA,
    empty_dataframe,
    enforce_schema,
    write_parquet_atomic,
)

RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8"
OUT_DIR = RAW_ROOT / SUFFIX
CACHE_DIR = OUT_DIR / "cache"
ACCEPTED_ROWS = RAW_ROOT / "verified" / "accepted_rows.csv"
REAL_RETURNS = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
REFERENCES_PATH = OUT_DIR / "references.csv"
CANDIDATE_SERIES_PATH = OUT_DIR / "candidate_series.csv"
OVERLAP_AUDIT_PATH = OUT_DIR / "overlap_audit.json"
AUDIT_PATH = OUT_DIR / "audit.json"
APPROVED_BASIS_FILENAME = "approved_project_basis.parquet"
APPROVED_AUDIT_FILENAME = "approved_audit.json"
APPROVED_BASIS_PATH = OUT_DIR / APPROVED_BASIS_FILENAME
APPROVED_AUDIT_PATH = OUT_DIR / APPROVED_AUDIT_FILENAME

_DEFAULT_PROJECT_ROOT = PROJECT_ROOT
_DEFAULT_OUT_DIR = OUT_DIR
_DEFAULT_CACHE_DIR = CACHE_DIR
_DEFAULT_ACCEPTED_ROWS = ACCEPTED_ROWS
_DEFAULT_REAL_RETURNS = REAL_RETURNS
_DEFAULT_REFERENCES_PATH = REFERENCES_PATH
_DEFAULT_CANDIDATE_SERIES_PATH = CANDIDATE_SERIES_PATH
_DEFAULT_OVERLAP_AUDIT_PATH = OVERLAP_AUDIT_PATH
_DEFAULT_AUDIT_PATH = AUDIT_PATH

OUT_REL_PREFIX = f"data/raw/rolling/spot8/{SUFFIX}/"
OWN_EVIDENCE_PREFIX = OUT_REL_PREFIX + "cache/"
REASON_DATE_ONLY = "api_date_only_no_row_timestamp"
WINDOW_START_DEFAULT = dt.date(2024, 1, 1)
WINDOW_END_DEFAULT = dt.date(2026, 12, 25)
DEFAULT_FETCH_DELAY = 0.5
DEFAULT_TIMEOUT = 30.0
EXACT_MATCH_TOLERANCE = Decimal("0.01")
DEFAULT_APPROVE_SYMBOLS = "b,PK,ao,nr"
TARGET_START = pd.Timestamp("2015-01-05")
AVAILABILITY_LOCK = pd.Timedelta(hours=18)

SOURCE = "同花顺期货通_现货地图"
TAX = "未注明（来源未明示）"
UNIT = "CNY/t"
API_BASE_URL = "https://fupage.10jqka.com.cn/futgwapi/api/market/spot_map/v1/"
BASIS_CONFIGS_URL = API_BASE_URL + "basis_configs"

SYMBOLS = ("PK", "b", "ao", "nr", "lu")
SYMBOL_ORDER = {symbol: index for index, symbol in enumerate(SYMBOLS)}

BENCHMARKS: dict[str, dict[str, str]] = {
    "PK": {
        "symbol": "PK",
        "measure_id": "7384673859250685456",
        "index_id": "3279122",
        "location": "临沂",
        "grade": "花生米（含油≥45%）",
        "unit": UNIT,
        "tax": TAX,
        "source": SOURCE,
    },
    "b": {
        "symbol": "b",
        "measure_id": "7384649885326247661",
        "index_id": "2842186",
        "location": "日照港",
        "grade": "进口大豆港口分销价",
        "unit": UNIT,
        "tax": TAX,
        "source": SOURCE,
    },
    "ao": {
        "symbol": "ao",
        "measure_id": "7384682981908022804",
        "index_id": "4227274",
        "location": "山西",
        "grade": "氧化铝",
        "unit": UNIT,
        "tax": TAX,
        "source": SOURCE,
    },
    "nr": {
        "symbol": "nr",
        "measure_id": "7034890098336334123",
        "index_id": "2837066",
        "location": "泰国",
        "grade": "20#标胶",
        "unit": UNIT,
        "tax": TAX,
        "source": SOURCE,
    },
    "lu": {
        "symbol": "lu",
        "measure_id": "7034701752720949530",
        "index_id": "6854047",
        "location": "舟山",
        "grade": "0.5%低硫燃料油",
        "unit": UNIT,
        "tax": TAX,
        "source": SOURCE,
    },
}
SYMBOL_CONFIGS = [BENCHMARKS[symbol] for symbol in SYMBOLS]

CANDIDATE_FIELDS = [
    "symbol",
    "trade_date",
    "spot_price",
    "unit",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "evidence",
    "in_2024_2026_calendar",
]
REFERENCE_FIELDS = [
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
]

CHINA_TZ = dt.timezone(dt.timedelta(hours=8))
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)
HEADERS = {"User-Agent": USER_AGENT, "Accept-Language": "zh-CN,zh;q=0.9"}
BLOCK_KEYWORDS = (
    "验证码",
    "人机验证",
    "安全验证",
    "访问过于频繁",
    "访问受限",
    "异常访问",
    "请完成验证",
    "禁止访问",
    "captcha",
    "access denied",
    "antispider",
    "challenge",
)
API_CODE_KEYS = ("status_code", "code", "errcode", "error_code", "errno")

DATE_KEY_PRIORITY = (
    "trade_date",
    "tradedate",
    "date",
    "date_str",
    "spot_date",
    "price_date",
    "日期",
    "时间",
    "time",
    "day",
    "dt",
    "x",
)
VALUE_KEY_PRIORITY = (
    "spot_price",
    "spotprice",
    "price",
    "value",
    "close",
    "val",
    "spot",
    "num",
    "avg_price",
    "avg",
    "average",
    "价格",
    "数值",
    "y",
)
DATE_KEY_BAD_TOKENS = ("update", "created", "modified", "publish", "更新")
VALUE_KEY_BAD_TOKENS = ("change", "pct", "percent", "rate", "涨跌", "幅度")


# ---------------------------------------------------------------------------
# Path / file helpers
# ---------------------------------------------------------------------------
def _same_path(left: Path, right: Path) -> bool:
    try:
        return left.resolve() == right.resolve()
    except OSError:
        return left == right


def _as_path(value: Path | str, base: Path) -> Path:
    path = Path(value)
    if not path.is_absolute():
        path = base / path
    return path


def rel_project(path: Path | str, root: Path | str | None = None) -> str:
    """Project-relative POSIX path for evidence and metadata fields."""
    base = Path(root) if root is not None else Path(PROJECT_ROOT)
    target = Path(path)
    try:
        return target.resolve().relative_to(base.resolve()).as_posix()
    except (ValueError, OSError):
        return target.as_posix()


def is_evidence_under_cache(value: str | None) -> bool:
    if not value or "\\" in value or value.startswith("/"):
        return False
    if re.match(r"^[A-Za-z]:", value):
        return False
    if not value.startswith(OWN_EVIDENCE_PREFIX):
        return False
    parts = value.split("/")
    return all(part not in ("", ".", "..") for part in parts)


def atomic_write_text(path: Path | str, text: str) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(
        f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    try:
        with tmp.open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def atomic_write_json(path: Path | str, payload: Any) -> None:
    atomic_write_text(
        path,
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
    )


def write_csv(path: Path | str, rows: list[dict[str, Any]], fields: list[str]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(
        f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    try:
        with tmp.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=fields,
                extrasaction="ignore",
                lineterminator="\n",
            )
            writer.writeheader()
            for row in rows:
                writer.writerow({key: row.get(key, "") for key in fields})
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def resolve_paths(
    *,
    root: Path | str | None = None,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
    accepted_path: Path | str | None = None,
    real_returns: Path | str | None = None,
    references_path: Path | str | None = None,
    candidate_series_path: Path | str | None = None,
    overlap_audit_path: Path | str | None = None,
    audit_path: Path | str | None = None,
) -> dict[str, Path]:
    if root is not None:
        root_p = Path(root)
    elif not _same_path(Path(PROJECT_ROOT), _DEFAULT_PROJECT_ROOT):
        root_p = Path(PROJECT_ROOT)
    else:
        root_p = Path(_DEFAULT_PROJECT_ROOT)

    root_changed = not _same_path(root_p, _DEFAULT_PROJECT_ROOT)
    if out_dir is not None:
        out_p = _as_path(out_dir, root_p)
    elif not _same_path(Path(OUT_DIR), _DEFAULT_OUT_DIR):
        out_p = Path(OUT_DIR)
    elif root_changed:
        out_p = root_p / "data" / "raw" / "rolling" / "spot8" / SUFFIX
    else:
        out_p = Path(_DEFAULT_OUT_DIR)

    if cache_dir is not None:
        cache_p = _as_path(cache_dir, root_p)
    elif not _same_path(Path(CACHE_DIR), _DEFAULT_CACHE_DIR):
        cache_p = Path(CACHE_DIR)
    elif not _same_path(out_p, _DEFAULT_OUT_DIR):
        cache_p = out_p / "cache"
    else:
        cache_p = Path(_DEFAULT_CACHE_DIR)

    if accepted_path is not None:
        accepted_p = _as_path(accepted_path, root_p)
    elif not _same_path(Path(ACCEPTED_ROWS), _DEFAULT_ACCEPTED_ROWS):
        accepted_p = Path(ACCEPTED_ROWS)
    elif root_changed:
        accepted_p = (
            root_p / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
        )
    else:
        accepted_p = Path(_DEFAULT_ACCEPTED_ROWS)

    if real_returns is not None:
        returns_p = _as_path(real_returns, root_p)
    elif not _same_path(Path(REAL_RETURNS), _DEFAULT_REAL_RETURNS):
        returns_p = Path(REAL_RETURNS)
    elif root_changed:
        returns_p = root_p / "data" / "processed" / "rolling" / "real_returns.parquet"
    else:
        returns_p = Path(_DEFAULT_REAL_RETURNS)

    def _resolve_output(
        explicit: Path | str | None,
        global_value: Path,
        default_global: Path,
        filename: str,
    ) -> Path:
        if explicit is not None:
            return _as_path(explicit, root_p)
        if not _same_path(Path(global_value), default_global):
            return Path(global_value)
        return out_p / filename

    references_p = _resolve_output(
        references_path,
        REFERENCES_PATH,
        _DEFAULT_REFERENCES_PATH,
        "references.csv",
    )
    candidate_p = _resolve_output(
        candidate_series_path,
        CANDIDATE_SERIES_PATH,
        _DEFAULT_CANDIDATE_SERIES_PATH,
        "candidate_series.csv",
    )
    overlap_p = _resolve_output(
        overlap_audit_path,
        OVERLAP_AUDIT_PATH,
        _DEFAULT_OVERLAP_AUDIT_PATH,
        "overlap_audit.json",
    )
    audit_p = _resolve_output(
        audit_path,
        AUDIT_PATH,
        _DEFAULT_AUDIT_PATH,
        "audit.json",
    )
    return {
        "root": root_p,
        "out": out_p,
        "cache": cache_p,
        "basis_configs": cache_p / "basis_configs.json",
        "accepted_rows": accepted_p,
        "real_returns": returns_p,
        "references": references_p,
        "candidate_series": candidate_p,
        "overlap_audit": overlap_p,
        "audit": audit_p,
        "quotes_csv": out_p / "quotes.csv",
    }


def city_cache_filename(symbol: str) -> str:
    config = BENCHMARKS[symbol]
    return f"city_{symbol}_{config['index_id']}.json"


def city_spot_url(symbol: str) -> str:
    config = BENCHMARKS[symbol]
    query = urllib.parse.urlencode(
        {
            "measure_id": config["measure_id"],
            "index_id": config["index_id"],
        }
    )
    return f"{API_BASE_URL}get_city_spot?{query}"


# ---------------------------------------------------------------------------
# Generic parsing helpers
# ---------------------------------------------------------------------------
def fmt_price(value: float) -> str:
    if abs(value - round(value)) < 1e-9:
        return str(int(round(value)))
    return f"{value:.6f}".rstrip("0").rstrip(".")


def parse_price(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        price = float(value)
    elif isinstance(value, str):
        text = value.strip().replace(",", "").replace("，", "")
        if not text:
            return None
        try:
            price = float(text)
        except ValueError:
            match = re.search(r"[-+]?\d+(?:\.\d+)?", text)
            if not match:
                return None
            try:
                price = float(match.group(0))
            except ValueError:
                return None
    else:
        return None
    if not math.isfinite(price) or price <= 0:
        return None
    return price


def normalize_date(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if not math.isfinite(float(value)):
            return None
        if not float(value).is_integer():
            return None
        digits = str(int(value))
        if len(digits) == 8 and digits.startswith("20"):
            return _ymd_to_iso(digits[:4], digits[4:6], digits[6:8])
        if len(digits) in (10, 13):
            return _epoch_to_iso(int(digits), len(digits) == 13)
        return None
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if re.fullmatch(r"\d{8}", text) and text.startswith("20"):
        return _ymd_to_iso(text[:4], text[4:6], text[6:8])
    if re.fullmatch(r"\d{10}|\d{13}", text):
        return _epoch_to_iso(int(text), len(text) == 13)
    match = re.match(
        r"^(\d{4})[-/.年](\d{1,2})[-/.月](\d{1,2})日?(?:[T\s].*)?$",
        text,
    )
    if not match:
        return None
    return _ymd_to_iso(match.group(1), match.group(2), match.group(3))


def _ymd_to_iso(year: str, month: str, day: str) -> str | None:
    try:
        return dt.date(int(year), int(month), int(day)).isoformat()
    except ValueError:
        return None


def _epoch_to_iso(raw: int, milliseconds: bool) -> str | None:
    seconds = raw / 1000.0 if milliseconds else float(raw)
    try:
        stamp = dt.datetime.fromtimestamp(seconds, CHINA_TZ)
    except (OverflowError, OSError, ValueError):
        return None
    return stamp.date().isoformat()


def _normalize_key(key: Any) -> str:
    return str(key).strip().lower()


def _find_date_key(row: dict[str, Any]) -> str | None:
    keys = list(row.keys())
    lowered = {_normalize_key(key): key for key in keys}
    for candidate in DATE_KEY_PRIORITY:
        if candidate.lower() in lowered:
            return lowered[candidate.lower()]
    for key in keys:
        low = _normalize_key(key)
        if any(token in low for token in ("date", "日期", "time", "时间")):
            if not any(bad in low for bad in DATE_KEY_BAD_TOKENS):
                return key
    return None


def _find_value_key(row: dict[str, Any], date_key: str) -> str | None:
    keys = [key for key in row.keys() if key != date_key]
    lowered = {_normalize_key(key): key for key in keys}
    for candidate in VALUE_KEY_PRIORITY:
        if candidate.lower() in lowered:
            return lowered[candidate.lower()]
    for key in keys:
        low = _normalize_key(key)
        if any(
            token in low
            for token in ("price", "value", "close", "spot", "价格", "数值", "均价")
        ):
            if not any(bad in low for bad in VALUE_KEY_BAD_TOKENS):
                return key
    return None


def _unwrap_value(raw: Any) -> Any:
    if isinstance(raw, dict):
        lowered = {_normalize_key(key): key for key in raw.keys()}
        for candidate in VALUE_KEY_PRIORITY:
            if candidate.lower() in lowered:
                return raw[lowered[candidate.lower()]]
        return None
    return raw


def _extract_dict_row(row: Any) -> tuple[Any, Any] | None:
    if not isinstance(row, dict):
        return None
    date_key = _find_date_key(row)
    if date_key is None:
        return None
    value_key = _find_value_key(row, date_key)
    if value_key is None:
        return None
    return row.get(date_key), _unwrap_value(row.get(value_key))


def _iter_nodes(obj: Any) -> Iterable[Any]:
    yield obj
    if isinstance(obj, dict):
        for value in obj.values():
            yield from _iter_nodes(value)
    elif isinstance(obj, (list, tuple)):
        for value in obj:
            yield from _iter_nodes(value)


def _pair_score(pairs: list[tuple[Any, Any]]) -> tuple[int, int, int]:
    date_ok = sum(1 for raw_date, _ in pairs if normalize_date(raw_date) is not None)
    value_ok = sum(1 for _, raw_value in pairs if parse_price(raw_value) is not None)
    return date_ok, value_ok, len(pairs)


def extract_spot_rows(payload: Any) -> list[tuple[Any, Any]]:
    """Extract raw ``(date, value)`` pairs from a THS spot-map JSON payload.

    Supports the common response shapes: a list of row objects under any
    nested ``data`` key (e.g. ``{"date": "...", "value": 8200}``), pairs of
    parallel date/value arrays, a list of 2-element arrays, a date-keyed
    mapping, and a single row object.
    """
    candidates: list[list[tuple[Any, Any]]] = []

    for node in _iter_nodes(payload):
        if isinstance(node, (list, tuple)) and node:
            row_pairs: list[tuple[Any, Any]] = []
            pair_items: list[tuple[Any, Any]] = []
            has_dict = False
            for item in node:
                if isinstance(item, dict):
                    has_dict = True
                    extracted = _extract_dict_row(item)
                    if extracted is not None:
                        row_pairs.append(extracted)
                elif isinstance(item, (list, tuple)) and len(item) >= 2:
                    pair_items.append((item[0], item[1]))
            if has_dict and row_pairs:
                if any(normalize_date(raw_date) is not None for raw_date, _ in row_pairs):
                    candidates.append(row_pairs)
            elif pair_items:
                if any(normalize_date(raw_date) is not None for raw_date, _ in pair_items):
                    candidates.append(pair_items)
        elif isinstance(node, dict):
            date_list_key = None
            value_list_key = None
            for key, value in node.items():
                if not isinstance(value, (list, tuple)) or not value:
                    continue
                low = _normalize_key(key)
                if low == "x" or any(
                    token in low for token in ("date", "日期", "time", "时间")
                ):
                    if date_list_key is None:
                        date_list_key = key
                elif low == "y" or any(
                    token in low
                    for token in ("value", "price", "close", "spot", "价格", "数值")
                ):
                    if value_list_key is None:
                        value_list_key = key
            if date_list_key is not None and value_list_key is not None:
                dates = node[date_list_key]
                values = node[value_list_key]
                if isinstance(dates, (list, tuple)) and isinstance(values, (list, tuple)):
                    pairs = list(zip(dates, values))
                    if pairs and any(
                        normalize_date(raw_date) is not None for raw_date, _ in pairs
                    ):
                        candidates.append(pairs)

            date_keyed: list[tuple[Any, Any]] = []
            for key, value in node.items():
                if isinstance(value, (dict, list, tuple)):
                    continue
                if normalize_date(key) is not None:
                    date_keyed.append((key, value))
            if date_keyed:
                candidates.append(date_keyed)

            single_row = _extract_dict_row(node)
            if single_row is not None and normalize_date(single_row[0]) is not None:
                candidates.append([single_row])

    if not candidates:
        return []
    best = max(candidates, key=_pair_score)
    return list(best)


def response_text(resp: Any) -> str:
    text = getattr(resp, "text", None)
    if isinstance(text, str) and text:
        return text
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)) and content:
        raw = bytes(content)
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            return raw.decode("gb18030", errors="replace")
    return text if isinstance(text, str) else ""


def is_blocked_text(text: str | None) -> bool:
    if not text:
        return False
    haystack = text[:20000].lower()
    return any(keyword.lower() in haystack for keyword in BLOCK_KEYWORDS)


def extract_api_code(payload: Any) -> Any:
    if not isinstance(payload, dict):
        return None
    lowered = {_normalize_key(key): key for key in payload.keys()}
    for key in API_CODE_KEYS:
        if key.lower() in lowered:
            return payload[lowered[key.lower()]]
    return None


def api_code_is_zero(code: Any) -> bool:
    if code is None:
        return True
    if isinstance(code, bool):
        return code is True
    try:
        return int(code) == 0
    except (TypeError, ValueError):
        return str(code).strip().lower() in ("0", "ok", "success", "true")


def api_code_ok(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return True
    if not api_code_is_zero(extract_api_code(payload)):
        return False
    if payload.get("success") is False:
        return False
    return True


def parse_json_cache_text(text: str) -> tuple[Any | None, str]:
    stripped = (text or "").strip()
    if not stripped:
        return None, "empty_cache"
    try:
        payload = json.loads(text)
    except (TypeError, ValueError):
        if is_blocked_text(text):
            return None, "captcha_or_blocked"
        return None, "invalid_json"
    if isinstance(payload, dict) and not api_code_ok(payload):
        code = extract_api_code(payload)
        return None, f"api_code_{code}"
    return payload, ""


def inspect_cache_file(path: Path, root: Path) -> dict[str, Any]:
    info: dict[str, Any] = {
        "file": rel_project(path, root),
        "exists": path.exists(),
    }
    if not path.exists():
        info["error"] = "missing_cache"
        return info
    try:
        raw = path.read_bytes()
    except OSError as exc:
        info["error"] = f"read_error:{type(exc).__name__}"
        return info
    info["bytes"] = len(raw)
    info["sha256"] = hashlib.sha256(raw).hexdigest()
    text = raw.decode("utf-8-sig", errors="replace")
    try:
        payload = json.loads(text)
    except (TypeError, ValueError):
        info["valid_json"] = False
        info["error"] = (
            "captcha_or_blocked" if is_blocked_text(text) else "invalid_json"
        )
        return info
    info["valid_json"] = True
    code = extract_api_code(payload)
    info["api_code"] = code
    info["api_code_ok"] = api_code_ok(payload)
    if not info["api_code_ok"]:
        info["error"] = f"api_code_{code}"
    return info


# ---------------------------------------------------------------------------
# Calendar / accepted overlap helpers
# ---------------------------------------------------------------------------
def load_calendars(
    real_returns_path: Path | str,
    min_date: dt.date,
    max_date: dt.date,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "available": False,
        "source": "real_returns.parquet",
        "full_global": set(),
        "window_global": set(),
        "full_by_symbol": {},
        "window_by_symbol": {},
    }
    path = Path(real_returns_path)
    if not path.exists():
        return result
    try:
        frame = pd.read_parquet(path)
    except Exception:  # noqa: BLE001 - unreadable parquet handled as missing calendar
        return result
    if "trade_date" not in frame.columns:
        return result
    dates = pd.to_datetime(frame["trade_date"], errors="coerce")
    if "symbol" in frame.columns:
        symbols = frame["symbol"].astype(str).str.strip()
    else:
        symbols = pd.Series([""] * len(frame), index=frame.index)
    temp = pd.DataFrame({"symbol": symbols, "trade_date": dates}).dropna(
        subset=["trade_date"]
    )
    iso = temp["trade_date"].dt.strftime("%Y-%m-%d")
    temp["date_iso"] = iso
    start = min_date.isoformat()
    end = max_date.isoformat()
    all_dates = set(iso.dropna().astype(str))
    result["full_global"] = all_dates
    result["window_global"] = {day for day in all_dates if start <= day <= end}
    for symbol, group in temp.groupby("symbol"):
        if not symbol:
            continue
        symbol_dates = set(group["date_iso"].dropna().astype(str))
        result["full_by_symbol"][symbol] = symbol_dates
        result["window_by_symbol"][symbol] = {
            day for day in symbol_dates if start <= day <= end
        }
    result["available"] = bool(all_dates)
    return result


def calendar_for_symbol(
    calendars: dict[str, Any], symbol: str, *, window: bool
) -> tuple[set[str], str]:
    by_symbol_key = "window_by_symbol" if window else "full_by_symbol"
    global_key = "window_global" if window else "full_global"
    dates = calendars.get(by_symbol_key, {}).get(symbol)
    if dates:
        return set(dates), "symbol"
    return set(calendars.get(global_key, set())), "global_fallback"


def load_accepted_rows(path: Path | str) -> list[dict[str, str]]:
    source = Path(path)
    if not source.exists():
        return []
    try:
        with source.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames is None:
                return []
            return [dict(row) for row in reader]
    except (OSError, csv.Error, UnicodeDecodeError):
        return []


def normalize_accepted_rows(
    accepted_rows: list[dict[str, str]], symbol: str
) -> tuple[list[dict[str, Any]], int]:
    matched: list[dict[str, Any]] = []
    seen_dates: set[str] = set()
    raw_count = 0
    target_symbol = symbol.strip().lower()
    for row in accepted_rows:
        row_symbol = (row.get("symbol") or "").strip()
        if row_symbol.lower() != target_symbol:
            continue
        raw_count += 1
        trade_date = normalize_date(row.get("trade_date"))
        price = parse_price(row.get("spot_price"))
        if trade_date is None or price is None:
            continue
        if trade_date in seen_dates:
            continue
        seen_dates.add(trade_date)
        matched.append(
            {
                "symbol": symbol,
                "trade_date": trade_date,
                "spot_price": fmt_price(price),
                "published_at": row.get("published_at") or "",
                "evidence": row.get("evidence") or "",
                "source": row.get("source") or "",
                "url": row.get("url") or "",
            }
        )
    matched.sort(key=lambda item: item["trade_date"])
    return matched, raw_count


def _round_json(value: float | Decimal | None, places: int = 6) -> float | None:
    if value is None:
        return None
    rounded = round(float(value), places)
    if rounded == 0:
        return 0.0
    return rounded


def _median_decimal(values: list[Decimal]) -> Decimal | None:
    if not values:
        return None
    ordered = sorted(values)
    count = len(ordered)
    if count % 2:
        return ordered[count // 2]
    return (ordered[count // 2 - 1] + ordered[count // 2]) / Decimal(2)


def compute_overlap_audit(
    candidate_rows: list[dict[str, Any]],
    accepted_rows: list[dict[str, str]],
    calendars: dict[str, Any],
    min_date: dt.date,
    max_date: dt.date,
    paths: dict[str, Path],
) -> dict[str, Any]:
    root = paths["root"]
    start = min_date.isoformat()
    end = max_date.isoformat()
    symbols_out: dict[str, Any] = {}

    for symbol in SYMBOLS:
        candidates = [
            row for row in candidate_rows if row.get("symbol") == symbol
        ]
        accepted, accepted_raw_count = normalize_accepted_rows(accepted_rows, symbol)
        candidate_by_date = {
            row["trade_date"]: row for row in candidates if row.get("trade_date")
        }
        accepted_by_date = {row["trade_date"]: row for row in accepted}
        overlap_dates = sorted(set(candidate_by_date) & set(accepted_by_date))

        diffs: list[Decimal] = []
        abs_diffs: list[Decimal] = []
        pct_diffs: list[Decimal] = []
        abs_pct_diffs: list[Decimal] = []
        exact_match_count = 0
        comparisons: list[dict[str, Any]] = []
        for trade_date in overlap_dates:
            candidate_row = candidate_by_date[trade_date]
            accepted_row = accepted_by_date[trade_date]
            candidate_price = Decimal(str(candidate_row["spot_price"]))
            accepted_price = Decimal(str(accepted_row["spot_price"]))
            diff = candidate_price - accepted_price
            abs_diff = abs(diff)
            pct_diff = (diff / accepted_price) * Decimal(100)
            abs_pct_diff = abs(pct_diff)
            diffs.append(diff)
            abs_diffs.append(abs_diff)
            pct_diffs.append(pct_diff)
            abs_pct_diffs.append(abs_pct_diff)
            exact = abs_diff <= EXACT_MATCH_TOLERANCE
            if exact:
                exact_match_count += 1
            comparisons.append(
                {
                    "trade_date": trade_date,
                    "candidate_price": str(candidate_row["spot_price"]),
                    "accepted_price": str(accepted_row["spot_price"]),
                    "diff": fmt_price(float(diff)) if diff != 0 else "0",
                    "abs_diff": fmt_price(float(abs_diff)) if abs_diff != 0 else "0",
                    "pct_diff": _round_json(pct_diff),
                    "exact_match_within_0.01": exact,
                    "candidate_evidence": candidate_row.get("evidence", ""),
                    "accepted_evidence": accepted_row.get("evidence", ""),
                    "accepted_published_at": accepted_row.get("published_at", ""),
                }
            )

        same_sign = 0
        opposite_sign = 0
        zero_change = 0
        for previous, current in zip(comparisons, comparisons[1:]):
            candidate_delta = Decimal(current["candidate_price"]) - Decimal(
                previous["candidate_price"]
            )
            accepted_delta = Decimal(current["accepted_price"]) - Decimal(
                previous["accepted_price"]
            )
            candidate_sign = (candidate_delta > 0) - (candidate_delta < 0)
            accepted_sign = (accepted_delta > 0) - (accepted_delta < 0)
            if candidate_sign == 0 or accepted_sign == 0:
                zero_change += 1
            elif candidate_sign == accepted_sign:
                same_sign += 1
            else:
                opposite_sign += 1
        comparable = same_sign + opposite_sign
        direction_rate = (
            _round_json(Decimal(same_sign) / Decimal(comparable)) if comparable else None
        )

        candidate_dates_all = set(candidate_by_date)
        accepted_dates_all = set(accepted_by_date)
        candidate_window = {
            day for day in candidate_dates_all if start <= day <= end
        }
        accepted_window = {day for day in accepted_dates_all if start <= day <= end}
        window_calendar, _ = calendar_for_symbol(calendars, symbol, window=True)
        window_calendar = {day for day in window_calendar if start <= day <= end}
        overlap_window = candidate_window & accepted_window
        calendar_count = len(window_calendar)

        coverage = {
            "start": start,
            "end": end,
            "calendar_days": calendar_count,
            "candidate_count": len(candidate_window),
            "candidate_coverage_rate": (
                _round_json(Decimal(len(candidate_window)) / Decimal(calendar_count))
                if calendar_count
                else None
            ),
            "accepted_count": len(accepted_window),
            "accepted_coverage_rate": (
                _round_json(Decimal(len(accepted_window)) / Decimal(calendar_count))
                if calendar_count
                else None
            ),
            "overlap_count": len(overlap_window),
            "candidate_only_count": len(candidate_window - accepted_window),
            "accepted_only_count": len(accepted_window - candidate_window),
            "missing_candidate_calendar_days": len(window_calendar - candidate_window),
        }

        symbols_out[symbol] = {
            "symbol": symbol,
            "candidate_rows_total": len(candidates),
            "candidate_rows_2024_2026": len(candidate_window),
            "accepted_rows_raw": accepted_raw_count,
            "accepted_rows_total": len(accepted),
            "accepted_rows_2024_2026": len(accepted_window),
            "overlap_count": len(overlap_dates),
            "overlap_count_2024_2026": len(overlap_window),
            "exact_match_count": exact_match_count,
            "exact_match_count_2024_2026": sum(
                1
                for item in comparisons
                if item["trade_date"] in overlap_window
                and item["exact_match_within_0.01"]
            ),
            "exact_match_tolerance": float(EXACT_MATCH_TOLERANCE),
            "mean_abs_diff": (
                _round_json(sum(abs_diffs) / Decimal(len(abs_diffs)))
                if abs_diffs
                else None
            ),
            "median_diff": (
                _round_json(_median_decimal(diffs)) if diffs else None
            ),
            "median_abs_diff": (
                _round_json(_median_decimal(abs_diffs)) if abs_diffs else None
            ),
            "max_abs_diff": (
                _round_json(max(abs_diffs)) if abs_diffs else None
            ),
            "mean_pct_diff": (
                _round_json(sum(pct_diffs) / Decimal(len(pct_diffs)))
                if pct_diffs
                else None
            ),
            "mean_abs_pct_diff": (
                _round_json(sum(abs_pct_diffs) / Decimal(len(abs_pct_diffs)))
                if abs_pct_diffs
                else None
            ),
            "direction_agreement_rate": direction_rate,
            "direction_agreement": {
                "consecutive_pairs": max(len(comparisons) - 1, 0),
                "comparable_pairs": comparable,
                "same_sign": same_sign,
                "opposite_sign": opposite_sign,
                "zero_or_missing_change": zero_change,
                "rate": direction_rate,
            },
            "overlap_dates": overlap_dates,
            "coverage_2024_2026": coverage,
            "comparisons": comparisons,
        }

    return {
        "suffix": SUFFIX,
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(
            timespec="seconds"
        ),
        "candidate_series_file": rel_project(paths["candidate_series"], root),
        "accepted_rows_file": rel_project(paths["accepted_rows"], root),
        "window": {"start": start, "end": end},
        "definitions": {
            "diff": "candidate_series spot_price minus accepted_rows spot_price",
            "mean_abs_diff": "mean(abs(candidate - accepted))",
            "median_diff": "median(candidate - accepted), signed",
            "max_abs_diff": "max(abs(candidate - accepted))",
            "exact_match": "abs(candidate - accepted) <= 0.01",
            "mean_pct_diff": "mean((candidate - accepted) / accepted * 100)",
            "direction_agreement_rate": (
                "same-sign rate of consecutive overlapping-date changes, "
                "excluding zero changes"
            ),
        },
        "symbols": symbols_out,
    }


# ---------------------------------------------------------------------------
# Offline collection
# ---------------------------------------------------------------------------
def collect(
    *,
    root: Path | str | None = None,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
    accepted_path: Path | str | None = None,
    real_returns: Path | str | None = None,
    references_path: Path | str | None = None,
    candidate_series_path: Path | str | None = None,
    overlap_audit_path: Path | str | None = None,
    audit_path: Path | str | None = None,
    min_date: dt.date | str = WINDOW_START_DEFAULT,
    max_date: dt.date | str = WINDOW_END_DEFAULT,
    fetch_report: dict[str, Any] | None = None,
    paths: dict[str, Path] | None = None,
) -> dict[str, Any]:
    if paths is None:
        paths = resolve_paths(
            root=root,
            out_dir=out_dir,
            cache_dir=cache_dir,
            accepted_path=accepted_path,
            real_returns=real_returns,
            references_path=references_path,
            candidate_series_path=candidate_series_path,
            overlap_audit_path=overlap_audit_path,
            audit_path=audit_path,
        )
    root_p = paths["root"]
    if isinstance(min_date, str):
        min_date = dt.date.fromisoformat(min_date)
    if isinstance(max_date, str):
        max_date = dt.date.fromisoformat(max_date)

    calendars = load_calendars(paths["real_returns"], min_date, max_date)
    accepted_rows = load_accepted_rows(paths["accepted_rows"])
    basis_info = inspect_cache_file(paths["basis_configs"], root_p)

    references: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []
    symbol_stats: dict[str, dict[str, Any]] = {}
    cache_info: dict[str, dict[str, Any]] = {}

    for symbol in SYMBOLS:
        config = BENCHMARKS[symbol]
        cache_file = paths["cache"] / city_cache_filename(symbol)
        evidence = rel_project(cache_file, root_p)
        url = city_spot_url(symbol)
        full_calendar, full_source = calendar_for_symbol(
            calendars, symbol, window=False
        )
        window_calendar, window_source = calendar_for_symbol(
            calendars, symbol, window=True
        )
        stats: dict[str, Any] = {
            "symbol": symbol,
            "measure_id": config["measure_id"],
            "index_id": config["index_id"],
            "cache_file": evidence,
            "cache_exists": cache_file.exists(),
            "url": url,
            "raw_rows": 0,
            "valid_rows": 0,
            "references_rows": 0,
            "candidate_rows": 0,
            "invalid_date_rows": 0,
            "invalid_price_rows": 0,
            "non_trading_day_rows": 0,
            "duplicate_valid_rows": 0,
            "conflict_dates": 0,
            "conflict_date_examples": [],
            "min_trade_date": None,
            "max_trade_date": None,
            "min_valid_date": None,
            "max_valid_date": None,
            "candidate_rows_2024_2026": 0,
            "calendar_source_full": full_source,
            "calendar_source_2024_2026": window_source,
            "calendar_days_full": len(full_calendar),
            "calendar_days_2024_2026": len(window_calendar),
            "errors": [],
        }
        symbol_stats[symbol] = stats

        info = inspect_cache_file(cache_file, root_p)
        cache_info[symbol] = info
        if not cache_file.exists():
            stats["errors"].append("missing_cache")
            continue
        try:
            text = cache_file.read_text(encoding="utf-8-sig", errors="replace")
        except OSError as exc:
            stats["errors"].append(f"read_error:{type(exc).__name__}")
            continue
        payload, parse_error = parse_json_cache_text(text)
        if parse_error:
            stats["errors"].append(parse_error)
            continue
        raw_pairs = extract_spot_rows(payload)
        stats["raw_rows"] = len(raw_pairs)

        valid_for_symbol: list[dict[str, Any]] = []
        for raw_date, raw_value in raw_pairs:
            trade_date = normalize_date(raw_date)
            price = parse_price(raw_value)
            bad_row = False
            if trade_date is None:
                stats["invalid_date_rows"] += 1
                bad_row = True
            if price is None:
                stats["invalid_price_rows"] += 1
                bad_row = True
            if bad_row:
                continue
            assert trade_date is not None and price is not None
            if trade_date not in full_calendar:
                stats["non_trading_day_rows"] += 1
                continue
            price_text = fmt_price(price)
            reference_row = {
                "symbol": symbol,
                "trade_date": trade_date,
                "spot_price": price_text,
                "unit": config["unit"],
                "published_at": "",
                "source": config["source"],
                "url": url,
                "grade": config["grade"],
                "location": config["location"],
                "tax": config["tax"],
                "evidence": evidence,
                "reason": REASON_DATE_ONLY,
            }
            references.append(reference_row)
            valid_for_symbol.append(reference_row)

        stats["valid_rows"] = len(valid_for_symbol)
        stats["references_rows"] = len(valid_for_symbol)
        if valid_for_symbol:
            valid_dates = sorted({row["trade_date"] for row in valid_for_symbol})
            stats["min_valid_date"] = valid_dates[0]
            stats["max_valid_date"] = valid_dates[-1]

        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in valid_for_symbol:
            grouped.setdefault(row["trade_date"], []).append(row)
        for trade_date in sorted(grouped):
            group = grouped[trade_date]
            if len(group) > 1:
                stats["duplicate_valid_rows"] += len(group) - 1
            distinct_prices = {
                Decimal(str(row["spot_price"])) for row in group
            }
            if len(distinct_prices) > 1:
                stats["conflict_dates"] += 1
                if len(stats["conflict_date_examples"]) < 10:
                    stats["conflict_date_examples"].append(trade_date)
                continue
            chosen = sorted(
                group,
                key=lambda row: (
                    row.get("evidence", ""),
                    row.get("url", ""),
                    row.get("spot_price", ""),
                ),
            )[0]
            in_window = trade_date in window_calendar
            candidate_row = {
                "symbol": symbol,
                "trade_date": trade_date,
                "spot_price": chosen["spot_price"],
                "unit": chosen["unit"],
                "source": chosen["source"],
                "url": chosen["url"],
                "grade": chosen["grade"],
                "location": chosen["location"],
                "tax": chosen["tax"],
                "evidence": chosen["evidence"],
                "in_2024_2026_calendar": in_window,
            }
            candidates.append(candidate_row)

        symbol_candidates = [
            row for row in candidates if row["symbol"] == symbol
        ]
        stats["candidate_rows"] = len(symbol_candidates)
        if symbol_candidates:
            dates = sorted(row["trade_date"] for row in symbol_candidates)
            stats["min_trade_date"] = dates[0]
            stats["max_trade_date"] = dates[-1]
            stats["candidate_rows_2024_2026"] = sum(
                1 for row in symbol_candidates if row["in_2024_2026_calendar"]
            )

    candidates.sort(
        key=lambda row: (SYMBOL_ORDER.get(row["symbol"], 99), row["trade_date"])
    )
    references.sort(
        key=lambda row: (
            SYMBOL_ORDER.get(row["symbol"], 99),
            row["trade_date"],
            row["spot_price"],
        )
    )

    overlap_audit = compute_overlap_audit(
        candidates, accepted_rows, calendars, min_date, max_date, paths
    )

    for symbol in SYMBOLS:
        overlap_symbol = overlap_audit["symbols"][symbol]
        stats = symbol_stats[symbol]
        stats["accepted_rows_total"] = overlap_symbol["accepted_rows_total"]
        stats["accepted_rows_2024_2026"] = overlap_symbol[
            "accepted_rows_2024_2026"
        ]
        stats["overlap_count"] = overlap_symbol["overlap_count"]
        stats["exact_match_count"] = overlap_symbol["exact_match_count"]
        stats["mean_abs_diff"] = overlap_symbol["mean_abs_diff"]
        stats["median_diff"] = overlap_symbol["median_diff"]
        stats["max_abs_diff"] = overlap_symbol["max_abs_diff"]
        stats["mean_pct_diff"] = overlap_symbol["mean_pct_diff"]
        stats["direction_agreement_rate"] = overlap_symbol[
            "direction_agreement_rate"
        ]

    audit = _build_audit(
        paths=paths,
        calendars=calendars,
        basis_info=basis_info,
        cache_info=cache_info,
        symbol_stats=symbol_stats,
        references=references,
        candidates=candidates,
        overlap_audit=overlap_audit,
        min_date=min_date,
        max_date=max_date,
        fetch_report=fetch_report,
    )

    return {
        "paths": paths,
        "references": references,
        "candidate_series": candidates,
        "overlap_audit": overlap_audit,
        "audit": audit,
        "calendars": calendars,
        "symbol_stats": symbol_stats,
        "basis_info": basis_info,
        "cache_info": cache_info,
    }


def _build_audit(
    *,
    paths: dict[str, Path],
    calendars: dict[str, Any],
    basis_info: dict[str, Any],
    cache_info: dict[str, dict[str, Any]],
    symbol_stats: dict[str, dict[str, Any]],
    references: list[dict[str, Any]],
    candidates: list[dict[str, Any]],
    overlap_audit: dict[str, Any],
    min_date: dt.date,
    max_date: dt.date,
    fetch_report: dict[str, Any] | None,
) -> dict[str, Any]:
    root_p = paths["root"]
    reason_counts: dict[str, int] = {}
    for row in references:
        reason = str(row.get("reason", ""))
        reason_counts[reason] = reason_counts.get(reason, 0) + 1

    totals = {
        "raw_rows": sum(stat["raw_rows"] for stat in symbol_stats.values()),
        "valid_rows": sum(stat["valid_rows"] for stat in symbol_stats.values()),
        "references_rows": len(references),
        "candidate_rows": len(candidates),
        "invalid_date_rows": sum(
            stat["invalid_date_rows"] for stat in symbol_stats.values()
        ),
        "invalid_price_rows": sum(
            stat["invalid_price_rows"] for stat in symbol_stats.values()
        ),
        "non_trading_day_rows": sum(
            stat["non_trading_day_rows"] for stat in symbol_stats.values()
        ),
        "duplicate_valid_rows": sum(
            stat["duplicate_valid_rows"] for stat in symbol_stats.values()
        ),
        "conflict_dates": sum(
            stat["conflict_dates"] for stat in symbol_stats.values()
        ),
    }

    def _evidence_exists(evidence: str) -> bool:
        return bool(evidence) and (root_p / evidence).exists()

    all_references_have_empty_published_at = all(
        row.get("published_at", "") == "" for row in references
    )
    all_references_reason = all(
        row.get("reason") == REASON_DATE_ONLY for row in references
    )
    all_reference_evidence = all(
        is_evidence_under_cache(row.get("evidence", "")) for row in references
    )
    all_candidate_evidence = all(
        is_evidence_under_cache(row.get("evidence", "")) for row in candidates
    )
    all_reference_prices = all(
        parse_price(row.get("spot_price")) is not None for row in references
    )
    all_candidate_prices = all(
        parse_price(row.get("spot_price")) is not None for row in candidates
    )

    candidate_keys = [
        (row["symbol"], row["trade_date"]) for row in candidates
    ]
    unique_candidate_keys = len(candidate_keys) == len(set(candidate_keys))

    full_calendar_ok = True
    flag_ok = True
    for symbol in SYMBOLS:
        full_calendar, _ = calendar_for_symbol(calendars, symbol, window=False)
        window_calendar, _ = calendar_for_symbol(calendars, symbol, window=True)
        for row in candidates:
            if row["symbol"] != symbol:
                continue
            if row["trade_date"] not in full_calendar:
                full_calendar_ok = False
            if bool(row["in_2024_2026_calendar"]) != (
                row["trade_date"] in window_calendar
            ):
                flag_ok = False

    cache_files = [
        basis_info.get("file", ""),
        *[info.get("file", "") for info in cache_info.values()],
    ]
    all_cache_files_present = bool(basis_info.get("exists")) and all(
        bool(info.get("exists")) for info in cache_info.values()
    )
    checks = {
        "time_lock_no_fabricated_timestamps": all_references_have_empty_published_at
        and all("published_at" not in row for row in candidates),
        "all_references_published_at_empty": all_references_have_empty_published_at,
        "all_references_reason_api_date_only": all_references_reason,
        "all_reference_evidence_under_cache": all_reference_evidence,
        "all_candidate_evidence_under_cache": all_candidate_evidence,
        "all_evidence_files_exist": all(
            _evidence_exists(row.get("evidence", ""))
            for row in references + candidates
        ),
        "all_reference_prices_positive_finite": all_reference_prices,
        "all_candidate_prices_positive_finite": all_candidate_prices,
        "all_candidate_dates_in_full_calendar": full_calendar_ok,
        "all_candidate_unique_symbol_date": unique_candidate_keys,
        "candidate_in_window_flags_consistent": flag_ok,
        "references_contain_all_valid_rows": len(references)
        == sum(stat["valid_rows"] for stat in symbol_stats.values()),
        "no_quotes_csv_output": not paths["quotes_csv"].exists(),
        "all_cache_files_present": all_cache_files_present,
        "basis_configs_cache_present": bool(basis_info.get("exists")),
        "basis_configs_json_valid": bool(basis_info.get("valid_json")),
        "calendar_available": bool(calendars.get("available")),
        "all_cache_files_under_cache_prefix": all(
            is_evidence_under_cache(path) for path in cache_files if path
        ),
    }

    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(
            timespec="seconds"
        ),
        "suffix": SUFFIX,
        "source": SOURCE,
        "api_base_url": API_BASE_URL,
        "quotes_rows": 0,
        "raw_rows": totals["raw_rows"],
        "references_rows": len(references),
        "candidate_series_rows": len(candidates),
        "window": {
            "start": min_date.isoformat(),
            "end": max_date.isoformat(),
        },
        "time_lock": {
            "policy": "api_date_only_no_row_timestamp",
            "published_at_fabricated": False,
            "quotes_csv_written": False,
            "note": (
                "get_city_spot rows contain date+value only; published_at is "
                "left empty and no quotes.csv is written or auto-published"
            ),
        },
        "paths": {
            "out_dir": rel_project(paths["out"], root_p),
            "cache_dir": rel_project(paths["cache"], root_p),
            "basis_configs": rel_project(paths["basis_configs"], root_p),
            "references": rel_project(paths["references"], root_p),
            "candidate_series": rel_project(paths["candidate_series"], root_p),
            "overlap_audit": rel_project(paths["overlap_audit"], root_p),
            "audit": rel_project(paths["audit"], root_p),
            "accepted_rows": rel_project(paths["accepted_rows"], root_p),
            "real_returns": rel_project(paths["real_returns"], root_p),
        },
        "benchmarks": {
            symbol: dict(BENCHMARKS[symbol]) for symbol in SYMBOLS
        },
        "cache": {
            "basis_configs": basis_info,
            "cities": cache_info,
            "missing_files": (
                [basis_info.get("file", "")]
                if not basis_info.get("exists")
                else []
            )
            + [
                info.get("file", "")
                for info in cache_info.values()
                if not info.get("exists")
            ],
            "invalid_files": [
                info.get("file", "")
                for info in cache_info.values()
                if info.get("exists")
                and info.get("error")
            ],
        },
        "per_symbol": symbol_stats,
        "totals": totals,
        "reference_reasons": reason_counts,
        "overlap_summary": {
            symbol: {
                "overlap_count": overlap_audit["symbols"][symbol][
                    "overlap_count"
                ],
                "exact_match_count": overlap_audit["symbols"][symbol][
                    "exact_match_count"
                ],
                "mean_abs_diff": overlap_audit["symbols"][symbol][
                    "mean_abs_diff"
                ],
                "median_diff": overlap_audit["symbols"][symbol]["median_diff"],
                "max_abs_diff": overlap_audit["symbols"][symbol][
                    "max_abs_diff"
                ],
                "mean_pct_diff": overlap_audit["symbols"][symbol][
                    "mean_pct_diff"
                ],
                "direction_agreement_rate": overlap_audit["symbols"][symbol][
                    "direction_agreement_rate"
                ],
                "coverage_2024_2026": overlap_audit["symbols"][symbol][
                    "coverage_2024_2026"
                ],
            }
            for symbol in SYMBOLS
        },
        "checks": checks,
        "fetch": fetch_report,
    }
    return audit


def write_outputs(result: dict[str, Any]) -> dict[str, Path]:
    paths = result["paths"]
    paths["out"].mkdir(parents=True, exist_ok=True)
    write_csv(paths["references"], result["references"], REFERENCE_FIELDS)
    write_csv(
        paths["candidate_series"],
        result["candidate_series"],
        CANDIDATE_FIELDS,
    )
    atomic_write_json(paths["overlap_audit"], result["overlap_audit"])
    atomic_write_json(paths["audit"], result["audit"])
    return {
        "references": paths["references"],
        "candidate_series": paths["candidate_series"],
        "overlap_audit": paths["overlap_audit"],
        "audit": paths["audit"],
    }


# ---------------------------------------------------------------------------
# Opt-in approved project basis builder (--build-approved-basis only)
# ---------------------------------------------------------------------------
def _normalize_symbol_arguments(
    value: str | Iterable[str] | None,
    *,
    field_name: str,
    allow_empty: bool,
) -> list[str]:
    tokens: list[str] = []
    if value is None:
        tokens = []
    elif isinstance(value, str):
        tokens = [part.strip() for part in value.split(",")]
    else:
        for item in value:
            if item is None:
                continue
            if isinstance(item, str):
                tokens.extend(part.strip() for part in item.split(","))
            else:
                tokens.append(str(item).strip())
    cleaned: list[str] = []
    for token in tokens:
        if not token:
            continue
        if token not in SYMBOLS:
            raise ValueError(
                f"unknown symbol {token!r} in {field_name}; allowed: {list(SYMBOLS)}"
            )
        cleaned.append(token)
    result = sorted(set(cleaned))
    if not result and not allow_empty:
        raise ValueError(
            f"{field_name} requires at least one allowed symbol; allowed: {list(SYMBOLS)}"
        )
    return result


def _resolve_universe_specs(universe: Any) -> Mapping[str, Any]:
    if universe is None:
        return load_universe()
    if isinstance(universe, Mapping):
        nested = universe.get("symbols")
        if isinstance(nested, Mapping) and "listing_date" not in universe:
            return nested
        return universe
    return universe


def _spec_listing_date(spec: Any, symbol: str) -> pd.Timestamp | None:
    if isinstance(spec, Mapping):
        raw = spec.get("listing_date")
    else:
        raw = getattr(spec, "listing_date", None)
    if raw is None:
        return None
    if isinstance(raw, str) and not raw.strip():
        return None
    try:
        stamp = pd.Timestamp(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"invalid listing_date for approved symbol {symbol!r}: {raw!r}"
        ) from exc
    if pd.isna(stamp):
        return None
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Shanghai").tz_localize(None)
    return stamp.normalize()


def _spec_name(spec: Any, symbol: str) -> str:
    if isinstance(spec, Mapping):
        raw = spec.get("name")
    else:
        raw = getattr(spec, "name", None)
    if raw is None or raw is pd.NA:
        return symbol
    try:
        if pd.isna(raw):
            return symbol
    except (TypeError, ValueError):
        pass
    text = str(raw).strip()
    return text or symbol


def _load_approved_truth(
    path: Path | str,
) -> tuple[dict[tuple[str, pd.Timestamp], dict[str, Any]], pd.Timestamp]:
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(f"Missing market truth table: {source}")
    frame = pd.read_parquet(source)
    required = ["trade_date", "symbol", "dominant_contract", "close_raw"]
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"{source}: missing required columns {missing}")
    dates = pd.to_datetime(frame["trade_date"], errors="coerce")
    if isinstance(dates.dtype, pd.DatetimeTZDtype):
        dates = dates.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    if dates.isna().any():
        raise ValueError(f"{source}: invalid trade_date values")
    symbols = frame["symbol"].astype("string").str.strip()
    if symbols.isna().any() or symbols.eq("").any():
        raise ValueError(f"{source}: empty symbol values")
    normalized = pd.DataFrame(
        {
            "trade_date": dates.astype("datetime64[ns]").dt.normalize(),
            "symbol": symbols,
            "dominant_contract": frame["dominant_contract"],
            "close_raw": frame["close_raw"],
        }
    )
    if normalized.duplicated(["trade_date", "symbol"]).any():
        raise ValueError(f"{source}: duplicate (trade_date, symbol) keys")

    lookup: dict[tuple[str, pd.Timestamp], dict[str, Any]] = {}
    max_date: pd.Timestamp | None = None
    for row in normalized.itertuples(index=False):
        day = pd.Timestamp(row.trade_date).normalize()
        symbol = str(row.symbol)
        if max_date is None or day > max_date:
            max_date = day
        raw_contract = row.dominant_contract
        contract: str | None
        if raw_contract is None or raw_contract is pd.NA:
            contract = None
        else:
            try:
                missing_contract = bool(pd.isna(raw_contract))
            except (TypeError, ValueError):
                missing_contract = False
            contract = None if missing_contract else str(raw_contract).strip()
            if contract == "":
                contract = None
        raw_close = row.close_raw
        if raw_close is None or raw_close is pd.NA:
            close_raw = float("nan")
        else:
            try:
                close_raw = float(raw_close)
            except (TypeError, ValueError):
                close_raw = float("nan")
        lookup[(symbol, day)] = {
            "dominant_contract": contract,
            "close_raw": close_raw,
        }
    if not lookup or max_date is None:
        raise ValueError(f"{source}: no trading sessions")
    return lookup, max_date


def _validate_approved_basis_frame(frame: pd.DataFrame) -> None:
    if frame.empty:
        return
    if frame.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("approved project basis has duplicate primary keys")
    if not frame["available_at"].eq(frame["trade_date"] + AVAILABILITY_LOCK).all():
        raise ValueError("approved project basis availability lock violated")
    if not frame["spot_price"].gt(0).all() or not np.isfinite(
        frame["spot_price"].to_numpy()
    ).all():
        raise ValueError("invalid spot_price in approved project basis")
    if not frame["dom_price"].gt(0).all() or not np.isfinite(
        frame["dom_price"].to_numpy()
    ).all():
        raise ValueError("invalid dom_price in approved project basis")
    if not np.allclose(
        frame["dom_price"] - frame["spot_price"], frame["dom_basis"]
    ):
        raise ValueError("inconsistent dom_basis in approved project basis")
    if not np.allclose(
        frame["dom_price"] / frame["spot_price"] - 1.0, frame["dom_basis_rate"]
    ):
        raise ValueError("inconsistent dom_basis_rate in approved project basis")
    if not frame["near_contract"].isna().all() or not frame["near_price"].isna().all():
        raise ValueError("near leg must remain missing in approved project basis")
    if not frame["near_basis"].isna().all() or not frame["near_basis_rate"].isna().all():
        raise ValueError("near basis must remain missing in approved project basis")


def build_approved_basis(
    approved_symbols: str | Iterable[str] | None,
    supersede_spot8_symbols: str | Iterable[str] = (),
    *,
    root: Path | str | None = None,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
    accepted_path: Path | str | None = None,
    real_returns_path: Path | str | None = None,
    universe: Any = None,
    write: bool = True,
) -> dict[str, Any]:
    """Build opt-in approved project basis from local cached THS spot-map JSON.

    This function is strictly offline.  It reads local cache JSON files through
    the existing ``collect`` pipeline, keeps only explicitly approved symbols,
    joins valid candidates to ``real_returns.parquet`` under the 18:00 China
    availability lock, and atomically writes ``approved_project_basis.parquet``
    plus ``approved_audit.json``.  It never fabricates ``HH:MM:SS`` publication
    timestamps and never writes ``quotes.csv``.
    """
    approved = _normalize_symbol_arguments(
        approved_symbols,
        field_name="approved_symbols",
        allow_empty=False,
    )
    supersede = _normalize_symbol_arguments(
        supersede_spot8_symbols,
        field_name="supersede_spot8_symbols",
        allow_empty=True,
    )
    approved_set = set(approved)
    not_subset = [symbol for symbol in supersede if symbol not in approved_set]
    if not_subset:
        raise ValueError(
            "supersede_spot8_symbols must be a subset of approved_symbols; "
            f"invalid: {not_subset}"
        )

    specs = _resolve_universe_specs(universe)
    for symbol in approved:
        if symbol not in specs:
            raise ValueError(f"Unknown approved symbol {symbol!r} in universe")

    paths = resolve_paths(
        root=root,
        out_dir=out_dir,
        cache_dir=cache_dir,
        accepted_path=accepted_path,
        real_returns=real_returns_path,
    )
    lookup, max_date = _load_approved_truth(paths["real_returns"])
    listing_dates = {
        symbol: _spec_listing_date(specs[symbol], symbol) for symbol in approved
    }
    raw_symbols = {symbol: _spec_name(specs[symbol], symbol) for symbol in approved}

    collection = collect(paths=paths)
    collection_audit = collection["audit"]
    skipped: Counter[str] = Counter()
    per_symbol_skipped: dict[str, Counter[str]] = {
        symbol: Counter() for symbol in approved
    }

    def record_skip(symbol: str, reason: str) -> None:
        skipped[reason] += 1
        per_symbol_skipped[symbol][reason] += 1

    collect_reason_map = (
        ("invalid_date_rows", "invalid_trade_date"),
        ("invalid_price_rows", "invalid_spot_price"),
        ("non_trading_day_rows", "non_trading_day"),
        ("duplicate_valid_rows", "duplicate_symbol_trade_date"),
        ("conflict_dates", "conflicting_spot_price"),
    )
    for symbol in approved:
        stats = collection_audit.get("per_symbol", {}).get(symbol, {})
        for stat_key, reason in collect_reason_map:
            count = int(stats.get(stat_key) or 0)
            for _ in range(count):
                record_skip(symbol, reason)
        for error in stats.get("errors", []):
            record_skip(symbol, str(error))

    accepted_rows: list[dict[str, Any]] = []
    per_symbol_meta: dict[str, dict[str, set[str]]] = {
        symbol: {
            "sources": set(),
            "basis_sources": set(),
            "locations": set(),
            "grades": set(),
        }
        for symbol in approved
    }
    seen_keys: set[tuple[str, pd.Timestamp]] = set()

    for row in collection["candidate_series"]:
        symbol = row.get("symbol")
        if symbol not in approved_set:
            continue
        trade_date_text = row.get("trade_date")
        try:
            day = pd.Timestamp(trade_date_text).normalize()
        except (TypeError, ValueError):
            day = pd.NaT
        if pd.isna(day):
            record_skip(symbol, "invalid_trade_date")
            continue
        key = (symbol, day)
        if key in seen_keys:
            record_skip(symbol, "duplicate_symbol_trade_date")
            continue

        listing_date = listing_dates[symbol]
        if listing_date is not None and day < listing_date:
            record_skip(symbol, "before_listing_date")
            continue
        if day < TARGET_START or day > max_date:
            record_skip(symbol, "outside_target_window")
            continue
        local = lookup.get(key)
        if local is None:
            record_skip(symbol, "no_local_close")
            continue
        close_raw = float(local["close_raw"])
        if not math.isfinite(close_raw) or close_raw <= 0:
            record_skip(symbol, "invalid_local_close")
            continue
        dom_contract = local["dominant_contract"]
        if not dom_contract or not str(dom_contract).strip():
            record_skip(symbol, "invalid_local_contract")
            continue
        spot_price = parse_price(row.get("spot_price"))
        if spot_price is None:
            record_skip(symbol, "invalid_spot_price")
            continue

        seen_keys.add(key)
        config = BENCHMARKS[symbol]
        location = str(row.get("location") or config["location"])
        original_source = str(row.get("source") or config["source"])
        grade = str(row.get("grade") or config["grade"])
        final_source = f"ths_spotmap_{symbol}_{config['location']}"
        dom_basis = close_raw - spot_price
        dom_basis_rate = close_raw / spot_price - 1.0
        available_at = day + AVAILABILITY_LOCK
        accepted_rows.append(
            {
                "trade_date": day,
                "symbol": symbol,
                "raw_symbol": raw_symbols[symbol],
                "spot_price": spot_price,
                "near_contract": pd.NA,
                "near_price": float("nan"),
                "dom_contract": str(dom_contract).strip(),
                "dom_price": close_raw,
                "near_basis": float("nan"),
                "dom_basis": dom_basis,
                "near_basis_rate": float("nan"),
                "dom_basis_rate": dom_basis_rate,
                "available_at": available_at,
                "source": final_source,
            }
        )
        per_symbol_meta[symbol]["sources"].add(original_source)
        per_symbol_meta[symbol]["basis_sources"].add(final_source)
        per_symbol_meta[symbol]["locations"].add(location)
        per_symbol_meta[symbol]["grades"].add(grade)

    if accepted_rows:
        frame = enforce_schema(
            pd.DataFrame.from_records(accepted_rows), SPOT_BASIS_SCHEMA
        )
        frame = frame.sort_values(by=SPOT_BASIS_PK, kind="mergesort").reset_index(
            drop=True
        )
    else:
        frame = empty_dataframe(SPOT_BASIS_SCHEMA)
    _validate_approved_basis_frame(frame)

    out_path = paths["out"]
    parquet_path = out_path / APPROVED_BASIS_FILENAME
    audit_path = out_path / APPROVED_AUDIT_FILENAME
    parquet_sha256: str | None = None
    if write:
        write_parquet_atomic(frame, parquet_path, schema=SPOT_BASIS_SCHEMA)
        parquet_sha256 = hashlib.sha256(parquet_path.read_bytes()).hexdigest()

    per_symbol_audit: dict[str, Any] = {}
    for symbol in approved:
        symbol_rows = [row for row in accepted_rows if row["symbol"] == symbol]
        dates = sorted(
            pd.Timestamp(row["trade_date"]).strftime("%Y-%m-%d")
            for row in symbol_rows
        )
        meta = per_symbol_meta[symbol]
        per_symbol_audit[symbol] = {
            "symbol": symbol,
            "rows": len(symbol_rows),
            "count": len(symbol_rows),
            "min_trade_date": dates[0] if dates else None,
            "max_trade_date": dates[-1] if dates else None,
            "sources": sorted(meta["sources"]),
            "basis_sources": sorted(meta["basis_sources"]),
            "locations": sorted(meta["locations"]),
            "grades": sorted(meta["grades"]),
            "skipped_reasons": dict(sorted(per_symbol_skipped[symbol].items())),
        }

    min_trade_date = (
        frame["trade_date"].min().strftime("%Y-%m-%d") if not frame.empty else None
    )
    max_trade_date = (
        frame["trade_date"].max().strftime("%Y-%m-%d") if not frame.empty else None
    )
    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(
            timespec="seconds"
        ),
        "suffix": SUFFIX,
        "verified_ok": True,
        "date_only_api_approved_under_1800_lock": True,
        "approved_symbols": approved,
        "supersede_spot8_symbols": supersede,
        "rows": int(len(frame)),
        "parquet_sha256": parquet_sha256,
        "min_trade_date": min_trade_date,
        "max_trade_date": max_trade_date,
        "per_symbol": per_symbol_audit,
        "skipped_reasons": dict(sorted(skipped.items())),
        "time_lock": {
            "policy": "api_date_only_approved_under_1800_lock",
            "published_at_fabricated": False,
            "quotes_csv_written": False,
            "availability_rule": "available_at = trade_date + 18h China local wall-clock",
            "note": (
                "THS get_city_spot supplies date+value only; rows are approved "
                "under the same-day 18:00 availability lock without fabricating "
                "any HH:MM:SS publication timestamp and without writing quotes.csv"
            ),
        },
        "paths": {
            "out_dir": rel_project(out_path, paths["root"]),
            "cache_dir": rel_project(paths["cache"], paths["root"]),
            "real_returns": rel_project(paths["real_returns"], paths["root"]),
            "approved_project_basis": rel_project(parquet_path, paths["root"]),
            "approved_audit": rel_project(audit_path, paths["root"]),
        },
    }
    if write:
        atomic_write_json(audit_path, audit)

    return {
        "verified_ok": True,
        "date_only_api_approved_under_1800_lock": True,
        "written": bool(write),
        "approved_symbols": approved,
        "supersede_spot8_symbols": supersede,
        "rows": int(len(frame)),
        "parquet_sha256": parquet_sha256,
        "min_trade_date": min_trade_date,
        "max_trade_date": max_trade_date,
        "per_symbol": per_symbol_audit,
        "skipped_reasons": audit["skipped_reasons"],
        "approved_project_basis": str(parquet_path),
        "approved_audit": str(audit_path),
        "project_basis": str(parquet_path),
        "audit": str(audit_path),
    }


# ---------------------------------------------------------------------------
# Network fetch (explicit --fetch only)
# ---------------------------------------------------------------------------
def make_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.headers.update(HEADERS)
    return session


def fetch_all(
    *,
    delay: float = DEFAULT_FETCH_DELAY,
    timeout: float = DEFAULT_TIMEOUT,
    session: Any | None = None,
    root: Path | str | None = None,
    out_dir: Path | str | None = None,
    cache_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Serially download basis_configs and all city get_city_spot JSON files."""
    paths = resolve_paths(
        root=root,
        out_dir=out_dir,
        cache_dir=cache_dir,
    )
    cache_path = paths["cache"]
    cache_path.mkdir(parents=True, exist_ok=True)
    root_p = paths["root"]
    sess = session if session is not None else make_session()
    sess.trust_env = False

    targets: list[dict[str, Any]] = [
        {
            "kind": "basis_configs",
            "symbol": None,
            "url": BASIS_CONFIGS_URL,
            "path": paths["basis_configs"],
        }
    ]
    for symbol in SYMBOLS:
        targets.append(
            {
                "kind": "city_spot",
                "symbol": symbol,
                "url": city_spot_url(symbol),
                "path": cache_path / city_cache_filename(symbol),
            }
        )

    records: list[dict[str, Any]] = []
    fetched = 0
    stop_reason = ""
    for index, target in enumerate(targets):
        url = str(target["url"])
        target_path = Path(target["path"])
        cache_file = rel_project(target_path, root_p)
        record: dict[str, Any] = {
            "kind": target["kind"],
            "symbol": target["symbol"],
            "url": url,
            "cache_file": cache_file,
        }
        try:
            resp = sess.get(url, timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - stop on any request failure
            stop_reason = f"request_error:{type(exc).__name__}"
            record["error"] = str(exc)
            records.append(record)
            break
        status = getattr(resp, "status_code", None)
        record["status"] = status
        if status != 200:
            stop_reason = f"http_{status}"
            record["error"] = stop_reason
            records.append(record)
            break
        text = response_text(resp)
        final_url = str(getattr(resp, "url", "") or "")
        if is_blocked_text(text) or "captcha" in final_url.lower():
            stop_reason = "captcha_or_blocked"
            record["error"] = stop_reason
            records.append(record)
            break
        try:
            payload = json.loads(text)
        except (TypeError, ValueError):
            stop_reason = "invalid_json"
            record["error"] = stop_reason
            records.append(record)
            break
        code = extract_api_code(payload)
        record["api_code"] = code
        if not api_code_ok(payload):
            stop_reason = f"api_code_{code}"
            record["error"] = stop_reason
            records.append(record)
            break
        atomic_write_text(target_path, text)
        fetched += 1
        record["fetched"] = True
        record["bytes"] = len(text.encode("utf-8"))
        records.append(record)
        if delay > 0 and index < len(targets) - 1:
            time.sleep(delay)

    missing = [
        rel_project(Path(target["path"]), root_p)
        for target in targets
        if not Path(target["path"]).exists()
    ]
    return {
        "requested": len(targets),
        "fetched": fetched,
        "stopped": bool(stop_reason),
        "stopped_reason": stop_reason,
        "delay": delay,
        "trust_env": bool(getattr(sess, "trust_env", False)),
        "records": records,
        "missing": missing,
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Build THS Futures spot-map references and candidate series "
            "(offline by default; --fetch downloads public JSON cache)."
        )
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="serially download basis_configs and city get_city_spot JSON",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_FETCH_DELAY,
        help="seconds between serial requests in --fetch mode (default: 0.5)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help="HTTP timeout in seconds (default: 30)",
    )
    parser.add_argument(
        "--min-date",
        default=WINDOW_START_DEFAULT.isoformat(),
        help="2024-2026 coverage window start (default: 2024-01-01)",
    )
    parser.add_argument(
        "--max-date",
        default=WINDOW_END_DEFAULT.isoformat(),
        help="2024-2026 coverage window end (default: 2026-12-25)",
    )
    parser.add_argument("--root", "--project-root", dest="root", default=None)
    parser.add_argument("--out", dest="out_dir", default=None)
    parser.add_argument("--cache-dir", default=None)
    parser.add_argument("--accepted-rows", default=None)
    parser.add_argument("--real-returns", default=None)
    parser.add_argument("--references", default=None)
    parser.add_argument("--candidate-series", default=None)
    parser.add_argument("--overlap-audit", default=None)
    parser.add_argument("--audit", default=None)
    parser.add_argument(
        "--no-write",
        action="store_true",
        help="build and print summary without rewriting output files",
    )
    parser.add_argument(
        "--build-approved-basis",
        action="store_true",
        help=(
            "opt-in: build approved_project_basis.parquet and approved_audit.json "
            "from local cached JSON under the 18:00 availability lock"
        ),
    )
    parser.add_argument(
        "--approve-symbols",
        default=DEFAULT_APPROVE_SYMBOLS,
        help=(
            "comma-separated approved symbols subset of PK,b,ao,nr,lu "
            f"(default when building approved basis: {DEFAULT_APPROVE_SYMBOLS})"
        ),
    )
    parser.add_argument(
        "--supersede-spot8-symbols",
        default="",
        help=(
            "comma-separated symbols to supersede, must be a subset of "
            "--approve-symbols (default: empty)"
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.build_approved_basis:
        try:
            approved = _normalize_symbol_arguments(
                args.approve_symbols,
                field_name="approved_symbols",
                allow_empty=False,
            )
            supersede = _normalize_symbol_arguments(
                args.supersede_spot8_symbols,
                field_name="supersede_spot8_symbols",
                allow_empty=True,
            )
        except ValueError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        not_subset = [symbol for symbol in supersede if symbol not in set(approved)]
        if not_subset:
            print(
                "ERROR: supersede_spot8_symbols must be a subset of "
                f"approved_symbols; invalid: {not_subset}",
                file=sys.stderr,
            )
            return 1
    min_date = dt.date.fromisoformat(args.min_date)
    max_date = dt.date.fromisoformat(args.max_date)
    paths = resolve_paths(
        root=args.root,
        out_dir=args.out_dir,
        cache_dir=args.cache_dir,
        accepted_path=args.accepted_rows,
        real_returns=args.real_returns,
        references_path=args.references,
        candidate_series_path=args.candidate_series,
        overlap_audit_path=args.overlap_audit,
        audit_path=args.audit,
    )
    fetch_report: dict[str, Any] | None = None
    if args.fetch:
        fetch_report = fetch_all(
            delay=args.delay,
            timeout=args.timeout,
            root=paths["root"],
            out_dir=paths["out"],
            cache_dir=paths["cache"],
        )
        summary = {key: value for key, value in fetch_report.items() if key != "records"}
        print(f"[fetch] {json.dumps(summary, ensure_ascii=False)}", flush=True)
    result = collect(
        paths=paths,
        min_date=min_date,
        max_date=max_date,
        fetch_report=fetch_report,
    )
    if not args.no_write:
        write_outputs(result)
    audit = result["audit"]
    print(
        f"ths_spotmap references={audit['totals']['references_rows']} "
        f"candidates={audit['totals']['candidate_rows']} "
        f"raw={audit['totals']['raw_rows']} "
        f"invalid_price={audit['totals']['invalid_price_rows']} "
        f"invalid_date={audit['totals']['invalid_date_rows']} "
        f"non_trading={audit['totals']['non_trading_day_rows']} "
        f"conflicts={audit['totals']['conflict_dates']}"
    )
    for symbol in SYMBOLS:
        stats = audit["per_symbol"][symbol]
        print(
            f"  {symbol}: candidates={stats['candidate_rows']} "
            f"references={stats['references_rows']} "
            f"range={stats['min_trade_date']}..{stats['max_trade_date']} "
            f"overlap={stats['overlap_count']} "
            f"exact={stats['exact_match_count']} "
            f"dir={stats['direction_agreement_rate']}"
        )
    if args.build_approved_basis:
        try:
            basis_summary = build_approved_basis(
                args.approve_symbols,
                args.supersede_spot8_symbols,
                root=paths["root"],
                out_dir=paths["out"],
                cache_dir=paths["cache"],
                accepted_path=paths["accepted_rows"],
                real_returns_path=paths["real_returns"],
                write=not args.no_write,
            )
        except Exception as exc:  # noqa: BLE001 - report validation failures concisely
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        print(
            "[approved_basis] "
            f"rows={basis_summary['rows']} "
            f"symbols={','.join(basis_summary['approved_symbols'])} "
            f"range={basis_summary['min_trade_date']}..{basis_summary['max_trade_date']}"
        )
    if fetch_report is not None and fetch_report.get("stopped"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
