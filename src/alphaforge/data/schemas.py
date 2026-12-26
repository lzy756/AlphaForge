"""Phase 1 data contracts, identity/time helpers and atomic Parquet IO.

This module is the single source of truth for:
- Parquet schema contracts (column name -> pandas dtype) and primary keys.
- Global contract identity (``contract_key``), TqSdk instrument ids and CZCE
  3-digit year disambiguation based strictly on observed quote date ranges.
- Symbol code normalization against ``universe.yaml``.
- Shanghai timezone conversion, futures trading-day / night-session mapping.
- Phase 1 settings validation.
- Atomic Parquet read/write and idempotent primary-key upsert.

Only standard library, pandas (PyArrow parquet engine) are required.
"""
from __future__ import annotations

import datetime as _dt
import math
import os
import re
import tempfile
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, TypeAlias

import pandas as pd

Schema: TypeAlias = dict[str, str]
PKCols: TypeAlias = list[str]

_SHANGHAI_TZ = "Asia/Shanghai"
_FOUR_DIGIT_EXCHANGES: frozenset[str] = frozenset({"SHFE", "DCE", "INE", "GFEX"})
_THREE_DIGIT_EXCHANGES: frozenset[str] = frozenset({"CZCE"})
_SUPPORTED_EXCHANGES: frozenset[str] = _FOUR_DIGIT_EXCHANGES | _THREE_DIGIT_EXCHANGES

# Regex for TqSdk-style instrument ids such as ``SHFE.rb2701`` or ``CZCE.TA701``.
_CONTRACT_ID_RE = re.compile(
    r"^(?:(?P<prefix>[A-Za-z]+)\.)?(?P<symbol>[A-Za-z]+)(?P<code>\d+)$"
)


# =============================================================================
# 1. Parquet schema contracts and primary keys
# =============================================================================

CONTRACT_META_SCHEMA: Schema = {
    "contract_key": "string",
    "instrument_id": "string",
    "symbol": "string",
    "exchange": "string",
    "delivery_year": "int32",
    "delivery_month": "int32",
    "delivery_month_start": "datetime64[ns]",
    "last_trade_date": "datetime64[ns]",
    "exit_cutoff_date": "datetime64[ns]",
    "multiplier": "float64",
    "tick_size": "float64",
    "upper_limit": "float64",
    "lower_limit": "float64",
    "expired": "bool",
    "updated_at": "datetime64[ns]",
    "daily_sync_start": "datetime64[ns]",
    "daily_sync_end": "datetime64[ns]",
}
CONTRACT_META_PK: PKCols = ["contract_key"]

RAW_DAILY_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "contract_key": "string",
    "instrument_id": "string",
    "delivery_year": "int32",
    "delivery_month": "int32",
    "open": "float64",
    "high": "float64",
    "low": "float64",
    "close": "float64",
    "volume": "float64",
    "open_interest": "float64",
    "upper_limit": "float64",
    "lower_limit": "float64",
}
RAW_DAILY_PK: PKCols = ["trade_date", "contract_key"]

RAW_60M_SCHEMA: Schema = {
    "bar_start_at": "datetime64[ns]",
    "bar_end_at": "datetime64[ns]",
    "available_at": "datetime64[ns]",
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "instrument_id": "string",
    "open": "float64",
    "high": "float64",
    "low": "float64",
    "close": "float64",
    "volume": "float64",
    "open_interest": "float64",
}
RAW_60M_PK: PKCols = ["bar_start_at", "symbol"]

DOMINANT_MAP_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "dominant_contract_key": "string",
    "dominant_contract": "string",
    "delivery_year": "int32",
    "delivery_month": "int32",
    "exit_cutoff_date": "datetime64[ns]",
    "days_to_exit": "int32",
    "is_warmup": "bool",
    "is_roll_day": "bool",
    "prev_contract_key": "string",
    "prev_contract": "string",
    "roll_reason": "string",
    "signal_confirm_date": "datetime64[ns]",
    "status": "string",
}
DOMINANT_MAP_PK: PKCols = ["trade_date", "symbol"]

SIGNAL_BARS_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "dominant_contract_key": "string",
    "dominant_contract": "string",
    "open_raw": "float64",
    "high_raw": "float64",
    "low_raw": "float64",
    "close_raw": "float64",
    "roll_diff": "float64",
    "roll_ratio": "float64",
    "open_adj": "float64",
    "high_adj": "float64",
    "low_adj": "float64",
    "close_adj": "float64",
    "close_ratio_adj": "float64",
    "cum_diff_offset": "float64",
    "volume": "float64",
    "open_interest": "float64",
    "is_roll_day": "bool",
    "is_warmup": "bool",
    "status": "string",
}
SIGNAL_BARS_PK: PKCols = ["trade_date", "symbol"]

REAL_RETURNS_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "dominant_contract_key": "string",
    "dominant_contract": "string",
    "prev_contract_key": "string",
    "prev_contract": "string",
    "is_warmup": "bool",
    "is_roll_day": "bool",
    "gross_ret": "float64",
    "roll_cost": "float64",
    "real_ret": "float64",
    "return_status": "string",
    "close_raw": "float64",
    "multiplier": "float64",
    "notional_per_lot": "float64",
    "turnover_est_cny": "float64",
    "days_to_exit": "int32",
}
REAL_RETURNS_PK: PKCols = ["trade_date", "symbol"]

TERM_STRUCTURE_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "near_contract_key": "string",
    "near_contract": "string",
    "far_contract_key": "string",
    "far_contract": "string",
    "near_close": "float64",
    "far_close": "float64",
    "days_between": "int32",
    "roll_yield": "float64",
    "available_at": "datetime64[ns]",
    "source": "string",
}
TERM_STRUCTURE_PK: PKCols = ["trade_date", "symbol"]

WAREHOUSE_RECEIPTS_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "raw_symbol": "string",
    "warehouse_receipt": "float64",
    "receipt_chg": "float64",
    "available_at": "datetime64[ns]",
    "source": "string",
}
WAREHOUSE_RECEIPTS_PK: PKCols = ["trade_date", "symbol"]

BROKER_POSITIONS_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "raw_symbol": "string",
    "aggregation_scope": "string",
    "long_oi_top20": "float64",
    "short_oi_top20": "float64",
    "long_oi_chg_top20": "float64",
    "short_oi_chg_top20": "float64",
    "broker_net_long": "float64",
    "broker_net_long_chg": "float64",
    "vol_top20": "float64",
    "available_at": "datetime64[ns]",
    "source": "string",
}
BROKER_POSITIONS_PK: PKCols = ["trade_date", "symbol"]

SPOT_BASIS_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "symbol": "string",
    "raw_symbol": "string",
    "spot_price": "float64",
    "near_contract": "string",
    "near_price": "float64",
    "dom_contract": "string",
    "dom_price": "float64",
    "near_basis": "float64",
    "dom_basis": "float64",
    "near_basis_rate": "float64",
    "dom_basis_rate": "float64",
    "available_at": "datetime64[ns]",
    "source": "string",
}
SPOT_BASIS_PK: PKCols = ["trade_date", "symbol"]


def _coerce_bool_value(value: Any) -> bool:
    """Coerce a scalar value to bool for schema enforcement."""
    if value is None or value is pd.NA:
        return False
    try:
        if pd.isna(value):
            return False
    except (TypeError, ValueError):
        pass
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"true", "1", "yes", "y", "t"}:
            return True
        if text in {"false", "0", "no", "n", "f", ""}:
            return False
        return bool(text)
    return bool(value)


def _cast_series(series: pd.Series, dtype: str) -> pd.Series:
    """Cast a single Series to the requested schema dtype."""
    s = series
    dtype_str = str(dtype).strip()
    lower = dtype_str.lower()

    if lower in {"string", "str"} or lower.startswith("string["):
        target = "string" if lower in {"string", "str"} else dtype_str
        return s.astype(target)

    if lower.startswith("datetime64"):
        try:
            dt = pd.to_datetime(s, errors="coerce")
        except (TypeError, ValueError):
            dt = pd.Series(pd.NaT, index=s.index, dtype="datetime64[ns]")
        if isinstance(dt.dtype, pd.DatetimeTZDtype):
            # Schema datetime columns are Asia/Shanghai local wall-clock,
            # stored as timezone-naive datetime64[ns].
            dt = dt.dt.tz_convert(_SHANGHAI_TZ).dt.tz_localize(None)
        if lower in {"datetime64", "datetime64[ns]"}:
            # pandas 3.x may infer microsecond resolution; force nanoseconds.
            return dt.astype("datetime64[ns]")
        return dt.astype(dtype_str)

    if lower in {"bool", "boolean"}:
        target = "bool" if lower == "bool" else "boolean"
        if pd.api.types.is_bool_dtype(s.dtype):
            if lower == "boolean":
                return s.astype("boolean")
            return s.fillna(False).astype("bool")
        if pd.api.types.is_numeric_dtype(s.dtype):
            if lower == "boolean":
                return s.map(lambda v: pd.NA if pd.isna(v) else bool(v)).astype("boolean")
            return (s.fillna(0) != 0).astype("bool")
        return s.map(_coerce_bool_value).astype(target)

    if lower.startswith(("int", "uint")):
        num = pd.to_numeric(s, errors="coerce")
        return num.replace([math.inf, -math.inf], float("nan")).fillna(0).astype(dtype_str)

    if lower.startswith("float"):
        num = pd.to_numeric(s, errors="coerce")
        return num.astype(dtype_str)

    return s.astype(dtype_str)


def empty_dataframe(schema: Schema) -> pd.DataFrame:
    """Return an empty DataFrame with exact schema columns and dtypes."""
    if not isinstance(schema, Mapping):
        raise TypeError("schema must be a mapping of column name -> dtype")
    return pd.DataFrame({col: pd.Series(dtype=dtype) for col, dtype in schema.items()})


def enforce_schema(df: pd.DataFrame, schema: Schema) -> pd.DataFrame:
    """Return a copy of ``df`` with exactly ``schema`` columns, order and dtypes.

    - Missing columns are added with missing values (0/False for non-nullable
      int/bool, NA/NaT/NaN otherwise).
    - Extra columns are dropped.
    - Timezone-aware datetimes are converted to Asia/Shanghai wall-clock and
      stored as timezone-naive ``datetime64[ns]``.
    - pandas 3.0 StringDtype is preserved (``string``).
    """
    if not isinstance(schema, Mapping):
        raise TypeError("schema must be a mapping of column name -> dtype")
    if not isinstance(df, pd.DataFrame):
        df = pd.DataFrame(df)

    if df.empty and len(df.columns) == 0:
        return empty_dataframe(schema)

    n_rows = len(df.index)
    casted: dict[str, pd.Series] = {}
    for col in schema:
        if col in df.columns:
            src = df[col]
            if isinstance(src, pd.DataFrame):
                src = src.iloc[:, 0]
        else:
            src = pd.Series([None] * n_rows, index=df.index, dtype="object")
        cast_series = _cast_series(src, schema[col])
        casted[col] = cast_series.reset_index(drop=True)

    out = pd.DataFrame(casted)
    out.index = df.index
    return out


# =============================================================================
# 2. Contract identity and delivery parsing
# =============================================================================

def _coerce_timestamp(value: Any) -> pd.Timestamp | None:
    """Coerce a scalar date-like value to Shanghai-naive midnight Timestamp."""
    if value is None or value is pd.NaT:
        return None
    if not isinstance(value, (str, bytes, pd.Timestamp, _dt.datetime, _dt.date)):
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
    try:
        ts = pd.Timestamp(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(ts):
        return None
    if ts.tzinfo is not None:
        ts = ts.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    return ts.normalize()


def _validate_delivery_year_month(delivery_year: int, delivery_month: int) -> tuple[int, int]:
    year = int(delivery_year)
    month = int(delivery_month)
    if year <= 0:
        raise ValueError(f"delivery_year must be positive, got {delivery_year!r}")
    if not 1 <= month <= 12:
        raise ValueError(f"delivery_month must be in 1..12, got {delivery_month!r}")
    return year, month


def make_contract_key(
    exchange: str,
    symbol: str,
    delivery_year: int,
    delivery_month: int,
) -> str:
    """Build global unique contract key: ``EXCHANGE.symbol.YYYYMM``."""
    ex = str(exchange).strip().upper()
    sym = str(symbol).strip()
    if not ex or not sym:
        raise ValueError("exchange and symbol must be non-empty")
    year, month = _validate_delivery_year_month(delivery_year, delivery_month)
    return f"{ex}.{sym}.{year:04d}{month:02d}"


def delivery_month_start(delivery_year: int, delivery_month: int) -> pd.Timestamp:
    """Return the first calendar day of the delivery month."""
    year, month = _validate_delivery_year_month(delivery_year, delivery_month)
    return pd.Timestamp(year=year, month=month, day=1)


def compute_exit_cutoff_date(
    delivery_year: int,
    delivery_month: int,
    last_trade_date: Any = None,
) -> pd.Timestamp:
    """Compute ``min(delivery_month_start, last_trade_date)``.

    If ``last_trade_date`` is missing/NaT, returns the delivery month start.
    ``last_trade_date`` may be timezone-aware; it is converted to an
    Asia/Shanghai calendar date before comparison.
    """
    month_start = delivery_month_start(delivery_year, delivery_month)
    ltd = _coerce_timestamp(last_trade_date)
    if ltd is None:
        return month_start
    return min(month_start, ltd)


def parse_contract_delivery(
    instrument_id: str,
    exchange: str,
    min_trade_date: Any = None,
    max_trade_date: Any = None,
) -> tuple[int, int] | None:
    """Parse ``(delivery_year, delivery_month)`` from a TqSdk instrument id.

    Strictly supports:
    - SHFE / DCE / INE / GFEX: 4-digit ``YYMM`` (e.g. ``SHFE.rb2701``).
    - CZCE: 3-digit ``YMM`` (e.g. ``CZCE.TA701``), disambiguated unambiguously
      using the observed quote date interval ``[min_trade_date, max_trade_date]``.

    For CZCE, a candidate delivery year is valid iff::

        min_trade_date <= delivery_month_start + 31 days
        delivery_month_start - max_trade_date <= 450 days

    Returns ``None`` on unsupported exchanges, malformed ids, zero or multiple
    valid candidate years, or inconsistent supplied date bounds.
    """
    if not isinstance(instrument_id, str) or not isinstance(exchange, str):
        return None
    iid = instrument_id.strip()
    ex = exchange.strip().upper()
    if not iid or not ex or ex not in _SUPPORTED_EXCHANGES:
        return None

    match = _CONTRACT_ID_RE.match(iid)
    if match is None:
        return None
    prefix = match.group("prefix")
    if prefix is not None and prefix.upper() != ex:
        return None
    code = match.group("code")

    min_provided = min_trade_date is not None
    max_provided = max_trade_date is not None
    min_ts = _coerce_timestamp(min_trade_date) if min_provided else None
    max_ts = _coerce_timestamp(max_trade_date) if max_provided else None
    if min_provided and min_ts is None:
        return None
    if max_provided and max_ts is None:
        return None
    if min_ts is not None and max_ts is not None and min_ts > max_ts:
        return None

    if ex in _THREE_DIGIT_EXCHANGES:
        if len(code) != 3:
            return None
        year_digit = int(code[0])
        month = int(code[1:])
        if not 1 <= month <= 12:
            return None
        # Without both bounds the 10-year-cycle code is inherently ambiguous.
        if min_ts is None or max_ts is None:
            return None

        lower_bound = min_ts - pd.Timedelta(days=31)
        upper_bound = max_ts + pd.Timedelta(days=450)
        start_year = max(1900, lower_bound.year - 1)
        end_year = upper_bound.year + 1
        candidates: list[tuple[int, int]] = []
        for year in range(start_year, end_year + 1):
            if year % 10 != year_digit:
                continue
            month_start = pd.Timestamp(year=year, month=month, day=1)
            if lower_bound <= month_start <= upper_bound:
                candidates.append((year, month))
        if len(candidates) == 1:
            return candidates[0]
        return None

    # SHFE / DCE / INE / GFEX: strict 4-digit YYMM.
    if len(code) != 4:
        return None
    year = 2000 + int(code[:2])
    month = int(code[2:])
    if not 1 <= month <= 12:
        return None
    month_start = pd.Timestamp(year=year, month=month, day=1)

    if min_ts is not None and min_ts > month_start + pd.Timedelta(days=31):
        return None
    if max_ts is not None and month_start - max_ts > pd.Timedelta(days=450):
        return None
    return (year, month)


def build_tq_contract_id(
    exchange: str,
    symbol: str,
    delivery_year: int,
    delivery_month: int,
) -> str:
    """Build the TqSdk instrument id for a contract."""
    ex = str(exchange).strip().upper()
    sym = str(symbol).strip()
    if not ex or not sym:
        raise ValueError("exchange and symbol must be non-empty")
    if ex not in _SUPPORTED_EXCHANGES:
        raise ValueError(f"Unsupported exchange for TqSdk contract id: {exchange!r}")
    year, month = _validate_delivery_year_month(delivery_year, delivery_month)
    if ex in _THREE_DIGIT_EXCHANGES:
        code = f"{year % 10}{month:02d}"
    else:
        code = f"{year % 100:02d}{month:02d}"
    return f"{ex}.{sym}{code}"


# =============================================================================
# 3. Symbol code normalization
# =============================================================================

def normalize_symbol_code(
    raw_code: str,
    universe: Mapping[str, Any] | Iterable[Any] | None,
) -> str:
    """Map an exchange/AkShare symbol code to the canonical ``universe.yaml`` key.

    Matching is case-insensitive, e.g. ``RB -> rb``, ``SI -> si``, ``TA -> TA``.
    Supports ``load_universe()`` output, the raw ``universe.yaml`` mapping
    (with a ``symbols`` sub-mapping), or an iterable of code strings / objects
    with a ``.code`` attribute. Unknown codes are returned stripped as-is.
    """
    code = str(raw_code).strip()
    if not code:
        return code
    if universe is None:
        return code

    source: Any = universe
    if isinstance(source, Mapping) and "symbols" in source and isinstance(
        source["symbols"], Mapping
    ):
        source = source["symbols"]

    canonical_codes: list[str] = []
    if isinstance(source, Mapping):
        canonical_codes = [str(k).strip() for k in source.keys()]
    else:
        try:
            for item in source:
                if isinstance(item, str):
                    canonical_codes.append(item.strip())
                elif hasattr(item, "code"):
                    canonical_codes.append(str(getattr(item, "code")).strip())
        except TypeError:
            return code

    lookup: dict[str, str] = {}
    for canonical in canonical_codes:
        if canonical:
            lookup.setdefault(canonical.casefold(), canonical)
    return lookup.get(code.casefold(), code)


# =============================================================================
# 4. Time and futures trading-day utilities
# =============================================================================

def _as_series(values: Any) -> pd.Series:
    if isinstance(values, pd.Series):
        return values
    if isinstance(values, pd.Index):
        return pd.Series(values)
    return pd.Series(values)


def utc_ns_to_shanghai_ts(ns_series: Any) -> pd.Series:
    """Convert UTC nanosecond timestamps to Asia/Shanghai local wall-clock time.

    Returns a timezone-naive ``datetime64[ns]`` Series (the representation used
    by all Phase 1 Parquet tables).
    """
    series = _as_series(ns_series)
    if series.empty:
        out = pd.Series([], index=series.index, dtype="datetime64[ns]")
        out.name = series.name
        return out
    dt = pd.to_datetime(series, unit="ns", utc=True, errors="coerce")
    local = dt.dt.tz_convert(_SHANGHAI_TZ).dt.tz_localize(None)
    out = local.astype("datetime64[ns]")
    out.name = series.name
    return out


def utc_ns_to_shanghai_date(ns_series: Any) -> pd.Series:
    """Convert UTC nanosecond timestamps to Asia/Shanghai calendar dates.

    Returns a timezone-naive ``datetime64[ns]`` Series normalized to 00:00:00.
    """
    series = _as_series(ns_series)
    if series.empty:
        out = pd.Series([], index=series.index, dtype="datetime64[ns]")
        out.name = series.name
        return out
    dt = pd.to_datetime(series, unit="ns", utc=True, errors="coerce")
    local = dt.dt.tz_convert(_SHANGHAI_TZ)
    dates = local.dt.normalize().dt.tz_localize(None).astype("datetime64[ns]")
    dates.name = series.name
    return dates


def _prepare_calendar(trading_calendar: Any) -> pd.DatetimeIndex | None:
    """Normalize an optional trading calendar into a sorted unique DatetimeIndex."""
    if trading_calendar is None:
        return None
    if isinstance(trading_calendar, pd.DatetimeIndex):
        idx = trading_calendar
    elif isinstance(
        trading_calendar,
        (str, bytes, pd.Timestamp, _dt.datetime, _dt.date),
    ):
        idx = pd.DatetimeIndex(pd.to_datetime([trading_calendar], errors="coerce"))
    else:
        try:
            values = list(trading_calendar)
        except TypeError:
            return None
        if not values:
            return None
        idx = pd.DatetimeIndex(pd.to_datetime(values, errors="coerce"))
    if idx.tz is not None:
        idx = idx.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    idx = idx.dropna().normalize().unique().sort_values()
    if len(idx) == 0:
        return None
    return pd.DatetimeIndex(idx).astype("datetime64[ns]")


def _next_weekday(date: pd.Timestamp) -> pd.Timestamp:
    nxt = date.normalize() + pd.Timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += pd.Timedelta(days=1)
    return nxt.normalize()


def _next_scheduled_prepared(
    date: pd.Timestamp,
    cal: pd.DatetimeIndex | None,
    cal_set: set[pd.Timestamp] | None = None,
) -> pd.Timestamp:
    if cal is None:
        return _next_weekday(date)
    pos = int(cal.searchsorted(date, side="right"))
    if pos >= len(cal):
        raise ValueError(
            f"trading_calendar has no scheduled trading date after {date.date().isoformat()}"
        )
    return pd.Timestamp(cal[pos]).normalize()


def next_scheduled_trading_date(
    trade_date: Any,
    trading_calendar: Any = None,
) -> pd.Timestamp:
    """Return the next scheduled trading date strictly after ``trade_date``.

    If ``trading_calendar`` is provided, returns the smallest calendar date
    greater than ``trade_date``. Otherwise returns the next Monday-Friday
    business day.
    """
    ts = _coerce_timestamp(trade_date)
    if ts is None:
        raise ValueError(f"Invalid trade_date: {trade_date!r}")
    cal = _prepare_calendar(trading_calendar)
    return _next_scheduled_prepared(ts, cal)


def _localize_to_shanghai_series(values: Any) -> pd.Series:
    series = _as_series(values)
    if series.empty:
        return pd.Series([], index=series.index, dtype="datetime64[ns]")
    dt = pd.to_datetime(series, errors="coerce")
    if isinstance(dt.dtype, pd.DatetimeTZDtype):
        dt = dt.dt.tz_convert(_SHANGHAI_TZ).dt.tz_localize(None)
    return dt.astype("datetime64[ns]")


def _infer_single_trade_date(
    ts: pd.Timestamp,
    cal: pd.DatetimeIndex | None,
    cal_set: set[pd.Timestamp] | None,
) -> pd.Timestamp:
    if pd.isna(ts):
        return pd.NaT
    natural_date = ts.normalize()
    hour = ts.hour

    if hour >= 18:
        # Night session evening: belongs to the next scheduled trading day.
        return _next_scheduled_prepared(natural_date, cal, cal_set)

    if hour < 6:
        # Night session after midnight: belongs to today if today is a trading
        # day, otherwise rolls to the next scheduled trading day.
        if cal is not None and cal_set is not None:
            if natural_date in cal_set:
                return natural_date
            return _next_scheduled_prepared(natural_date, cal, cal_set)
        if natural_date.weekday() < 5:
            return natural_date
        return _next_weekday(natural_date)

    # White session (08:00-18:00; the 06:00-08:00 pre-open gap also maps to the
    # same natural calendar day).
    return natural_date


def infer_futures_trade_date(
    bar_start_at: Any,
    trading_calendar: Any = None,
) -> pd.Series | pd.Timestamp:
    """Infer the futures ``trade_date`` for an Asia/Shanghai local bar timestamp.

    Rules:
    - White session (``08:00 <= hour < 18:00``): same natural day.
    - Night session evening (``hour >= 18:00``): next scheduled trading day.
    - Night session after midnight (``hour < 06:00``): same day if it is a
      trading day, otherwise the next scheduled trading day.

    Accepts a scalar timestamp (returns ``pd.Timestamp``) or a Series/list of
    timestamps (returns a timezone-naive ``datetime64[ns]`` Series aligned to
    the input index).
    """
    cal = _prepare_calendar(trading_calendar)
    cal_set: set[pd.Timestamp] | None = set(cal) if cal is not None else None

    if pd.api.types.is_scalar(bar_start_at):
        ts = _coerce_timestamp(bar_start_at)
        if ts is None:
            return pd.NaT
        # Preserve clock time for session inference (do not normalize here).
        raw_ts = pd.Timestamp(bar_start_at)
        if raw_ts.tzinfo is not None:
            raw_ts = raw_ts.tz_convert(_SHANGHAI_TZ).tz_localize(None)
        return _infer_single_trade_date(raw_ts, cal, cal_set)

    local = _localize_to_shanghai_series(bar_start_at)
    if local.empty:
        out = pd.Series([], index=local.index, dtype="datetime64[ns]")
        if isinstance(bar_start_at, pd.Series):
            out.name = bar_start_at.name
        return out

    results: list[pd.Timestamp] = []
    for ts in local:
        if pd.isna(ts):
            results.append(pd.NaT)
        else:
            results.append(_infer_single_trade_date(ts, cal, cal_set))
    out = pd.Series(results, index=local.index, dtype="datetime64[ns]")
    if isinstance(bar_start_at, pd.Series):
        out.name = bar_start_at.name
    return out


# =============================================================================
# 5. Settings validation
# =============================================================================

def _require_mapping(section: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(section, Mapping):
        raise ValueError(f"settings.{path} must be a mapping")
    return section


def _require_key(section: Mapping[str, Any], key: str, path: str) -> Any:
    if key not in section:
        raise ValueError(f"Missing required Phase 1 setting: {path}.{key}")
    return section[key]


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _require_number(
    section: Mapping[str, Any],
    key: str,
    path: str,
    *,
    min_value: float | None = None,
    max_value: float | None = None,
    strictly_positive: bool = False,
) -> float:
    value = _require_key(section, key, path)
    if not _is_number(value):
        raise ValueError(f"settings.{path}.{key} must be a number, got {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"settings.{path}.{key} must be finite, got {value!r}")
    if strictly_positive and number <= 0:
        raise ValueError(f"settings.{path}.{key} must be > 0, got {value!r}")
    if min_value is not None and number < min_value:
        raise ValueError(f"settings.{path}.{key} must be >= {min_value}, got {value!r}")
    if max_value is not None and number > max_value:
        raise ValueError(f"settings.{path}.{key} must be <= {max_value}, got {value!r}")
    return number


def _require_int(
    section: Mapping[str, Any],
    key: str,
    path: str,
    *,
    min_value: int | None = None,
) -> int:
    value = _require_key(section, key, path)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"settings.{path}.{key} must be an integer, got {value!r}")
    if min_value is not None and value < min_value:
        raise ValueError(f"settings.{path}.{key} must be >= {min_value}, got {value!r}")
    return value


def _require_bool(section: Mapping[str, Any], key: str, path: str) -> bool:
    value = _require_key(section, key, path)
    if not isinstance(value, bool):
        raise ValueError(f"settings.{path}.{key} must be a boolean, got {value!r}")
    return value


def _require_str(section: Mapping[str, Any], key: str, path: str) -> str:
    value = _require_key(section, key, path)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"settings.{path}.{key} must be a non-empty string, got {value!r}")
    return value


def validate_phase1_settings(settings: Mapping[str, Any]) -> Mapping[str, Any]:
    """Validate Phase 1 ``data`` / ``portfolio`` / ``backtest`` settings keys.

    Raises ``ValueError`` with a descriptive message on missing keys, bad
    types/ranges, or negative ``backtest.slippage_ticks_per_side``. Returns the
    original settings mapping on success.
    """
    if not isinstance(settings, Mapping):
        raise ValueError("settings must be a mapping")

    data = _require_mapping(_require_key(settings, "data", ""), "data")
    _require_str(data, "primary_frequency", "data")
    aux = _require_key(data, "auxiliary_frequencies", "data")
    if not isinstance(aux, (list, tuple)):
        raise ValueError(
            f"settings.data.auxiliary_frequencies must be a list, got {aux!r}"
        )
    _require_str(data, "roll_rule", "data")
    _require_int(data, "roll_confirm_days", "data", min_value=1)
    _require_number(data, "min_days_to_delivery_month", "data", min_value=0)
    _require_str(data, "signal_adjustment", "data")
    _require_str(data, "return_series", "data")

    portfolio = _require_mapping(_require_key(settings, "portfolio", ""), "portfolio")
    _require_number(portfolio, "initial_capital_cny", "portfolio", strictly_positive=True)
    _require_number(
        portfolio, "max_contract_notional_cny", "portfolio", strictly_positive=True
    )
    _require_number(portfolio, "min_daily_turnover_cny", "portfolio", min_value=0)
    _require_number(portfolio, "target_annual_vol", "portfolio", strictly_positive=True)
    _require_number(
        portfolio, "per_symbol_risk_budget", "portfolio", strictly_positive=True
    )
    _require_int(portfolio, "max_active_positions", "portfolio", min_value=1)
    _require_number(
        portfolio,
        "max_sector_risk_share",
        "portfolio",
        min_value=0.0,
        max_value=1.0,
        strictly_positive=True,
    )
    _require_number(
        portfolio, "max_notional_leverage", "portfolio", strictly_positive=True
    )
    _require_number(
        portfolio,
        "max_margin_utilization",
        "portfolio",
        min_value=0.0,
        max_value=1.0,
        strictly_positive=True,
    )
    holiday = _require_mapping(
        _require_key(portfolio, "holiday_risk_reduction", "portfolio"),
        "portfolio.holiday_risk_reduction",
    )
    _require_bool(holiday, "enabled", "portfolio.holiday_risk_reduction")
    _require_int(
        holiday,
        "days_before_long_holiday",
        "portfolio.holiday_risk_reduction",
        min_value=0,
    )
    _require_number(
        holiday,
        "target_scale",
        "portfolio.holiday_risk_reduction",
        min_value=0.0,
        max_value=1.0,
    )

    backtest = _require_mapping(_require_key(settings, "backtest", ""), "backtest")
    _require_number(backtest, "slippage_ticks_per_side", "backtest", min_value=0.0)
    _require_number(backtest, "commission_multiplier", "backtest", min_value=0.0)
    _require_bool(backtest, "enforce_limit_move_block", "backtest")
    _require_bool(backtest, "enforce_close_today_penalty", "backtest")
    _require_number(
        backtest,
        "margin_call_threshold",
        "backtest",
        min_value=0.0,
        max_value=1.0,
        strictly_positive=True,
    )

    return settings


# =============================================================================
# 6. Atomic Parquet IO and idempotent primary-key upsert
# =============================================================================

def write_parquet_atomic(
    df: pd.DataFrame,
    path: str | Path,
    schema: Schema | None = None,
) -> None:
    """Atomically write ``df`` to a Parquet file via temp file + ``os.replace``."""
    target = Path(path)
    out_df = enforce_schema(df, schema) if schema is not None else df
    if not isinstance(out_df, pd.DataFrame):
        out_df = pd.DataFrame(out_df)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp.parquet",
        dir=str(target.parent),
    )
    os.close(fd)
    try:
        out_df.to_parquet(tmp_name, index=False, engine="pyarrow")
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def read_parquet_or_empty(path: str | Path, schema: Schema) -> pd.DataFrame:
    """Read Parquet and enforce ``schema``; return an empty typed frame if absent."""
    target = Path(path)
    if not target.exists():
        return empty_dataframe(schema)
    df = pd.read_parquet(target, engine="pyarrow")
    return enforce_schema(df, schema)


def upsert_parquet(
    path: str | Path,
    new_df: pd.DataFrame,
    pk_cols: PKCols | Iterable[str],
    schema: Schema,
    sort_cols: PKCols | Iterable[str] | str | None = None,
) -> pd.DataFrame:
    """Idempotently merge ``new_df`` into ``path`` and atomically replace it.

    Rows are deduplicated by primary key with ``keep="last"`` so that newly
    supplied revisions overwrite existing rows. The merged frame is sorted by
    ``sort_cols`` (defaults to the primary key columns), then written atomically.
    Returns the merged, sorted DataFrame.
    """
    target = Path(path)
    pk = [pk_cols] if isinstance(pk_cols, str) else list(pk_cols)
    if not pk:
        raise ValueError("pk_cols must be non-empty")
    missing_pk = [col for col in pk if col not in schema]
    if missing_pk:
        raise ValueError(f"Primary key columns not in schema: {missing_pk}")

    existing = read_parquet_or_empty(target, schema)
    incoming = enforce_schema(new_df, schema)

    if existing.empty:
        merged = incoming.copy()
    elif incoming.empty:
        merged = existing.copy()
    else:
        merged = pd.concat([existing, incoming], ignore_index=True)

    merged = merged.drop_duplicates(subset=pk, keep="last").reset_index(drop=True)

    if sort_cols is None:
        sort = pk
    elif isinstance(sort_cols, str):
        sort = [sort_cols]
    else:
        sort = list(sort_cols)
    missing_sort = [col for col in sort if col not in merged.columns]
    if missing_sort:
        raise ValueError(f"Sort columns not in schema: {missing_sort}")
    if sort and not merged.empty:
        merged = merged.sort_values(by=sort, kind="mergesort", na_position="last")

    merged = merged.reset_index(drop=True)
    write_parquet_atomic(merged, target, schema=schema)
    return merged
