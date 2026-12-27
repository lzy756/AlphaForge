"""Phase 3.0 macro context: quarterly macro archive, endogenous macro panels
and the unified time-locked Phase 3 data context.

This module is intentionally self-contained with respect to alternative-data
loaders: it reads ``spot_basis.parquet`` and ``macro_anchors.parquet`` directly
with pandas/pyarrow and validates only the fields it actually needs.
"""
from __future__ import annotations

import copy
import datetime as _dt
import json
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field as dataclass_field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

from alphaforge.config import DATA_DIR, PROCESSED_DATA_DIR, load_universe
from alphaforge.data.macro_loader import MACRO_ANCHORS_SCHEMA
from alphaforge.data.schemas import empty_dataframe

if TYPE_CHECKING:
    from alphaforge.evaluator.market import Market

DEFAULT_QUARTERLY_MACRO_PATH: Path = DATA_DIR / "macro_context" / "quarterly_macro.json"

QUARTERLY_TEXT_FIELDS: tuple[str, ...] = (
    "monetary_credit",
    "real_estate_infra",
    "global_usd_rates",
    "commodity_supply_shocks",
    "market_regime",
)

ENDOGENOUS_MARKET_COLUMNS: tuple[str, ...] = (
    "copper_gold_ratio",
    "copper_gold_trend_20",
    "copper_gold_trend_60",
    "crude_oil_trend_20",
    "crude_oil_trend_60",
    "market_breadth_60d",
    "market_avg_carry",
    "market_vol_20d",
    "market_avg_corr_60d",
)

ENDOGENOUS_SECTOR_COLUMNS: tuple[str, ...] = (
    "sector_trend_20d",
    "sector_trend_60d",
    "sector_avg_carry",
)

_QUARTER_RE = re.compile(r"^\d{4}-Q[1-4]$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SCHEMA_VERSION_RE = re.compile(r"^1(?:\.\d+)*$")
_VARIANCE_REL_TOL = 1e-12
_VARIANCE_ABS_TOL = 1e-24
_DAILY_CLOSE = pd.Timedelta(hours=15, minutes=15)
_ALT_RELEASE = pd.Timedelta(hours=18)


# =============================================================================
# Date helpers
# =============================================================================

def _to_naive_timestamp(value: Any, *, field_name: str = "as_of_date") -> pd.Timestamp:
    """Parse a scalar date-like value into a Shanghai-naive Timestamp."""
    if not isinstance(value, (str, _dt.date, np.datetime64)):
        raise ValueError(f"Invalid {field_name}: {value!r}")
    try:
        ts = pd.Timestamp(value.strip() if isinstance(value, str) else value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid {field_name}: {value!r}") from exc
    if pd.isna(ts):
        raise ValueError(f"{field_name} must not be NaT")
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Shanghai").tz_localize(None)
    return ts


def _explicit_midnight(value: Any, cutoff: pd.Timestamp) -> bool:
    """A wall-clock midnight is earlier than today's releases.

    Naive normalized pandas dates remain day labels for compatibility.
    """
    if cutoff != cutoff.normalize():
        return False
    if isinstance(value, str):
        return ":" in value or "T" in value
    if isinstance(value, np.datetime64):
        return np.datetime_data(value.dtype)[0] not in {"Y", "M", "W", "D"}
    return isinstance(value, _dt.datetime) and (
        not isinstance(value, pd.Timestamp) or value.tzinfo is not None
    )


def _parse_strict_date(value: Any, *, field_name: str) -> pd.Timestamp:
    """Validate a strict ``YYYY-MM-DD`` string and return midnight Timestamp."""
    if not isinstance(value, str) or not _DATE_RE.fullmatch(value):
        raise ValueError(f"{field_name} must be a YYYY-MM-DD string, got {value!r}")
    try:
        parsed = _dt.date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name}: {value!r}") from exc
    return pd.Timestamp(parsed)


def _quarter_sort_key(quarter: str) -> tuple[int, int]:
    year, quarter_no = quarter.split("-Q")
    return int(year), int(quarter_no)


def _datetime_series_to_naive(values: Any) -> pd.Series:
    """Coerce a column to timezone-naive ``datetime64[ns]`` preserving clock time."""
    series = values if isinstance(values, pd.Series) else pd.Series(values)
    if series.empty:
        return pd.Series([], index=series.index, dtype="datetime64[ns]")
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        parsed = series
    else:
        parsed = pd.to_datetime(series.astype("string"), format="mixed", errors="coerce")
    if isinstance(parsed.dtype, pd.DatetimeTZDtype):
        parsed = parsed.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    return parsed.astype("datetime64[ns]")


# =============================================================================
# Quarterly macro archive
# =============================================================================

def validate_quarterly_macro(payload: Any) -> Mapping[str, Any]:
    """Strictly validate the quarterly macro JSON payload.

    Checks ``schema_version``, the ``quarters`` list, unique strictly ascending
    ``YYYY-Q[1-4]`` quarters, ``start_date < end_date``, ``available_at >=
    end_date`` and non-empty text fields. Returns the original mapping.
    """
    if not isinstance(payload, Mapping):
        raise ValueError("quarterly macro payload must be a JSON object")

    if "schema_version" not in payload:
        raise ValueError("quarterly macro payload missing schema_version")
    schema_version = payload["schema_version"]
    if isinstance(schema_version, bool) or schema_version is None:
        valid_version = False
    elif isinstance(schema_version, (int, float)):
        value = float(schema_version)
        valid_version = math.isfinite(value) and 1.0 <= value < 2.0
    elif isinstance(schema_version, str):
        valid_version = bool(_SCHEMA_VERSION_RE.fullmatch(schema_version.strip()))
    else:
        valid_version = False
    if not valid_version:
        raise ValueError(
            f"Unsupported quarterly macro schema_version: {schema_version!r}"
        )

    if "quarters" not in payload or not isinstance(payload["quarters"], list):
        raise ValueError("quarterly macro payload must contain a 'quarters' list")

    seen: set[str] = set()
    previous_quarter: str | None = None
    previous_key: tuple[int, int] | None = None

    for idx, record in enumerate(payload["quarters"]):
        prefix = f"quarters[{idx}]"
        if not isinstance(record, Mapping):
            raise ValueError(f"{prefix} must be a JSON object")

        required = (
            "quarter",
            "start_date",
            "end_date",
            "available_at",
            *QUARTERLY_TEXT_FIELDS,
        )
        missing = [field for field in required if field not in record]
        if missing:
            raise ValueError(f"{prefix} missing required fields: {missing}")

        quarter = record["quarter"]
        if not isinstance(quarter, str) or not _QUARTER_RE.fullmatch(quarter):
            raise ValueError(
                f"{prefix}.quarter must match YYYY-Q[1-4], got {quarter!r}"
            )
        if quarter in seen:
            raise ValueError(f"Duplicate quarter in quarterly macro: {quarter!r}")
        quarter_key = _quarter_sort_key(quarter)
        if previous_key is not None and quarter_key <= previous_key:
            raise ValueError(
                f"Quarters must be strictly ascending: {previous_quarter!r} "
                f"followed by {quarter!r}"
            )
        seen.add(quarter)
        previous_quarter = quarter
        previous_key = quarter_key

        start = _parse_strict_date(record["start_date"], field_name=f"{prefix}.start_date")
        end = _parse_strict_date(record["end_date"], field_name=f"{prefix}.end_date")
        available = _parse_strict_date(
            record["available_at"], field_name=f"{prefix}.available_at"
        )
        if not start < end:
            raise ValueError(
                f"{prefix} start_date must be strictly before end_date: "
                f"{record['start_date']!r} >= {record['end_date']!r}"
            )
        if not available >= end:
            raise ValueError(
                f"{prefix} available_at must be >= end_date: "
                f"{record['available_at']!r} < {record['end_date']!r}"
            )

        for field in QUARTERLY_TEXT_FIELDS:
            value = record[field]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(
                    f"{prefix}.{field} must be a non-empty string, got {value!r}"
                )

    return payload


def load_quarterly_macro(
    as_of_date: Any,
    path: str | Path = DEFAULT_QUARTERLY_MACRO_PATH,
) -> list[dict[str, Any]]:
    """Load quarterly macro records locked to ``available_at <= as_of_date``.

    ``as_of_date`` is required and must be a valid date. A missing archive file
    returns an empty list. Date-only cutoffs include the full calendar day.
    Intraday cutoffs treat the archive release time as 18:00 Shanghai time.
    """
    cutoff = _to_naive_timestamp(as_of_date, field_name="as_of_date")
    target = Path(path)
    if not target.is_file():
        return []
    with target.open("r", encoding="utf-8") as fh:
        try:
            payload = json.load(fh)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in {target}: {exc}") from exc
    validate_quarterly_macro(payload)
    selected: list[dict[str, Any]] = []
    intraday = cutoff != cutoff.normalize() or _explicit_midnight(as_of_date, cutoff)
    for record in payload["quarters"]:
        available = pd.Timestamp(record["available_at"])
        if intraday:
            available += _ALT_RELEASE
        if available <= cutoff:
            selected.append(copy.deepcopy(dict(record)))
    return selected


def retrieve_macro_for_windows(
    windows: Iterable[Sequence[Any]] | None,
    as_of_date: Any,
    path: str | Path = DEFAULT_QUARTERLY_MACRO_PATH,
    include_latest: bool = True,
) -> list[dict[str, Any]]:
    """Retrieve time-locked quarterly records overlapping any date window.

    All records satisfy ``available_at <= as_of_date``. When
    ``include_latest`` is true, the latest available (already completed)
    quarter is also included. Results are deduplicated and returned in
    strictly ascending quarter order.
    """
    records = load_quarterly_macro(as_of_date, path=path)
    if not records:
        return []

    parsed_windows: list[tuple[pd.Timestamp, pd.Timestamp]] = []
    if windows is not None:
        for idx, window in enumerate(windows):
            if isinstance(window, (str, bytes)):
                raise ValueError(f"windows[{idx}] must be a (start, end) pair")
            try:
                parts = list(window)
            except TypeError as exc:
                raise ValueError(f"windows[{idx}] must be a (start, end) pair") from exc
            if len(parts) != 2:
                raise ValueError(f"windows[{idx}] must have exactly two dates")
            win_start = _to_naive_timestamp(parts[0], field_name=f"windows[{idx}].start")
            win_end = _to_naive_timestamp(parts[1], field_name=f"windows[{idx}].end")
            if win_start > win_end:
                raise ValueError(
                    f"windows[{idx}] start {win_start.date()} is after end "
                    f"{win_end.date()}"
                )
            parsed_windows.append((win_start, win_end))

    chosen: dict[str, dict[str, Any]] = {}
    for record in records:
        rec_start = pd.Timestamp(record["start_date"])
        rec_end = pd.Timestamp(record["end_date"])
        if any(rec_start <= win_end and rec_end >= win_start for win_start, win_end in parsed_windows):
            chosen[record["quarter"]] = record
    if include_latest:
        latest = records[-1]
        chosen.setdefault(latest["quarter"], latest)

    return sorted(chosen.values(), key=lambda rec: _quarter_sort_key(rec["quarter"]))


# =============================================================================
# Endogenous macro panels
# =============================================================================

def _aligned_float_panel(
    panel: pd.DataFrame | None,
    index: pd.Index,
    columns: pd.Index,
) -> pd.DataFrame:
    if panel is None or not isinstance(panel, pd.DataFrame):
        return pd.DataFrame(
            np.full((len(index), len(columns)), np.nan, dtype=np.float64),
            index=index,
            columns=columns,
        )
    aligned = panel.reindex(index=index, columns=columns)
    return aligned.astype("float64")


def _series_or_nan(panel: pd.DataFrame, column: str, index: pd.Index) -> pd.Series:
    if column in panel.columns:
        return panel[column].reindex(index).astype("float64")
    return pd.Series(np.nan, index=index, dtype="float64")


def _clean_inf(series: pd.Series) -> pd.Series:
    return series.replace([np.inf, -np.inf], np.nan).astype("float64")


def _log_change(series: pd.Series, window: int) -> pd.Series:
    previous = series.shift(window)
    valid = (series > 0) & (previous > 0)
    out = np.log(series.where(valid) / previous.where(valid))
    return _clean_inf(pd.Series(out, index=series.index, dtype="float64"))


def _rolling_std(values: pd.Series, window: int) -> pd.Series:
    return values.rolling(window=window, min_periods=window).std(ddof=1)


def _standardized_momentum(close: pd.DataFrame, window: int) -> pd.DataFrame:
    previous = close.shift(window)
    momentum = close / previous.where(previous > 0) - 1.0
    previous_day = close.shift(1)
    daily_return = close / previous_day.where(previous_day > 0) - 1.0
    vol = _rolling_std(daily_return, window)
    denominator = vol.where(vol > 0) * np.sqrt(float(window))
    out = momentum / denominator
    return out.replace([np.inf, -np.inf], np.nan).astype("float64")


def _sector_matrix(panel: pd.DataFrame, sectors: Mapping[str, Any]) -> pd.DataFrame:
    """Broadcast each sector's equal-weight daily mean back to its symbols."""
    result = pd.DataFrame(
        np.full(panel.shape, np.nan, dtype=np.float64),
        index=panel.index,
        columns=panel.columns,
    )
    groups: dict[Any, list[Any]] = {}
    for column in panel.columns:
        sector = sectors.get(column)
        if sector is not None:
            groups.setdefault(sector, []).append(column)
    for columns in groups.values():
        if not columns:
            continue
        sector_mean = panel[columns].mean(axis=1, skipna=True).to_numpy(dtype=np.float64)
        for column in columns:
            result[column] = sector_mean
    return result.astype("float64")


def _average_rolling_correlation(returns: pd.DataFrame, window: int = 60) -> pd.Series:
    """Trailing 60-day average pairwise correlation of daily returns.

    The implementation extracts numpy windows and computes pairwise-complete
    statistics through small matrix products per day, avoiding slow per-pair
    pandas rolling loops. Every output value depends only on rows ``<= t``.
    """
    index = returns.index
    values = returns.to_numpy(dtype=np.float64, copy=True)
    n_rows, n_cols = values.shape
    out = np.full(n_rows, np.nan, dtype=np.float64)
    if n_rows == 0 or n_cols < 3:
        return pd.Series(out, index=index, dtype="float64")

    upper_i, upper_j = np.triu_indices(n_cols, k=1)
    for pos in range(n_rows):
        start = max(0, pos - window + 1)
        win = values[start : pos + 1]
        if win.shape[0] < 20:
            continue
        valid = np.isfinite(win)
        mask = valid.astype(np.float64)
        x = np.where(valid, win, 0.0)
        xx = x * x

        nmat = mask.T @ mask
        sx = x.T @ mask
        sxx = xx.T @ mask
        sxy = x.T @ x

        with np.errstate(divide="ignore", invalid="ignore"):
            mean_i = sx / nmat
            mean_j = sx.T / nmat
            var_i = sxx / nmat - mean_i * mean_i
            var_j = sxx.T / nmat - mean_j * mean_j
            cov = sxy / nmat - mean_i * mean_j

            scale = np.maximum(
                np.abs(sxx / nmat) + np.abs(mean_i * mean_i), _VARIANCE_ABS_TOL
            )
            var_threshold = _VARIANCE_REL_TOL * scale
            var_i_ok = var_i > var_threshold
            var_j_ok = var_j > var_threshold

            diagonal_n = np.diag(nmat)
            diagonal_var = np.diag(var_i)
            diagonal_scale = np.maximum(
                np.abs(np.diag(sxx / nmat)) + np.abs(np.diag(mean_i) ** 2),
                _VARIANCE_ABS_TOL,
            )
            column_ok = (diagonal_n >= 20) & (
                diagonal_var > _VARIANCE_REL_TOL * diagonal_scale
            )
            if int(column_ok.sum()) < 3:
                continue

            pair_ok = (
                (nmat >= 20)
                & column_ok[:, None]
                & column_ok[None, :]
                & var_i_ok
                & var_j_ok
            )
            pair_ok = pair_ok[upper_i, upper_j]
            if not pair_ok.any():
                continue
            denom = np.sqrt(var_i * var_j)
            corr = cov / denom
        pair_corr = corr[upper_i, upper_j][pair_ok]
        pair_corr = pair_corr[np.isfinite(pair_corr)]
        if pair_corr.size:
            out[pos] = float(np.clip(pair_corr, -1.0, 1.0).mean())
    return pd.Series(out, index=index, dtype="float64")


def build_endogenous_macro(
    market: Market,
) -> tuple[pd.DataFrame, dict[str, pd.DataFrame]]:
    """Build strictly causal endogenous market/sector macro panels.

    The output depends only on rows up to each date, so prefix truncation of
    the input market yields bit-for-bit identical prefixes.
    """
    close = market.close.astype("float64")
    index = close.index
    columns = close.columns

    notional = _aligned_float_panel(market.notional, index, columns)
    multiplier = _aligned_float_panel(market.multiplier, index, columns)
    carry = _aligned_float_panel(market.carry, index, columns).replace([np.inf, -np.inf], np.nan)
    gross = _aligned_float_panel(market.gross, index, columns)

    cu_notional = _series_or_nan(notional, "cu", index)
    au_notional = _series_or_nan(notional, "au", index)
    cu_mult = _series_or_nan(multiplier, "cu", index)
    au_mult = _series_or_nan(multiplier, "au", index)
    cu_price = cu_notional / cu_mult.where(cu_mult > 0)
    au_price = au_notional / au_mult.where(au_mult > 0)
    copper_gold_ratio = _clean_inf(cu_price / au_price.where(au_price > 0))

    copper_gold_trend_20 = _log_change(copper_gold_ratio, 20)
    copper_gold_trend_60 = _log_change(copper_gold_ratio, 60)

    sc = _series_or_nan(close, "sc", index)
    sc_ma20 = sc.rolling(window=20, min_periods=20).mean()
    sc_ma60 = sc.rolling(window=60, min_periods=60).mean()
    crude_oil_trend_20 = _clean_inf(sc / sc_ma20.where(sc_ma20 != 0) - 1.0)
    crude_oil_trend_60 = _clean_inf(sc / sc_ma60.where(sc_ma60 != 0) - 1.0)

    ma60 = close.rolling(window=60, min_periods=60).mean()
    breadth_valid = close.notna() & ma60.notna()
    breadth_count = breadth_valid.sum(axis=1).astype("float64")
    breadth_above = ((close > ma60) & breadth_valid).sum(axis=1).astype("float64")
    market_breadth_60d = (breadth_above / breadth_count.where(breadth_count > 0)).astype(
        "float64"
    )

    market_avg_carry = carry.mean(axis=1, skipna=True).astype("float64")
    equal_weight_return = gross.mean(axis=1, skipna=True).astype("float64")
    market_vol_20d = _clean_inf(_rolling_std(equal_weight_return, 20) * np.sqrt(252.0))
    market_avg_corr_60d = _average_rolling_correlation(gross, window=60)

    series_map = {
        "copper_gold_ratio": copper_gold_ratio,
        "copper_gold_trend_20": copper_gold_trend_20,
        "copper_gold_trend_60": copper_gold_trend_60,
        "crude_oil_trend_20": crude_oil_trend_20,
        "crude_oil_trend_60": crude_oil_trend_60,
        "market_breadth_60d": market_breadth_60d,
        "market_avg_carry": market_avg_carry,
        "market_vol_20d": market_vol_20d,
        "market_avg_corr_60d": market_avg_corr_60d,
    }
    endogenous_market = pd.DataFrame(
        {
            name: series_map[name].to_numpy(dtype=np.float64)
            for name in ENDOGENOUS_MARKET_COLUMNS
        },
        index=index,
        columns=list(ENDOGENOUS_MARKET_COLUMNS),
    ).astype("float64")

    sectors = market.sectors
    standardized_20 = _standardized_momentum(close, 20)
    standardized_60 = _standardized_momentum(close, 60)
    endogenous_sector = {
        "sector_trend_20d": _sector_matrix(standardized_20, sectors),
        "sector_trend_60d": _sector_matrix(standardized_60, sectors),
        "sector_avg_carry": _sector_matrix(carry, sectors),
    }
    return endogenous_market, endogenous_sector


# =============================================================================
# Time-locked Phase 3 data context
# =============================================================================

@dataclass(frozen=True)
class Phase3Context:
    as_of_date: pd.Timestamp
    market: Market
    spot_basis_rate: pd.DataFrame
    macro_anchors: pd.DataFrame
    endogenous_market: pd.DataFrame
    endogenous_sector: dict[str, pd.DataFrame]
    quarterly_macro: list[dict[str, Any]]
    project_basis_rate: pd.DataFrame = dataclass_field(default_factory=pd.DataFrame)


def _empty_aligned_close_panel(market: Market) -> pd.DataFrame:
    return pd.DataFrame(
        np.full(market.close.shape, np.nan, dtype=np.float64),
        index=market.close.index,
        columns=market.close.columns,
    )


def _read_alt_table(
    path: Path,
    cutoff: pd.Timestamp,
    required_columns: Sequence[str],
) -> pd.DataFrame:
    import pyarrow.parquet as pq

    parquet_file = pq.ParquetFile(path)
    names = list(parquet_file.schema_arrow.names)
    missing = [column for column in required_columns if column not in names]
    if missing:
        raise ValueError(f"{path} 缺少必要字段: {missing}")

    trade_field = parquet_file.schema_arrow.field("trade_date")
    import pyarrow as pa

    temporal = pa.types.is_timestamp(trade_field.type) or pa.types.is_date(trade_field.type)
    if temporal:
        frame = pd.read_parquet(
            path,
            engine="pyarrow",
            filters=[("trade_date", "<=", cutoff)],
        )
    else:
        frame = pd.read_parquet(path, engine="pyarrow")
    return frame


def _released_alt_rows(
    trade_date: pd.Series, available_at: pd.Series, cutoff: pd.Timestamp
) -> pd.Series:
    day = cutoff.normalize()
    released = available_at <= trade_date + _ALT_RELEASE
    if cutoff != day:
        released &= available_at <= cutoff
    return (trade_date <= day) & released


def _load_basis_rate(
    root: Path,
    cutoff: pd.Timestamp,
    market: Market,
    filename: str,
) -> pd.DataFrame:
    path = root / "alt" / filename
    if not path.is_file():
        return _empty_aligned_close_panel(market)
    frame = _read_alt_table(
        path,
        cutoff.normalize(),
        required_columns=("trade_date", "symbol", "dom_basis_rate", "available_at"),
    )
    if frame.empty:
        return _empty_aligned_close_panel(market)

    trade_date = _datetime_series_to_naive(frame["trade_date"]).dt.normalize()
    available_at = _datetime_series_to_naive(frame["available_at"])
    keep = _released_alt_rows(trade_date, available_at, cutoff)
    frame = frame.loc[keep].copy()
    if frame.empty:
        return _empty_aligned_close_panel(market)

    frame["trade_date"] = trade_date.loc[keep].to_numpy()
    frame["dom_basis_rate"] = pd.to_numeric(
        frame["dom_basis_rate"], errors="coerce"
    ).astype("float64")
    frame["symbol"] = frame["symbol"].astype("string")
    frame = frame.loc[frame["symbol"].notna() & (frame["symbol"] != "")].copy()
    if frame.empty:
        return _empty_aligned_close_panel(market)
    frame = frame.drop_duplicates(subset=["trade_date", "symbol"], keep="last")
    pivot = frame.pivot(index="trade_date", columns="symbol", values="dom_basis_rate")
    aligned = pivot.reindex(index=market.close.index, columns=market.close.columns)
    return aligned.astype("float64")


def _load_spot_basis_rate(root: Path, cutoff: pd.Timestamp, market: Market) -> pd.DataFrame:
    return _load_basis_rate(root, cutoff, market, "spot_basis.parquet")


def _load_project_basis_rate(root: Path, cutoff: pd.Timestamp, market: Market) -> pd.DataFrame:
    return _load_basis_rate(root, cutoff, market, "project_basis.parquet")


def _load_macro_anchors(root: Path, cutoff: pd.Timestamp, market: Market) -> pd.DataFrame:
    path = root / "alt" / "macro_anchors.parquet"
    if not path.is_file():
        return empty_dataframe(MACRO_ANCHORS_SCHEMA).set_index("trade_date").reindex(
            market.close.index
        )

    frame = _read_alt_table(
        path,
        cutoff.normalize(),
        required_columns=("trade_date", "available_at", "dxy_lag1", "dxy_source_date"),
    )
    if frame.empty:
        result = frame.drop(columns=["trade_date"], errors="ignore")
        result.index = pd.DatetimeIndex([], name="trade_date")
        return result.reindex(market.close.index)

    trade_date = _datetime_series_to_naive(frame["trade_date"]).dt.normalize()
    available_at = _datetime_series_to_naive(frame["available_at"])
    keep = _released_alt_rows(trade_date, available_at, cutoff)
    frame = frame.loc[keep].copy()
    if frame.empty:
        result = frame.drop(columns=["trade_date"], errors="ignore")
        result.index = pd.DatetimeIndex([], name="trade_date")
        return result.reindex(market.close.index)

    trade_norm = trade_date.loc[keep]
    raw_source = frame["dxy_source_date"]
    source_norm = _datetime_series_to_naive(raw_source).dt.normalize()
    needs_source = raw_source.notna() | frame["dxy_lag1"].notna()
    violation = needs_source & (source_norm.isna() | (source_norm >= trade_norm))
    if violation.any():
        bad_index = int(np.flatnonzero(violation.to_numpy())[0])
        bad_trade = trade_norm.iloc[bad_index]
        bad_source = raw_source.iloc[bad_index]
        raise ValueError(
            "macro_anchors 校验失败: DXY 值必须有有效的 dxy_source_date，"
            "且来源日期必须严格小于 trade_date，"
            f"发现 {bad_trade.date()} 的 dxy_source_date={bad_source}"
        )

    frame["trade_date"] = trade_norm.to_numpy()
    frame["available_at"] = available_at.loc[keep].to_numpy()
    frame["dxy_source_date"] = source_norm.to_numpy()
    frame = frame.drop_duplicates(subset=["trade_date"], keep="last")
    indexed = frame.set_index("trade_date")
    indexed.index.name = "trade_date"
    return indexed.reindex(market.close.index)


def load_phase3_context(
    root: str | Path | None = None,
    as_of_date: Any = None,
    macro_context_path: str | Path = DEFAULT_QUARTERLY_MACRO_PATH,
    exclude_dce_2015: bool = False,
) -> Phase3Context:
    """Load a strictly time-locked Phase 3 data context.

    All Parquet reads for the core market tables are filtered at the Parquet
    scan layer before preparation. An omitted ``as_of_date`` keeps the legacy
    Phase 2 validation-end default; an explicit ``as_of_date`` is honored even
    after 2023 without clamping. A date-only cutoff includes the full day.
    An intraday cutoff includes that day's bars from 15:15 onward and limits
    alternative data to what has already been released by the actual Shanghai
    cutoff, never later than each trade date's 18:00 ceiling.
    """
    from alphaforge.evaluator.market import INPUTS, KEY, bounds, prepare

    start, validation_end = bounds()
    if as_of_date is None:
        cutoff = validation_end
    else:
        cutoff = _to_naive_timestamp(as_of_date, field_name="as_of_date")
    if cutoff < start:
        raise ValueError(
            f"as_of_date {cutoff.date()} is before research start {start.date()}"
        )

    # Explicit research dates use a single, continuous timeline. Never silently
    # substitute the frozen Phase 2 data if the rolling lake is unavailable.
    if root is None:
        rolling = PROCESSED_DATA_DIR / "rolling"
        root = PROCESSED_DATA_DIR
        if as_of_date is not None and (
            cutoff.normalize() > validation_end or (rolling / "coverage.json").exists()
        ):
            root = rolling
    root_path = Path(root)
    missing = [name for name in INPUTS if not (root_path / f"{name}.parquet").is_file()]
    if missing:
        raise FileNotFoundError(f"{root_path} 缺少 Parquet 文件 " + ", ".join(missing))
    day = cutoff.normalize()
    before_close = _explicit_midnight(as_of_date, cutoff) or day < cutoff < day + _DAILY_CLOSE
    filters = [("trade_date", ">=", start), ("trade_date", "<" if before_close else "<=", day)]
    gaps = root_path / "gap_execution.parquet"
    dce = {k for k, v in load_universe().items() if v.exchange == "DCE"}

    def read(path: Path, columns: Sequence[str] | None = None) -> pd.DataFrame:
        frame = pd.read_parquet(
            path,
            engine="pyarrow",
            columns=columns,
            filters=filters,
        )
        if exclude_dce_2015 and not frame.empty:
            frame = frame.loc[
                ~(frame.symbol.isin(dce) & frame.trade_date.dt.year.eq(2015))
            ]
        return frame

    frames = [read(root_path / f"{name}.parquet", KEY + cols) for name, cols in INPUTS.items()]
    market = prepare(
        *frames,
        events=read(gaps) if gaps.is_file() else None,
        cutoff=cutoff,
    )
    spot_basis_rate = _load_spot_basis_rate(root_path, cutoff, market)
    project_basis_rate = _load_project_basis_rate(root_path, cutoff, market)
    macro_anchors = _load_macro_anchors(root_path, cutoff, market)
    endogenous_market, endogenous_sector = build_endogenous_macro(market)

    quarterly_macro = load_quarterly_macro(
        cutoff if as_of_date is None else as_of_date, path=macro_context_path
    )

    return Phase3Context(
        as_of_date=cutoff,
        market=market,
        spot_basis_rate=spot_basis_rate,
        macro_anchors=macro_anchors,
        endogenous_market=endogenous_market,
        endogenous_sector=endogenous_sector,
        quarterly_macro=quarterly_macro,
        project_basis_rate=project_basis_rate,
    )


__all__ = [
    "DEFAULT_QUARTERLY_MACRO_PATH",
    "ENDOGENOUS_MARKET_COLUMNS",
    "ENDOGENOUS_SECTOR_COLUMNS",
    "Phase3Context",
    "QUARTERLY_TEXT_FIELDS",
    "build_endogenous_macro",
    "load_phase3_context",
    "load_quarterly_macro",
    "retrieve_macro_for_windows",
    "validate_quarterly_macro",
]
