"""Phase 1 data quality checks and 10w dynamic executable pool reports.

This module is intentionally self-contained on top of ``schemas.py`` and
``config.py``:

- ``evaluate_data_quality`` scans raw / processed Parquet tables, builds
  per-symbol coverage & quality statistics, validates the three 10w capital
  red-lines from ``settings.yaml`` and returns a JSON-safe summary dict.
- ``render_quality_markdown`` renders a readable Chinese Markdown report.
- ``generate_quality_report`` atomically writes
  ``reports/data_quality_report.md`` and ``reports/data_quality_summary.json``.
"""
from __future__ import annotations

import datetime as _dt
import json
import math
import os
import tempfile
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pandas as pd

from alphaforge.config import (
    PROCESSED_DATA_DIR,
    RAW_DATA_DIR,
    REPORTS_DIR,
    SymbolSpec,
    load_settings,
    load_universe,
)
from alphaforge.data.historical_ticks import resolve_tick_size
from alphaforge.data.schemas import (
    BROKER_POSITIONS_SCHEMA,
    CONTRACT_META_SCHEMA,
    DOMINANT_MAP_PK,
    DOMINANT_MAP_SCHEMA,
    RAW_60M_SCHEMA,
    RAW_DAILY_SCHEMA,
    REAL_RETURNS_PK,
    REAL_RETURNS_SCHEMA,
    SIGNAL_BARS_PK,
    SIGNAL_BARS_SCHEMA,
    SPOT_BASIS_SCHEMA,
    TERM_STRUCTURE_SCHEMA,
    WAREHOUSE_RECEIPTS_SCHEMA,
    empty_dataframe,
    normalize_symbol_code,
    read_parquet_or_empty,
)

__all__ = [
    "evaluate_data_quality",
    "render_quality_markdown",
    "generate_quality_report",
]

_SHANGHAI_TZ = "Asia/Shanghai"
_SHANGHAI_OFFSET = _dt.timezone(_dt.timedelta(hours=8))
_DAYS_PER_YEAR = 365.25
_MATURITY_YEARS = 8.0

_DEFAULT_MAX_CONTRACT_NOTIONAL_CNY = 65_000.0
_DEFAULT_MIN_DAILY_TURNOVER_CNY = 500_000_000.0
_DEFAULT_MIN_DAYS_TO_DELIVERY_MONTH = 30.0
_DEFAULT_INITIAL_CAPITAL_CNY = 100_000.0

_STATUS_KEYS = ("warmup", "ok", "missing_bar", "no_eligible_contract")
_RETURN_STATUS_KEYS = (
    "warmup",
    "ok",
    "roll_ok",
    "missing_old_leg",
    "missing_new_leg",
    "invalid_price",
    "missing_bar",
    "no_eligible_contract",
)
_VALID_RETURN_STATUSES = frozenset({"ok", "roll_ok"})
_MISSING_RETURN_STATUSES = frozenset(
    {
        "warmup",
        "missing_bar",
        "missing_old_leg",
        "missing_new_leg",
        "invalid_price",
        "no_eligible_contract",
    }
)

_ALT_TABLES: tuple[tuple[str, dict[str, str]], ...] = (
    ("term_structure", TERM_STRUCTURE_SCHEMA),
    ("warehouse_receipts", WAREHOUSE_RECEIPTS_SCHEMA),
    ("broker_positions", BROKER_POSITIONS_SCHEMA),
    ("spot_basis", SPOT_BASIS_SCHEMA),
)
_ALT_LABELS = {
    "term_structure": "期限结构",
    "warehouse_receipts": "仓单库存",
    "broker_positions": "前20席位持仓",
    "spot_basis": "现货基差",
}

# Exchange listing dates for recent / well-known contracts (used only to
# describe "since listing" coverage of newer symbols; maturity is still based
# on actual observed coverage years first).
_KNOWN_LISTING_DATES: dict[str, str] = {
    "sc": "2018-03-26",
    "sp": "2018-11-27",
    "eg": "2018-12-10",
    "UR": "2019-08-09",
    "eb": "2019-09-26",
    "SA": "2019-12-06",
    "pg": "2020-03-30",
    "lu": "2020-06-22",
    "PF": "2020-10-12",
    "lh": "2021-01-08",
    "PK": "2021-02-01",
    "si": "2022-12-22",
    "ao": "2023-06-19",
    "lc": "2023-07-21",
    "br": "2023-07-28",
    "AP": "2017-12-22",
}
_KNOWN_LISTING_DATES_CASEFOLD = {
    key.casefold(): value for key, value in _KNOWN_LISTING_DATES.items()
}


# =============================================================================
# Generic helpers
# =============================================================================

def _now_shanghai() -> _dt.datetime:
    return _dt.datetime.now(_SHANGHAI_OFFSET)


def _today_shanghai_ts() -> pd.Timestamp:
    return pd.Timestamp(_now_shanghai().date())


def _to_date_ts(value: Any) -> pd.Timestamp | None:
    """Coerce a scalar date-like value to a timezone-naive midnight Timestamp."""
    if value is None or value is pd.NaT:
        return None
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


def _date_str(value: Any) -> str | None:
    ts = _to_date_ts(value)
    return ts.strftime("%Y-%m-%d") if ts is not None else None


def _finite_float(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _finite_int(value: Any) -> int | None:
    number = _finite_float(value)
    if number is None:
        return None
    return int(round(number))


def _clean_str(value: Any) -> str | None:
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    return text or None


def _json_safe(value: Any) -> Any:
    """Recursively convert pandas / numpy scalars and NaN to JSON-safe values."""
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int,)):
        return int(value)
    if isinstance(value, float):
        return float(value) if math.isfinite(value) else None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    if isinstance(value, Path):
        return str(value)
    # numpy scalar types
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        try:
            return _json_safe(value.item())
        except (TypeError, ValueError):
            pass
    return value


def _coerce_universe(universe: Any) -> dict[str, SymbolSpec]:
    if universe is None:
        return load_universe()
    if isinstance(universe, Mapping) and "symbols" in universe and isinstance(
        universe["symbols"], Mapping
    ):
        source = universe["symbols"]
    elif isinstance(universe, Mapping):
        source = universe
    else:
        raise TypeError("universe must be a mapping of symbol -> SymbolSpec")

    out: dict[str, SymbolSpec] = {}
    for code, meta in source.items():
        canonical = str(code)
        if isinstance(meta, SymbolSpec):
            out[canonical] = meta
        elif isinstance(meta, Mapping):
            out[canonical] = SymbolSpec(
                code=canonical,
                name=str(meta.get("name", canonical)),
                exchange=str(meta.get("exchange", "")),
                sector=str(meta.get("sector", "")),
                multiplier=float(meta.get("multiplier", 0.0) or 0.0),
                tick_size=float(meta.get("tick_size", 0.0) or 0.0),
                has_night=bool(meta.get("has_night", False)),
                research_pool=bool(meta.get("research_pool", True)),
                exec_pool_100k_hint=bool(meta.get("exec_pool_100k_hint", False)),
                note=str(meta.get("note", "")),
            )
        elif hasattr(meta, "code"):
            out[canonical] = meta
    return out


def _resolve_symbols(symbols: Any, universe: Mapping[str, SymbolSpec]) -> list[str]:
    if symbols is None:
        return [code for code, spec in universe.items() if getattr(spec, "research_pool", True)]

    if isinstance(symbols, str):
        raw_items: Iterable[Any] = [part.strip() for part in symbols.split(",") if part.strip()]
    else:
        try:
            raw_items = list(symbols)
        except TypeError:
            raw_items = [symbols]

    out: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        if isinstance(item, str):
            raw = item.strip()
        elif hasattr(item, "code"):
            raw = str(item.code).strip()
        else:
            raw = str(item).strip()
        if not raw:
            continue
        canonical = normalize_symbol_code(raw, universe)
        marker = canonical.casefold()
        if marker in seen:
            continue
        seen.add(marker)
        out.append(canonical)
    return out


def _resolve_thresholds(settings: Any) -> dict[str, float]:
    if settings is None:
        settings = load_settings()
    if not isinstance(settings, Mapping):
        raise ValueError("settings must be a mapping")

    portfolio = settings.get("portfolio", {})
    if not isinstance(portfolio, Mapping):
        raise ValueError("settings.portfolio must be a mapping")
    data = settings.get("data", {})
    if not isinstance(data, Mapping):
        raise ValueError("settings.data must be a mapping")

    raw_values = {
        "max_contract_notional_cny": (
            portfolio,
            "max_contract_notional_cny",
            _DEFAULT_MAX_CONTRACT_NOTIONAL_CNY,
        ),
        "min_daily_turnover_cny": (
            portfolio,
            "min_daily_turnover_cny",
            _DEFAULT_MIN_DAILY_TURNOVER_CNY,
        ),
        "min_days_to_delivery_month": (
            data,
            "min_days_to_delivery_month",
            _DEFAULT_MIN_DAYS_TO_DELIVERY_MONTH,
        ),
        "initial_capital_cny": (
            portfolio,
            "initial_capital_cny",
            _DEFAULT_INITIAL_CAPITAL_CNY,
        ),
    }

    resolved: dict[str, float] = {}
    for target_key, (section, key, default) in raw_values.items():
        if key not in section:
            resolved[target_key] = float(default)
            continue
        raw = section[key]
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError(f"settings.{target_key} must be numeric, got {raw!r}")
        number = float(raw)
        if not math.isfinite(number):
            raise ValueError(f"settings.{target_key} must be finite, got {raw!r}")
        if target_key == "max_contract_notional_cny" and number <= 0:
            raise ValueError(f"settings.{target_key} must be > 0, got {raw!r}")
        if target_key == "min_daily_turnover_cny" and number < 0:
            raise ValueError(f"settings.{target_key} must be >= 0, got {raw!r}")
        if target_key == "min_days_to_delivery_month" and number < 0:
            raise ValueError(f"settings.{target_key} must be >= 0, got {raw!r}")
        if target_key == "initial_capital_cny" and number <= 0:
            raise ValueError(f"settings.{target_key} must be > 0, got {raw!r}")
        resolved[target_key] = number
    return resolved


def _read_table_safe(path: Path, schema: dict[str, str]) -> pd.DataFrame:
    try:
        return read_parquet_or_empty(path, schema)
    except Exception:
        return empty_dataframe(schema)


def _group_by_symbol(
    frame: pd.DataFrame,
    universe: Mapping[str, SymbolSpec],
) -> dict[str, pd.DataFrame]:
    if frame is None or len(frame) == 0 or "symbol" not in frame.columns:
        return {}
    normalized = frame["symbol"].map(
        lambda value: normalize_symbol_code(str(value), universe) if pd.notna(value) else ""
    )
    tmp = frame.assign(_af_symbol=normalized)
    out: dict[str, pd.DataFrame] = {}
    for symbol, group in tmp.groupby("_af_symbol", sort=False):
        if not symbol:
            continue
        group = group.drop(columns=["_af_symbol"])
        if "trade_date" in group.columns:
            group = group.assign(
                trade_date=pd.to_datetime(group["trade_date"], errors="coerce")
            ).sort_values("trade_date", kind="mergesort")
        out[str(symbol)] = group.reset_index(drop=True)
    return out


def _ordered_counts(series: pd.Series | None, keys: tuple[str, ...]) -> dict[str, int]:
    counts: dict[str, int] = {key: 0 for key in keys}
    if series is None or len(series) == 0:
        return counts
    values = series.dropna().astype(str).str.strip()
    for key in keys:
        counts[key] = int((values == key).sum())
    extras = sorted({value for value in values.unique() if value and value not in counts})
    for extra in extras:
        counts[extra] = int((values == extra).sum())
    return counts


def _merge_counts(total: dict[str, int], part: Mapping[str, int], keys: tuple[str, ...]) -> None:
    for key in keys:
        total[key] = int(total.get(key, 0)) + int(part.get(key, 0))
    for key, value in part.items():
        if key not in keys:
            total[key] = int(total.get(key, 0)) + int(value)


def _duplicate_pk_count(frame: pd.DataFrame | None, pk_cols: Iterable[str]) -> int:
    if frame is None or len(frame) == 0:
        return 0
    pk = [col for col in pk_cols if col in frame.columns]
    if len(pk) == 0:
        return 0
    return int(frame.duplicated(subset=pk, keep="first").sum())


def _summarize_60m(path: Path) -> tuple[str | None, int]:
    if not path.exists():
        return None, 0
    try:
        frame = pd.read_parquet(path, engine="pyarrow")
    except Exception:
        frame = _read_table_safe(path, RAW_60M_SCHEMA)
    if frame is None or len(frame) == 0:
        return None, 0
    count = int(len(frame))
    start_ts: pd.Timestamp | None = None
    if "trade_date" in frame.columns:
        trade_dates = pd.to_datetime(frame["trade_date"], errors="coerce").dropna()
        if len(trade_dates) > 0:
            start_ts = trade_dates.min()
    if start_ts is None and "bar_start_at" in frame.columns:
        bar_starts = pd.to_datetime(frame["bar_start_at"], errors="coerce").dropna()
        if len(bar_starts) > 0:
            start_ts = bar_starts.min()
    return _date_str(start_ts), count


def _compute_meta_mismatches(
    contract_meta: pd.DataFrame,
    universe: Mapping[str, SymbolSpec],
    scope_symbols: list[str],
    raw_dir: Path | None = None,
    explained: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    if contract_meta is None or contract_meta.empty or "symbol" not in contract_meta.columns:
        return []
    normalized = contract_meta["symbol"].map(
        lambda value: normalize_symbol_code(str(value), universe) if pd.notna(value) else ""
    )
    meta = contract_meta.assign(_af_symbol=normalized)
    mismatches: list[dict[str, Any]] = []
    for symbol in scope_symbols:
        spec = universe.get(symbol)
        if spec is None:
            continue
        sub = meta[meta["_af_symbol"] == symbol]
        if sub.empty:
            continue
        for field in ("multiplier", "tick_size"):
            if field not in sub.columns:
                continue
            expected = _finite_float(getattr(spec, field, None))
            if expected is None:
                continue
            bad_positions: list[int] = []
            bad_values: list[float | None] = []
            for position, (_, row) in enumerate(sub.iterrows()):
                actual = _finite_float(row.get(field))
                if actual is None or not math.isclose(
                    actual, expected, rel_tol=1e-9, abs_tol=1e-9
                ):
                    bad_positions.append(position)
                    bad_values.append(round(actual, 10) if actual is not None else None)
            if not bad_positions:
                continue
            bad_sub = sub.iloc[bad_positions]
            # A static contract tick can differ from today's only if every
            # observed session has a dated rule and all four prices fit it.
            if field == "tick_size" and raw_dir is not None and explained is not None:
                path = raw_dir / "daily" / f"{symbol}.parquet"
                if path.is_file() and "contract_key" in bad_sub:
                    bars = pd.read_parquet(path)
                    unresolved = []
                    for pos, (_, row) in enumerate(bad_sub.iterrows()):
                        tick = bad_values[pos]
                        key = row.contract_key
                        sample = bars.loc[(bars.contract_key == key) & (bars.symbol == symbol)]
                        if not tick or tick < 0 or sample.empty or not all(
                            resolve_tick_size(symbol, day) == tick
                            for day in sample.trade_date.unique()
                        ):
                            unresolved.append(pos)
                            continue
                        prices = sample[["open", "high", "low", "close"]] / tick
                        if not ((prices > 0) & (prices - prices.round()).abs().le(1e-6)).all().all():
                            unresolved.append(pos)
                            continue
                        explained.append(dict(symbol=symbol, contract_key=key, tick_size=tick,
                                              configured_tick=expected, rows=len(sample)))
                    if not unresolved:
                        continue
                    bad_sub = bad_sub.iloc[unresolved]
                    bad_values = [bad_values[i] for i in unresolved]
            numeric_values = sorted({value for value in bad_values if value is not None})
            meta_values: list[float | None] = list(numeric_values)
            if any(value is None for value in bad_values):
                meta_values.append(None)

            keys: list[str] = []
            if "contract_key" in bad_sub.columns:
                keys = sorted(
                    str(value) for value in bad_sub["contract_key"].dropna().tolist()
                )
            elif "instrument_id" in bad_sub.columns:
                keys = sorted(
                    str(value) for value in bad_sub["instrument_id"].dropna().tolist()
                )
            exchange = spec.exchange or ""
            if not exchange and "exchange" in bad_sub.columns:
                exchanges = bad_sub["exchange"].dropna().astype(str)
                if len(exchanges) > 0:
                    exchange = exchanges.iloc[0]

            mismatches.append(
                {
                    "symbol": symbol,
                    "exchange": exchange,
                    "field": field,
                    "universe_value": float(expected),
                    "meta_value": meta_values[0] if meta_values else None,
                    "meta_values": meta_values,
                    "contract_count": int(len(bad_sub)),
                    "contract_keys": keys[:10],
                    "sample_contract_keys": keys[:5],
                    "message": (
                        f"{symbol}.{field}: universe.yaml={expected:g}, "
                        f"contract_meta={meta_values[:3]}"
                        f"{'...' if len(meta_values) > 3 else ''}, "
                        f"{len(bad_sub)} 个合约不一致"
                    ),
                }
            )
    return mismatches


def _compute_alt_details(
    processed_path: Path,
    universe: Mapping[str, SymbolSpec],
    scope_symbols: list[str],
) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    scope_set = set(scope_symbols)
    details: dict[str, dict[str, Any]] = {}
    coverage_counts: dict[str, int] = {}

    for name, schema in _ALT_TABLES:
        path = processed_path / "alt" / f"{name}.parquet"
        present = path.exists()
        frame = _read_table_safe(path, schema) if present else empty_dataframe(schema)
        rows = int(len(frame))

        symbols_in_table: set[str] = set()
        if rows > 0 and "symbol" in frame.columns:
            for value in frame["symbol"]:
                if pd.notna(value):
                    symbols_in_table.add(normalize_symbol_code(str(value), universe))
        covered_in_scope = sorted(symbols_in_table & scope_set)

        start_date: str | None = None
        end_date: str | None = None
        if rows > 0 and "trade_date" in frame.columns:
            trade_dates = pd.to_datetime(frame["trade_date"], errors="coerce").dropna()
            if len(trade_dates) > 0:
                start_date = _date_str(trade_dates.min())
                end_date = _date_str(trade_dates.max())

        lookahead_violations = 0
        missing_available_at = 0
        if rows > 0:
            if "available_at" in frame.columns:
                available_at = pd.to_datetime(frame["available_at"], errors="coerce")
                trade_dates = pd.to_datetime(frame["trade_date"], errors="coerce")
                lookahead_violations = int(
                    (
                        available_at.notna()
                        & trade_dates.notna()
                        & (available_at < trade_dates)
                    ).sum()
                )
                missing_available_at = int(available_at.isna().sum())
            else:
                missing_available_at = rows

        duplicate_pk_rows = _duplicate_pk_count(frame, ["trade_date", "symbol"])
        coverage_counts[name] = int(len(covered_in_scope))
        details[name] = {
            "present": bool(present),
            "rows": rows,
            "covered_symbols": int(len(covered_in_scope)),
            "covered_symbols_list": covered_in_scope,
            "total_symbols_in_table": int(len(symbols_in_table)),
            "start_date": start_date,
            "end_date": end_date,
            "lookahead_violations": lookahead_violations,
            "missing_available_at": missing_available_at,
            "duplicate_pk_rows": duplicate_pk_rows,
        }

    return details, coverage_counts


# =============================================================================
# Core evaluation
# =============================================================================

def evaluate_data_quality(
    raw_dir: str | Path = RAW_DATA_DIR,
    processed_dir: str | Path = PROCESSED_DATA_DIR,
    settings: Mapping[str, Any] | None = None,
    universe: Mapping[str, SymbolSpec] | Mapping[str, Any] | None = None,
    symbols: Iterable[str] | str | None = None,
    jump_threshold: float = 0.25,
) -> dict[str, Any]:
    """Evaluate Phase 1 data quality and the 10w dynamic executable pool."""
    raw_path = Path(raw_dir)
    processed_path = Path(processed_dir)

    threshold = _finite_float(jump_threshold)
    if threshold is None or threshold < 0:
        raise ValueError(f"jump_threshold must be a finite number >= 0, got {jump_threshold!r}")

    universe_map = _coerce_universe(universe)
    scope_symbols = _resolve_symbols(symbols, universe_map)
    thresholds = _resolve_thresholds(settings)
    max_notional = thresholds["max_contract_notional_cny"]
    min_turnover = thresholds["min_daily_turnover_cny"]
    min_days = thresholds["min_days_to_delivery_month"]

    contract_meta_path = raw_path / "contract_meta.parquet"
    contract_meta_present = contract_meta_path.exists()
    contract_meta = _read_table_safe(contract_meta_path, CONTRACT_META_SCHEMA)
    dominant_map = _read_table_safe(processed_path / "dominant_map.parquet", DOMINANT_MAP_SCHEMA)
    signal_bars = _read_table_safe(processed_path / "signal_bars.parquet", SIGNAL_BARS_SCHEMA)
    real_returns = _read_table_safe(processed_path / "real_returns.parquet", REAL_RETURNS_SCHEMA)

    dominant_groups = _group_by_symbol(dominant_map, universe_map)
    signal_groups = _group_by_symbol(signal_bars, universe_map)
    returns_groups = _group_by_symbol(real_returns, universe_map)

    empty_dominant = dominant_map.iloc[0:0]
    empty_signal = signal_bars.iloc[0:0]
    empty_returns = real_returns.iloc[0:0]
    empty_raw_daily = empty_dataframe(RAW_DAILY_SCHEMA)

    historical_ticks: list[dict[str, Any]] = []
    meta_mismatches = _compute_meta_mismatches(
        contract_meta, universe_map, scope_symbols, raw_path, historical_ticks
    )
    alt_details, alt_coverage_counts = _compute_alt_details(
        processed_path, universe_map, scope_symbols
    )

    per_symbol: list[dict[str, Any]] = []
    start_ts_map: dict[str, pd.Timestamp | None] = {}
    end_ts_map: dict[str, pd.Timestamp | None] = {}
    total_status_counts: dict[str, int] = {key: 0 for key in _STATUS_KEYS}
    total_return_status_counts: dict[str, int] = {key: 0 for key in _RETURN_STATUS_KEYS}
    total_trading_days = 0
    total_rolls = 0
    total_nan_returns = 0
    total_jumps = 0
    symbols_without_processed: list[str] = []
    symbols_without_60m: list[str] = []

    for symbol in scope_symbols:
        spec = universe_map.get(symbol)
        name = spec.name if spec is not None else symbol
        exchange = spec.exchange if spec is not None else ""
        sector = spec.sector if spec is not None else ""
        hint = bool(getattr(spec, "exec_pool_100k_hint", False)) if spec is not None else False

        dm_frame = dominant_groups.get(symbol, empty_dominant)
        sb_frame = signal_groups.get(symbol, empty_signal)
        rr_frame = returns_groups.get(symbol, empty_returns)

        raw_daily_path = raw_path / "daily" / f"{symbol}.parquet"
        has_raw_daily = raw_daily_path.exists()
        raw_daily_loaded = False
        raw_daily_frame = empty_raw_daily

        def get_raw_daily() -> pd.DataFrame:
            nonlocal raw_daily_loaded, raw_daily_frame
            if not raw_daily_loaded:
                raw_daily_loaded = True
                if has_raw_daily:
                    raw_daily_frame = _read_table_safe(raw_daily_path, RAW_DAILY_SCHEMA)
                    if len(raw_daily_frame) > 0 and "trade_date" in raw_daily_frame.columns:
                        raw_daily_frame = raw_daily_frame.assign(
                            trade_date=pd.to_datetime(
                                raw_daily_frame["trade_date"], errors="coerce"
                            ).dt.normalize()
                        )
            return raw_daily_frame

        has_processed = bool(len(rr_frame) > 0 or len(dm_frame) > 0 or len(sb_frame) > 0)

        # ---- Coverage dates & trading-day count -------------------------
        primary_frame: pd.DataFrame | None = None
        for candidate in (rr_frame, dm_frame, sb_frame):
            if len(candidate) > 0:
                primary_frame = candidate
                break
        if primary_frame is None and has_raw_daily:
            raw_candidate = get_raw_daily()
            if len(raw_candidate) > 0:
                primary_frame = raw_candidate

        start_ts: pd.Timestamp | None = None
        end_ts: pd.Timestamp | None = None
        trading_days = 0
        if primary_frame is not None and len(primary_frame) > 0 and "trade_date" in primary_frame.columns:
            dates = pd.to_datetime(primary_frame["trade_date"], errors="coerce").dropna()
            if len(dates) > 0:
                unique_dates = pd.Index(dates.dt.normalize().unique()).sort_values()
                start_ts = pd.Timestamp(unique_dates[0]).normalize()
                end_ts = pd.Timestamp(unique_dates[-1]).normalize()
                trading_days = int(len(unique_dates))

        covered = bool(trading_days > 0 or has_processed)
        start_ts_map[symbol] = start_ts
        end_ts_map[symbol] = end_ts

        # ---- Status / return-status counts -----------------------------
        if len(dm_frame) > 0 and "status" in dm_frame.columns:
            status_series = dm_frame["status"]
        elif len(sb_frame) > 0 and "status" in sb_frame.columns:
            status_series = sb_frame["status"]
        else:
            status_series = None
        status_counts = _ordered_counts(status_series, _STATUS_KEYS)

        if len(rr_frame) > 0 and "return_status" in rr_frame.columns:
            return_series = rr_frame["return_status"]
        else:
            return_series = None
        return_status_counts = _ordered_counts(return_series, _RETURN_STATUS_KEYS)

        roll_count = 0
        for candidate in (dm_frame, rr_frame, sb_frame):
            if len(candidate) > 0 and "is_roll_day" in candidate.columns:
                roll_count = int(candidate["is_roll_day"].fillna(False).astype(bool).sum())
                break

        nan_real_ret_count = 0
        if len(rr_frame) > 0 and "real_ret" in rr_frame.columns:
            nan_real_ret_count = int(
                pd.to_numeric(rr_frame["real_ret"], errors="coerce").isna().sum()
            )

        jump_alert_count = 0
        if len(rr_frame) > 0 and "real_ret" in rr_frame.columns:
            real_ret_series = pd.to_numeric(rr_frame["real_ret"], errors="coerce")
            jump_alert_count = int((real_ret_series.abs() > threshold).sum())

        return_rows_count = int(len(rr_frame))
        if len(rr_frame) > 0 and "return_status" in rr_frame.columns:
            return_status_values = rr_frame["return_status"].fillna("").astype(str).str.strip()
            valid_return_days = int(return_status_values.isin(_VALID_RETURN_STATUSES).sum())
        else:
            valid_return_days = 0
        ratio_denominator = return_rows_count if return_rows_count > 0 else trading_days
        valid_return_ratio = (
            round(valid_return_days / ratio_denominator, 4)
            if ratio_denominator > 0
            else None
        )

        # ---- 10w dynamic executable pool red-lines ---------------------
        latest_trade_ts = max(
            (_to_date_ts(frame["trade_date"].max()) for frame in (dm_frame, sb_frame, rr_frame)
             if frame["trade_date"].notna().any()),
            default=end_ts,
        )
        latest_contract = latest_contract_key = None
        latest_close = multiplier = latest_notional = latest_days_to_exit = None
        avg_turnover = None
        reject_reasons: list[str] = []
        latest_dm = dm_frame.loc[dm_frame["trade_date"] == latest_trade_ts]
        if latest_dm.empty:
            reject_reasons.append("latest_dominant_bar_missing")
        else:
            dominant = latest_dm.iloc[-1]
            latest_contract_key = _clean_str(dominant["dominant_contract_key"])
            latest_contract = _clean_str(dominant["dominant_contract"]) or latest_contract_key
            status = _clean_str(dominant["status"])
            latest_days_to_exit = _finite_int(dominant["days_to_exit"])
            if status == "no_eligible_contract":
                reject_reasons.append("no_eligible_contract")
            elif status != "ok" or latest_contract_key is None:
                reject_reasons.append("latest_dominant_bar_missing")
            else:
                keys = ["trade_date", "dominant_contract_key"]
                recent = dm_frame.tail(20)
                eligible = recent.loc[recent["status"] == "ok", keys].drop_duplicates()
                matched = eligible.merge(rr_frame.drop_duplicates(keys, keep="last"), on=keys)
                latest = matched.loc[
                    (matched["trade_date"] == latest_trade_ts)
                    & (matched["dominant_contract_key"] == latest_contract_key)
                ]
                if not latest.empty:
                    row = latest.iloc[-1]
                    latest_close = _finite_float(row["close_raw"])
                    latest_days_to_exit = _finite_int(row["days_to_exit"])
                    multiplier = _finite_float(row["multiplier"])
                    latest_notional = _finite_float(row["notional_per_lot"])
                    latest_turnover = _finite_float(row["turnover_est_cny"])
                    if (
                        latest_close is not None and latest_close > 0
                        and latest_turnover is not None and latest_turnover >= 0
                    ):
                        turnover = matched["turnover_est_cny"].where(
                            (matched["close_raw"] > 0) & (matched["turnover_est_cny"] >= 0)
                        )
                        avg_turnover = _finite_float(
                            turnover.replace(math.inf, float("nan")).mean()
                        )
                    if latest_notional is None and latest_close is not None and multiplier is not None:
                        latest_notional = _finite_float(latest_close * multiplier)
                if latest_close is None or latest_close <= 0:
                    reject_reasons.append("latest_dominant_bar_missing")

        if not reject_reasons:
            if latest_notional is None:
                reject_reasons.append(
                    "缺少单手名义价值数据，无法校验上限 (max_contract_notional_cny)"
                )
            elif latest_notional <= 0:
                reject_reasons.append(
                    f"单手名义价值 {latest_notional:.2f} 元 非正/无效 "
                    "(max_contract_notional_cny)"
                )
            elif latest_notional > max_notional:
                reject_reasons.append(
                    f"单手名义价值 {latest_notional:.2f} 元 > 上限 {max_notional:.2f} 元 "
                    "(max_contract_notional_cny)"
                )

            if avg_turnover is None:
                reject_reasons.append(
                    "缺少近20日估算日均成交额数据，无法校验流动性门槛 "
                    "(min_daily_turnover_cny)"
                )
            elif avg_turnover < min_turnover:
                reject_reasons.append(
                    f"近20日估算日均成交额 {avg_turnover:.2f} 元 < 门槛 {min_turnover:.2f} 元 "
                    "(min_daily_turnover_cny)"
                )

            if latest_days_to_exit is None:
                reject_reasons.append(
                    "缺少距交割月天数，无法校验交割月前退出红线 "
                    "(min_days_to_delivery_month)"
                )
            elif float(latest_days_to_exit) < min_days:
                reject_reasons.append(
                    f"距交割月天数 {latest_days_to_exit} < 门槛 {min_days:g} 天 "
                    "(min_days_to_delivery_month)"
                )

        dynamic_ok = len(reject_reasons) == 0

        # ---- 60m coverage ----------------------------------------------
        bars_60m_start, bars_60m_count = _summarize_60m(
            raw_path / "60m" / f"{symbol}.parquet"
        )

        # ---- Aggregate --------------------------------------------------
        _merge_counts(total_status_counts, status_counts, _STATUS_KEYS)
        _merge_counts(total_return_status_counts, return_status_counts, _RETURN_STATUS_KEYS)
        total_trading_days += trading_days
        total_rolls += roll_count
        total_nan_returns += nan_real_ret_count
        total_jumps += jump_alert_count
        if covered and not has_processed:
            symbols_without_processed.append(symbol)
        if covered and bars_60m_count == 0:
            symbols_without_60m.append(symbol)

        item: dict[str, Any] = {
            "symbol": symbol,
            "name": name,
            "exchange": exchange,
            "sector": sector,
            "start_date": _date_str(start_ts),
            "end_date": _date_str(end_ts),
            "trading_days": int(trading_days),
            "years_covered": 0.0,
            "roll_count": int(roll_count),
            "status_counts": status_counts,
            "return_status_counts": return_status_counts,
            "nan_real_ret_count": int(nan_real_ret_count),
            "jump_alert_count": int(jump_alert_count),
            "latest_contract": latest_contract,
            "latest_close": latest_close,
            "multiplier": multiplier,
            "notional_per_lot": latest_notional,
            "avg_turnover_est_20d_cny": avg_turnover,
            "days_to_exit": latest_days_to_exit,
            "exec_pool_100k_hint": hint,
            "exec_pool_100k_dynamic": bool(dynamic_ok),
            "exec_100k_reject_reasons": reject_reasons,
            "bars_60m_start": bars_60m_start,
            "bars_60m_count": int(bars_60m_count),
            # Additional machine-readable context
            "latest_trade_date": _date_str(latest_trade_ts),
            "latest_contract_key": latest_contract_key,
            "covered": covered,
            "has_processed": has_processed,
            "has_raw_daily": bool(has_raw_daily),
            "valid_return_days": int(valid_return_days),
            "valid_return_ratio": valid_return_ratio,
        }
        per_symbol.append(item)

    # ---- Maturity layering (mature >= 8 years vs newer listings) --------
    end_values = [ts for ts in end_ts_map.values() if ts is not None]
    reference_ts = max(end_values) if end_values else _today_shanghai_ts()

    mature_symbols: list[str] = []
    newer_symbols: list[str] = []
    uncovered_symbols: list[str] = []
    covered_count = 0
    mature_years: list[float] = []

    for item in per_symbol:
        symbol = item["symbol"]
        start_ts = start_ts_map.get(symbol)
        end_ts = end_ts_map.get(symbol)
        covered = bool(item.get("covered"))
        if covered:
            covered_count += 1
        else:
            uncovered_symbols.append(symbol)

        observed_years = 0.0
        if covered and start_ts is not None and end_ts is not None:
            observed_years = max(0.0, (end_ts - start_ts).days / _DAYS_PER_YEAR)
        item["years_covered"] = round(observed_years, 2)

        known_listing = _KNOWN_LISTING_DATES_CASEFOLD.get(symbol.casefold())
        listing_ts = _to_date_ts(known_listing) if known_listing is not None else None
        listing_source: str | None = None
        if listing_ts is not None:
            listing_source = "known"
        elif start_ts is not None:
            listing_ts = start_ts
            listing_source = "observed_start"

        age_years: float | None = None
        if listing_ts is not None and reference_ts is not None:
            age_years = (reference_ts - listing_ts).days / _DAYS_PER_YEAR
        effective_age = max(
            observed_years if covered else 0.0,
            age_years if (age_years is not None and covered) else 0.0,
        )
        is_mature = bool(covered and effective_age >= _MATURITY_YEARS - 1e-9)
        is_newer = bool(covered and not is_mature)

        item["is_mature"] = is_mature
        item["is_newer"] = is_newer
        item["coverage_layer"] = (
            "mature" if is_mature else ("newer" if is_newer else "uncovered")
        )
        item["listing_date"] = _date_str(listing_ts) if listing_ts is not None else None
        item["listing_date_source"] = listing_source
        item["years_since_listing"] = (
            round(age_years, 2) if age_years is not None else None
        )

        coverage_from_listing: float | None = None
        if covered and listing_ts is not None and end_ts is not None and end_ts >= listing_ts:
            expected_days = (end_ts - listing_ts).days
            covered_start = (
                max(start_ts, listing_ts) if start_ts is not None else listing_ts
            )
            actual_days = max(0, (end_ts - covered_start).days)
            if expected_days > 0:
                coverage_from_listing = round(
                    min(1.0, max(0.0, actual_days / expected_days)), 4
                )
            else:
                coverage_from_listing = 1.0
        item["coverage_from_listing_ratio"] = coverage_from_listing

        if is_mature:
            mature_symbols.append(symbol)
            mature_years.append(float(item["years_covered"]))
        elif is_newer:
            newer_symbols.append(symbol)

    # ---- Global checks & warnings ---------------------------------------
    dominant_dup = _duplicate_pk_count(dominant_map, DOMINANT_MAP_PK)
    signal_dup = _duplicate_pk_count(signal_bars, SIGNAL_BARS_PK)
    returns_dup = _duplicate_pk_count(real_returns, REAL_RETURNS_PK)
    alt_dup = sum(detail["duplicate_pk_rows"] for detail in alt_details.values())
    duplicates_total = dominant_dup + signal_dup + returns_dup + alt_dup

    alt_lookahead_total = sum(
        int(detail.get("lookahead_violations", 0)) for detail in alt_details.values()
    )
    alt_missing_available_total = sum(
        int(detail.get("missing_available_at", 0)) for detail in alt_details.values()
    )

    roll_violations = 0
    roll_missing_confirm = 0
    if (
        not dominant_map.empty
        and "is_roll_day" in dominant_map.columns
        and "trade_date" in dominant_map.columns
    ):
        roll_mask = dominant_map["is_roll_day"].fillna(False).astype(bool)
        roll_subset = dominant_map[roll_mask]
        if len(roll_subset) > 0:
            trade_dates = pd.to_datetime(roll_subset["trade_date"], errors="coerce")
            if "signal_confirm_date" in roll_subset.columns:
                confirm_dates = pd.to_datetime(
                    roll_subset["signal_confirm_date"], errors="coerce"
                )
                roll_violations = int(
                    (confirm_dates.notna() & trade_dates.notna() & (confirm_dates >= trade_dates)).sum()
                )
                roll_missing_confirm = int(confirm_dates.isna().sum())
            else:
                roll_missing_confirm = int(len(roll_subset))

    invalid_return_status_rows = 0
    if not real_returns.empty and "return_status" in real_returns.columns:
        return_status_series = (
            real_returns["return_status"].fillna("").astype(str).str.strip()
        )
        real_ret_series = pd.to_numeric(real_returns["real_ret"], errors="coerce")
        valid_status_mask = return_status_series.isin(_VALID_RETURN_STATUSES)
        missing_status_mask = return_status_series.isin(_MISSING_RETURN_STATUSES)
        infinite_ret = real_ret_series.isin([math.inf, -math.inf])
        invalid_return_status_rows = int(
            (infinite_ret
             | (valid_status_mask & real_ret_series.isna())
             | (missing_status_mask & real_ret_series.notna())).sum()
        )

    total_symbols = len(scope_symbols)
    coverage_ratio = (
        round(covered_count / total_symbols, 4) if total_symbols > 0 else 0.0
    )

    checks: dict[str, bool] = {
        "coverage_complete": bool(
            total_symbols > 0 and covered_count == total_symbols
        ),
        "metadata_consistent": bool(len(meta_mismatches) == 0),
        "alt_point_in_time_safe": bool(alt_lookahead_total == 0 and alt_missing_available_total == 0),
        "roll_confirm_causal": bool(roll_violations == 0 and roll_missing_confirm == 0),
        "real_returns_status_consistent": bool(invalid_return_status_rows == 0),
        "primary_keys_unique": bool(duplicates_total == 0),
    }
    check_details: dict[str, str] = {
        "coverage_complete": (
            f"已覆盖 {covered_count}/{total_symbols} 个研究池品种"
            + (
                f"；未覆盖：{', '.join(uncovered_symbols[:10])}"
                f"{'...' if len(uncovered_symbols) > 10 else ''}"
                if uncovered_symbols
                else ""
            )
        ),
        "metadata_consistent": (
            f"contract_meta.parquet 与 universe.yaml 存在 {len(meta_mismatches)} 项 "
            "multiplier/tick_size 不一致"
            if meta_mismatches
            else (
                f"无未解释差异，按历史规则和成交价核对 {len(historical_ticks)} 个合约"
                if contract_meta_present
                else "contract_meta.parquet 缺失，未发现可比较的不一致记录"
            )
        ),
        "alt_point_in_time_safe": (
            f"另类数据 available_at < trade_date 违例 {alt_lookahead_total} 行；"
            f"缺失 available_at {alt_missing_available_total} 行"
        ),
        "roll_confirm_causal": (
            f"换月确认日 >= 执行日违例 {roll_violations} 行；"
            f"确认日缺失 {roll_missing_confirm} 行"
        ),
        "real_returns_status_consistent": (
            f"收益非有限或 return_status 与 real_ret 缺失语义不一致 {invalid_return_status_rows} 行"
        ),
        "primary_keys_unique": (
            f"主键重复 {duplicates_total} 行 "
            f"(dominant_map={dominant_dup}, signal_bars={signal_dup}, "
            f"real_returns={returns_dup}, alt={alt_dup})"
        ),
    }
    all_checks_passed = all(checks.values())

    warnings: list[str] = []
    if not contract_meta_present:
        warnings.append(
            "contract_meta.parquet 不存在，跳过 contract_meta 与 universe.yaml 元数据核验。"
        )
    if meta_mismatches:
        warnings.append(
            f"contract_meta 与 universe.yaml 存在 {len(meta_mismatches)} 项 "
            "multiplier/tick_size 不一致。"
        )
    if uncovered_symbols:
        warnings.append(
            f"研究池中有 {len(uncovered_symbols)} 个品种未覆盖："
            f"{', '.join(uncovered_symbols)}。"
        )
    if symbols_without_processed:
        warnings.append(
            f"{len(symbols_without_processed)} 个已覆盖品种缺少加工后数据"
            f"（dominant_map/signal_bars/real_returns）："
            f"{', '.join(symbols_without_processed)}。"
        )
    if symbols_without_60m:
        warnings.append(
            f"{len(symbols_without_60m)} 个已覆盖品种缺少 60m 数据："
            f"{', '.join(symbols_without_60m)}。"
        )
    for name, detail in alt_details.items():
        label = _ALT_LABELS.get(name, name)
        if not detail.get("present"):
            warnings.append(f"另类数据表 {name}.parquet（{label}）不存在。")
        else:
            if int(detail.get("lookahead_violations", 0)) > 0:
                warnings.append(
                    f"另类数据表 {name}（{label}）存在 "
                    f"{detail['lookahead_violations']} 行 available_at < trade_date 风险。"
                )
            if int(detail.get("missing_available_at", 0)) > 0:
                warnings.append(
                    f"另类数据表 {name}（{label}）有 "
                    f"{detail['missing_available_at']} 行缺失 available_at。"
                )
            if int(detail.get("duplicate_pk_rows", 0)) > 0:
                warnings.append(
                    f"另类数据表 {name}（{label}）有 "
                    f"{detail['duplicate_pk_rows']} 行主键重复。"
                )
    if roll_missing_confirm:
        warnings.append(f"dominant_map 有 {roll_missing_confirm} 个换月日缺失 signal_confirm_date。")
    if roll_violations:
        warnings.append(f"dominant_map 有 {roll_violations} 行换月确认日不早于执行日。")
    if invalid_return_status_rows:
        warnings.append(
            f"real_returns 有 {invalid_return_status_rows} 行收益非有限或缺失值与状态不一致。"
        )
    if duplicates_total:
        warnings.append(f"加工表存在 {duplicates_total} 行主键重复。")

    exec_pool_symbols = [
        item["symbol"] for item in per_symbol if item.get("exec_pool_100k_dynamic")
    ]

    overview: dict[str, Any] = {
        "total_research_symbols": int(total_symbols),
        "covered_symbols": int(covered_count),
        "uncovered_symbols_count": int(len(uncovered_symbols)),
        "uncovered_symbols": uncovered_symbols,
        "coverage_ratio": coverage_ratio,
        "mature_symbols_8y_count": int(len(mature_symbols)),
        "newer_symbols_count": int(len(newer_symbols)),
        "mature_symbols_8y": mature_symbols,
        "newer_symbols": newer_symbols,
        "mature_avg_years_covered": (
            round(sum(mature_years) / len(mature_years), 2) if mature_years else 0.0
        ),
        "alt_coverage_counts": alt_coverage_counts,
        "exec_pool_100k_dynamic_count": int(len(exec_pool_symbols)),
        "exec_pool_100k_hint_count": int(
            sum(1 for item in per_symbol if item.get("exec_pool_100k_hint"))
        ),
        "total_trading_days": int(total_trading_days),
        "total_roll_count": int(total_rolls),
        "status_counts": total_status_counts,
        "return_status_counts": total_return_status_counts,
        "nan_real_ret_count": int(total_nan_returns),
        "jump_alert_count": int(total_jumps),
        "jump_threshold": float(threshold),
        "meta_mismatch_count": int(len(meta_mismatches)),
        "contract_meta_present": bool(contract_meta_present),
        "all_checks_passed": bool(all_checks_passed),
        "checks": checks,
        "check_details": check_details,
        "warnings": warnings,
        "symbols_without_processed_data": symbols_without_processed,
        "symbols_without_60m": symbols_without_60m,
    }

    summary: dict[str, Any] = {
        "generated_at": _now_shanghai().isoformat(timespec="seconds"),
        "raw_dir": str(raw_path),
        "processed_dir": str(processed_path),
        "thresholds": thresholds,
        "overview": overview,
        "checks": checks,
        "meta_mismatches": meta_mismatches,
        "historical_tick_differences": historical_ticks,
        "alt_details": alt_details,
        "alt_coverage_counts": alt_coverage_counts,
        "per_symbol": per_symbol,
        "exec_pool_100k_dynamic_symbols": exec_pool_symbols,
    }
    return _json_safe(summary)


# =============================================================================
# Markdown rendering
# =============================================================================

def _md_cell(value: Any) -> str:
    if value is None:
        return "-"
    text = str(value).replace("\r", " ").replace("\n", " ")
    return text.replace("|", "\\|")


def _fmt_money(value: Any) -> str:
    number = _finite_float(value)
    if number is None:
        return "-"
    if abs(number) >= 1e8:
        return f"{number / 1e8:.2f} 亿元"
    if abs(number) >= 1e4:
        return f"{number / 1e4:.2f} 万元"
    return f"{number:.2f} 元"


def _fmt_float(value: Any, digits: int = 2) -> str:
    number = _finite_float(value)
    if number is None:
        return "-"
    return f"{number:.{digits}f}"


def _fmt_pct(value: Any, digits: int = 2) -> str:
    number = _finite_float(value)
    if number is None:
        return "-"
    return f"{number * 100:.{digits}f}%"


def _fmt_counts(counts: Any) -> str:
    if not isinstance(counts, Mapping) or not counts:
        return "-"
    parts = [f"{key}: {int(value)}" for key, value in counts.items() if int(value) != 0]
    return ", ".join(parts) if parts else "-"


def _fmt_reasons(reasons: Any) -> str:
    if not isinstance(reasons, (list, tuple)) or len(reasons) == 0:
        return "-"
    return "；".join(str(reason) for reason in reasons)


def _layer_label(layer: Any) -> str:
    return {
        "mature": "成熟(≥8年)",
        "newer": "新品种(<8年)",
        "uncovered": "未覆盖",
    }.get(str(layer), str(layer))


def render_quality_markdown(summary: Mapping[str, Any]) -> str:
    """Render a readable Chinese Markdown data-quality report."""
    summary = summary if isinstance(summary, Mapping) else {}
    overview = summary.get("overview", {})
    if not isinstance(overview, Mapping):
        overview = {}
    thresholds = summary.get("thresholds", {})
    if not isinstance(thresholds, Mapping):
        thresholds = {}
    per_symbol = summary.get("per_symbol", [])
    if not isinstance(per_symbol, list):
        per_symbol = []
    meta_mismatches = summary.get("meta_mismatches", [])
    if not isinstance(meta_mismatches, list):
        meta_mismatches = []
    alt_details = summary.get("alt_details", {})
    if not isinstance(alt_details, Mapping):
        alt_details = {}
    alt_counts = overview.get("alt_coverage_counts", summary.get("alt_coverage_counts", {}))
    if not isinstance(alt_counts, Mapping):
        alt_counts = {}
    checks = summary.get("checks", overview.get("checks", {}))
    if not isinstance(checks, Mapping):
        checks = {}
    check_details = overview.get("check_details", {})
    if not isinstance(check_details, Mapping):
        check_details = {}
    warnings = overview.get("warnings", [])
    if not isinstance(warnings, list):
        warnings = []

    max_notional = thresholds.get(
        "max_contract_notional_cny", overview.get("max_contract_notional_cny")
    )
    min_turnover = thresholds.get(
        "min_daily_turnover_cny", overview.get("min_daily_turnover_cny")
    )
    min_days = thresholds.get(
        "min_days_to_delivery_month", overview.get("min_days_to_delivery_month")
    )
    jump_threshold = overview.get("jump_threshold", 0.25)

    lines: list[str] = []
    lines.append("# AlphaForge Phase 1 数据质量与 10w 动态可执行池报告")
    lines.append("")
    lines.append(f"- **生成时间**：{_md_cell(summary.get('generated_at'))}")
    if summary.get("raw_dir") is not None:
        lines.append(f"- **原始数据目录**：`{_md_cell(summary.get('raw_dir'))}`")
    if summary.get("processed_dir") is not None:
        lines.append(f"- **加工数据目录**：`{_md_cell(summary.get('processed_dir'))}`")
    lines.append(
        f"- **全项检查**：{'✅ 通过' if overview.get('all_checks_passed') else '❌ 存在未通过项'}"
    )
    lines.append(
        "- 本页自动检查不含历史费表真伪或小时线与日线逐日对账。"
        "研究库复核请另查 `estimated_fees.csv` 和 `intraday_exceptions.csv`。"
    )
    lines.append("")

    # ---- 1. Overview ----------------------------------------------------
    lines.append("## 一、总览")
    lines.append("")
    lines.append("| 指标 | 数值 |")
    lines.append("| :--- | ---: |")
    overview_rows = [
        ("研究池品种总数", overview.get("total_research_symbols", len(per_symbol))),
        ("已覆盖品种数", overview.get("covered_symbols")),
        ("覆盖率", _fmt_pct(overview.get("coverage_ratio"))),
        ("未覆盖品种数", overview.get("uncovered_symbols_count")),
        ("成熟品种（≥8年）已覆盖数", overview.get("mature_symbols_8y_count")),
        ("成熟品种平均覆盖年数", _fmt_float(overview.get("mature_avg_years_covered"))),
        ("近年新品种（自上市统计）已覆盖数", overview.get("newer_symbols_count")),
        (
            "10w 动态可执行池品种数",
            overview.get(
                "exec_pool_100k_dynamic_count",
                len(summary.get("exec_pool_100k_dynamic_symbols", []) or []),
            ),
        ),
        (
            "10w 参考提示品种数",
            overview.get("exec_pool_100k_hint_count"),
        ),
        ("累计交易日数", overview.get("total_trading_days")),
        ("累计换月次数", overview.get("total_roll_count")),
        ("NaN 收益行数", overview.get("nan_real_ret_count")),
        (
            "跳变告警行数",
            f"{overview.get('jump_alert_count', 0)}（阈值 |real_ret| > {_fmt_float(jump_threshold, 2)}）",
        ),
        ("元数据不一致项数", overview.get("meta_mismatch_count", len(meta_mismatches))),
    ]
    for label, value in overview_rows:
        lines.append(f"| {_md_cell(label)} | {_md_cell(value)} |")
    lines.append("")

    alt_summary_parts = [
        f"{_ALT_LABELS.get(name, name)} {int(alt_counts.get(name, 0))}"
        for name, _ in _ALT_TABLES
    ]
    lines.append(f"- **另类数据覆盖品种数**：{'；'.join(alt_summary_parts)}")
    if overview.get("mature_symbols_8y"):
        lines.append(
            "- **成熟品种（≥8年）**："
            f"{', '.join(str(item) for item in overview.get('mature_symbols_8y', []))}"
        )
    if overview.get("newer_symbols"):
        lines.append(
            "- **近年新品种（<8年）**："
            f"{', '.join(str(item) for item in overview.get('newer_symbols', []))}"
        )
    if overview.get("uncovered_symbols"):
        lines.append(
            "- **未覆盖品种**："
            f"{', '.join(str(item) for item in overview.get('uncovered_symbols', []))}"
        )
    lines.append("")

    lines.append("### 1.1 自动检查项")
    lines.append("")
    if checks:
        lines.append("| 检查项 | 结果 | 说明 |")
        lines.append("| :--- | :---: | :--- |")
        for name, passed in checks.items():
            detail = check_details.get(name, "")
            status = "✅ 通过" if passed else "❌ 未通过"
            lines.append(f"| {_md_cell(name)} | {status} | {_md_cell(detail)} |")
    else:
        lines.append("- 无检查项数据。")
    lines.append("")

    lines.append("### 1.2 状态分类与异常行数")
    lines.append("")
    lines.append("| 类别 | 状态/指标 | 行数 |")
    lines.append("| :--- | :--- | ---: |")
    status_counts = overview.get("status_counts", {})
    if isinstance(status_counts, Mapping):
        for key, value in status_counts.items():
            lines.append(f"| 主力状态 (dominant_map) | {_md_cell(key)} | {_md_cell(value)} |")
    return_counts = overview.get("return_status_counts", {})
    if isinstance(return_counts, Mapping):
        for key, value in return_counts.items():
            lines.append(f"| 收益状态 (real_returns) | {_md_cell(key)} | {_md_cell(value)} |")
    lines.append(
        f"| 异常告警 | jump_alert (|real_ret| > {_fmt_float(jump_threshold, 2)}) | "
        f"{_md_cell(overview.get('jump_alert_count', 0))} |"
    )
    lines.append(
        f"| 缺失统计 | nan_real_ret_count | {_md_cell(overview.get('nan_real_ret_count', 0))} |"
    )
    lines.append("")

    if warnings:
        lines.append("### 1.3 告警列表")
        lines.append("")
        for warning in warnings:
            lines.append(f"- ⚠️ {warning}")
        lines.append("")

    # ---- 2. Mature vs newer --------------------------------------------
    lines.append("## 二、成熟品种与近年新品种分层覆盖")
    lines.append("")
    lines.append(
        "成熟品种定义为已覆盖 ≥ 8 年（`years_covered >= 8`）；"
        "近年新品种按其自上市以来的数据覆盖率单独统计，避免将上市不足 8 年误判为数据缺失。"
    )
    lines.append("")
    mature_items = [item for item in per_symbol if item.get("is_mature")]
    newer_items = [item for item in per_symbol if item.get("is_newer")]
    lines.append(
        f"- 成熟品种（≥8年）已覆盖：**{len(mature_items)}** 个"
        + (
            f"（平均覆盖 {_fmt_float(overview.get('mature_avg_years_covered'))} 年）"
            if mature_items
            else ""
        )
    )
    lines.append(f"- 近年新品种（自上市统计）已覆盖：**{len(newer_items)}** 个")
    lines.append("")
    if newer_items:
        lines.append("| 品种 | 名称 | 交易所 | 板块 | 上市日(估) | 起始日 | 结束日 | 交易日数 | 覆盖年数 | 有效收益占比 | 自上市覆盖率 |")
        lines.append("| :--- | :--- | :---: | :--- | :---: | :---: | :---: | ---: | ---: | ---: | ---: |")
        for item in newer_items:
            lines.append(
                "| "
                + " | ".join(
                    _md_cell(value)
                    for value in (
                        item.get("symbol"),
                        item.get("name"),
                        item.get("exchange"),
                        item.get("sector"),
                        item.get("listing_date"),
                        item.get("start_date"),
                        item.get("end_date"),
                        item.get("trading_days"),
                        _fmt_float(item.get("years_covered")),
                        _fmt_pct(item.get("valid_return_ratio")),
                        _fmt_pct(item.get("coverage_from_listing_ratio")),
                    )
                )
                + " |"
            )
    else:
        lines.append("- 当前无近年新品种覆盖记录。")
    lines.append("")

    # ---- 3. 10w dynamic executable pool ---------------------------------
    lines.append("## 三、10w 动态可执行池")
    lines.append("")
    lines.append("### 3.1 三项硬红线（严格读取 settings.yaml）")
    lines.append("")
    lines.append(
        f"1. 单手名义价值 `notional_per_lot <= max_contract_notional_cny`："
        f"当前阈值 **{_fmt_money(max_notional)}** "
        f"（{_fmt_float(max_notional)} 元）"
    )
    lines.append(
        f"2. 近20日估算日均成交额 `avg_turnover_est_20d_cny >= min_daily_turnover_cny`："
        f"当前阈值 **{_fmt_money(min_turnover)}** "
        f"（{_fmt_float(min_turnover)} 元）；"
        "口径为基于主力合约 `close × multiplier × volume` 的**估算成交额**，并非交易所官方成交额"
    )
    lines.append(
        f"3. 距交割月天数 `days_to_exit >= min_days_to_delivery_month`："
        f"当前阈值 **{_fmt_float(min_days, 0)} 天**"
    )
    lines.append("")

    dynamic_items = [
        item for item in per_symbol if item.get("exec_pool_100k_dynamic")
    ]
    lines.append(f"### 3.2 动态可执行池清单（{len(dynamic_items)} 个）")
    lines.append("")
    if dynamic_items:
        lines.append("| 品种 | 名称 | 交易所 | 板块 | 最新合约 | 最新收盘价 | 乘数 | 单手名义价值 | 近20日估算日均成交额 | 距交割月天数 | 10w参考提示 |")
        lines.append("| :--- | :--- | :---: | :--- | :---: | ---: | ---: | ---: | ---: | ---: | :---: |")
        for item in dynamic_items:
            lines.append(
                "| "
                + " | ".join(
                    _md_cell(value)
                    for value in (
                        item.get("symbol"),
                        item.get("name"),
                        item.get("exchange"),
                        item.get("sector"),
                        item.get("latest_contract"),
                        _fmt_float(item.get("latest_close"), 2),
                        _fmt_float(item.get("multiplier"), 2),
                        _fmt_money(item.get("notional_per_lot")),
                        _fmt_money(item.get("avg_turnover_est_20d_cny")),
                        item.get("days_to_exit"),
                        "是" if item.get("exec_pool_100k_hint") else "否",
                    )
                )
                + " |"
            )
    else:
        lines.append("⚠️ 当前没有任何品种同时通过三项红线。")
    lines.append("")

    rejected_items = [
        item for item in per_symbol if not item.get("exec_pool_100k_dynamic")
    ]
    lines.append(f"### 3.3 剔除品种与不通过原因（{len(rejected_items)} 个）")
    lines.append("")
    if rejected_items:
        lines.append("| 品种 | 名称 | 10w参考提示 | 已覆盖 | 单手名义价值 | 近20日估算日均成交额 | 距交割月天数 | 不通过原因 |")
        lines.append("| :--- | :--- | :---: | :---: | ---: | ---: | ---: | :--- |")
        for item in rejected_items:
            lines.append(
                "| "
                + " | ".join(
                    _md_cell(value)
                    for value in (
                        item.get("symbol"),
                        item.get("name"),
                        "是" if item.get("exec_pool_100k_hint") else "否",
                        "是" if item.get("covered") else "否",
                        _fmt_money(item.get("notional_per_lot")),
                        _fmt_money(item.get("avg_turnover_est_20d_cny")),
                        item.get("days_to_exit"),
                        _fmt_reasons(item.get("exec_100k_reject_reasons")),
                    )
                )
                + " |"
            )
    else:
        lines.append("- 所有研究池品种均通过三项红线。")
    lines.append("")

    # ---- 4. Per-symbol detail ------------------------------------------
    lines.append("## 四、逐品种覆盖与质量明细")
    lines.append("")
    lines.append("### 4.1 覆盖、换月与收益质量")
    lines.append("")
    if per_symbol:
        lines.append("| 品种 | 名称 | 交易所 | 板块 | 起始日 | 结束日 | 交易日数 | 覆盖年数 | 分层 | 换月次数 | 主力状态分布 | 收益状态分布 | NaN收益数 | 跳变告警数 | 60m起始日 | 60m数量 |")
        lines.append("| :--- | :--- | :---: | :--- | :---: | :---: | ---: | ---: | :--- | ---: | :--- | :--- | ---: | ---: | :---: | ---: |")
        for item in per_symbol:
            lines.append(
                "| "
                + " | ".join(
                    _md_cell(value)
                    for value in (
                        item.get("symbol"),
                        item.get("name"),
                        item.get("exchange"),
                        item.get("sector"),
                        item.get("start_date"),
                        item.get("end_date"),
                        item.get("trading_days"),
                        _fmt_float(item.get("years_covered")),
                        _layer_label(item.get("coverage_layer")),
                        item.get("roll_count"),
                        _fmt_counts(item.get("status_counts")),
                        _fmt_counts(item.get("return_status_counts")),
                        item.get("nan_real_ret_count"),
                        item.get("jump_alert_count"),
                        item.get("bars_60m_start"),
                        item.get("bars_60m_count"),
                    )
                )
                + " |"
            )
        lines.append("")
        lines.append("### 4.2 最新状态与 10w 准入指标")
        lines.append("")
        lines.append("| 品种 | 最新交易日 | 最新合约 | 最新收盘价 | 乘数 | 单手名义价值 | 近20日估算日均成交额 | 距交割月天数 | 10w提示 | 动态入池 | 不通过原因 |")
        lines.append("| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :--- |")
        for item in per_symbol:
            lines.append(
                "| "
                + " | ".join(
                    _md_cell(value)
                    for value in (
                        item.get("symbol"),
                        item.get("latest_trade_date"),
                        item.get("latest_contract"),
                        _fmt_float(item.get("latest_close"), 2),
                        _fmt_float(item.get("multiplier"), 2),
                        _fmt_money(item.get("notional_per_lot")),
                        _fmt_money(item.get("avg_turnover_est_20d_cny")),
                        item.get("days_to_exit"),
                        "是" if item.get("exec_pool_100k_hint") else "否",
                        "是" if item.get("exec_pool_100k_dynamic") else "否",
                        _fmt_reasons(item.get("exec_100k_reject_reasons")),
                    )
                )
                + " |"
            )
    else:
        lines.append("- 没有可展示的品种质量记录。")
    lines.append("")

    # ---- 5. Alt data coverage ------------------------------------------
    lines.append("## 五、另类数据覆盖与防泄露核验")
    lines.append("")
    lines.append(
        "另类数据均须满足 `available_at >= trade_date`，"
        "防止在盘后/次日开盘前使用未来信息。"
    )
    lines.append("")
    lines.append("| 数据集 | 文件存在 | 行数 | 覆盖品种数 | 起始日 | 结束日 | 未来函数违例数 | available_at缺失数 | 重复主键行数 |")
    lines.append("| :--- | :---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |")
    for name, _ in _ALT_TABLES:
        detail = alt_details.get(name, {})
        if not isinstance(detail, Mapping):
            detail = {}
        label = f"{_ALT_LABELS.get(name, name)} (`{name}`)"
        covered = detail.get("covered_symbols", alt_counts.get(name, 0))
        lines.append(
            "| "
            + " | ".join(
                _md_cell(value)
                for value in (
                    label,
                    "是" if detail.get("present") else "否",
                    detail.get("rows", 0),
                    covered,
                    detail.get("start_date"),
                    detail.get("end_date"),
                    detail.get("lookahead_violations", 0),
                    detail.get("missing_available_at", 0),
                    detail.get("duplicate_pk_rows", 0),
                )
            )
            + " |"
        )
    lines.append("")

    # ---- 6. Metadata mismatches ----------------------------------------
    lines.append("## 六、元数据核验告警（contract_meta.parquet vs universe.yaml）")
    lines.append("")
    differences = summary.get("historical_tick_differences", [])
    if differences:
        lines.append("以下合约的最小变动价位与当前配置不同，已按交易日规则和全部日线价格核验。")
        lines.append("")
        lines.append("| 品种 | 历史值 | 配置值 | 合约数 | 核验行数 |")
        lines.append("| --- | ---: | ---: | ---: | ---: |")
        for (sym, tick, configured), group in pd.DataFrame(differences).groupby(
            ["symbol", "tick_size", "configured_tick"]
        ):
            lines.append(f"| {sym} | {tick} | {configured} | {len(group)} | {group.rows.sum()} |")
        lines.append("")
    if meta_mismatches:
        lines.append("| 品种 | 交易所 | 字段 | universe.yaml 值 | contract_meta 值 | 不一致合约数 | 示例合约 |")
        lines.append("| :--- | :---: | :---: | ---: | :--- | ---: | :--- |")
        for mismatch in meta_mismatches:
            if not isinstance(mismatch, Mapping):
                continue
            meta_values = mismatch.get("meta_values")
            if isinstance(meta_values, list) and len(meta_values) > 1:
                meta_display = ", ".join(
                    "-" if value is None else _fmt_float(value, 6)
                    for value in meta_values
                )
            else:
                meta_display = _fmt_float(mismatch.get("meta_value"), 6)
            sample_keys = mismatch.get("sample_contract_keys") or mismatch.get("contract_keys") or []
            if isinstance(sample_keys, list):
                sample_text = ", ".join(str(key) for key in sample_keys[:5])
            else:
                sample_text = str(sample_keys)
            lines.append(
                "| "
                + " | ".join(
                    _md_cell(value)
                    for value in (
                        mismatch.get("symbol"),
                        mismatch.get("exchange"),
                        mismatch.get("field"),
                        _fmt_float(mismatch.get("universe_value"), 6),
                        meta_display,
                        mismatch.get("contract_count"),
                        sample_text,
                    )
                )
                + " |"
            )
    else:
        if overview.get("contract_meta_present", True):
            lines.append("✅ 未发现尚未解释的 multiplier / tick_size 差异。")
        else:
            lines.append("⚠️ `contract_meta.parquet` 缺失，无法完成元数据核验。")
    lines.append("")
    lines.append("---")
    lines.append(
        f"*本报告由 AlphaForge `quality.py` 自动生成（生成时间：{_md_cell(summary.get('generated_at'))}）。*"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# Atomic report generation
# =============================================================================

def _write_text_atomic(text: str, path: str | Path) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def generate_quality_report(
    raw_dir: str | Path = RAW_DATA_DIR,
    processed_dir: str | Path = PROCESSED_DATA_DIR,
    reports_dir: str | Path = REPORTS_DIR,
    settings: Mapping[str, Any] | None = None,
    universe: Mapping[str, SymbolSpec] | Mapping[str, Any] | None = None,
    symbols: Iterable[str] | str | None = None,
) -> dict[str, Any]:
    """Evaluate data quality and atomically write Markdown + JSON reports."""
    summary = evaluate_data_quality(
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        settings=settings,
        universe=universe,
        symbols=symbols,
    )
    markdown = render_quality_markdown(summary)
    reports_path = Path(reports_dir)
    markdown_path = reports_path / "data_quality_report.md"
    json_path = reports_path / "data_quality_summary.json"
    _write_text_atomic(markdown, markdown_path)
    json_text = (
        json.dumps(_json_safe(summary), ensure_ascii=False, indent=2, allow_nan=False)
        + "\n"
    )
    _write_text_atomic(json_text, json_path)
    return summary
