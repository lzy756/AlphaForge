"""Dual-track dominant-contract continuous synthesis engine (Phase 1, Rev 2).

This module implements the strictly causal dominant-contract state machine and
the two decoupled output tracks:

- ``build_dominant_map``: post-close decision -> next-trading-day execution,
  calendar-aware delivery-force protection, warm-up day, missing-bar handling.
- ``build_signal_bars`` / ``reconstruct_as_of_signal_bars``: raw dominant bars,
  single-roll diff/ratio recorded on the roll row using confirm-day prices,
  and point-in-time anchored back-adjustment.
- ``build_real_returns``: real contract returns with unified-denominator
  two-leg cash P&L and two-sided roll slippage.
- ``build_dual_track_for_symbol`` and ``rebuild_all_dual_track``: orchestration
  and atomic Parquet persistence.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from ..config import PROCESSED_DATA_DIR, RAW_DATA_DIR, load_settings, load_universe
from .historical_ticks import resolve_tick_size
from .schemas import (
    CONTRACT_META_SCHEMA,
    DOMINANT_MAP_SCHEMA,
    RAW_DAILY_SCHEMA,
    REAL_RETURNS_SCHEMA,
    SIGNAL_BARS_SCHEMA,
    _next_scheduled_prepared,
    _prepare_calendar,
    compute_exit_cutoff_date,
    empty_dataframe,
    enforce_schema,
    normalize_symbol_code,
    read_parquet_or_empty,
    write_parquet_atomic,
)

_SHANGHAI_TZ = "Asia/Shanghai"
_NEG_INF = float("-inf")


# =============================================================================
# Small normalization / numeric helpers
# =============================================================================


def _finite_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _num(value: Any) -> float:
    number = _finite_float(value)
    return float("nan") if number is None else number


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass
    return str(value).strip()


def _to_bool(value: Any) -> bool:
    try:
        if pd.isna(value):
            return False
    except (TypeError, ValueError):
        pass
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, float, np.number)):
        return bool(value)
    return str(value).strip().lower() in {"true", "1", "yes", "y", "t"}


def _as_naive_date(value: Any) -> pd.Timestamp | None:
    if value is None:
        return None
    try:
        ts = pd.Timestamp(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(ts):
        return None
    if ts.tzinfo is not None:
        ts = ts.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    return ts.normalize()


def _valid_positive(value: Any) -> bool:
    number = _finite_float(value)
    return number is not None and number > 0


def _int_or_none(value: Any) -> int | None:
    number = _finite_float(value)
    if number is None:
        return None
    return int(round(number))


def _days_to_exit(exit_cutoff: Any, trade_date: Any) -> int | None:
    cutoff = _as_naive_date(exit_cutoff)
    day = _as_naive_date(trade_date)
    if cutoff is None or day is None:
        return None
    return int((cutoff - day).days)


def _next_calendar_date(
    trade_date: pd.Timestamp, trading_calendar: pd.DatetimeIndex | None
) -> pd.Timestamp:
    """Next scheduled trading date; fall back to weekday if calendar is exhausted."""
    try:
        return _next_scheduled_prepared(trade_date, trading_calendar)
    except ValueError:
        return _next_scheduled_prepared(trade_date, None)


# =============================================================================
# Input normalization and contract metadata
# =============================================================================


def _normalize_raw_daily(
    raw_daily: pd.DataFrame | None,
    symbol: str | None = None,
) -> pd.DataFrame:
    if raw_daily is None:
        return empty_dataframe(RAW_DAILY_SCHEMA)
    raw = enforce_schema(raw_daily, RAW_DAILY_SCHEMA)
    if raw.empty:
        return raw
    raw = raw.copy()
    raw["trade_date"] = (
        pd.to_datetime(raw["trade_date"], errors="coerce")
        .astype("datetime64[ns]")
        .dt.normalize()
    )
    raw = raw[raw["trade_date"].notna()].copy()
    if raw.empty:
        return raw.reset_index(drop=True)

    if symbol is not None:
        raw = raw.loc[raw["symbol"] == str(symbol)]

    raw = raw.sort_values(
        ["trade_date", "contract_key"], kind="mergesort"
    ).drop_duplicates(subset=["trade_date", "contract_key"], keep="last")
    return raw.reset_index(drop=True)


def _normalize_contract_meta(contract_meta: pd.DataFrame | None) -> pd.DataFrame | None:
    if contract_meta is None:
        return None
    meta = enforce_schema(contract_meta, CONTRACT_META_SCHEMA)
    if meta.empty:
        return meta
    meta = meta.copy()
    meta["contract_key"] = meta["contract_key"].map(_clean_str)
    meta = meta[meta["contract_key"] != ""].reset_index(drop=True)
    return meta


def _build_contract_info(
    raw: pd.DataFrame,
    meta: pd.DataFrame | None,
) -> dict[str, dict[str, Any]]:
    """Build per-contract delivery / exit-cutoff metadata from raw rows and meta."""
    info: dict[str, dict[str, Any]] = {}

    def _ensure(key: str) -> dict[str, Any]:
        if key not in info:
            info[key] = {
                "delivery_year": 0,
                "delivery_month": 0,
                "instrument_id": "",
                "last_trade_date": pd.NaT,
                "exit_cutoff_date": pd.NaT,
            }
        return info[key]

    if not raw.empty:
        subset = raw[
            ["contract_key", "instrument_id", "delivery_year", "delivery_month"]
        ].drop_duplicates(subset=["contract_key"], keep="last")
        for rec in subset.itertuples(index=False):
            key = _clean_str(rec.contract_key)
            if not key:
                continue
            entry = _ensure(key)
            inst = _clean_str(rec.instrument_id)
            if inst and not entry["instrument_id"]:
                entry["instrument_id"] = inst
            year = _int_or_none(rec.delivery_year)
            month = _int_or_none(rec.delivery_month)
            if year is not None and year > 0 and month is not None and 1 <= month <= 12:
                entry["delivery_year"] = year
                entry["delivery_month"] = month

    if meta is not None and not meta.empty:
        for rec in meta.itertuples(index=False):
            key = _clean_str(rec.contract_key)
            if not key:
                continue
            entry = _ensure(key)
            inst = _clean_str(rec.instrument_id)
            if inst:
                entry["instrument_id"] = inst
            year = _int_or_none(rec.delivery_year)
            month = _int_or_none(rec.delivery_month)
            if year is not None and year > 0 and month is not None and 1 <= month <= 12:
                entry["delivery_year"] = year
                entry["delivery_month"] = month
            last_trade = _as_naive_date(rec.last_trade_date)
            if last_trade is not None:
                entry["last_trade_date"] = last_trade

    for key, entry in info.items():
        year = int(entry["delivery_year"])
        month = int(entry["delivery_month"])
        if (year <= 0 or not 1 <= month <= 12):
            # Fallback for minimal test/legacy frames missing delivery columns:
            # global contract_key ends with YYYYMM.
            code = key.rsplit(".", 1)[-1]
            if code.isdigit() and len(code) == 6:
                parsed_year = int(code[:4])
                parsed_month = int(code[4:])
                if parsed_year > 0 and 1 <= parsed_month <= 12:
                    year = parsed_year
                    month = parsed_month
                    entry["delivery_year"] = year
                    entry["delivery_month"] = month
        if year > 0 and 1 <= month <= 12:
            last_trade = entry["last_trade_date"]
            entry["exit_cutoff_date"] = compute_exit_cutoff_date(
                year,
                month,
                None if pd.isna(last_trade) else last_trade,
            )
        else:
            entry["exit_cutoff_date"] = pd.NaT
        if not entry["instrument_id"]:
            entry["instrument_id"] = key
    return info


def _info_valid(entry: Mapping[str, Any] | None) -> bool:
    if not isinstance(entry, Mapping):
        return False
    year = int(entry.get("delivery_year", 0) or 0)
    month = int(entry.get("delivery_month", 0) or 0)
    cutoff = entry.get("exit_cutoff_date")
    return year > 0 and 1 <= month <= 12 and cutoff is not None and not pd.isna(cutoff)


def _build_bar_index(
    raw: pd.DataFrame,
) -> tuple[
    dict[tuple[pd.Timestamp, str], dict[str, float]],
    dict[pd.Timestamp, dict[str, dict[str, float]]],
]:
    by_key: dict[tuple[pd.Timestamp, str], dict[str, float]] = {}
    by_date: dict[pd.Timestamp, dict[str, dict[str, float]]] = {}
    for rec in raw.itertuples(index=False):
        key = _clean_str(rec.contract_key)
        day = _as_naive_date(rec.trade_date)
        if not key or day is None:
            continue
        bar = {
            "open": _num(rec.open),
            "high": _num(rec.high),
            "low": _num(rec.low),
            "close": _num(rec.close),
            "volume": _num(rec.volume),
            "open_interest": _num(rec.open_interest),
        }
        by_key[(day, key)] = bar
        by_date.setdefault(day, {})[key] = bar
    return by_key, by_date


def _primary_sort_key(
    item: tuple[str, Mapping[str, Any], Mapping[str, float]],
) -> tuple[float, float, int, int, str]:
    """Deterministic candidate order: (-open_interest, -volume, year, month, key)."""
    key, entry, bar = item
    oi = _finite_float(bar.get("open_interest"))
    vol = _finite_float(bar.get("volume"))
    oi_rank = _NEG_INF if oi is None else oi
    vol_rank = _NEG_INF if vol is None else vol
    return (
        -oi_rank,
        -vol_rank,
        int(entry["delivery_year"]),
        int(entry["delivery_month"]),
        key,
    )


def _fallback_sort_key(
    item: tuple[str, Mapping[str, Any], Mapping[str, float]],
) -> tuple[int, int, float, float, str]:
    """Warm-up fallback: furthest delivery month, then highest OI."""
    key, entry, bar = item
    oi = _finite_float(bar.get("open_interest"))
    vol = _finite_float(bar.get("volume"))
    oi_rank = _NEG_INF if oi is None else oi
    vol_rank = _NEG_INF if vol is None else vol
    return (
        -int(entry["delivery_year"]),
        -int(entry["delivery_month"]),
        -oi_rank,
        -vol_rank,
        key,
    )


# =============================================================================
# 1. Strictly causal dominant-contract state machine
# =============================================================================


def _post_close_decision(
    trade_date: pd.Timestamp,
    cur_key: str,
    cur_bar: Mapping[str, float] | None,
    status: str,
    bars_today: Mapping[str, Mapping[str, float]],
    info: Mapping[str, Mapping[str, Any]],
    trading_calendar: pd.DatetimeIndex | None,
    confirm_streak: Mapping[str, int],
    roll_confirm_days: int,
    min_days_to_delivery_month: float,
) -> tuple[str, str, dict[str, int]]:
    """Decide the contract active on the next scheduled trading date."""
    if not cur_key:
        return "", "", {}
    cur_info = info.get(cur_key)
    if not _info_valid(cur_info):
        return cur_key, "", {}

    next_cal_date = _next_calendar_date(trade_date, trading_calendar)
    cur_days = _days_to_exit(cur_info["exit_cutoff_date"], next_cal_date)
    delivery_trigger = (
        cur_days is not None and float(cur_days) < float(min_days_to_delivery_month)
    )
    missing_trigger = status == "missing_bar"

    cur_y = int(cur_info["delivery_year"])
    cur_m = int(cur_info["delivery_month"])

    candidates: list[tuple[str, Mapping[str, Any], Mapping[str, float]]] = []
    for key, bar in bars_today.items():
        if not _valid_positive(bar.get("close")):
            continue
        cand_info = info.get(key)
        if not _info_valid(cand_info):
            continue
        if (int(cand_info["delivery_year"]), int(cand_info["delivery_month"])) <= (
            cur_y,
            cur_m,
        ):
            continue
        cand_days = _days_to_exit(cand_info["exit_cutoff_date"], next_cal_date)
        if cand_days is None or float(cand_days) < float(min_days_to_delivery_month):
            continue
        candidates.append((key, cand_info, bar))

    # Priority 1: missing active bar recovery or delivery/expiry force.
    if missing_trigger or delivery_trigger:
        if candidates:
            best = min(candidates, key=_primary_sort_key)
            reason = "missing_bar_roll" if missing_trigger else "delivery_force"
            return best[0], reason, {}
        return "", "", {}

    # Priority 2: K consecutive days of OI + volume double confirmation.
    new_streak: dict[str, int] = {}
    cur_oi = _finite_float(cur_bar.get("open_interest")) if cur_bar else None
    cur_vol = _finite_float(cur_bar.get("volume")) if cur_bar else None
    if cur_oi is not None and cur_vol is not None:
        for key, _cand_info, bar in candidates:
            cand_oi = _finite_float(bar.get("open_interest"))
            cand_vol = _finite_float(bar.get("volume"))
            if (
                cand_oi is not None
                and cand_vol is not None
                and cand_oi > cur_oi
                and cand_vol > cur_vol
            ):
                new_streak[key] = int(confirm_streak.get(key, 0)) + 1

    reached = [
        item for item in candidates if new_streak.get(item[0], 0) >= int(roll_confirm_days)
    ]
    if reached:
        best = min(reached, key=_primary_sort_key)
        return best[0], "oi_vol_confirm", {}
    return cur_key, "", new_streak


def build_dominant_map(
    raw_daily: pd.DataFrame,
    symbol: str,
    contract_meta: pd.DataFrame | None = None,
    trading_calendar: Any = None,
    roll_confirm_days: int = 2,
    min_days_to_delivery_month: float = 30,
) -> pd.DataFrame:
    """Build the strictly causal daily dominant-contract mapping for one symbol.

    The active contract on the first date is a warm-up row (``is_warmup=True``,
    ``status='warmup'``, ``roll_reason='warmup_init'``). For every subsequent
    trading day ``t_k``, the active contract is the one locked after the close
    of ``t_{k-1}``; same-day prices are never used to back-fill the active
    contract. Post-close on ``t_k`` the state machine schedules ``t_{k+1}``.
    """
    confirm_days = int(roll_confirm_days)
    if confirm_days < 1:
        raise ValueError(f"roll_confirm_days must be >= 1, got {roll_confirm_days!r}")
    min_days = float(min_days_to_delivery_month)
    if not math.isfinite(min_days) or min_days < 0:
        raise ValueError(
            f"min_days_to_delivery_month must be finite and >= 0, got "
            f"{min_days_to_delivery_month!r}"
        )

    raw = _normalize_raw_daily(raw_daily, symbol)
    if raw.empty:
        return empty_dataframe(DOMINANT_MAP_SCHEMA)

    meta = _normalize_contract_meta(contract_meta)
    info = _build_contract_info(raw, meta)
    _by_key, bars_by_date = _build_bar_index(raw)
    dates = sorted(pd.Timestamp(d) for d in raw["trade_date"].dropna().unique())
    trading_calendar = _prepare_calendar(trading_calendar)
    if trading_calendar is not None:
        scheduled_days = trading_calendar[
            (trading_calendar >= dates[0]) & (trading_calendar <= dates[-1])
        ]
        dates = sorted(set(dates).union(scheduled_days))

    symbol_text = str(symbol)
    rows: list[dict[str, Any]] = []

    # ---- Warm-up day t0 -----------------------------------------------------
    t0 = dates[0]
    bars0 = bars_by_date.get(t0, {})
    next_cal0 = _next_calendar_date(t0, trading_calendar)
    valid0: list[tuple[str, Mapping[str, Any], Mapping[str, float]]] = []
    for key, bar in bars0.items():
        if not _valid_positive(bar.get("close")):
            continue
        entry = info.get(key)
        if not _info_valid(entry):
            continue
        valid0.append((key, entry, bar))

    qualified0: list[tuple[str, Mapping[str, Any], Mapping[str, float]]] = []
    for item in valid0:
        days = _days_to_exit(item[1]["exit_cutoff_date"], next_cal0)
        if days is not None and float(days) >= min_days:
            qualified0.append(item)

    if qualified0:
        best0 = min(qualified0, key=_primary_sort_key)
    elif valid0:
        best0 = min(valid0, key=_fallback_sort_key)
    else:
        best0 = None

    cur_key = best0[0] if best0 is not None else ""
    cur_info = info.get(cur_key) if cur_key else None
    cur_days = (
        _days_to_exit(cur_info["exit_cutoff_date"], t0)
        if _info_valid(cur_info)
        else None
    )
    row0 = {
        "trade_date": t0,
        "symbol": symbol_text,
        "dominant_contract_key": cur_key,
        "dominant_contract": (
            _clean_str(cur_info["instrument_id"]) if cur_info is not None else ""
        ),
        "delivery_year": int(cur_info["delivery_year"]) if cur_info is not None else 0,
        "delivery_month": int(cur_info["delivery_month"]) if cur_info is not None else 0,
        "exit_cutoff_date": (
            cur_info["exit_cutoff_date"] if cur_info is not None else pd.NaT
        ),
        "days_to_exit": int(cur_days) if cur_days is not None else 0,
        "is_warmup": True,
        "is_roll_day": False,
        "prev_contract_key": "",
        "prev_contract": "",
        "roll_reason": "warmup_init",
        "signal_confirm_date": pd.NaT,
        "status": "warmup" if cur_key else "no_eligible_contract",
    }
    rows.append(row0)

    confirm_streak: dict[str, int] = {}
    scheduled_next_key = cur_key
    scheduled_reason = ""
    if cur_key:
        scheduled_next_key, scheduled_reason, confirm_streak = _post_close_decision(
            t0,
            cur_key,
            bars0.get(cur_key),
            "warmup",
            bars0,
            info,
            trading_calendar,
            confirm_streak,
            confirm_days,
            min_days,
        )
    last_active_key = cur_key
    prev_row = row0

    # ---- Subsequent trading days t_k (k >= 1) -------------------------------
    for trade_date in dates[1:]:
        active_key = scheduled_next_key
        prev_key = _clean_str(prev_row["dominant_contract_key"])
        prev_contract = _clean_str(prev_row["dominant_contract"])
        is_roll_day = bool(active_key and prev_key and active_key != prev_key)

        bars_today = bars_by_date.get(trade_date, {})
        active_bar = bars_today.get(active_key) if active_key else None
        active_info = info.get(active_key) if active_key else None

        if not active_key:
            status = "no_eligible_contract"
        elif _info_valid(active_info) and active_bar is not None and _valid_positive(
            active_bar.get("close")
        ):
            status = "ok"
        else:
            status = "missing_bar"

        active_days = (
            _days_to_exit(active_info["exit_cutoff_date"], trade_date)
            if _info_valid(active_info)
            else None
        )
        roll_reason = scheduled_reason if is_roll_day else ""
        signal_confirm_date = prev_row["trade_date"] if is_roll_day else pd.NaT

        row = {
            "trade_date": trade_date,
            "symbol": symbol_text,
            "dominant_contract_key": active_key,
            "dominant_contract": (
                _clean_str(active_info["instrument_id"])
                if active_info is not None
                else ""
            ),
            "delivery_year": (
                int(active_info["delivery_year"]) if active_info is not None else 0
            ),
            "delivery_month": (
                int(active_info["delivery_month"]) if active_info is not None else 0
            ),
            "exit_cutoff_date": (
                active_info["exit_cutoff_date"]
                if active_info is not None
                else pd.NaT
            ),
            "days_to_exit": int(active_days) if active_days is not None else 0,
            "is_warmup": False,
            "is_roll_day": is_roll_day,
            "prev_contract_key": prev_key,
            "prev_contract": prev_contract,
            "roll_reason": roll_reason,
            "signal_confirm_date": signal_confirm_date,
            "status": status,
        }
        rows.append(row)

        # Post-close decision for t_{k+1}: only today's information is used.
        if active_key:
            last_active_key = active_key
            scheduled_next_key, scheduled_reason, confirm_streak = (
                _post_close_decision(
                    trade_date,
                    active_key,
                    active_bar,
                    status,
                    bars_today,
                    info,
                    trading_calendar,
                    confirm_streak,
                    confirm_days,
                    min_days,
                )
            )
        else:
            # A newly observed legal contract can only become active next session.
            next_date = _next_calendar_date(trade_date, trading_calendar)
            last_info = info.get(last_active_key)
            last_delivery = (
                (last_info["delivery_year"], last_info["delivery_month"]) if last_info else (0, 0)
            )
            candidates = []
            for key, bar in bars_today.items():
                entry = info.get(key)
                if not _info_valid(entry) or not _valid_positive(bar.get("close")):
                    continue
                delivery = (entry["delivery_year"], entry["delivery_month"])
                days = _days_to_exit(entry["exit_cutoff_date"], next_date)
                if delivery >= last_delivery and days is not None and days >= min_days:
                    candidates.append((key, entry, bar))
            scheduled_next_key = min(candidates, key=_primary_sort_key)[0] if candidates else ""
            scheduled_reason = ""
            confirm_streak = {}
        prev_row = row

    out = pd.DataFrame(rows)
    out = enforce_schema(out, DOMINANT_MAP_SCHEMA)
    if not out.empty:
        out = out.sort_values("trade_date", kind="mergesort").reset_index(drop=True)
        out = enforce_schema(out, DOMINANT_MAP_SCHEMA)
    return out


# =============================================================================
# 2. Signal track and point-in-time anchored reconstruction
# =============================================================================


def _apply_anchored_adjustments(df: pd.DataFrame) -> pd.DataFrame:
    """Apply latest-anchored diff and ratio back-adjustments per symbol.

    A roll event stored on row ``r`` (the execution date) affects strictly
    earlier rows ``t < r``. The last row in each symbol group is the anchor
    with ``cum_diff_offset == 0.0`` and ratio multiplier ``1.0``.
    """
    out = df.reset_index(drop=True).copy()
    for col in (
        "open_adj",
        "high_adj",
        "low_adj",
        "close_adj",
        "close_ratio_adj",
        "cum_diff_offset",
    ):
        out[col] = np.nan

    if out.empty:
        for col in (
            "open_adj",
            "high_adj",
            "low_adj",
            "close_adj",
            "close_ratio_adj",
            "cum_diff_offset",
        ):
            out[col] = out[col].astype("float64")
        return out

    if "symbol" not in out.columns:
        out["symbol"] = ""

    for _symbol, group in out.groupby("symbol", sort=False, dropna=False):
        g = group.sort_values("trade_date", kind="mergesort")
        n = len(g)
        if n == 0:
            continue
        offsets = np.zeros(n, dtype="float64")
        factors = np.ones(n, dtype="float64")

        is_roll = np.array([_to_bool(v) for v in g["is_roll_day"]], dtype=bool)
        diffs = pd.to_numeric(g["roll_diff"], errors="coerce").to_numpy(dtype="float64")
        ratios = pd.to_numeric(g["roll_ratio"], errors="coerce").to_numpy(
            dtype="float64"
        )

        cum_diff = 0.0
        cum_ratio = 1.0
        for i in range(n - 2, -1, -1):
            event_idx = i + 1
            if is_roll[event_idx]:
                diff_val = diffs[event_idx]
                ratio_val = ratios[event_idx]
                if not math.isfinite(diff_val):
                    diff_val = 0.0
                if not math.isfinite(ratio_val) or ratio_val <= 0:
                    ratio_val = 1.0
                cum_diff = cum_diff + float(diff_val)
                cum_ratio = cum_ratio * float(ratio_val)
            offsets[i] = cum_diff
            factors[i] = cum_ratio

        # Anchor row: offsets[-1] == 0.0, factors[-1] == 1.0.
        idx = g.index
        open_raw = pd.to_numeric(g["open_raw"], errors="coerce").to_numpy(dtype="float64")
        high_raw = pd.to_numeric(g["high_raw"], errors="coerce").to_numpy(dtype="float64")
        low_raw = pd.to_numeric(g["low_raw"], errors="coerce").to_numpy(dtype="float64")
        close_raw = pd.to_numeric(g["close_raw"], errors="coerce").to_numpy(
            dtype="float64"
        )

        out.loc[idx, "cum_diff_offset"] = pd.Series(offsets, index=idx)
        out.loc[idx, "open_adj"] = pd.Series(open_raw + offsets, index=idx)
        out.loc[idx, "high_adj"] = pd.Series(high_raw + offsets, index=idx)
        out.loc[idx, "low_adj"] = pd.Series(low_raw + offsets, index=idx)
        out.loc[idx, "close_adj"] = pd.Series(close_raw + offsets, index=idx)
        out.loc[idx, "close_ratio_adj"] = pd.Series(
            close_raw * factors, index=idx
        )

    return out


def build_signal_bars(
    raw_daily: pd.DataFrame,
    dominant_map: pd.DataFrame,
) -> pd.DataFrame:
    """Build raw dominant bars, confirm-day roll spreads and anchored adjusted OHLC."""
    raw = _normalize_raw_daily(raw_daily)
    dom = enforce_schema(dominant_map, DOMINANT_MAP_SCHEMA)
    if dom.empty:
        return empty_dataframe(SIGNAL_BARS_SCHEMA)
    dom = dom.copy()
    dom["trade_date"] = (
        pd.to_datetime(dom["trade_date"], errors="coerce")
        .astype("datetime64[ns]")
        .dt.normalize()
    )
    dom = dom[dom["trade_date"].notna()].copy()
    if dom.empty:
        return empty_dataframe(SIGNAL_BARS_SCHEMA)

    raw_by_key, _raw_by_date = _build_bar_index(raw)
    rows: list[dict[str, Any]] = []

    for _symbol, group in dom.groupby("symbol", sort=False, dropna=False):
        g = group.sort_values("trade_date", kind="mergesort").reset_index(drop=True)
        prev_dates = g["trade_date"].shift(1)
        for idx, rec in g.iterrows():
            trade_date = _as_naive_date(rec["trade_date"])
            symbol_text = _clean_str(rec["symbol"])
            dom_key = _clean_str(rec["dominant_contract_key"])
            dom_contract = _clean_str(rec["dominant_contract"])

            bar = raw_by_key.get((trade_date, dom_key)) if trade_date else None
            open_raw = bar["open"] if bar is not None else float("nan")
            high_raw = bar["high"] if bar is not None else float("nan")
            low_raw = bar["low"] if bar is not None else float("nan")
            close_raw = bar["close"] if bar is not None else float("nan")
            volume = bar["volume"] if bar is not None else float("nan")
            open_interest = bar["open_interest"] if bar is not None else float("nan")

            is_roll_day = _to_bool(rec["is_roll_day"])
            is_warmup = _to_bool(rec["is_warmup"])
            status = _clean_str(rec["status"])
            roll_diff = 0.0
            roll_ratio = 1.0

            if is_roll_day:
                confirm_date = _as_naive_date(rec["signal_confirm_date"])
                if confirm_date is None:
                    confirm_date = _as_naive_date(prev_dates.iloc[idx])
                if confirm_date is not None and confirm_date >= trade_date:
                    raise ValueError(f"signal_confirm_date must precede trade_date ({trade_date.date()})")
                old_key = _clean_str(rec["prev_contract_key"])
                new_key = dom_key
                p_old = _finite_float(
                    raw_by_key.get((confirm_date, old_key), {}).get("close")
                ) if confirm_date is not None and old_key else None
                p_new = _finite_float(
                    raw_by_key.get((confirm_date, new_key), {}).get("close")
                ) if confirm_date is not None and new_key else None
                if (
                    p_old is not None
                    and p_new is not None
                    and p_old > 0
                    and p_new > 0
                ):
                    roll_diff = p_new - p_old
                    roll_ratio = p_new / p_old
                else:
                    roll_diff = 0.0
                    roll_ratio = 1.0
                    status = "missing_roll_price"

            rows.append(
                {
                    "trade_date": trade_date,
                    "symbol": symbol_text,
                    "dominant_contract_key": dom_key,
                    "dominant_contract": dom_contract,
                    "open_raw": open_raw,
                    "high_raw": high_raw,
                    "low_raw": low_raw,
                    "close_raw": close_raw,
                    "roll_diff": roll_diff,
                    "roll_ratio": roll_ratio,
                    "volume": volume,
                    "open_interest": open_interest,
                    "is_roll_day": is_roll_day,
                    "is_warmup": is_warmup,
                    "status": status,
                }
            )

    frames = pd.DataFrame(rows)
    frames = _apply_anchored_adjustments(frames)
    if not frames.empty:
        frames = frames.sort_values(
            ["trade_date", "symbol"], kind="mergesort"
        ).reset_index(drop=True)
    frames = enforce_schema(frames, SIGNAL_BARS_SCHEMA)
    return frames


def reconstruct_as_of_signal_bars(
    signal_bars: pd.DataFrame,
    as_of_date: Any,
) -> pd.DataFrame:
    """Point-in-time reconstruction using only rows/rolls at ``<= as_of_date``.

    ``as_of_date`` denotes a Shanghai trading date after its daily close.
    The returned table is strictly truncated to ``trade_date <= as_of_date`` and
    re-anchored at the last available date (``cum_diff_offset == 0.0``). Because
    only stored ``roll_diff`` / ``roll_ratio`` values on rows ``<= as_of_date``
    are used, appending future data cannot alter historical reconstructed bars.
    """
    as_of = _as_naive_date(as_of_date)
    if as_of is None:
        raise ValueError(f"Invalid as_of_date: {as_of_date!r}")

    if signal_bars is None:
        return empty_dataframe(SIGNAL_BARS_SCHEMA)
    df = enforce_schema(signal_bars, SIGNAL_BARS_SCHEMA)
    if df.empty:
        return empty_dataframe(SIGNAL_BARS_SCHEMA)

    df = df.copy()
    df["trade_date"] = (
        pd.to_datetime(df["trade_date"], errors="coerce")
        .astype("datetime64[ns]")
        .dt.normalize()
    )
    df = df[df["trade_date"].notna() & (df["trade_date"] <= as_of)].copy()
    if df.empty:
        return empty_dataframe(SIGNAL_BARS_SCHEMA)

    adjusted = _apply_anchored_adjustments(df)
    adjusted = adjusted.sort_values(
        ["trade_date", "symbol"], kind="mergesort"
    ).reset_index(drop=True)
    return enforce_schema(adjusted, SIGNAL_BARS_SCHEMA)


# =============================================================================
# 3. Real-returns track with unified denominator and two-leg cash P&L
# =============================================================================


def _resolve_meta_param(
    value: Any,
    contract_key: str,
    symbol: str,
    meta_lookup: Mapping[str, Mapping[str, Any]],
    field: str,
) -> float | None:
    meta_entry = meta_lookup.get(contract_key)
    if isinstance(meta_entry, Mapping):
        meta_val = _finite_float(meta_entry.get(field))
        if meta_val is not None and meta_val > 0:
            return meta_val

    if isinstance(value, (Mapping, pd.Series)):
        for candidate in (contract_key, symbol):
            if candidate in value:
                val = _finite_float(value[candidate])
                if val is not None and val > 0:
                    return val
        target_cf = str(symbol).casefold()
        for key, raw_val in value.items():
            if str(key).casefold() == target_cf:
                val = _finite_float(raw_val)
                if val is not None and val > 0:
                    return val
        return None

    val = _finite_float(value)
    if val is not None and val > 0:
        return val
    return None


def build_real_returns(
    raw_daily: pd.DataFrame,
    dominant_map: pd.DataFrame,
    multiplier: float | Mapping[str, Any] | None,
    tick_size: float | Mapping[str, Any] | None,
    contract_meta: pd.DataFrame | None = None,
    slippage_ticks_per_side: float = 1.5,
) -> pd.DataFrame:
    """Build real-contract returns with unified-denominator two-leg roll P&L."""
    slip_ticks = _finite_float(slippage_ticks_per_side)
    if slip_ticks is None or slip_ticks < 0:
        raise ValueError(
            "slippage_ticks_per_side must be finite and >= 0, got "
            f"{slippage_ticks_per_side!r}"
        )

    raw = _normalize_raw_daily(raw_daily)
    dom = enforce_schema(dominant_map, DOMINANT_MAP_SCHEMA)
    if dom.empty:
        return empty_dataframe(REAL_RETURNS_SCHEMA)
    dom = dom.copy()
    dom["trade_date"] = (
        pd.to_datetime(dom["trade_date"], errors="coerce")
        .astype("datetime64[ns]")
        .dt.normalize()
    )
    dom = dom[dom["trade_date"].notna()].copy()
    if dom.empty:
        return empty_dataframe(REAL_RETURNS_SCHEMA)

    raw_by_key, _raw_by_date = _build_bar_index(raw)
    meta = _normalize_contract_meta(contract_meta)
    meta_lookup: dict[str, dict[str, Any]] = {}
    if meta is not None and not meta.empty:
        for rec in meta.itertuples(index=False):
            key = _clean_str(rec.contract_key)
            if not key:
                continue
            meta_lookup[key] = {
                "multiplier": _finite_float(rec.multiplier),
                "tick_size": _finite_float(rec.tick_size),
                "delivery_year": _int_or_none(rec.delivery_year),
                "delivery_month": _int_or_none(rec.delivery_month),
                "exit_cutoff_date": rec.exit_cutoff_date,
            }

    rows: list[dict[str, Any]] = []

    for _symbol, group in dom.groupby("symbol", sort=False, dropna=False):
        g = group.sort_values("trade_date", kind="mergesort").reset_index(drop=True)
        for i, rec in g.iterrows():
            trade_date = _as_naive_date(rec["trade_date"])
            symbol_text = _clean_str(rec["symbol"])
            dom_key = _clean_str(rec["dominant_contract_key"])
            dom_contract = _clean_str(rec["dominant_contract"])
            prev_key = _clean_str(rec["prev_contract_key"])
            prev_contract = _clean_str(rec["prev_contract"])
            is_warmup = _to_bool(rec["is_warmup"])
            is_roll_day = _to_bool(rec["is_roll_day"])
            map_status = _clean_str(rec["status"])

            curr_bar = raw_by_key.get((trade_date, dom_key)) if dom_key else None
            curr_close = curr_bar["close"] if curr_bar is not None else float("nan")
            curr_volume = curr_bar["volume"] if curr_bar is not None else float("nan")
            close_raw = curr_close if _valid_positive(curr_close) else float("nan")

            gross_ret = float("nan")
            roll_cost = float("nan")
            real_ret = float("nan")
            return_status = "invalid_price"

            if map_status == "no_eligible_contract":
                return_status = "no_eligible_contract"
            elif is_warmup:
                gross_ret = float("nan")
                roll_cost = 0.0
                real_ret = float("nan")
                return_status = "warmup"
            elif not is_roll_day and (map_status == "missing_bar" or not dom_key):
                gross_ret = float("nan")
                roll_cost = float("nan")
                real_ret = float("nan")
                return_status = "missing_bar"
            elif is_roll_day:
                prev_date = (
                    _as_naive_date(g.iloc[i - 1]["trade_date"]) if i > 0 else None
                )
                if not prev_key and i > 0:
                    prev_key = _clean_str(g.iloc[i - 1]["dominant_contract_key"])
                    prev_contract = _clean_str(
                        g.iloc[i - 1]["dominant_contract"]
                    )

                old_prev_bar = (
                    raw_by_key.get((prev_date, prev_key))
                    if prev_date is not None and prev_key
                    else None
                )
                old_curr_bar = raw_by_key.get((trade_date, prev_key)) if prev_key else None
                new_curr_bar = raw_by_key.get((trade_date, dom_key))

                close_old_prev = (
                    old_prev_bar["close"] if old_prev_bar is not None else float("nan")
                )
                open_old_curr = (
                    old_curr_bar["open"] if old_curr_bar is not None else float("nan")
                )
                open_new_curr = (
                    new_curr_bar["open"] if new_curr_bar is not None else float("nan")
                )
                close_new_curr = (
                    new_curr_bar["close"] if new_curr_bar is not None else float("nan")
                )

                if not (_valid_positive(open_new_curr) and _valid_positive(close_new_curr)):
                    return_status = "missing_new_leg"
                elif not (_valid_positive(close_old_prev) and _valid_positive(open_old_curr)):
                    return_status = "missing_old_leg"
                else:
                    m_old = _resolve_meta_param(
                        multiplier, prev_key, symbol_text, meta_lookup, "multiplier"
                    )
                    d_old = _resolve_meta_param(
                        tick_size, prev_key, symbol_text, meta_lookup, "tick_size"
                    )
                    m_new = _resolve_meta_param(
                        multiplier, dom_key, symbol_text, meta_lookup, "multiplier"
                    )
                    d_new = _resolve_meta_param(
                        tick_size, dom_key, symbol_text, meta_lookup, "tick_size"
                    )
                    if d_old is not None:
                        d_old = resolve_tick_size(symbol_text, trade_date, fallback=d_old)
                    if d_new is not None:
                        d_new = resolve_tick_size(symbol_text, trade_date, fallback=d_new)
                    if (
                        m_old is None
                        or d_old is None
                        or m_new is None
                        or d_new is None
                    ):
                        gross_ret = float("nan")
                        roll_cost = float("nan")
                        real_ret = float("nan")
                        return_status = "invalid_price"
                    else:
                        base_notional = float(m_old) * float(close_old_prev)
                        if not math.isfinite(base_notional) or base_notional <= 0:
                            gross_ret = float("nan")
                            roll_cost = float("nan")
                            real_ret = float("nan")
                            return_status = "invalid_price"
                        else:
                            gross_pnl = float(m_old) * (
                                float(open_old_curr) - float(close_old_prev)
                            ) + float(m_new) * (
                                float(close_new_curr) - float(open_new_curr)
                            )
                            slip_cny = float(slip_ticks) * (
                                float(d_old) * float(m_old)
                                + float(d_new) * float(m_new)
                            )
                            gross_ret = gross_pnl / base_notional
                            roll_cost = slip_cny / base_notional
                            real_ret = gross_ret - roll_cost
                            return_status = "roll_ok"
            elif i > 0 and not _clean_str(g.iloc[i - 1]["dominant_contract_key"]):
                return_status = "warmup"
                roll_cost = 0.0
            else:
                prev_date = (
                    _as_naive_date(g.iloc[i - 1]["trade_date"]) if i > 0 else None
                )
                prev_bar = (
                    raw_by_key.get((prev_date, dom_key))
                    if prev_date is not None and dom_key
                    else None
                )
                curr_bar_same = raw_by_key.get((trade_date, dom_key)) if dom_key else None
                p_prev = prev_bar["close"] if prev_bar is not None else float("nan")
                p_curr = (
                    curr_bar_same["close"] if curr_bar_same is not None else float("nan")
                )
                if _valid_positive(p_prev) and _valid_positive(p_curr):
                    gross_ret = float(p_curr) / float(p_prev) - 1.0
                    roll_cost = 0.0
                    real_ret = gross_ret
                    return_status = "ok"
                else:
                    gross_ret = float("nan")
                    roll_cost = float("nan")
                    real_ret = float("nan")
                    return_status = "invalid_price"

            if return_status in {"ok", "roll_ok"} and not all(
                math.isfinite(value) for value in (gross_ret, roll_cost, real_ret)
            ):
                gross_ret = roll_cost = real_ret = float("nan")
                return_status = "invalid_price"

            out_multiplier = (
                _resolve_meta_param(
                    multiplier, dom_key, symbol_text, meta_lookup, "multiplier"
                )
                if dom_key
                else None
            )
            notional = (
                float(close_raw) * float(out_multiplier)
                if out_multiplier is not None and _valid_positive(close_raw)
                else float("nan")
            )
            turnover = (
                float(curr_volume) * notional
                if math.isfinite(notional)
                and notional > 0
                and _finite_float(curr_volume) is not None
                else float("nan")
            )

            days_raw = rec["days_to_exit"]
            try:
                days_to_exit = (
                    0 if pd.isna(days_raw) else int(round(float(days_raw)))
                )
            except (TypeError, ValueError):
                days_to_exit = 0

            rows.append(
                {
                    "trade_date": trade_date,
                    "symbol": symbol_text,
                    "dominant_contract_key": dom_key,
                    "dominant_contract": dom_contract,
                    "prev_contract_key": prev_key,
                    "prev_contract": prev_contract,
                    "is_warmup": is_warmup,
                    "is_roll_day": is_roll_day,
                    "gross_ret": gross_ret,
                    "roll_cost": roll_cost,
                    "real_ret": real_ret,
                    "return_status": return_status,
                    "close_raw": close_raw,
                    "multiplier": (
                        float(out_multiplier)
                        if out_multiplier is not None
                        else float("nan")
                    ),
                    "notional_per_lot": notional,
                    "turnover_est_cny": turnover,
                    "days_to_exit": days_to_exit,
                }
            )

    out = pd.DataFrame(rows)
    if not out.empty:
        out = out.sort_values(
            ["trade_date", "symbol"], kind="mergesort"
        ).reset_index(drop=True)
    return enforce_schema(out, REAL_RETURNS_SCHEMA)


# =============================================================================
# 4. Orchestration and persistence
# =============================================================================


def _safe_load_settings() -> Mapping[str, Any]:
    try:
        return load_settings()
    except Exception:
        return {}


def _safe_load_universe() -> Mapping[str, Any] | None:
    try:
        return load_universe()
    except Exception:
        return None


def _nested_get(mapping: Mapping[str, Any] | None, path: tuple[str, ...], default: Any) -> Any:
    cur: Any = mapping
    for key in path:
        if not isinstance(cur, Mapping) or key not in cur:
            return default
        cur = cur[key]
    return cur


def _lookup_universe_params(
    universe: Mapping[str, Any] | None,
    symbol: str,
) -> tuple[float | None, float | None]:
    if not isinstance(universe, Mapping):
        return None, None
    source: Any = universe
    if isinstance(source.get("symbols"), Mapping):
        source = source["symbols"]
    if not isinstance(source, Mapping):
        return None, None

    target: Any = None
    if symbol in source:
        target = source[symbol]
    else:
        target_cf = str(symbol).casefold()
        for key, value in source.items():
            if str(key).casefold() == target_cf:
                target = value
                break
    if target is None:
        return None, None

    if isinstance(target, Mapping):
        mult = _finite_float(target.get("multiplier"))
        tick = _finite_float(target.get("tick_size"))
    else:
        mult = _finite_float(getattr(target, "multiplier", None))
        tick = _finite_float(getattr(target, "tick_size", None))
    return mult, tick


def _looks_like_settings(value: Any) -> bool:
    return isinstance(value, Mapping) and any(
        key in value for key in ("data", "backtest", "portfolio", "project")
    )


def build_dual_track_for_symbol(
    raw_daily: pd.DataFrame,
    symbol: str,
    contract_meta: pd.DataFrame | None = None,
    trading_calendar: Any = None,
    settings: Mapping[str, Any] | None = None,
    universe: Mapping[str, Any] | None = None,
    *,
    roll_confirm_days: int | None = None,
    min_days_to_delivery_month: float | None = None,
    slippage_ticks_per_side: float | None = None,
    multiplier: float | Mapping[str, Any] | None = None,
    tick_size: float | Mapping[str, Any] | None = None,
) -> dict[str, pd.DataFrame]:
    """Build all three dual-track dataframes for a single symbol."""

    # Compatibility with callers passing positional (..., settings, universe,
    # trading_calendar) instead of the keyword form.
    if _looks_like_settings(trading_calendar) and (
        settings is None or not _looks_like_settings(settings)
    ):
        if settings is not None:
            orig_settings = trading_calendar
            orig_universe = settings
            orig_calendar = universe
            settings = orig_settings
            universe = orig_universe
            trading_calendar = orig_calendar
        else:
            settings = trading_calendar
            trading_calendar = None

    settings_obj: Mapping[str, Any] = (
        settings if settings is not None else _safe_load_settings()
    )
    universe_obj = universe if universe is not None else _safe_load_universe()

    confirm_days = (
        int(roll_confirm_days)
        if roll_confirm_days is not None
        else int(
            _nested_get(settings_obj, ("data", "roll_confirm_days"), 2)
        )
    )
    min_days = (
        float(min_days_to_delivery_month)
        if min_days_to_delivery_month is not None
        else float(
            _nested_get(settings_obj, ("data", "min_days_to_delivery_month"), 30)
        )
    )
    slip_ticks = (
        float(slippage_ticks_per_side)
        if slippage_ticks_per_side is not None
        else float(
            _nested_get(
                settings_obj, ("backtest", "slippage_ticks_per_side"), 1.5
            )
        )
    )

    auto_mult, auto_tick = _lookup_universe_params(universe_obj, symbol)
    mult_value: Any = multiplier if multiplier is not None else (
        auto_mult if auto_mult is not None else np.nan
    )
    tick_value: Any = tick_size if tick_size is not None else (
        auto_tick if auto_tick is not None else np.nan
    )

    raw_daily = _normalize_raw_daily(raw_daily, symbol)
    dominant = build_dominant_map(
        raw_daily,
        symbol,
        contract_meta=contract_meta,
        trading_calendar=trading_calendar,
        roll_confirm_days=confirm_days,
        min_days_to_delivery_month=min_days,
    )
    signal = build_signal_bars(raw_daily, dominant)
    returns = build_real_returns(
        raw_daily,
        dominant,
        mult_value,
        tick_value,
        contract_meta=contract_meta,
        slippage_ticks_per_side=slip_ticks,
    )
    return {
        "dominant_map": dominant,
        "signal_bars": signal,
        "real_returns": returns,
    }


def _concat_typed(parts: list[pd.DataFrame], schema: dict[str, str]) -> pd.DataFrame:
    non_empty = [p for p in parts if p is not None and not p.empty]
    if not non_empty:
        return empty_dataframe(schema)
    out = pd.concat(non_empty, ignore_index=True)
    out = enforce_schema(out, schema)
    if not out.empty:
        out = out.sort_values(
            ["trade_date", "symbol"], kind="mergesort"
        ).reset_index(drop=True)
        out = enforce_schema(out, schema)
    return out


def rebuild_all_dual_track(
    raw_dir: str | Path = RAW_DATA_DIR,
    processed_dir: str | Path = PROCESSED_DATA_DIR,
    symbols: Any = None,
    settings: Mapping[str, Any] | None = None,
    universe: Mapping[str, Any] | None = None,
    trading_calendar: Any = None,
    end_date: Any = None,
) -> dict[str, pd.DataFrame]:
    """Rebuild dual-track tables for all requested/discovered raw daily symbols."""
    raw_root = Path(raw_dir)
    processed_root = Path(processed_dir)
    daily_dir = raw_root / "daily"

    settings_obj: Mapping[str, Any] = (
        settings if settings is not None else _safe_load_settings()
    )
    universe_obj = universe if universe is not None else _safe_load_universe()

    if symbols is None:
        symbol_list = (
            sorted(p.stem for p in daily_dir.glob("*.parquet") if p.is_file())
            if daily_dir.exists()
            else []
        )
    elif isinstance(symbols, str):
        symbol_list = [normalize_symbol_code(symbols, universe_obj)]
    else:
        symbol_list = [
            normalize_symbol_code(str(sym), universe_obj) for sym in symbols
        ]

    meta_path = raw_root / "contract_meta.parquet"
    contract_meta = (
        read_parquet_or_empty(meta_path, CONTRACT_META_SCHEMA)
        if meta_path.exists()
        else None
    )

    cutoff = _as_naive_date(end_date)
    if end_date is not None and cutoff is None:
        raise ValueError(f"Invalid end_date: {end_date!r}")
    schemas = {
        "dominant_map": DOMINANT_MAP_SCHEMA,
        "signal_bars": SIGNAL_BARS_SCHEMA,
        "real_returns": REAL_RETURNS_SCHEMA,
    }
    parts: dict[str, list[pd.DataFrame]] = {name: [] for name in schemas}
    rebuilt_symbols: set[str] = set()

    for sym in dict.fromkeys(symbol_list):
        path = daily_dir / f"{sym}.parquet"
        if not path.exists():
            continue
        raw_daily = read_parquet_or_empty(path, RAW_DAILY_SCHEMA)
        if cutoff is not None:
            raw_daily = raw_daily.loc[raw_daily["trade_date"] <= cutoff]
        result = build_dual_track_for_symbol(
            raw_daily,
            sym,
            contract_meta=contract_meta,
            trading_calendar=trading_calendar,
            settings=settings_obj,
            universe=universe_obj,
        )
        rebuilt_symbols.add(sym)
        for name, frame in result.items():
            parts[name].append(frame)

    if not rebuilt_symbols:
        return {name: empty_dataframe(schema) for name, schema in schemas.items()}

    outputs: dict[str, pd.DataFrame] = {}
    for name, schema in schemas.items():
        target = processed_root / f"{name}.parquet"
        if symbols is not None:
            existing = read_parquet_or_empty(target, schema)
            parts[name].append(existing.loc[~existing["symbol"].isin(rebuilt_symbols)])
        outputs[name] = _concat_typed(parts[name], schema)

    for name, schema in schemas.items():
        write_parquet_atomic(outputs[name], processed_root / f"{name}.parquet", schema=schema)
    return outputs


__all__ = [
    "build_dominant_map",
    "build_signal_bars",
    "reconstruct_as_of_signal_bars",
    "build_real_returns",
    "build_dual_track_for_symbol",
    "rebuild_all_dual_track",
]
