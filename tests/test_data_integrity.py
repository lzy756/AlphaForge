"""Comprehensive offline Phase 1 data-integrity tests (acceptance matrix §6).

Covers all eight acceptance scenarios:
1. Asia/Shanghai timezone conversion and night-session trade-date attribution.
2. CZCE 3-digit year cross-decade disambiguation and globally unique keys.
3. Strictly causal dominant-contract switch rules and deterministic ordering.
4. Calendar-aware long-holiday delivery_force and INE early last-trade exit.
5. Warm-up day, unified-denominator two-leg cash P&L and missing-leg handling.
6. Prefix-truncation leak prevention and ``as_of`` signal reconstruction.
7. Term-structure roll yield, symbol normalization and mocked AltDataLoader.
8. Idempotent upsert, mocked TqDataLoader and quality / 10w executable pool.

Every test runs completely offline and isolates all file writes under
``tmp_path``; project ``data/`` and ``reports/`` are never touched.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from types import SimpleNamespace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

from alphaforge.config import load_settings, load_universe
from alphaforge.data.alt_loader import (
    AltDataLoader,
    compute_term_structure_from_chain,
)
from alphaforge.data.quality import (
    evaluate_data_quality,
    generate_quality_report,
    render_quality_markdown,
)
from alphaforge.data.rollover import (
    build_dominant_map,
    build_real_returns,
    build_signal_bars,
    rebuild_all_dual_track,
    reconstruct_as_of_signal_bars,
)
from alphaforge.data.schemas import (
    BROKER_POSITIONS_SCHEMA,
    CONTRACT_META_PK,
    CONTRACT_META_SCHEMA,
    DOMINANT_MAP_SCHEMA,
    RAW_60M_SCHEMA,
    RAW_DAILY_PK,
    RAW_DAILY_SCHEMA,
    REAL_RETURNS_SCHEMA,
    SIGNAL_BARS_SCHEMA,
    WAREHOUSE_RECEIPTS_SCHEMA,
    build_tq_contract_id,
    compute_exit_cutoff_date,
    delivery_month_start,
    enforce_schema,
    infer_futures_trade_date,
    make_contract_key,
    next_scheduled_trading_date,
    normalize_symbol_code,
    parse_contract_delivery,
    read_parquet_or_empty,
    upsert_parquet,
    utc_ns_to_shanghai_date,
    utc_ns_to_shanghai_ts,
    write_parquet_atomic,
)
from alphaforge.data.tq_loader import TqDataLoader, TqSdkClient

SHANGHAI = "Asia/Shanghai"


# =============================================================================
# Shared builders
# =============================================================================

def _sh_utc_ns(value: str) -> int:
    """Return UTC epoch nanoseconds for a Shanghai wall-clock timestamp."""
    return int(pd.Timestamp(value, tz=SHANGHAI).tz_convert("UTC").value)


def _daily_record(
    trade_date: str | pd.Timestamp,
    symbol: str,
    contract_key: str,
    instrument_id: str,
    delivery_year: int,
    delivery_month: int,
    close: float,
    *,
    open_price: float | None = None,
    volume: float = 1000.0,
    open_interest: float = 1000.0,
) -> dict[str, Any]:
    open_val = float(close if open_price is None else open_price)
    close_val = float(close)
    return {
        "trade_date": pd.Timestamp(trade_date).normalize(),
        "symbol": symbol,
        "contract_key": contract_key,
        "instrument_id": instrument_id,
        "delivery_year": int(delivery_year),
        "delivery_month": int(delivery_month),
        "open": open_val,
        "high": max(open_val, close_val) + 1.0,
        "low": min(open_val, close_val) - 1.0,
        "close": close_val,
        "volume": float(volume),
        "open_interest": float(open_interest),
        "upper_limit": close_val * 1.1,
        "lower_limit": close_val * 0.9,
    }


def _daily_frame(records: list[dict[str, Any]]) -> pd.DataFrame:
    return enforce_schema(pd.DataFrame(records), RAW_DAILY_SCHEMA)


def _meta_record(
    contract_key: str,
    instrument_id: str,
    symbol: str,
    exchange: str,
    delivery_year: int,
    delivery_month: int,
    *,
    multiplier: float = 10.0,
    tick_size: float = 1.0,
    last_trade_date: Any = None,
) -> dict[str, Any]:
    cutoff = compute_exit_cutoff_date(delivery_year, delivery_month, last_trade_date)
    return {
        "contract_key": contract_key,
        "instrument_id": instrument_id,
        "symbol": symbol,
        "exchange": exchange,
        "delivery_year": int(delivery_year),
        "delivery_month": int(delivery_month),
        "delivery_month_start": delivery_month_start(delivery_year, delivery_month),
        "last_trade_date": (
            pd.NaT if last_trade_date is None else pd.Timestamp(last_trade_date)
        ),
        "exit_cutoff_date": cutoff,
        "multiplier": float(multiplier),
        "tick_size": float(tick_size),
        "upper_limit": float("nan"),
        "lower_limit": float("nan"),
        "expired": False,
        "updated_at": pd.Timestamp("2026-01-01"),
    }


def _meta_frame(records: list[dict[str, Any]]) -> pd.DataFrame:
    return enforce_schema(pd.DataFrame(records), CONTRACT_META_SCHEMA)


def _rb_contract(
    year_month: str,
) -> tuple[str, str, int, int]:
    """Return (contract_key, instrument_id, delivery_year, delivery_month)."""
    year = 2000 + int(year_month[:2])
    month = int(year_month[2:])
    key = make_contract_key("SHFE", "rb", year, month)
    instrument = build_tq_contract_id("SHFE", "rb", year, month)
    return key, instrument, year, month


def _dom_row(
    trade_date: pd.Timestamp,
    symbol: str,
    key: str,
    instrument: str,
    year: int,
    month: int,
    *,
    status: str,
    is_warmup: bool = False,
    is_roll_day: bool = False,
    prev_key: str = "",
    prev_contract: str = "",
    roll_reason: str = "",
    confirm_date: Any = pd.NaT,
) -> dict[str, Any]:
    cutoff = compute_exit_cutoff_date(year, month)
    return {
        "trade_date": pd.Timestamp(trade_date).normalize(),
        "symbol": symbol,
        "dominant_contract_key": key,
        "dominant_contract": instrument,
        "delivery_year": int(year),
        "delivery_month": int(month),
        "exit_cutoff_date": cutoff,
        "days_to_exit": int((cutoff - pd.Timestamp(trade_date).normalize()).days),
        "is_warmup": bool(is_warmup),
        "is_roll_day": bool(is_roll_day),
        "prev_contract_key": prev_key,
        "prev_contract": prev_contract,
        "roll_reason": roll_reason,
        "signal_confirm_date": confirm_date,
        "status": status,
    }


# =============================================================================
# Scenario 1: Timezone and night-session trade-date attribution
# =============================================================================

def test_utc_ns_to_shanghai_no_minus_one_day_offset() -> None:
    # 2025-12-31 16:30 UTC == 2026-01-01 00:30 Asia/Shanghai.
    ns_new_year = pd.Series(
        [_sh_utc_ns("2026-01-01 00:30:00"), _sh_utc_ns("2025-12-31 23:59:00")]
    )
    dates = utc_ns_to_shanghai_date(ns_new_year)
    local_ts = utc_ns_to_shanghai_ts(ns_new_year)

    assert dates.dtype == np.dtype("datetime64[ns]")
    assert local_ts.dtype == np.dtype("datetime64[ns]")
    assert dates.iloc[0] == pd.Timestamp("2026-01-01")
    assert dates.iloc[1] == pd.Timestamp("2025-12-31")
    assert local_ts.iloc[0] == pd.Timestamp("2026-01-01 00:30:00")
    assert local_ts.iloc[1] == pd.Timestamp("2025-12-31 23:59:00")
    # Explicitly guard against the classic UTC-date -1 day shift.
    assert dates.iloc[0] != pd.Timestamp("2025-12-31")


def test_night_session_trade_date_inference_weekday_and_series() -> None:
    # Friday evening night session -> next Monday.
    friday_evening = infer_futures_trade_date(
        pd.Timestamp("2026-01-09 21:00:00")
    )
    assert friday_evening == pd.Timestamp("2026-01-12")

    # Saturday post-midnight session belongs to Monday as well.
    saturday_early = infer_futures_trade_date(
        pd.Timestamp("2026-01-10 01:00:00")
    )
    assert saturday_early == pd.Timestamp("2026-01-12")

    # Tuesday 01:00 is a trading day, so it belongs to Tuesday itself.
    tuesday_early = infer_futures_trade_date(
        pd.Timestamp("2026-01-06 01:00:00")
    )
    assert tuesday_early == pd.Timestamp("2026-01-06")

    # White session maps to the same natural calendar day.
    assert infer_futures_trade_date(
        pd.Timestamp("2026-01-09 09:00:00")
    ) == pd.Timestamp("2026-01-09")

    # UTC-aware scalar input is first converted to Asia/Shanghai:
    # 2026-01-05 13:30 UTC == 2026-01-05 21:30 Shanghai -> Tuesday 2026-01-06.
    assert infer_futures_trade_date(
        pd.Timestamp("2026-01-05 13:30:00", tz="UTC")
    ) == pd.Timestamp("2026-01-06")

    # Series input keeps alignment and derives each row independently.
    series = pd.Series(
        [
            pd.Timestamp("2026-01-09 21:00:00"),
            pd.Timestamp("2026-01-10 01:00:00"),
            pd.Timestamp("2026-01-06 01:00:00"),
        ],
        index=[10, 20, 30],
    )
    inferred = infer_futures_trade_date(series)
    assert isinstance(inferred, pd.Series)
    assert inferred.index.tolist() == [10, 20, 30]
    assert inferred.tolist() == [
        pd.Timestamp("2026-01-12"),
        pd.Timestamp("2026-01-12"),
        pd.Timestamp("2026-01-06"),
    ]


def test_night_session_trade_date_with_custom_holiday_calendar() -> None:
    # Spring Festival 2026: Feb 16-23 are holidays; next scheduled day is Feb 24.
    calendar = pd.to_datetime(
        [
            "2026-02-11",
            "2026-02-12",
            "2026-02-13",
            "2026-02-24",
            "2026-02-25",
        ]
    )
    assert next_scheduled_trading_date("2026-02-13", calendar) == pd.Timestamp(
        "2026-02-24"
    )

    # Friday 21:00 night session directly before the long holiday -> Feb 24.
    assert infer_futures_trade_date(
        pd.Timestamp("2026-02-13 21:00:00"), calendar
    ) == pd.Timestamp("2026-02-24")

    # Saturday 01:00 (after midnight, non-trading natural day) -> Feb 24.
    assert infer_futures_trade_date(
        pd.Timestamp("2026-02-14 01:00:00"), calendar
    ) == pd.Timestamp("2026-02-24")

    # Tuesday 2026-02-24 01:00 is a scheduled trading day -> same day.
    assert infer_futures_trade_date(
        pd.Timestamp("2026-02-24 01:00:00"), calendar
    ) == pd.Timestamp("2026-02-24")

    # Series form with custom holiday calendar.
    bars = pd.Series(
        [
            pd.Timestamp("2026-02-13 21:00:00"),
            pd.Timestamp("2026-02-14 01:00:00"),
            pd.Timestamp("2026-02-24 01:00:00"),
        ]
    )
    out = infer_futures_trade_date(bars, calendar)
    assert out.tolist() == [
        pd.Timestamp("2026-02-24"),
        pd.Timestamp("2026-02-24"),
        pd.Timestamp("2026-02-24"),
    ]


# =============================================================================
# Scenario 2: CZCE 3-digit year cross-decade disambiguation & unique keys
# =============================================================================

def test_czce_three_digit_year_disambiguation_cross_decade() -> None:
    # Same vendor id CZCE.TA701 observed in 2016-2017 must map to 2017-01.
    old = parse_contract_delivery(
        "CZCE.TA701", "CZCE", "2016-01-04", "2016-12-30"
    )
    assert old == (2017, 1)
    old_key = make_contract_key("CZCE", "TA", *old)
    assert old_key == "CZCE.TA.201701"

    # Same vendor id observed in 2026-2027 must map to 2027-01.
    new = parse_contract_delivery(
        "CZCE.TA701", "CZCE", "2026-01-05", "2026-12-31"
    )
    assert new == (2027, 1)
    new_key = make_contract_key("CZCE", "TA", *new)
    assert new_key == "CZCE.TA.202701"
    assert old_key != new_key

    # CZCE instrument-id round-trip remains the 3-digit vendor format.
    assert build_tq_contract_id("CZCE", "TA", 2017, 1) == "CZCE.TA701"
    assert build_tq_contract_id("CZCE", "TA", 2027, 1) == "CZCE.TA701"
    assert build_tq_contract_id("CZCE", "TA", 2027, 1) == "CZCE.TA701"

    # 4-digit exchanges are unaffected by CZCE rules.
    assert parse_contract_delivery("SHFE.rb2701", "SHFE") == (2027, 1)


def test_czce_disambiguation_conflict_or_missing_bounds_returns_none() -> None:
    # No observed quote bounds -> inherently ambiguous.
    assert parse_contract_delivery("CZCE.TA701", "CZCE") is None
    assert parse_contract_delivery("CZCE.TA701", "CZCE", min_trade_date="2016-01-04") is None
    assert parse_contract_delivery("CZCE.TA701", "CZCE", max_trade_date="2017-01-01") is None

    # Wide interval covering two same-digit decades is ambiguous -> None.
    assert (
        parse_contract_delivery(
            "CZCE.TA701", "CZCE", "2006-01-01", "2017-12-31"
        )
        is None
    )

    # Inconsistent bounds -> None; malformed/invalid inputs -> None.
    assert (
        parse_contract_delivery(
            "CZCE.TA701", "CZCE", "2017-12-31", "2016-01-01"
        )
        is None
    )
    assert parse_contract_delivery("CZCE.TA701", "SHFE", "2016-01-01", "2017-01-01") is None
    assert parse_contract_delivery("CZCE.TA70", "CZCE", "2016-01-01", "2017-01-01") is None
    assert parse_contract_delivery("CZCE.TA713", "CZCE", "2016-01-01", "2017-01-01") is None
    assert parse_contract_delivery("CZCE.TA701", "UNKNOWN", "2016-01-01", "2017-01-01") is None


def test_czce_unique_contract_key_meta_rows_do_not_overwrite(tmp_path: Path) -> None:
    meta = _meta_frame(
        [
            _meta_record(
                "CZCE.TA.201701",
                "CZCE.TA701",
                "TA",
                "CZCE",
                2017,
                1,
                multiplier=5.0,
                tick_size=2.0,
                last_trade_date="2017-01-15",
            ),
            _meta_record(
                "CZCE.TA.202701",
                "CZCE.TA701",
                "TA",
                "CZCE",
                2027,
                1,
                multiplier=5.0,
                tick_size=2.0,
                last_trade_date="2027-01-15",
            ),
        ]
    )
    path = tmp_path / "contract_meta.parquet"
    merged = upsert_parquet(path, meta, CONTRACT_META_PK, CONTRACT_META_SCHEMA)

    assert len(merged) == 2
    assert set(merged["contract_key"]) == {"CZCE.TA.201701", "CZCE.TA.202701"}
    # Both rows keep the same vendor instrument_id yet coexist because the
    # primary key is the globally unique contract_key.
    assert merged["instrument_id"].tolist().count("CZCE.TA701") == 2
    reread = read_parquet_or_empty(path, CONTRACT_META_SCHEMA)
    assert len(reread) == 2
    assert reread.loc[
        reread["contract_key"] == "CZCE.TA.201701", "delivery_year"
    ].iloc[0] == 2017
    assert reread.loc[
        reread["contract_key"] == "CZCE.TA.202701", "delivery_year"
    ].iloc[0] == 2027


# =============================================================================
# Scenario 3: Dominant switch rules and deterministic ordering
# =============================================================================

def _switch_contract_defs() -> dict[str, tuple[str, str, int, int]]:
    a = _rb_contract("2605")
    b = _rb_contract("2609")
    c = _rb_contract("2701")
    return {"A": a, "B": b, "C": c}


def test_dominant_requires_two_consecutive_days_of_oi_and_volume() -> None:
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    dates = list(pd.to_datetime(["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"]))
    # A dominates warm-up; B exceeds both OI and volume on t1 and t2 -> roll at t3.
    oi_vol = {
        0: {"A": (1000, 1000), "B": (500, 500)},
        1: {"A": (800, 800), "B": (900, 900)},
        2: {"A": (700, 700), "B": (1000, 1000)},
        3: {"A": (700, 700), "B": (1000, 1000)},
    }
    prices = {
        0: {"A": 100.0, "B": 110.0},
        1: {"A": 101.0, "B": 111.0},
        2: {"A": 102.0, "B": 112.0},
        3: {"A": 103.0, "B": 113.0},
    }
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m) in {"A": (a_key, a_inst, ay, am), "B": (b_key, b_inst, by, bm)}.items():
            oi, vol = oi_vol[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, prices[i][tag],
                    volume=vol, open_interest=oi,
                )
            )
    dom = build_dominant_map(_daily_frame(records), "rb")

    assert len(dom) == 4
    assert dom["dominant_contract_key"].tolist() == [a_key, a_key, a_key, b_key]
    assert dom["is_warmup"].tolist() == [True, False, False, False]
    assert dom["roll_reason"].tolist() == ["warmup_init", "", "", "oi_vol_confirm"]
    assert dom["is_roll_day"].tolist() == [False, False, False, True]
    roll = dom.iloc[3]
    assert roll["prev_contract_key"] == a_key
    assert roll["signal_confirm_date"] == dates[2]
    assert pd.Timestamp(roll["signal_confirm_date"]) < pd.Timestamp(roll["trade_date"])


def test_dominant_single_metric_surpass_and_single_day_do_not_roll() -> None:
    # Case 1: B exceeds only OI (volume stays lower) for several days -> no roll.
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    dates = list(pd.to_datetime(["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"]))
    oi_vol_single_metric = {
        0: {"A": (1000, 1000), "B": (500, 500)},
        1: {"A": (800, 800), "B": (900, 700)},
        2: {"A": (700, 700), "B": (1000, 600)},
        3: {"A": (700, 700), "B": (1100, 650)},
    }
    records = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m) in {"A": (a_key, a_inst, ay, am), "B": (b_key, b_inst, by, bm)}.items():
            oi, vol = oi_vol_single_metric[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, 100.0 + i,
                    volume=vol, open_interest=oi,
                )
            )
    dom = build_dominant_map(_daily_frame(records), "rb")
    assert dom["dominant_contract_key"].tolist() == [a_key] * 4
    assert not bool(dom["is_roll_day"].any())

    # Case 2: B exceeds both metrics on only one day, then drops -> no roll.
    dates2 = list(
        pd.to_datetime(
            ["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"]
        )
    )
    oi_vol_one_day = {
        0: {"A": (1000, 1000), "B": (500, 500)},
        1: {"A": (800, 800), "B": (900, 900)},
        2: {"A": (900, 900), "B": (800, 800)},
        3: {"A": (900, 900), "B": (800, 800)},
    }
    records2 = []
    for i, day in enumerate(dates2):
        for tag, (key, inst, y, m) in {"A": (a_key, a_inst, ay, am), "B": (b_key, b_inst, by, bm)}.items():
            oi, vol = oi_vol_one_day[i][tag]
            records2.append(
                _daily_record(
                    day, "rb", key, inst, y, m, 100.0 + i,
                    volume=vol, open_interest=oi,
                )
            )
    dom2 = build_dominant_map(_daily_frame(records2), "rb")
    assert dom2["dominant_contract_key"].tolist() == [a_key] * 4
    assert not bool(dom2["is_roll_day"].any())


def test_dominant_missing_candidate_day_resets_consecutive_streak() -> None:
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    dates = list(
        pd.to_datetime(
            [
                "2026-01-05",
                "2026-01-06",
                "2026-01-07",
                "2026-01-08",
                "2026-01-09",
                "2026-01-12",
            ]
        )
    )
    # t1 B double-exceeds (streak=1); t2 B report is missing (reset);
    # t3 and t4 double-exceed again -> roll only at t5.
    oi_vol = {
        0: {"A": (1000, 1000), "B": (500, 500)},
        1: {"A": (800, 800), "B": (900, 900)},
        2: {"A": (800, 800)},  # B missing
        3: {"A": (800, 800), "B": (900, 900)},
        4: {"A": (700, 700), "B": (1000, 1000)},
        5: {"A": (700, 700), "B": (1000, 1000)},
    }
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m) in {"A": (a_key, a_inst, ay, am), "B": (b_key, b_inst, by, bm)}.items():
            if tag not in oi_vol[i]:
                continue
            oi, vol = oi_vol[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, 100.0 + i,
                    volume=vol, open_interest=oi,
                )
            )
    dom = build_dominant_map(_daily_frame(records), "rb")

    assert dom["dominant_contract_key"].tolist() == [
        a_key, a_key, a_key, a_key, a_key, b_key,
    ]
    assert dom["is_roll_day"].tolist() == [False, False, False, False, False, True]
    assert dom.iloc[4]["roll_reason"] == ""
    assert dom.iloc[5]["roll_reason"] == "oi_vol_confirm"
    assert dom.iloc[5]["signal_confirm_date"] == dates[4]


def test_dominant_missing_active_bar_rolls_and_never_backfills_same_day() -> None:
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    dates = list(
        pd.to_datetime(
            ["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"]
        )
    )
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        if i == 0:
            records.append(
                _daily_record(day, "rb", a_key, a_inst, ay, am, 100.0, volume=1000, open_interest=1000)
            )
            records.append(
                _daily_record(day, "rb", b_key, b_inst, by, bm, 110.0, volume=500, open_interest=500)
            )
        elif i == 1:
            records.append(
                _daily_record(day, "rb", a_key, a_inst, ay, am, 101.0, volume=800, open_interest=800)
            )
            records.append(
                _daily_record(day, "rb", b_key, b_inst, by, bm, 111.0, volume=900, open_interest=900)
            )
        elif i == 2:
            # Active A has no bar today; B trades normally and is a legal far month.
            records.append(
                _daily_record(day, "rb", b_key, b_inst, by, bm, 112.0, volume=900, open_interest=900)
            )
        else:
            records.append(
                _daily_record(day, "rb", a_key, a_inst, ay, am, 102.0, volume=800, open_interest=800)
            )
            records.append(
                _daily_record(day, "rb", b_key, b_inst, by, bm, 113.0, volume=1000, open_interest=1000)
            )
    dom = build_dominant_map(_daily_frame(records), "rb")

    # On missing-bar day the active contract stays A (no same-day backfill).
    assert dom.iloc[2]["dominant_contract_key"] == a_key
    assert dom.iloc[2]["status"] == "missing_bar"
    assert not bool(dom.iloc[2]["is_roll_day"])
    # Next day rolls to B with missing_bar_roll, confirmed on the missing day.
    assert dom.iloc[3]["dominant_contract_key"] == b_key
    assert dom.iloc[3]["is_roll_day"]
    assert dom.iloc[3]["roll_reason"] == "missing_bar_roll"
    assert dom.iloc[3]["signal_confirm_date"] == dates[2]


def test_dominant_never_rolls_back_to_earlier_delivery_contract() -> None:
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    dates = list(
        pd.to_datetime(
            [
                "2026-01-05",
                "2026-01-06",
                "2026-01-07",
                "2026-01-08",
                "2026-01-09",
                "2026-01-12",
                "2026-01-13",
            ]
        )
    )
    # A warms up, then B switches in; afterwards A becomes huge but is an
    # earlier delivery month and must never be considered as a candidate again.
    oi_vol = {
        0: {"A": (1000, 1000), "B": (500, 500)},
        1: {"A": (800, 800), "B": (900, 900)},
        2: {"A": (700, 700), "B": (1000, 1000)},
        3: {"A": (5000, 5000), "B": (100, 100)},
        4: {"A": (6000, 6000), "B": (100, 100)},
        5: {"A": (7000, 7000), "B": (100, 100)},
        6: {"A": (8000, 8000), "B": (100, 100)},
    }
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m) in {"A": (a_key, a_inst, ay, am), "B": (b_key, b_inst, by, bm)}.items():
            oi, vol = oi_vol[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, 100.0 + i,
                    volume=vol, open_interest=oi,
                )
            )
    dom = build_dominant_map(_daily_frame(records), "rb")

    assert dom["dominant_contract_key"].tolist() == [
        a_key, a_key, a_key, b_key, b_key, b_key, b_key,
    ]
    assert dom["is_roll_day"].tolist() == [
        False, False, False, True, False, False, False,
    ]
    assert dom.iloc[3]["roll_reason"] == "oi_vol_confirm"
    assert (dom.iloc[3:]["dominant_contract_key"] == b_key).all()


def test_dominant_deterministic_sort_tiebreak_and_row_order() -> None:
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    c_key, c_inst, cy, cm = _rb_contract("2701")
    dates = list(
        pd.to_datetime(["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"])
    )
    # On t1/t2 both B and C reach streak=2 with identical OI/volume; the
    # deterministic sort key picks the nearer delivery month (B, 2026-09).
    oi_vol = {
        0: {"A": (10000, 10000), "B": (5000, 5000), "C": (5000, 5000)},
        1: {"A": (1000, 1000), "B": (5000, 5000), "C": (5000, 5000)},
        2: {"A": (1000, 1000), "B": (5000, 5000), "C": (5000, 5000)},
        3: {"A": (1000, 1000), "B": (5000, 5000), "C": (5000, 5000)},
    }
    contract_defs = {
        "A": (a_key, a_inst, ay, am),
        "B": (b_key, b_inst, by, bm),
        "C": (c_key, c_inst, cy, cm),
    }
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m) in contract_defs.items():
            oi, vol = oi_vol[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, 100.0 + i + (tag == "C") * 5,
                    volume=vol, open_interest=oi,
                )
            )
    raw = _daily_frame(records)
    dom = build_dominant_map(raw, "rb")
    assert dom["dominant_contract_key"].tolist() == [a_key, a_key, a_key, b_key]
    assert dom.iloc[3]["roll_reason"] == "oi_vol_confirm"

    # Row-order independence: shuffling raw input yields the exact same map.
    shuffled = raw.sample(frac=1.0, random_state=123).reset_index(drop=True)
    dom_shuffled = build_dominant_map(shuffled, "rb")
    pd.testing.assert_frame_equal(dom, dom_shuffled)


# =============================================================================
# Scenario 4: Long-holiday delivery_force & INE early last-trade date
# =============================================================================

def test_spring_festival_calendar_triggers_delivery_force() -> None:
    old_key, old_inst, oy, om = _rb_contract("2604")
    far_key, far_inst, fy, fm = _rb_contract("2609")
    old_meta = _meta_record(
        old_key, old_inst, "rb", "SHFE", oy, om,
        last_trade_date="2026-03-20",
    )
    far_meta = _meta_record(
        far_key, far_inst, "rb", "SHFE", fy, fm,
        last_trade_date="2026-09-15",
    )
    meta = _meta_frame([old_meta, far_meta])
    # Verify the scenario numbers: 35 days before holiday, 24 days after.
    cutoff = compute_exit_cutoff_date(oy, om, "2026-03-20")
    assert cutoff == pd.Timestamp("2026-03-20")
    assert (cutoff - pd.Timestamp("2026-02-13")).days == 35
    assert (cutoff - pd.Timestamp("2026-02-24")).days == 24
    assert (cutoff - pd.Timestamp("2026-02-24")).days < 30

    dates = list(
        pd.to_datetime(
            ["2026-02-11", "2026-02-12", "2026-02-13", "2026-02-24", "2026-02-25"]
        )
    )
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        records.append(
            _daily_record(
                day, "rb", old_key, old_inst, oy, om, 100.0 + i,
                volume=1000, open_interest=1000,
            )
        )
        records.append(
            _daily_record(
                day, "rb", far_key, far_inst, fy, fm, 110.0 + i,
                volume=500, open_interest=500,
            )
        )
    raw = _daily_frame(records)
    calendar = pd.to_datetime(
        ["2026-02-11", "2026-02-12", "2026-02-13", "2026-02-24", "2026-02-25"]
    )

    dom = build_dominant_map(raw, "rb", contract_meta=meta, trading_calendar=calendar)
    assert dom["dominant_contract_key"].tolist() == [
        old_key, old_key, old_key, far_key, far_key,
    ]
    # Feb 13 row itself still holds old contract with 35 days to exit.
    feb13 = dom[dom["trade_date"] == pd.Timestamp("2026-02-13")].iloc[0]
    assert feb13["dominant_contract_key"] == old_key
    assert feb13["days_to_exit"] == 35
    assert not bool(feb13["is_roll_day"])
    # Feb 13 post-close triggers delivery_force executed on Feb 24.
    feb24 = dom[dom["trade_date"] == pd.Timestamp("2026-02-24")].iloc[0]
    assert feb24["dominant_contract_key"] == far_key
    assert feb24["is_roll_day"]
    assert feb24["roll_reason"] == "delivery_force"
    assert feb24["prev_contract_key"] == old_key
    assert feb24["signal_confirm_date"] == pd.Timestamp("2026-02-13")
    assert feb24["status"] == "ok"

    # Without holiday calendar, next weekday is Feb 16 (32 days >= 30), so the
    # force roll is NOT triggered on Feb 13.
    dom_weekday = build_dominant_map(raw, "rb", contract_meta=meta)
    feb24_weekday = dom_weekday[
        dom_weekday["trade_date"] == pd.Timestamp("2026-02-24")
    ].iloc[0]
    assert feb24_weekday["dominant_contract_key"] == old_key
    assert not bool(feb24_weekday["is_roll_day"])


def test_ine_last_trade_date_before_delivery_month_start_exits_earlier() -> None:
    # INE sc: last_trade_date (Feb 20) precedes delivery month start (Mar 1),
    # so exit_cutoff_date must be the earlier last_trade_date.
    assert compute_exit_cutoff_date(2026, 3, "2026-02-20") == pd.Timestamp(
        "2026-02-20"
    )
    assert compute_exit_cutoff_date(2026, 3, "2026-03-15") == pd.Timestamp(
        "2026-03-01"
    )
    # Timezone-aware last_trade_date converted to Asia/Shanghai calendar date:
    # 2026-02-19 16:30 UTC == 2026-02-20 00:30 Shanghai.
    assert compute_exit_cutoff_date(
        2026, 3, "2026-02-19 16:30:00+00:00"
    ) == pd.Timestamp("2026-02-20")

    old_key = make_contract_key("INE", "sc", 2026, 3)
    old_inst = build_tq_contract_id("INE", "sc", 2026, 3)
    far_key = make_contract_key("INE", "sc", 2026, 6)
    far_inst = build_tq_contract_id("INE", "sc", 2026, 6)
    meta_with_ltd = _meta_frame(
        [
            _meta_record(
                old_key, old_inst, "sc", "INE", 2026, 3,
                multiplier=1000.0, tick_size=0.1,
                last_trade_date="2026-02-20",
            ),
            _meta_record(
                far_key, far_inst, "sc", "INE", 2026, 6,
                multiplier=1000.0, tick_size=0.1,
                last_trade_date="2026-05-20",
            ),
        ]
    )
    meta_without_ltd = _meta_frame(
        [
            _meta_record(
                old_key, old_inst, "sc", "INE", 2026, 3,
                multiplier=1000.0, tick_size=0.1,
            ),
            _meta_record(
                far_key, far_inst, "sc", "INE", 2026, 6,
                multiplier=1000.0, tick_size=0.1,
            ),
        ]
    )
    dates = list(
        pd.to_datetime(
            ["2026-01-19", "2026-01-20", "2026-01-21", "2026-01-22"]
        )
    )
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        records.append(
            _daily_record(
                day, "sc", old_key, old_inst, 2026, 3, 500.0 + i,
                volume=1000, open_interest=1000,
            )
        )
        records.append(
            _daily_record(
                day, "sc", far_key, far_inst, 2026, 6, 510.0 + i,
                volume=500, open_interest=500,
            )
        )
    raw = _daily_frame(records)

    dom_early = build_dominant_map(raw, "sc", contract_meta=meta_with_ltd)
    assert dom_early["dominant_contract_key"].tolist() == [
        old_key, old_key, old_key, far_key,
    ]
    jan21 = dom_early[dom_early["trade_date"] == pd.Timestamp("2026-01-21")].iloc[0]
    assert jan21["days_to_exit"] == 30  # Feb 20 - Jan 21 == 30
    jan22 = dom_early[dom_early["trade_date"] == pd.Timestamp("2026-01-22")].iloc[0]
    assert jan22["is_roll_day"]
    assert jan22["roll_reason"] == "delivery_force"
    assert jan22["prev_contract_key"] == old_key

    # Without early last_trade_date, cutoff is Mar 1 (39+ days away on Jan 21),
    # so no force roll happens by Jan 22.
    dom_month_start = build_dominant_map(
        raw, "sc", contract_meta=meta_without_ltd
    )
    jan22_month = dom_month_start[
        dom_month_start["trade_date"] == pd.Timestamp("2026-01-22")
    ].iloc[0]
    assert jan22_month["dominant_contract_key"] == old_key
    assert not bool(jan22_month["is_roll_day"])


# =============================================================================
# Scenario 5: Warm-up, unified-denominator two-leg P&L, missing legs
# =============================================================================

def _roll_scenario_frames() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build raw daily + meta frames that roll A->B on t3 with a 10% gap."""
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    dates = list(
        pd.to_datetime(
            ["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"]
        )
    )
    oi_vol = {
        0: {"A": (1000, 1000), "B": (500, 500)},
        1: {"A": (800, 800), "B": (900, 900)},
        2: {"A": (700, 700), "B": (1000, 1000)},
        3: {"A": (700, 700), "B": (1000, 1000)},
    }
    # t2 is confirm day: A closes 100, B closes 110 (+10% roll gap).
    # t3 roll day: A opens 101; B opens 110 (gap), closes 112.
    prices = {
        0: {"A": 97.0, "B": 105.0},
        1: {"A": 99.0, "B": 107.0},
        2: {"A": 100.0, "B": 110.0},
        3: {"A": 102.0, "B": 112.0},
    }
    opens = {
        0: {"A": 97.0, "B": 105.0},
        1: {"A": 98.0, "B": 106.0},
        2: {"A": 99.0, "B": 109.0},
        3: {"A": 101.0, "B": 110.0},
    }
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m) in {
            "A": (a_key, a_inst, ay, am),
            "B": (b_key, b_inst, by, bm),
        }.items():
            oi, vol = oi_vol[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, prices[i][tag],
                    open_price=opens[i][tag], volume=vol, open_interest=oi,
                )
            )
    raw = _daily_frame(records)
    meta = _meta_frame(
        [
            _meta_record(
                a_key, a_inst, "rb", "SHFE", ay, am,
                multiplier=10.0, tick_size=1.0,
            ),
            _meta_record(
                b_key, b_inst, "rb", "SHFE", by, bm,
                multiplier=20.0, tick_size=0.5,
            ),
        ]
    )
    dom = build_dominant_map(raw, "rb", contract_meta=meta)
    return raw, dom, meta, pd.DataFrame(
        {
            "a_key": [a_key],
            "b_key": [b_key],
            "t3": [dates[3]],
        }
    )


def test_warmup_and_two_leg_cash_pnl_ignores_ten_percent_roll_gap() -> None:
    raw, dom, meta, keys = _roll_scenario_frames()
    a_key = keys["a_key"].iloc[0]
    b_key = keys["b_key"].iloc[0]
    t3 = keys["t3"].iloc[0]

    # State machine sanity: warm-up on t0, roll A->B on t3.
    assert dom.iloc[0]["is_warmup"]
    assert dom.iloc[0]["status"] == "warmup"
    assert dom.iloc[0]["roll_reason"] == "warmup_init"
    assert dom.iloc[3]["dominant_contract_key"] == b_key
    assert dom.iloc[3]["is_roll_day"]
    assert dom.iloc[3]["prev_contract_key"] == a_key

    # Signal track records confirm-day (t2) spread: 110 - 100 = 10, ratio 1.1.
    sig = build_signal_bars(raw, dom)
    sig_roll = sig[sig["trade_date"] == t3].iloc[0]
    assert sig_roll["roll_diff"] == pytest.approx(10.0, abs=1e-12)
    assert sig_roll["roll_ratio"] == pytest.approx(1.1, abs=1e-12)

    returns = build_real_returns(
        raw,
        dom,
        multiplier=10.0,  # meta overrides per-contract: new leg uses 20.0
        tick_size=1.0,     # meta overrides per-contract: new leg uses 0.5
        contract_meta=meta,
        slippage_ticks_per_side=1.5,
    )

    # Warm-up day produces no return.
    r0 = returns.iloc[0]
    assert bool(r0["is_warmup"])
    assert pd.isna(r0["gross_ret"])
    assert r0["roll_cost"] == 0.0
    assert pd.isna(r0["real_ret"])
    assert r0["return_status"] == "warmup"

    # Roll day manual unified-denominator two-leg cash P&L.
    r3 = returns[returns["trade_date"] == t3].iloc[0]
    m_old, d_old = 10.0, 1.0
    m_new, d_new = 20.0, 0.5
    close_old_prev = 100.0
    open_old_curr = 101.0
    open_new_curr = 110.0  # 10% gap vs old close
    close_new_curr = 112.0
    slippage_ticks = 1.5
    base_notional = m_old * close_old_prev
    gross_pnl = (
        m_old * (open_old_curr - close_old_prev)
        + m_new * (close_new_curr - open_new_curr)
    )
    slip_cny = slippage_ticks * (d_old * m_old + d_new * m_new)
    expected_gross = gross_pnl / base_notional
    expected_roll_cost = slip_cny / base_notional
    expected_real = (gross_pnl - slip_cny) / base_notional

    assert expected_gross == pytest.approx(0.05, abs=1e-12)
    assert expected_roll_cost == pytest.approx(0.03, abs=1e-12)
    assert expected_real == pytest.approx(0.02, abs=1e-12)

    assert r3["return_status"] == "roll_ok"
    assert r3["gross_ret"] == pytest.approx(expected_gross, abs=1e-12)
    assert r3["roll_cost"] == pytest.approx(expected_roll_cost, abs=1e-12)
    assert r3["real_ret"] == pytest.approx(expected_real, abs=1e-12)
    assert r3["real_ret"] == pytest.approx(
        r3["gross_ret"] - r3["roll_cost"], abs=1e-12
    )

    # The 10% overnight gap must NOT leak into gross_ret as a fake jump.
    gap = open_new_curr / close_old_prev - 1.0
    naive_close_to_close = m_new * (close_new_curr - close_old_prev) / base_notional
    assert gap == pytest.approx(0.10, abs=1e-12)
    assert abs(r3["gross_ret"] - gap) > 1e-3
    assert abs(r3["gross_ret"] - naive_close_to_close) > 1e-3


def test_missing_old_or_new_leg_returns_nan_without_fabrication() -> None:
    raw, dom, meta, keys = _roll_scenario_frames()
    a_key = keys["a_key"].iloc[0]
    b_key = keys["b_key"].iloc[0]
    t3 = keys["t3"].iloc[0]

    raw_no_old = raw[
        ~(
            (raw["trade_date"] == t3)
            & (raw["contract_key"] == a_key)
        )
    ].reset_index(drop=True)
    returns_old = build_real_returns(
        raw_no_old,
        dom,
        multiplier=10.0,
        tick_size=1.0,
        contract_meta=meta,
        slippage_ticks_per_side=1.5,
    )
    row_old = returns_old[returns_old["trade_date"] == t3].iloc[0]
    assert row_old["return_status"] == "missing_old_leg"
    assert pd.isna(row_old["gross_ret"])
    assert pd.isna(row_old["roll_cost"])
    assert pd.isna(row_old["real_ret"])

    raw_no_new = raw[
        ~(
            (raw["trade_date"] == t3)
            & (raw["contract_key"] == b_key)
        )
    ].reset_index(drop=True)
    returns_new = build_real_returns(
        raw_no_new,
        dom,
        multiplier=10.0,
        tick_size=1.0,
        contract_meta=meta,
        slippage_ticks_per_side=1.5,
    )
    row_new = returns_new[returns_new["trade_date"] == t3].iloc[0]
    assert row_new["return_status"] == "missing_new_leg"
    assert pd.isna(row_new["gross_ret"])
    assert pd.isna(row_new["roll_cost"])
    assert pd.isna(row_new["real_ret"])
    # Guard against fabricated finite values in either leg.
    assert not np.isfinite(row_old["gross_ret"])
    assert not np.isfinite(row_new["real_ret"])


# =============================================================================
# Scenario 6: Prefix truncation and as_of reconstruction invariance
# =============================================================================

def _prefix_invariance_dataset() -> tuple[pd.DataFrame, list[pd.Timestamp], str]:
    a_key, a_inst, ay, am = _rb_contract("2605")
    b_key, b_inst, by, bm = _rb_contract("2609")
    c_key, c_inst, cy, cm = _rb_contract("2701")
    dates = list(
        pd.to_datetime(
            [
                "2026-01-05",
                "2026-01-06",
                "2026-01-07",
                "2026-01-08",
                "2026-01-09",
                "2026-01-12",
                "2026-01-13",
                "2026-01-14",
            ]
        )
    )
    # t0 warmup A; t1-t2 B double-exceeds -> roll t3 to B;
    # t4-t5 C double-exceeds -> roll t6 to C.
    oi_vol = {
        0: {"A": (1000, 1000), "B": (500, 500), "C": (400, 400)},
        1: {"A": (800, 800), "B": (900, 900), "C": (400, 400)},
        2: {"A": (700, 700), "B": (1000, 1000), "C": (400, 400)},
        3: {"A": (300, 300), "B": (600, 600), "C": (500, 500)},
        4: {"A": (300, 300), "B": (500, 500), "C": (700, 700)},
        5: {"A": (300, 300), "B": (400, 400), "C": (900, 900)},
        6: {"A": (300, 300), "B": (400, 400), "C": (600, 600)},
        7: {"A": (300, 300), "B": (400, 400), "C": (600, 600)},
    }
    a_prices = [100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0]
    b_prices = [110.0, 111.0, 112.0, 114.0, 115.0, 116.0, 118.0, 119.0]
    c_prices = [120.0, 121.0, 122.0, 123.0, 124.0, 125.0, 127.0, 128.0]
    contract_defs = {
        "A": (a_key, a_inst, ay, am, a_prices),
        "B": (b_key, b_inst, by, bm, b_prices),
        "C": (c_key, c_inst, cy, cm, c_prices),
    }
    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        for tag, (key, inst, y, m, price_series) in contract_defs.items():
            oi, vol = oi_vol[i][tag]
            records.append(
                _daily_record(
                    day, "rb", key, inst, y, m, price_series[i],
                    open_price=price_series[i] - 0.5,
                    volume=vol, open_interest=oi,
                )
            )
    return _daily_frame(records), dates, c_key


def test_prefix_truncation_and_as_of_reconstruction_invariance() -> None:
    raw, dates, c_key = _prefix_invariance_dataset()
    cutoff_T = dates[5]  # before the second roll executes on dates[6]

    # Full run.
    dom_full = build_dominant_map(raw, "rb")
    sig_full = build_signal_bars(raw, dom_full)
    ret_full = build_real_returns(
        raw, dom_full, multiplier=10.0, tick_size=1.0,
        slippage_ticks_per_side=1.5,
    )

    # Truncated run at T.
    raw_trunc = raw[raw["trade_date"] <= cutoff_T].reset_index(drop=True)
    dom_trunc = build_dominant_map(raw_trunc, "rb")
    sig_trunc = build_signal_bars(raw_trunc, dom_trunc)
    ret_trunc = build_real_returns(
        raw_trunc, dom_trunc, multiplier=10.0, tick_size=1.0,
        slippage_ticks_per_side=1.5,
    )

    dom_prefix = dom_full[
        dom_full["trade_date"] <= cutoff_T
    ].reset_index(drop=True)
    ret_prefix = ret_full[
        ret_full["trade_date"] <= cutoff_T
    ].reset_index(drop=True)
    pd.testing.assert_frame_equal(dom_prefix, dom_trunc, check_exact=True)
    pd.testing.assert_frame_equal(ret_prefix, ret_trunc, check_exact=True)
    assert len(dom_trunc) == 6
    assert bool(dom_trunc["is_roll_day"].sum() == 1)
    assert bool(dom_full["is_roll_day"].sum() == 2)

    # reconstruct_as_of_signal_bars(full, T) must be bit-for-bit identical to
    # the fully rebuilt truncated-at-T signal bars.
    recon_full = reconstruct_as_of_signal_bars(sig_full, cutoff_T)
    pd.testing.assert_frame_equal(recon_full, sig_trunc, check_exact=True)

    # Anchor at as_of is zero-offset / raw close, and the future roll at t6
    # really did alter the full anchored frame (so the equality test is
    # meaningful rather than trivially true).
    anchor_row = recon_full[recon_full["trade_date"] == cutoff_T].iloc[0]
    assert anchor_row["cum_diff_offset"] == 0.0
    assert anchor_row["close_adj"] == anchor_row["close_raw"]
    assert anchor_row["close_ratio_adj"] == anchor_row["close_raw"]
    full_prefix = sig_full[sig_full["trade_date"] <= cutoff_T].reset_index(drop=True)
    assert not np.allclose(
        full_prefix["close_adj"].to_numpy(dtype="float64"),
        recon_full["close_adj"].to_numpy(dtype="float64"),
        equal_nan=True,
    )

    # Every roll row must be confirmed strictly before execution date.
    for frame in (dom_full, dom_trunc):
        roll_rows = frame[frame["is_roll_day"]]
        assert len(roll_rows) > 0
        confirm = pd.to_datetime(roll_rows["signal_confirm_date"], errors="coerce")
        trade = pd.to_datetime(roll_rows["trade_date"], errors="coerce")
        assert confirm.notna().all()
        assert (confirm < trade).all()
        assert (roll_rows["prev_contract_key"] != "").all()
        assert (
            roll_rows["prev_contract_key"] != roll_rows["dominant_contract_key"]
        ).all()
    assert dom_full.iloc[6]["dominant_contract_key"] == c_key


# =============================================================================
# Scenario 7: Term structure, symbol normalization, mocked AltDataLoader
# =============================================================================

def test_term_structure_roll_yield_backwardation_and_contango() -> None:
    trade_date = pd.Timestamp("2026-01-05")
    near_key = make_contract_key("SHFE", "rb", 2026, 5)
    near_inst = build_tq_contract_id("SHFE", "rb", 2026, 5)
    far_key = make_contract_key("SHFE", "rb", 2026, 9)
    far_inst = build_tq_contract_id("SHFE", "rb", 2026, 9)
    later_key = make_contract_key("SHFE", "rb", 2026, 11)
    later_inst = build_tq_contract_id("SHFE", "rb", 2026, 11)
    dom = pd.DataFrame(
        [
            {
                "trade_date": trade_date,
                "symbol": "rb",
                "dominant_contract_key": near_key,
                "dominant_contract": near_inst,
            }
        ]
    )

    def _run(near_close: float, far_close: float) -> pd.DataFrame:
        raw = _daily_frame(
            [
                _daily_record(
                    trade_date, "rb", near_key, near_inst, 2026, 5, near_close,
                    volume=5000, open_interest=10000,
                ),
                _daily_record(
                    trade_date, "rb", far_key, far_inst, 2026, 9, far_close,
                    volume=4000, open_interest=5000,
                ),
                # Later contract has lower OI so it must not be selected as far.
                _daily_record(
                    trade_date, "rb", later_key, later_inst, 2026, 11, far_close - 10.0,
                    volume=1000, open_interest=100,
                ),
            ]
        )
        return compute_term_structure_from_chain(raw, dom)

    days_between = (pd.Timestamp("2026-09-01") - pd.Timestamp("2026-05-01")).days
    assert days_between == 123

    backwardation = _run(4000.0, 3800.0)
    assert len(backwardation) == 1
    row_back = backwardation.iloc[0]
    expected_back = (
        np.log(4000.0) - np.log(3800.0)
    ) / (days_between / 365.0)
    assert row_back["near_contract_key"] == near_key
    assert row_back["far_contract_key"] == far_key
    assert row_back["near_close"] == pytest.approx(4000.0)
    assert row_back["far_close"] == pytest.approx(3800.0)
    assert row_back["days_between"] == days_between
    assert row_back["roll_yield"] > 0.0
    assert abs(row_back["roll_yield"] - expected_back) < 1e-10
    assert row_back["available_at"] == pd.Timestamp("2026-01-05 15:30:00")
    assert row_back["source"] == "tq_chain"

    contango = _run(3800.0, 4000.0)
    assert len(contango) == 1
    row_cont = contango.iloc[0]
    expected_cont = (
        np.log(3800.0) - np.log(4000.0)
    ) / (days_between / 365.0)
    assert row_cont["far_contract_key"] == far_key
    assert row_cont["roll_yield"] < 0.0
    assert abs(row_cont["roll_yield"] - expected_cont) < 1e-10


def test_normalize_symbol_code_aliases() -> None:
    universe = load_universe()
    assert normalize_symbol_code("RB", universe) == "rb"
    assert normalize_symbol_code(" SI ", universe) == "si"
    assert normalize_symbol_code("TA", universe) == "TA"
    assert normalize_symbol_code("ta", universe) == "TA"
    assert normalize_symbol_code("sc", universe) == "sc"
    assert normalize_symbol_code("UNKNOWN", universe) == "UNKNOWN"

    # Raw YAML-style mapping with a ``symbols`` sub-mapping also works.
    raw_mapping = {
        "symbols": {
            "rb": {"name": "螺纹钢"},
            "si": {"name": "工业硅"},
            "TA": {"name": "PTA"},
        }
    }
    assert normalize_symbol_code("RB", raw_mapping) == "rb"
    assert normalize_symbol_code("SI", raw_mapping) == "si"
    assert normalize_symbol_code("TA", raw_mapping) == "TA"


class _FakeAkModule:
    """Offline AkShare stand-in with configurable frames and failures."""

    def __init__(
        self,
        *,
        warehouse_df: pd.DataFrame | None = None,
        broker_df: pd.DataFrame | None = None,
        spot_df: pd.DataFrame | None = None,
        fail_methods: set[str] | None = None,
    ) -> None:
        self.warehouse_df = warehouse_df
        self.broker_df = broker_df
        self.spot_df = spot_df
        self.fail_methods = set(fail_methods or set())
        self.calls: list[tuple[str, Any]] = []

    def _record(self, name: str, *args: Any, **kwargs: Any) -> None:
        self.calls.append((name, (args, kwargs)))
        if name in self.fail_methods:
            raise RuntimeError(f"{name} simulated failure")

    def futures_receipt(
        self, start_date: str, end_date: str, symbols: str | None = None
    ) -> pd.DataFrame:
        self._record("futures_receipt", start_date, end_date, symbols=symbols)
        assert self.warehouse_df is not None
        return self.warehouse_df.copy()

    def futures_rank_sum_daily(
        self, start_date: str, end_date: str, symbols: str | None = None
    ) -> pd.DataFrame:
        self._record("futures_rank_sum_daily", start_date, end_date, symbols=symbols)
        assert self.broker_df is not None
        return self.broker_df.copy()

    def futures_spot_price_daily(
        self, start_date: str, end_date: str, symbols: str | None = None
    ) -> pd.DataFrame:
        self._record("futures_spot_price_daily", start_date, end_date, symbols=symbols)
        assert self.spot_df is not None
        return self.spot_df.copy()


def _warehouse_mock_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": ["20260105", "20260105"],
            "var": ["RB", "SI"],
            "receipt": [1000.0, 2000.0],
            "receipt_chg": [10.0, -5.0],
        }
    )


def _broker_mock_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": ["20260105", "20260105", "20260105"],
            "symbol": ["RB", "TA605", "TA609"],
            "variety": ["RB", "TA", "TA"],
            "long_open_interest_top20": [1000.0, 300.0, 200.0],
            "short_open_interest_top20": [600.0, 100.0, 150.0],
            "long_open_interest_chg_top20": [50.0, 10.0, 20.0],
            "short_open_interest_chg_top20": [20.0, 5.0, 10.0],
            "vol_top20": [5000.0, 1000.0, 800.0],
        }
    )


def _spot_mock_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": ["20260105", "20260105", "20260105"],
            "symbol": ["SI", "RB", "CU"],
            "spot_price": [10000.0, 3200.0, 70000.0],
            "near_contract": ["si2605", "rb2605", "cu2605"],
            "near_price": [9800.0, 3180.0, 69500.0],
            "dom_contract": ["si2609", "rb2609", "cu2609"],
            "dom_price": [9700.0, 3150.0, 69000.0],
        }
    )


def test_alt_loader_mock_warehouse_receipts(tmp_path: Path) -> None:
    universe = load_universe()
    ak = _FakeAkModule(warehouse_df=_warehouse_mock_df())
    loader = AltDataLoader(
        processed_dir=tmp_path / "processed",
        universe=universe,
        ak_module=ak,
        max_retries=1,
        retry_delay=0.0,
    )
    frame = loader.sync_warehouse_receipts(
        symbols=["RB", "SI"], start_date="2026-01-05", end_date="2026-01-06"
    )
    assert len(frame) == 2
    assert set(frame["symbol"]) == {"rb", "si"}
    assert set(frame["raw_symbol"]) == {"RB", "SI"}
    by_symbol = frame.set_index("symbol")
    assert by_symbol.loc["rb", "warehouse_receipt"] == pytest.approx(1000.0)
    assert by_symbol.loc["rb", "receipt_chg"] == pytest.approx(10.0)
    assert by_symbol.loc["si", "warehouse_receipt"] == pytest.approx(2000.0)
    assert by_symbol.loc["si", "receipt_chg"] == pytest.approx(-5.0)
    assert (frame["source"] == "akshare_futures_receipt").all()
    assert (
        frame["available_at"] == frame["trade_date"] + pd.Timedelta(hours=18)
    ).all()
    assert loader.warehouse_receipts_path.exists()

    # The mock was invoked with the canonical API symbols string.
    receipt_calls = [call for call in ak.calls if call[0] == "futures_receipt"]
    assert len(receipt_calls) == 1
    assert receipt_calls[0][1][1]["symbols"] == "RB,SI"

    # Repeated sync is idempotent by (trade_date, symbol).
    again = loader.sync_warehouse_receipts(
        symbols=["RB", "SI"], start_date="2026-01-05", end_date="2026-01-06"
    )
    assert len(again) == 2
    assert not again.duplicated(subset=["trade_date", "symbol"]).any()


def test_alt_loader_mock_broker_positions_scopes(tmp_path: Path) -> None:
    universe = load_universe()
    ak = _FakeAkModule(broker_df=_broker_mock_df())
    loader = AltDataLoader(
        processed_dir=tmp_path / "processed",
        universe=universe,
        ak_module=ak,
        max_retries=1,
        retry_delay=0.0,
    )
    frame = loader.sync_broker_positions(
        symbols=["RB", "TA"], start_date="2026-01-05", end_date="2026-01-06"
    )
    assert len(frame) == 2
    assert set(frame["symbol"]) == {"rb", "TA"}
    by_symbol = frame.set_index("symbol")

    # RB has a variety-total summary row -> variety_total, not summed.
    rb = by_symbol.loc["rb"]
    assert rb["raw_symbol"] == "RB"
    assert rb["aggregation_scope"] == "variety_total"
    assert rb["long_oi_top20"] == pytest.approx(1000.0)
    assert rb["short_oi_top20"] == pytest.approx(600.0)
    assert rb["long_oi_chg_top20"] == pytest.approx(50.0)
    assert rb["short_oi_chg_top20"] == pytest.approx(20.0)
    assert rb["broker_net_long"] == pytest.approx(400.0)
    assert rb["broker_net_long_chg"] == pytest.approx(30.0)
    assert rb["vol_top20"] == pytest.approx(5000.0)

    # TA has only contract-level rows -> contract_sum fallback.
    ta = by_symbol.loc["TA"]
    assert ta["raw_symbol"] == "TA"
    assert ta["aggregation_scope"] == "contract_sum"
    assert ta["long_oi_top20"] == pytest.approx(500.0)
    assert ta["short_oi_top20"] == pytest.approx(250.0)
    assert ta["long_oi_chg_top20"] == pytest.approx(30.0)
    assert ta["short_oi_chg_top20"] == pytest.approx(15.0)
    assert ta["broker_net_long"] == pytest.approx(250.0)
    assert ta["broker_net_long_chg"] == pytest.approx(15.0)
    assert ta["vol_top20"] == pytest.approx(1800.0)

    assert (frame["source"] == "akshare_futures_rank_sum_daily").all()
    assert (
        frame["available_at"] == frame["trade_date"] + pd.Timedelta(hours=18)
    ).all()


def test_alt_loader_mock_spot_basis_and_symbol_filter(tmp_path: Path) -> None:
    universe = load_universe()
    ak = _FakeAkModule(spot_df=_spot_mock_df())
    loader = AltDataLoader(
        processed_dir=tmp_path / "processed",
        universe=universe,
        ak_module=ak,
        max_retries=1,
        retry_delay=0.0,
    )
    frame = loader.sync_spot_basis(
        symbols=["SI", "RB"], start_date="2026-01-05", end_date="2026-01-06"
    )
    # CU is returned by the mock but filtered out because it was not requested.
    assert len(frame) == 2
    assert set(frame["symbol"]) == {"si", "rb"}
    assert "cu" not in set(frame["symbol"])
    by_symbol = frame.set_index("symbol")

    si = by_symbol.loc["si"]
    assert si["raw_symbol"] == "SI"
    assert si["spot_price"] == pytest.approx(10000.0)
    assert si["near_price"] == pytest.approx(9800.0)
    assert si["dom_price"] == pytest.approx(9700.0)
    assert si["near_basis"] == pytest.approx(-200.0)
    assert si["dom_basis"] == pytest.approx(-300.0)
    assert si["near_basis_rate"] == pytest.approx(-0.02, abs=1e-12)
    assert si["dom_basis_rate"] == pytest.approx(-0.03, abs=1e-12)

    rb = by_symbol.loc["rb"]
    assert rb["raw_symbol"] == "RB"
    assert rb["near_basis"] == pytest.approx(-20.0)
    assert rb["dom_basis"] == pytest.approx(-50.0)
    assert rb["near_basis_rate"] == pytest.approx(-0.00625, abs=1e-12)
    assert rb["dom_basis_rate"] == pytest.approx(-0.015625, abs=1e-12)
    assert (frame["source"] == "akshare_futures_spot_price_daily").all()
    assert (
        frame["available_at"] == frame["trade_date"] + pd.Timedelta(hours=18)
    ).all()


@pytest.mark.parametrize(
    ("source", "api_method", "sample", "symbol_column"),
    [
        ("warehouse_receipts", "futures_receipt", _warehouse_mock_df, "var"),
        ("broker_positions", "futures_rank_sum_daily", _broker_mock_df, "symbol"),
        ("spot_basis", "futures_spot_price_daily", _spot_mock_df, "symbol"),
    ],
)
def test_alt_loader_retries_failed_batch_by_symbol(
    tmp_path: Path, source: str, api_method: str, sample: Any, symbol_column: str
) -> None:
    calls = []

    def fetch(start_date: str, end_date: str, *, symbols: str) -> pd.DataFrame:
        calls.append(symbols)
        if "M" in symbols.split(","):
            raise RuntimeError("DCE HTTP 412")
        frame = sample().iloc[[0]].copy()
        frame[symbol_column] = symbols
        if "variety" in frame:
            frame["variety"] = symbols
        return frame

    loader = AltDataLoader(
        processed_dir=tmp_path,
        universe=load_universe(),
        ak_module=SimpleNamespace(**{api_method: fetch}),
        max_retries=1,
    )
    result = getattr(loader, f"sync_{source}")(
        ["RB", "M", "TA", "SC", "SI"], "2026-01-05", "2026-01-05"
    )

    assert calls == ["RB,M,TA,SC,SI", "RB", "M", "TA", "SC", "SI"]
    assert [(error["source"], error["symbols"]) for error in loader.errors] == [(source, "M")]
    assert set(result["symbol"]) == {"rb", "TA", "sc", "si"}
    pd.testing.assert_frame_equal(
        pd.read_parquet(loader.alt_dir / f"{source}.parquet"), result
    )


def test_alt_loader_single_source_failure_degrades_gracefully(
    tmp_path: Path,
) -> None:
    universe = load_universe()
    ak = _FakeAkModule(
        warehouse_df=_warehouse_mock_df(),
        broker_df=_broker_mock_df(),
        spot_df=_spot_mock_df(),
        fail_methods={"futures_receipt"},
    )
    loader = AltDataLoader(
        processed_dir=tmp_path / "processed",
        universe=universe,
        ak_module=ak,
        max_retries=2,
        retry_delay=0.0,
    )
    summary = loader.sync_all(
        raw_dir=tmp_path / "raw",
        symbols=["RB", "SI", "TA"],
        start_date="2026-01-05",
        end_date="2026-01-06",
        include_ak=True,
    )

    # Warehouse source failed (after retry) and degrades to an empty table.
    assert summary["warehouse_receipts"].empty
    assert any(err["source"] == "warehouse_receipts" for err in loader.errors)
    receipt_calls = [
        call for call in ak.calls if call[0] == "futures_receipt"
    ]
    assert [call[1][1]["symbols"] for call in receipt_calls] == [
        "RB,SI,TA", "RB,SI,TA", "RB", "RB", "SI", "SI", "TA", "TA",
    ]

    # Other sources still succeed and persist independently.
    assert not summary["broker_positions"].empty
    assert set(summary["broker_positions"]["symbol"]) == {"rb", "TA"}
    assert not summary["spot_basis"].empty
    assert set(summary["spot_basis"]["symbol"]) == {"rb", "si"}
    assert loader.broker_positions_path.exists()
    assert loader.spot_basis_path.exists()
    assert not any(
        err["source"] in {"broker_positions", "spot_basis"}
        for err in loader.errors
    )


# =============================================================================
# Scenario 8: Incremental idempotency, mocked TqDataLoader, quality report
# =============================================================================

def test_upsert_parquet_idempotent_and_revision_overwrites(tmp_path: Path) -> None:
    path = tmp_path / "daily.parquet"
    key_a = make_contract_key("SHFE", "rb", 2026, 5)
    key_b = make_contract_key("SHFE", "rb", 2026, 9)
    inst_a = build_tq_contract_id("SHFE", "rb", 2026, 5)
    inst_b = build_tq_contract_id("SHFE", "rb", 2026, 9)
    day = pd.Timestamp("2026-01-05")
    first = _daily_frame(
        [
            _daily_record(day, "rb", key_a, inst_a, 2026, 5, 100.0),
            _daily_record(day, "rb", key_b, inst_b, 2026, 9, 110.0),
            # Duplicate PK inside the same incoming batch: keep last.
            _daily_record(day, "rb", key_a, inst_a, 2026, 5, 100.5),
        ]
    )
    merged1 = upsert_parquet(path, first, RAW_DAILY_PK, RAW_DAILY_SCHEMA)
    assert len(merged1) == 2
    assert not merged1.duplicated(subset=RAW_DAILY_PK).any()
    assert merged1.loc[
        merged1["contract_key"] == key_a, "close"
    ].iloc[0] == pytest.approx(100.5)

    # Repeating the exact upsert must not create duplicate primary keys.
    merged2 = upsert_parquet(path, first, RAW_DAILY_PK, RAW_DAILY_SCHEMA)
    assert len(merged2) == 2
    assert not merged2.duplicated(subset=RAW_DAILY_PK).any()

    # A same-PK revision overwrites the stored row (keep last).
    revision = _daily_frame(
        [
            _daily_record(
                day, "rb", key_a, inst_a, 2026, 5, 200.0,
                volume=2222.0, open_interest=3333.0,
            )
        ]
    )
    merged3 = upsert_parquet(path, revision, RAW_DAILY_PK, RAW_DAILY_SCHEMA)
    assert len(merged3) == 2
    assert not merged3.duplicated(subset=RAW_DAILY_PK).any()
    row_a = merged3[merged3["contract_key"] == key_a].iloc[0]
    assert row_a["close"] == pytest.approx(200.0)
    assert row_a["volume"] == pytest.approx(2222.0)
    assert row_a["open_interest"] == pytest.approx(3333.0)
    row_b = merged3[merged3["contract_key"] == key_b].iloc[0]
    assert row_b["close"] == pytest.approx(110.0)

    reread = read_parquet_or_empty(path, RAW_DAILY_SCHEMA)
    assert len(reread) == 2
    assert reread.loc[
        reread["contract_key"] == key_a, "close"
    ].iloc[0] == pytest.approx(200.0)


class _FakeTqClient:
    """Offline TqSdk client protocol implementation."""

    def __init__(
        self,
        *,
        active_ids: list[str] | None = None,
        expired_ids: list[str] | None = None,
        klines: dict[str, pd.DataFrame] | None = None,
        quotes: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.active_ids = list(active_ids or [])
        self.expired_ids = list(expired_ids or [])
        self.klines = dict(klines or {})
        self.quotes = dict(quotes or {})
        self.kline_calls: list[tuple[str, int]] = []
        self.quote_calls: list[str] = []
        self.closed = False

    def query_quotes(
        self,
        ins_class: str | None = None,
        exchange_id: str | None = None,
        product_id: str | None = None,
        expired: bool | None = None,
        has_night: bool | None = None,
    ) -> list[str]:
        return list(self.expired_ids if expired else self.active_ids)

    def get_quote(self, symbol: str) -> dict[str, Any]:
        self.quote_calls.append(symbol)
        return dict(self.quotes.get(symbol, {}))

    def get_kline_serial(
        self,
        symbol: str,
        duration_seconds: int,
        data_length: int = 200,
        adj_type: str | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        self.kline_calls.append((symbol, int(duration_seconds)))
        frame = self.klines.get(symbol)
        return frame.copy() if frame is not None else pd.DataFrame()

    def close(self) -> None:
        self.closed = True


def _tq_kline(dates: list[str], closes: list[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "datetime": [_sh_utc_ns(f"{day} 00:00:00") for day in dates],
            "open": [float(c) - 1.0 for c in closes],
            "high": [float(c) + 1.0 for c in closes],
            "low": [float(c) - 2.0 for c in closes],
            "close": [float(c) for c in closes],
            "volume": [1000.0 for _ in dates],
            "open_oi": [5000.0 for _ in dates],
            "upper_limit": [float(c) * 1.1 for c in closes],
            "lower_limit": [float(c) * 0.9 for c in closes],
        }
    )


def test_dce_monthly_average_does_not_replace_standard_contract(tmp_path: Path) -> None:
    client = _FakeTqClient(
        active_ids=["DCE.l2605F", "DCE.l2605"],
        expired_ids=["DCE.l2505F"],
        klines={"DCE.l2605": _tq_kline(["2026-01-05"], [7000.0])},
        quotes={"DCE.l2605": {"expire_datetime": "2026-05-15 00:00:00",
                               "volume_multiple": 5.0, "price_tick": 1.0}},
    )
    loader = TqDataLoader(
        client=client, raw_dir=tmp_path, max_retries=1,
        now_fn=lambda: pd.Timestamp("2026-01-20 16:00"),
    )
    loader.sync_symbol_daily("l", start_date="2025-01-01")
    bars = pd.read_parquet(tmp_path / "daily/l.parquet")
    assert bars.instrument_id.tolist() == ["DCE.l2605"]
    assert client.kline_calls == [("DCE.l2605", 86400)]


def test_tq_loader_incremental_skips_expired_contracts(tmp_path: Path) -> None:
    rb_universe = {
        "rb": {
            "name": "螺纹钢",
            "exchange": "SHFE",
            "sector": "ferrous",
            "multiplier": 10.0,
            "tick_size": 1.0,
            "has_night": True,
        }
    }
    client = _FakeTqClient(
        active_ids=["SHFE.rb2605"],
        expired_ids=["SHFE.rb2601"],
        klines={
            "SHFE.rb2601": _tq_kline(
                ["2025-12-29", "2025-12-30"], [3100.0, 3110.0]
            ),
            "SHFE.rb2605": _tq_kline(
                ["2026-01-05", "2026-01-06"], [3200.0, 3210.0]
            ),
        },
        quotes={
            "SHFE.rb2601": {
                "expire_datetime": "2026-01-15 00:00:00",
                "volume_multiple": 10.0,
                "price_tick": 1.0,
                "upper_limit": 3500.0,
                "lower_limit": 2800.0,
            },
            "SHFE.rb2605": {
                "expire_datetime": "2026-05-15 00:00:00",
                "volume_multiple": 10.0,
                "price_tick": 1.0,
                "upper_limit": 3800.0,
                "lower_limit": 2600.0,
            },
        },
    )
    raw_dir = tmp_path / "raw"
    loader = TqDataLoader(
        client=client,
        raw_dir=raw_dir,
        settings=load_settings(),
        universe=rb_universe,
        max_retries=1,
        retry_delay=0.0,
        now_fn=lambda: pd.Timestamp("2026-01-20 16:00"),
    )

    first = loader.sync_symbol_daily(
        "rb", start_date="2025-12-01", incremental=True
    )
    assert first["contracts_processed"] == 2
    assert first["meta_rows"] == 2
    assert first["daily_rows"] == 4
    meta_path = raw_dir / "contract_meta.parquet"
    daily_path = raw_dir / "daily" / "rb.parquet"
    meta1 = read_parquet_or_empty(meta_path, CONTRACT_META_SCHEMA)
    daily1 = read_parquet_or_empty(daily_path, RAW_DAILY_SCHEMA)
    assert len(meta1) == 2
    assert len(daily1) == 4
    assert bool(
        meta1.loc[
            meta1["contract_key"] == "SHFE.rb.202601", "expired"
        ].iloc[0]
    )
    assert not bool(
        meta1.loc[
            meta1["contract_key"] == "SHFE.rb.202605", "expired"
        ].iloc[0]
    )

    # Second incremental run: expired contract that already has meta + daily
    # rows is skipped without another quote or K-line request.
    client.kline_calls.clear()
    client.quote_calls.clear()
    second = loader.sync_symbol_daily(
        "rb", start_date="2025-12-01", incremental=True
    )
    assert second["contracts_skipped"] == 1
    assert client.quote_calls == ["SHFE.rb2605"]
    fetched_ids = [symbol for symbol, _ in client.kline_calls]
    assert "SHFE.rb2601" not in fetched_ids
    assert "SHFE.rb2605" in fetched_ids
    meta2 = read_parquet_or_empty(meta_path, CONTRACT_META_SCHEMA)
    daily2 = read_parquet_or_empty(daily_path, RAW_DAILY_SCHEMA)
    assert len(meta2) == 2
    assert len(daily2) == 4
    assert not meta2.duplicated(subset=["contract_key"]).any()
    assert not daily2.duplicated(subset=["trade_date", "contract_key"]).any()

    # Non-incremental mode does re-fetch the expired contract.
    client.kline_calls.clear()
    third = loader.sync_symbol_daily(
        "rb", start_date="2025-12-01", incremental=False
    )
    assert third["contracts_skipped"] == 0
    assert "SHFE.rb2601" in [symbol for symbol, _ in client.kline_calls]


def test_tq_loader_batches_quotes_after_filtering_expired_contracts(tmp_path: Path) -> None:
    class BatchApi(_FakeTqClient):
        def get_quote_list(self, symbols: list[str]) -> list[dict[str, Any]]:
            batch_calls.append(symbols)
            return [
                {"instrument_id": symbol, **self.quotes.get(symbol, {})}
                for symbol in reversed(symbols)
            ]

    batch_calls: list[list[str]] = []
    active = [
        f"SHFE.rb{year}{month:02d}"
        for year in (26, 27)
        for month in range(1, 13)
    ] + ["SHFE.rb2801"]
    near_expired = "SHFE.rb2512"
    api = BatchApi(
        active_ids=active,
        expired_ids=["SHFE.rb2009", near_expired],
        klines={near_expired: _tq_kline(["2026-01-01"], [3200])},
        quotes={active[0]: {"upper_limit": 3500}},
    )
    loader = TqDataLoader(
        client=TqSdkClient(api=api),
        raw_dir=tmp_path,
        now_fn=lambda: pd.Timestamp("2026-01-05 16:00"),
    )

    result = loader.sync_symbol_daily("rb", start_date="2026-01-01")

    assert batch_calls == [active, [near_expired]]
    assert api.quote_calls == []
    assert api.kline_calls == [(symbol, 86400) for symbol in active + [near_expired]]
    assert result["contracts_skipped"] == 1
    assert result["daily_rows"] == 1
    meta = pd.read_parquet(loader.meta_path).set_index("instrument_id")
    assert meta.loc[active[0], "upper_limit"] == 3500
    assert "SHFE.rb2009" not in meta.index


def test_tq_expired_contract_respects_recorded_sync_end(tmp_path: Path) -> None:
    iid = "SHFE.rb2601"
    client = _FakeTqClient(
        expired_ids=[iid],
        klines={iid: _tq_kline(["2026-01-05", "2026-01-09"], [3200, 3210])},
        quotes={iid: {"expire_datetime": "2026-01-15"}},
    )
    loader = TqDataLoader(
        client=client,
        raw_dir=tmp_path,
        now_fn=lambda: pd.Timestamp("2026-01-20 16:00"),
    )
    loader.sync_symbol_daily("rb", start_date="2026-01-05", end_date="2026-01-05")

    client.kline_calls.clear()
    loader.sync_symbol_daily("rb", start_date="2026-01-05", end_date="2026-01-09")
    assert client.kline_calls == [(iid, 86400)]
    daily = pd.read_parquet(tmp_path / "daily" / "rb.parquet")
    assert daily["trade_date"].tolist() == list(pd.to_datetime(["2026-01-05", "2026-01-09"]))

    # Older parquet files only have bar dates to establish coverage.
    meta = pd.read_parquet(loader.meta_path).drop(columns=["daily_sync_start", "daily_sync_end"])
    meta.to_parquet(loader.meta_path, index=False)
    client.quote_calls.clear()
    client.kline_calls.clear()
    result = loader.sync_symbol_daily("rb", start_date="2026-01-05")
    assert result["contracts_skipped"] == 1
    assert client.quote_calls == client.kline_calls == []


def test_tq_loader_czce_probe_filters_decade_mismatch(tmp_path: Path) -> None:
    ta_universe = {
        "TA": {
            "name": "PTA",
            "exchange": "CZCE",
            "sector": "energy_chem",
            "multiplier": 5.0,
            "tick_size": 2.0,
            "has_night": True,
        }
    }
    # Expected probe target for CZCE.TA607 given start_date=2015-01-01 and
    # earliest known contract 2017-05 is (2016, 7). The mock quote history for
    # that vendor id lies in 2025-2026 and therefore resolves to (2026, 7),
    # which must be filtered out as a cross-decade name collision.
    klines = {
        "CZCE.TA705": _tq_kline(
            ["2016-05-02", "2017-04-28"], [4800.0, 5000.0]
        ),
        "CZCE.TA607": _tq_kline(
            ["2025-07-01", "2026-06-30"], [5600.0, 5800.0]
        ),
    }
    client = _FakeTqClient(
        active_ids=[],
        expired_ids=["CZCE.TA705"],
        klines=klines,
        quotes={
            "CZCE.TA705": {
                "expire_datetime": "2017-05-15 00:00:00",
                "volume_multiple": 5.0,
                "price_tick": 2.0,
                "upper_limit": 5500.0,
                "lower_limit": 4000.0,
            }
        },
    )
    raw_dir = tmp_path / "raw"
    loader = TqDataLoader(
        client=client,
        raw_dir=raw_dir,
        settings=load_settings(),
        universe=ta_universe,
        max_retries=1,
        retry_delay=0.0,
        now_fn=lambda: pd.Timestamp("2026-08-01 16:00"),
    )
    result = loader.sync_symbol_daily(
        "TA",
        start_date="2015-01-01",
        incremental=True,
        probe_historical=True,
    )

    assert result["contracts_probed"] > 0
    assert result["contracts_processed"] == 1
    assert any(
        "filtered probe contract CZCE.TA607" in warning
        for warning in result["warnings"]
    )
    meta = read_parquet_or_empty(
        raw_dir / "contract_meta.parquet", CONTRACT_META_SCHEMA
    )
    daily = read_parquet_or_empty(
        raw_dir / "daily" / "TA.parquet", RAW_DAILY_SCHEMA
    )
    assert meta["contract_key"].tolist() == ["CZCE.TA.201705"]
    assert "CZCE.TA607" not in set(meta["instrument_id"])
    assert "CZCE.TA.202607" not in set(meta["contract_key"])
    assert set(daily["contract_key"]) == {"CZCE.TA.201705"}
    assert "CZCE.TA607" not in set(daily["instrument_id"])


def test_quality_report_dynamic_exec_pool_filters_and_writes_reports(
    tmp_path: Path,
) -> None:
    universe = load_universe()
    settings = load_settings()
    raw_dir = tmp_path / "raw"
    processed_dir = tmp_path / "processed"
    reports_dir = tmp_path / "reports"

    # 21 business days so the quality module averages the last 20 sessions.
    dates = list(pd.bdate_range("2025-12-01", periods=21))
    # (symbol, exchange, delivery year, month, close, volume, days_to_exit)
    cases = {
        "sc": {
            "exchange": "INE",
            "year": 2026,
            "month": 3,
            "close": 600.0,
            "volume": 1000.0,
            "days_to_exit": 100,
            "contract_key": "INE.sc.202603",
            "instrument_id": "INE.sc2603",
        },
        "m": {
            "exchange": "DCE",
            "year": 2026,
            "month": 5,
            "close": 3000.0,
            "volume": 1000.0,
            "days_to_exit": 100,
            "contract_key": "DCE.m.202605",
            "instrument_id": "DCE.m2605",
        },
        "hc": {
            "exchange": "SHFE",
            "year": 2026,
            "month": 5,
            "close": 3500.0,
            "volume": 50_000.0,
            "days_to_exit": 10,
            "contract_key": "SHFE.hc.202605",
            "instrument_id": "SHFE.hc2605",
        },
        "rb": {
            "exchange": "SHFE",
            "year": 2026,
            "month": 5,
            "close": 3200.0,
            "volume": 50_000.0,
            "days_to_exit": 60,
            "contract_key": "SHFE.rb.202605",
            "instrument_id": "SHFE.rb2605",
        },
    }

    meta_records: list[dict[str, Any]] = []
    dom_records: list[dict[str, Any]] = []
    sig_records: list[dict[str, Any]] = []
    ret_records: list[dict[str, Any]] = []

    for symbol, cfg in cases.items():
        spec = universe[symbol]
        meta_records.append(
            _meta_record(
                cfg["contract_key"],
                cfg["instrument_id"],
                symbol,
                cfg["exchange"],
                cfg["year"],
                cfg["month"],
                multiplier=spec.multiplier,
                tick_size=spec.tick_size,
                last_trade_date=None,
            )
        )
        notional = cfg["close"] * spec.multiplier
        turnover = cfg["volume"] * notional
        for i, day in enumerate(dates):
            warmup = i == 0
            dom_records.append(
                _dom_row(
                    day,
                    symbol,
                    cfg["contract_key"],
                    cfg["instrument_id"],
                    cfg["year"],
                    cfg["month"],
                    status="warmup" if warmup else "ok",
                    is_warmup=warmup,
                    roll_reason="warmup_init" if warmup else "",
                )
            )
            sig_records.append(
                {
                    "trade_date": day,
                    "symbol": symbol,
                    "dominant_contract_key": cfg["contract_key"],
                    "dominant_contract": cfg["instrument_id"],
                    "open_raw": cfg["close"],
                    "high_raw": cfg["close"],
                    "low_raw": cfg["close"],
                    "close_raw": cfg["close"],
                    "roll_diff": 0.0,
                    "roll_ratio": 1.0,
                    "open_adj": cfg["close"],
                    "high_adj": cfg["close"],
                    "low_adj": cfg["close"],
                    "close_adj": cfg["close"],
                    "close_ratio_adj": cfg["close"],
                    "cum_diff_offset": 0.0,
                    "volume": cfg["volume"],
                    "open_interest": 10_000.0,
                    "is_roll_day": False,
                    "is_warmup": warmup,
                    "status": "warmup" if warmup else "ok",
                }
            )
            ret_records.append(
                {
                    "trade_date": day,
                    "symbol": symbol,
                    "dominant_contract_key": cfg["contract_key"],
                    "dominant_contract": cfg["instrument_id"],
                    "prev_contract_key": "",
                    "prev_contract": "",
                    "is_warmup": warmup,
                    "is_roll_day": False,
                    "gross_ret": float("nan") if warmup else 0.001,
                    "roll_cost": 0.0,
                    "real_ret": float("nan") if warmup else 0.001,
                    "return_status": "warmup" if warmup else "ok",
                    "close_raw": cfg["close"],
                    "multiplier": spec.multiplier,
                    "notional_per_lot": notional,
                    "turnover_est_cny": turnover,
                    "days_to_exit": cfg["days_to_exit"],
                }
            )

    write_parquet_atomic(
        _meta_frame(meta_records),
        raw_dir / "contract_meta.parquet",
        schema=CONTRACT_META_SCHEMA,
    )
    write_parquet_atomic(
        enforce_schema(pd.DataFrame(dom_records), DOMINANT_MAP_SCHEMA),
        processed_dir / "dominant_map.parquet",
        schema=DOMINANT_MAP_SCHEMA,
    )
    write_parquet_atomic(
        enforce_schema(pd.DataFrame(sig_records), SIGNAL_BARS_SCHEMA),
        processed_dir / "signal_bars.parquet",
        schema=SIGNAL_BARS_SCHEMA,
    )
    write_parquet_atomic(
        enforce_schema(pd.DataFrame(ret_records), REAL_RETURNS_SCHEMA),
        processed_dir / "real_returns.parquet",
        schema=REAL_RETURNS_SCHEMA,
    )

    scope = ["sc", "m", "hc", "rb"]
    summary = evaluate_data_quality(
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        settings=settings,
        universe=universe,
        symbols=scope,
    )
    by_symbol = {item["symbol"]: item for item in summary["per_symbol"]}
    assert set(by_symbol) == set(scope)

    # sc: notional 600 * 1000 = 600,000 > 65,000 -> rejected for notional only.
    sc = by_symbol["sc"]
    assert sc["exec_pool_100k_dynamic"] is False
    assert len(sc["exec_100k_reject_reasons"]) == 1
    assert "max_contract_notional_cny" in sc["exec_100k_reject_reasons"][0]
    assert sc["notional_per_lot"] == pytest.approx(600_000.0)
    assert sc["avg_turnover_est_20d_cny"] >= 500_000_000.0
    assert sc["days_to_exit"] == 100

    # m: notional 30,000 ok, but turnover 30,000,000 < 500,000,000 -> rejected.
    m_item = by_symbol["m"]
    assert m_item["exec_pool_100k_dynamic"] is False
    assert len(m_item["exec_100k_reject_reasons"]) == 1
    assert "min_daily_turnover_cny" in m_item["exec_100k_reject_reasons"][0]
    assert m_item["notional_per_lot"] == pytest.approx(30_000.0)
    assert m_item["avg_turnover_est_20d_cny"] == pytest.approx(30_000_000.0)

    # hc: notional/turnover pass, but days_to_exit 10 < 30 -> rejected.
    hc = by_symbol["hc"]
    assert hc["exec_pool_100k_dynamic"] is False
    assert len(hc["exec_100k_reject_reasons"]) == 1
    assert "min_days_to_delivery_month" in hc["exec_100k_reject_reasons"][0]
    assert hc["days_to_exit"] == 10

    # rb: legitimate small/medium contract passes all three red-lines.
    rb = by_symbol["rb"]
    assert rb["exec_pool_100k_dynamic"] is True
    assert rb["exec_100k_reject_reasons"] == []
    assert rb["notional_per_lot"] == pytest.approx(32_000.0)
    assert rb["avg_turnover_est_20d_cny"] == pytest.approx(1_600_000_000.0)
    assert rb["days_to_exit"] == 60
    assert summary["exec_pool_100k_dynamic_symbols"] == ["rb"]
    assert summary["overview"]["exec_pool_100k_dynamic_count"] == 1
    assert summary["overview"]["all_checks_passed"] is True
    assert summary["checks"]["primary_keys_unique"] is True
    assert summary["checks"]["metadata_consistent"] is True
    assert summary["checks"]["roll_confirm_causal"] is True
    assert summary["checks"]["real_returns_status_consistent"] is True
    assert summary["checks"]["alt_point_in_time_safe"] is True

    markdown = render_quality_markdown(summary)
    assert "AlphaForge Phase 1" in markdown
    assert "10w 动态可执行池" in markdown
    assert "rb" in markdown and "sc" in markdown
    assert "max_contract_notional_cny" in markdown
    assert "min_daily_turnover_cny" in markdown
    assert "min_days_to_delivery_month" in markdown

    written = generate_quality_report(
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        reports_dir=reports_dir,
        settings=settings,
        universe=universe,
        symbols=scope,
    )
    md_path = reports_dir / "data_quality_report.md"
    json_path = reports_dir / "data_quality_summary.json"
    assert md_path.exists()
    assert json_path.exists()
    md_text = md_path.read_text(encoding="utf-8")
    assert "# AlphaForge Phase 1 数据质量与 10w 动态可执行池报告" in md_text
    assert "rb" in md_text and "sc" in md_text
    assert "剔除品种与不通过原因" in md_text

    payload = json.loads(json_path.read_text(encoding="utf-8"))
    assert payload["thresholds"]["max_contract_notional_cny"] == 65000.0
    assert payload["thresholds"]["min_daily_turnover_cny"] == 500_000_000.0
    assert payload["thresholds"]["min_days_to_delivery_month"] == 30.0
    assert payload["exec_pool_100k_dynamic_symbols"] == ["rb"]
    assert payload["overview"]["all_checks_passed"] is True
    assert written["exec_pool_100k_dynamic_symbols"] == ["rb"]
    # All outputs are confined to tmp_path reports_dir.
    assert md_path.is_relative_to(tmp_path)
    assert json_path.is_relative_to(tmp_path)


# =============================================================================
# Phase 1 review regressions
# =============================================================================


def test_partial_rebuild_keeps_other_symbols_and_no_input_preserves_files(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    processed = tmp_path / "processed"
    dates = pd.bdate_range("2026-01-05", periods=3)
    for symbol in ("rb", "hc"):
        records = [
            _daily_record(day, symbol, f"SHFE.{symbol}.202605", f"SHFE.{symbol}2605", 2026, 5, 3200)
            for day in dates
        ]
        write_parquet_atomic(_daily_frame(records), raw / "daily" / f"{symbol}.parquet")
    initial = rebuild_all_dual_track(raw, processed)
    rebuilt = rebuild_all_dual_track(raw, processed, symbols=["rb"], end_date=dates[1])
    for name, frame in rebuilt.items():
        assert frame.loc[frame["symbol"] == "rb", "trade_date"].tolist() == dates[:2].tolist()
        pd.testing.assert_frame_equal(
            frame.loc[frame["symbol"] == "hc"].reset_index(drop=True),
            initial[name].loc[initial[name]["symbol"] == "hc"].reset_index(drop=True),
            check_exact=True,
        )
        pd.testing.assert_frame_equal(pd.read_parquet(processed / f"{name}.parquet"), frame)

    before = {p: p.read_bytes() for p in processed.glob("*.parquet")}
    assert all(frame.empty for frame in rebuild_all_dual_track(raw, processed, symbols=["m"]).values())
    assert {p: p.read_bytes() for p in before} == before


@pytest.mark.parametrize(
    ("now", "expected_daily", "expected_hourly"),
    [("2026-01-06 07:14:59+00:00", 1, 1), ("2026-01-06 07:15:00+00:00", 2, 2)],
)
def test_tq_filters_unclosed_bars_at_shanghai_boundaries(
    tmp_path: Path, now: str, expected_daily: int, expected_hourly: int
) -> None:
    iid = "SHFE.rb2605"
    continuous = "KQ.m@SHFE.rb"
    daily = _tq_kline(["2026-01-05", "2026-01-06", "2026-01-07"], [3200, 3210, 3220])
    hourly = daily.copy()
    hourly["datetime"] = [
        _sh_utc_ns(f"2026-01-06 {time}") for time in ("13:00:00", "14:15:00", "15:00:00")
    ]
    client = _FakeTqClient(active_ids=[iid], klines={iid: daily, continuous: hourly})
    loader = TqDataLoader(client=client, raw_dir=tmp_path, now_fn=lambda: pd.Timestamp(now))
    assert loader.sync_symbol_daily("rb")["daily_rows"] == expected_daily
    assert loader.sync_symbol_60m("rb")["bar_rows"] == expected_hourly
    saved = read_parquet_or_empty(tmp_path / "60m" / "rb.parquet", RAW_60M_SCHEMA)
    assert (saved["available_at"] == saved["bar_end_at"]).all()
    assert (saved["bar_end_at"] <= pd.Timestamp(now).tz_convert(SHANGHAI).tz_localize(None)).all()

    loader = TqDataLoader(
        client=client, raw_dir=tmp_path, now_fn=lambda: pd.Timestamp(now), exclude_unclosed=False
    )
    assert loader.sync_symbol_daily("rb")["daily_rows"] == 3
    assert loader.sync_symbol_60m("rb")["bar_rows"] == 3
    saved = read_parquet_or_empty(tmp_path / "60m" / "rb.parquet", RAW_60M_SCHEMA)
    assert saved["available_at"].isna().sum() == 3 - expected_hourly


def test_tq_historical_limits_only_come_from_daily_rows(tmp_path: Path) -> None:
    iid = "SHFE.rb2605"
    frame = _tq_kline(["2026-01-05", "2026-01-06"], [3200, 3210]).drop(
        columns=["upper_limit", "lower_limit"]
    )
    client = _FakeTqClient(
        active_ids=[iid], klines={iid: frame}, quotes={iid: {"upper_limit": 3600, "lower_limit": 2900}}
    )
    loader = TqDataLoader(
        client=client, raw_dir=tmp_path, now_fn=lambda: pd.Timestamp("2026-01-07 16:00")
    )
    loader.sync_symbol_daily("rb")
    daily_path = tmp_path / "daily" / "rb.parquet"
    assert pd.read_parquet(daily_path)[["upper_limit", "lower_limit"]].isna().all().all()
    assert pd.read_parquet(loader.meta_path)[["upper_limit", "lower_limit"]].iloc[0].tolist() == [
        3600, 2900
    ]

    client.klines[iid] = frame.assign(upper_limit=[3500, np.nan], lower_limit=[2800, 2810])
    loader.sync_symbol_daily("rb", end_date="2026-01-05")
    assert pd.read_parquet(daily_path)["lower_limit"].iloc[0] == 2800
    assert pd.read_parquet(daily_path)["lower_limit"].iloc[1:].isna().all()
    loader.sync_symbol_daily("rb")
    saved = pd.read_parquet(daily_path)
    assert saved["upper_limit"].iloc[0] == 3500
    assert pd.isna(saved["upper_limit"].iloc[1])
    assert saved["lower_limit"].tolist() == [2800, 2810]


def test_tq_incremental_uses_quote_contract_key_and_backfills_earlier_start(tmp_path: Path) -> None:
    iid = "CZCE.TA605"
    client = _FakeTqClient(
        expired_ids=[iid],
        klines={iid: _tq_kline(["2016-04-29"], [5000])},
        quotes={iid: {"delivery_year": 2016, "delivery_month": 5}},
    )
    loader = TqDataLoader(
        client=client, raw_dir=tmp_path, now_fn=lambda: pd.Timestamp("2026-06-01 16:00")
    )
    loader.sync_symbol_daily("TA", start_date="2016-01-01")

    client.quotes[iid] = {"delivery_year": 2026, "delivery_month": 5}
    client.klines[iid] = _tq_kline(["2026-02-02", "2026-04-30"], [5200, 5300])
    client.kline_calls.clear()
    loader.sync_symbol_daily("TA", start_date="2026-04-01")
    assert client.kline_calls == [(iid, 86400)]
    saved = pd.read_parquet(tmp_path / "daily" / "TA.parquet")
    assert set(saved["contract_key"]) == {"CZCE.TA.201605", "CZCE.TA.202605"}

    client.kline_calls.clear()
    assert loader.sync_symbol_daily("TA", start_date="2026-04-01")["contracts_skipped"] == 1
    assert not client.kline_calls
    loader.sync_symbol_daily("TA", start_date="2026-01-01")
    assert client.kline_calls == [(iid, 86400)]
    saved = pd.read_parquet(tmp_path / "daily" / "TA.parquet")
    assert pd.Timestamp("2026-02-02") in saved["trade_date"].tolist()


def test_tq_active_uses_quote_identity_when_kline_cannot_disambiguate(tmp_path: Path) -> None:
    iid = "CZCE.TA605"
    client = _FakeTqClient(
        active_ids=[iid],
        klines={iid: _tq_kline(["2024-01-03"], [5200])},
        quotes={iid: {"delivery_year": 2026, "delivery_month": 5}},
    )
    loader = TqDataLoader(
        client=client, raw_dir=tmp_path, now_fn=lambda: pd.Timestamp("2026-01-01")
    )
    assert loader.sync_symbol_daily("TA")["daily_rows"] == 1
    assert pd.read_parquet(loader.meta_path)["contract_key"].tolist() == ["CZCE.TA.202605"]


@pytest.mark.parametrize("trigger", ["delivery_force", "missing_bar_roll", "invalid_first_close"])
def test_dominant_disengages_and_recovers_only_after_confirmation(trigger: str) -> None:
    dates = pd.bdate_range("2026-01-29", periods=5)
    a = _rb_contract("2603" if trigger == "delivery_force" else "2605")
    b = _rb_contract("2609")
    first_close = np.nan if trigger == "invalid_first_close" else 100
    records = [_daily_record(dates[0], "rb", *a, first_close)]
    if trigger != "missing_bar_roll":
        records.append(_daily_record(dates[1], "rb", *a, first_close))
    records += [_daily_record(day, "rb", *b, 110) for day in dates[2:]]
    raw = _daily_frame(records)
    dom = build_dominant_map(raw, "rb", trading_calendar=dates)
    unavailable = dom.iloc[2]
    assert unavailable["status"] == "no_eligible_contract"
    assert unavailable["dominant_contract_key"] == unavailable["dominant_contract"] == ""
    assert unavailable["days_to_exit"] == 0
    assert dom.iloc[3]["dominant_contract_key"] == b[0]
    assert not dom.iloc[3]["is_roll_day"]
    if trigger == "missing_bar_roll":
        assert dom.iloc[1]["status"] == "missing_bar"
    if trigger == "invalid_first_close":
        assert dom.iloc[0]["status"] == "no_eligible_contract"

    returns = build_real_returns(raw, dom, multiplier=10, tick_size=1)
    assert returns.iloc[2]["return_status"] == "no_eligible_contract"
    assert pd.isna(returns.iloc[2]["real_ret"]) and pd.isna(returns.iloc[3]["real_ret"])
    assert returns.iloc[4]["return_status"] == "ok"
    assert build_dominant_map(raw, "hc").empty


@pytest.mark.parametrize("delay", [0, 1])
def test_signal_bars_rejects_noncausal_confirm_date(delay: int) -> None:
    raw, dom, _, _ = _roll_scenario_frames()
    roll = dom["is_roll_day"]
    dom.loc[roll, "signal_confirm_date"] = dom.loc[roll, "trade_date"] + pd.Timedelta(days=delay)
    with pytest.raises(ValueError, match="signal_confirm_date"):
        build_signal_bars(raw, dom)


def test_real_returns_identifies_missing_new_leg_before_missing_bar_and_rejects_overflow() -> None:
    raw, dom, meta, keys = _roll_scenario_frames()
    roll = dom["is_roll_day"]
    day = keys["t3"].iloc[0]
    new_leg = (raw["trade_date"] == day) & (raw["contract_key"] == keys["b_key"].iloc[0])
    missing = raw.loc[~new_leg]
    dom.loc[roll, "status"] = "missing_bar"
    returns = build_real_returns(missing, dom, multiplier=10, tick_size=1, contract_meta=meta)
    assert returns.loc[returns["is_roll_day"], "return_status"].item() == "missing_new_leg"

    dom.loc[roll, "status"] = "ok"
    raw.loc[new_leg, "close"] = 1e308
    returns = build_real_returns(raw, dom, multiplier=10, tick_size=1, contract_meta=meta)
    result = returns.loc[returns["is_roll_day"]].iloc[0]
    assert result["return_status"] == "invalid_price"
    assert result[["gross_ret", "real_ret", "roll_cost"]].isna().all()


@pytest.mark.parametrize(
    ("status", "reason"),
    [("missing_bar", "latest_dominant_bar_missing"), ("no_eligible_contract", "no_eligible_contract"),
     ("ok", "latest_dominant_bar_missing")],
)
def test_quality_pool_rejects_when_only_other_contract_has_latest_liquidity(
    tmp_path: Path, status: str, reason: str
) -> None:
    day = pd.Timestamp("2026-01-06")
    active = _rb_contract("2605")
    other = _rb_contract("2609")
    active_map = _dom_row(day, "rb", *active, status=status)
    if status == "no_eligible_contract":
        active_map.update(dominant_contract_key="", dominant_contract="", days_to_exit=0)
    write_parquet_atomic(
        pd.DataFrame([active_map]), tmp_path / "dominant_map.parquet", schema=DOMINANT_MAP_SCHEMA
    )
    raw = _daily_frame([_daily_record(day, "rb", *other, 3200, volume=50_000)])
    write_parquet_atomic(raw, tmp_path / "daily" / "rb.parquet")
    write_parquet_atomic(
        pd.DataFrame([{
            "trade_date": day, "symbol": "rb", "dominant_contract_key": other[0],
            "close_raw": 3200, "multiplier": 10, "notional_per_lot": 32_000,
            "turnover_est_cny": 1.6e9, "days_to_exit": 200, "return_status": "ok",
            "real_ret": 0.01,
        }]),
        tmp_path / "real_returns.parquet", schema=REAL_RETURNS_SCHEMA,
    )
    summary = evaluate_data_quality(raw_dir=tmp_path, processed_dir=tmp_path, symbols=["rb"])
    item = summary["per_symbol"][0]
    assert item["exec_pool_100k_dynamic"] is False
    assert reason in item["exec_100k_reject_reasons"]
    assert item["latest_close"] is None and item["avg_turnover_est_20d_cny"] is None


def test_quality_checks_include_alt_pk_availability_roll_confirm_and_infinite_return(
    tmp_path: Path,
) -> None:
    day = pd.Timestamp("2026-01-06")
    dominant = _dom_row(day, "rb", *_rb_contract("2605"), status="ok", is_roll_day=True)
    write_parquet_atomic(
        pd.DataFrame([dominant]), tmp_path / "dominant_map.parquet", schema=DOMINANT_MAP_SCHEMA
    )
    write_parquet_atomic(
        pd.DataFrame([{"trade_date": day, "symbol": "rb", "return_status": "ok", "real_ret": np.inf}]),
        tmp_path / "real_returns.parquet", schema=REAL_RETURNS_SCHEMA,
    )
    receipt = {"trade_date": day, "symbol": "rb", "warehouse_receipt": 100}
    write_parquet_atomic(
        pd.DataFrame([receipt, receipt]), tmp_path / "alt" / "warehouse_receipts.parquet",
        schema=WAREHOUSE_RECEIPTS_SCHEMA,
    )
    summary = evaluate_data_quality(raw_dir=tmp_path, processed_dir=tmp_path, symbols=["rb"])
    for check in (
        "primary_keys_unique", "alt_point_in_time_safe", "roll_confirm_causal",
        "real_returns_status_consistent",
    ):
        assert summary["checks"][check] is False
    assert summary["overview"]["all_checks_passed"] is False


def test_alt_numeric_dates_and_spot_basis_infinities(tmp_path: Path) -> None:
    spot = _spot_mock_df().assign(
        date=[20260105.0, "2026/01/06", "2026-01-06T19:00:00Z"],
        near_basis=[np.inf, -np.inf, 100],
        dom_basis_rate=[np.inf, -np.inf, 0.01],
        dom_price=[np.inf, -np.inf, 69000],
    )
    loader = AltDataLoader(processed_dir=tmp_path, ak_module=_FakeAkModule(spot_df=spot))
    frame = loader.sync_spot_basis(["si", "rb", "cu"], "2026-01-05", "2026-01-07")
    assert frame["trade_date"].tolist() == list(pd.date_range("2026-01-05", periods=3))
    assert frame.iloc[:2][["near_basis", "dom_basis_rate", "dom_price"]].isna().all().all()
    assert frame["dom_basis_rate"].iloc[2] == 0.01

    days = enforce_schema(pd.DataFrame({"days_to_exit": [np.inf, -np.inf, 5]}), DOMINANT_MAP_SCHEMA)
    assert days["days_to_exit"].tolist() == [0, 0, 5]



@pytest.fixture
def sync_cli():
    script = Path(__file__).resolve().parents[1] / "scripts" / "sync_data.py"
    spec = importlib.util.spec_from_file_location("phase1_sync_cli", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_cli_quality_failure_exit_code_and_explicit_override(sync_cli, tmp_path: Path) -> None:
    args = [
        "--report-only", "--symbols", "rb", "--raw-dir", str(tmp_path / "raw"),
        "--processed-dir", str(tmp_path / "processed"), "--reports-dir", str(tmp_path / "reports"),
    ]
    assert sync_cli.main(args) == 1
    assert sync_cli.main([*args, "--allow-quality-failure"]) == 0
    report = json.loads((tmp_path / "reports" / "data_quality_summary.json").read_text("utf-8"))
    assert report["overview"]["all_checks_passed"] is False


def test_cli_passes_calendar_end_date_and_incremental_to_stages(sync_cli, tmp_path, monkeypatch) -> None:
    calendar_file = tmp_path / "sessions.csv"
    calendar_file.write_text("trade_date\n2026-02-13\n20260224\n", encoding="utf-8")
    seen = {}

    class Loader:
        def __init__(self, **kwargs):
            seen["tq_calendar"] = kwargs["trading_calendar"]

        def sync_universe(self, **kwargs):
            seen["tq_end"] = kwargs["end_date"]
            return {}

        def close(self):
            pass

    def rebuild(**kwargs):
        seen["rebuild_calendar"] = kwargs["trading_calendar"]
        seen["rebuild_end"] = kwargs["end_date"]
        return {}

    def alt(log, **kwargs):
        seen["alt_incremental"] = kwargs["incremental"]

    monkeypatch.setattr(sync_cli, "TqDataLoader", Loader)
    monkeypatch.setattr(sync_cli, "rebuild_all_dual_track", rebuild)
    monkeypatch.setattr(sync_cli, "_run_alt_stage", alt)
    monkeypatch.setattr(
        sync_cli, "generate_quality_report", lambda **kwargs: {"overview": {"all_checks_passed": True}}
    )
    assert sync_cli.main([
        "--symbols", "rb", "--calendar-file", str(calendar_file), "--end-date", "2026-02-24",
        "--raw-dir", str(tmp_path), "--processed-dir", str(tmp_path), "--reports-dir", str(tmp_path),
    ]) == 0
    expected = list(pd.to_datetime(["2026-02-13", "2026-02-24"]))
    assert list(seen["tq_calendar"]) == list(seen["rebuild_calendar"]) == expected
    assert seen["tq_end"] == seen["rebuild_end"] == expected[-1].date()
    assert seen["alt_incremental"] is True


def test_cli_fetches_and_reuses_cached_trading_calendar(sync_cli, tmp_path, monkeypatch) -> None:
    calls = []

    def fetch():
        calls.append(True)
        return pd.DataFrame({"trade_date": ["2026-02-13", "2026-02-24"]})

    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(calendar_trade_date_hist_sina=fetch))
    end_date = pd.Timestamp("2026-02-13").date()
    fetched = sync_cli._load_trading_calendar(None, tmp_path, end_date, allow_network=True)
    assert (tmp_path / "trading_calendar.parquet").is_file()
    cached = sync_cli._load_trading_calendar(None, tmp_path, end_date, allow_network=True)
    pd.testing.assert_index_equal(fetched, cached)
    assert calls == [True]


def test_alt_incremental_starts_each_feed_from_local_watermark(tmp_path, monkeypatch) -> None:
    loader = AltDataLoader(processed_dir=tmp_path)
    dates = {"warehouse_receipts": "2026-01-24", "broker_positions": "2026-01-18"}
    for name, schema in (
        ("warehouse_receipts", WAREHOUSE_RECEIPTS_SCHEMA),
        ("broker_positions", BROKER_POSITIONS_SCHEMA),
    ):
        write_parquet_atomic(
            pd.DataFrame([{"trade_date": dates[name], "symbol": "rb"}]),
            tmp_path / "alt" / f"{name}.parquet", schema=schema,
        )
    seen = {}

    def capture(name):
        def sync(symbols, start, end):
            seen[name] = (symbols, start, end)
            return pd.DataFrame()

        return sync

    monkeypatch.setattr(loader, "sync_term_structure", lambda **kwargs: pd.DataFrame())
    for name in (*dates, "spot_basis"):
        monkeypatch.setattr(loader, f"sync_{name}", capture(name))
    result = loader.sync_all(
        symbols=["rb"], start_date="2015-01-01", end_date="2026-01-25", incremental=True
    )
    assert not result["errors"]
    assert seen == {
        "warehouse_receipts": (["rb"], pd.Timestamp("2026-01-19"), pd.Timestamp("2026-01-25")),
        "broker_positions": (["rb"], pd.Timestamp("2026-01-13"), pd.Timestamp("2026-01-25")),
        "spot_basis": (["rb"], pd.Timestamp("2015-01-01"), pd.Timestamp("2026-01-25")),
    }
