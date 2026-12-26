"""Tests for trade-date historical tick size rules across Phase 1 and Phase 2."""

from __future__ import annotations

import datetime as dt
from typing import Any

import numpy as np
import pandas as pd
import pytest

from alphaforge.config import load_settings, load_universe
from alphaforge.data.historical_ticks import (
    HISTORICAL_TICK_RULES,
    RESEARCH_END,
    RESEARCH_START,
    build_tick_size_panel,
    resolve_tick_size,
)
from alphaforge.data.rollover import (
    build_dominant_map,
    build_real_returns,
    build_signal_bars,
)
from alphaforge.data.schemas import (
    CONTRACT_META_SCHEMA,
    RAW_DAILY_SCHEMA,
    build_tq_contract_id,
    compute_exit_cutoff_date,
    delivery_month_start,
    enforce_schema,
    make_contract_key,
)
from alphaforge.evaluator.market import prepare


# =============================================================================
# Helpers
# =============================================================================


def _daily_record(
    trade_date: str | pd.Timestamp,
    symbol: str,
    exchange: str,
    year: int,
    month: int,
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
        "contract_key": make_contract_key(exchange, symbol, year, month),
        "instrument_id": build_tq_contract_id(exchange, symbol, year, month),
        "delivery_year": year,
        "delivery_month": month,
        "open": open_val,
        "high": max(open_val, close_val) + 1.0,
        "low": min(open_val, close_val) - 1.0,
        "close": close_val,
        "volume": float(volume),
        "open_interest": float(open_interest),
        "upper_limit": close_val * 1.1,
        "lower_limit": close_val * 0.9,
    }


def _meta_record(
    symbol: str,
    exchange: str,
    year: int,
    month: int,
    *,
    multiplier: float,
    tick_size: float,
) -> dict[str, Any]:
    return {
        "contract_key": make_contract_key(exchange, symbol, year, month),
        "instrument_id": build_tq_contract_id(exchange, symbol, year, month),
        "symbol": symbol,
        "exchange": exchange,
        "delivery_year": year,
        "delivery_month": month,
        "delivery_month_start": delivery_month_start(year, month),
        "last_trade_date": pd.NaT,
        "exit_cutoff_date": compute_exit_cutoff_date(year, month),
        "multiplier": float(multiplier),
        "tick_size": float(tick_size),
        "upper_limit": float("nan"),
        "lower_limit": float("nan"),
        "expired": False,
        "updated_at": pd.Timestamp("2026-01-01"),
    }


def _build_roll_fixture(
    symbol: str,
    exchange: str,
    dates: list[str],
    old_ym: tuple[int, int],
    new_ym: tuple[int, int],
    *,
    old_mult: float,
    new_mult: float,
    old_meta_tick: float,
    new_meta_tick: float,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Create a 4-day scenario that rolls from old_ym to new_ym on dates[3]."""
    assert len(dates) == 4
    old_y, old_m = old_ym
    new_y, new_m = new_ym
    # Day 0: warmup on old; Days 1-2: new wins OI & vol for 2 days; Day 3: roll.
    oi_vol = [
        ((1000.0, 1000.0), (500.0, 500.0)),
        ((900.0, 900.0), (1200.0, 1200.0)),
        ((800.0, 800.0), (1500.0, 1500.0)),
        ((700.0, 700.0), (1800.0, 1800.0)),
    ]
    old_prices = [(1000.0, 1000.0), (1000.0, 1000.0), (1000.0, 1000.0), (1010.0, 1015.0)]
    new_prices = [(1100.0, 1100.0), (1100.0, 1100.0), (1100.0, 1100.0), (1100.0, 1120.0)]

    records: list[dict[str, Any]] = []
    for i, day in enumerate(dates):
        (old_oi, old_v), (new_oi, new_v) = oi_vol[i]
        old_open, old_close = old_prices[i]
        new_open, new_close = new_prices[i]
        records.append(
            _daily_record(
                day,
                symbol,
                exchange,
                old_y,
                old_m,
                old_close,
                open_price=old_open,
                volume=old_v,
                open_interest=old_oi,
            )
        )
        records.append(
            _daily_record(
                day,
                symbol,
                exchange,
                new_y,
                new_m,
                new_close,
                open_price=new_open,
                volume=new_v,
                open_interest=new_oi,
            )
        )

    raw = enforce_schema(pd.DataFrame(records), RAW_DAILY_SCHEMA)
    meta = enforce_schema(
        pd.DataFrame(
            [
                _meta_record(
                    symbol, exchange, old_y, old_m, multiplier=old_mult, tick_size=old_meta_tick
                ),
                _meta_record(
                    symbol, exchange, new_y, new_m, multiplier=new_mult, tick_size=new_meta_tick
                ),
            ]
        ),
        CONTRACT_META_SCHEMA,
    )
    dom = build_dominant_map(raw, symbol, contract_meta=meta, roll_confirm_days=2)
    assert bool(dom.iloc[3]["is_roll_day"])
    return raw, dom, meta


def _make_market_inputs_for_symbol(
    symbol: str,
    exchange: str,
    dates: list[str],
    old_ym: tuple[int, int],
    new_ym: tuple[int, int],
    *,
    old_mult: float,
    new_mult: float,
    tick_fallback: float,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    raw, dom, meta = _build_roll_fixture(
        symbol,
        exchange,
        dates,
        old_ym,
        new_ym,
        old_mult=old_mult,
        new_mult=new_mult,
        old_meta_tick=tick_fallback,
        new_meta_tick=tick_fallback,
    )
    bars = build_signal_bars(raw, dom)
    returns = build_real_returns(
        raw, dom, multiplier=old_mult, tick_size=tick_fallback, contract_meta=meta
    )
    ts_dates = pd.to_datetime(dates)
    term = pd.DataFrame(
        {
            "trade_date": ts_dates,
            "symbol": symbol,
            "roll_yield": 0.01,
            "available_at": ts_dates + pd.Timedelta(hours=18),
        }
    )
    receipts = pd.DataFrame(
        {
            "trade_date": ts_dates,
            "symbol": symbol,
            "warehouse_receipt": 1000.0,
            "available_at": ts_dates + pd.Timedelta(hours=18),
        }
    )
    fees = pd.DataFrame(
        {
            "trade_date": ts_dates,
            "symbol": symbol,
            "open_fixed": 2.0,
            "close_fixed": 3.0,
            "open_rate": 0.0001,
            "close_rate": 0.0002,
            "margin_rate": 0.12,
            "pre_holiday": False,
        }
    )
    return bars, returns, term, receipts, fees


# =============================================================================
# 1. Unified rules & scalar boundary / fallback tests
# =============================================================================


def test_unified_rules_bounds() -> None:
    assert RESEARCH_START == pd.Timestamp("2015-01-01")
    assert RESEARCH_END == pd.Timestamp("2023-12-31")
    assert {r.symbol for r in HISTORICAL_TICK_RULES} == {"l", "v", "bu", "lc", "OI", "au"}


@pytest.mark.parametrize(
    ("symbol", "trade_date", "fallback", "expected"),
    [
        ("OI", "2018-05-15", 1.0, 2.0),
        ("OI", "2018-05-16", 2.0, 1.0),
        ("au", "2019-12-09", 0.02, 0.05),
        ("au", "2019-12-10", 0.05, 0.02),
        # l: 5 -> 1 starting 2021-11-01
        ("l", "2014-12-31", 9.0, 9.0),
        ("l", "2015-01-01", 1.0, 5.0),
        ("l", "2021-10-29", 1.0, 5.0),
        ("l", "2021-10-31", 1.0, 5.0),
        ("l", "2021-11-01", 5.0, 1.0),
        ("l", "2023-12-29", 5.0, 1.0),
        ("l", "2023-12-31", 5.0, 1.0),
        ("l", "2024-01-01", 9.0, 9.0),
        # v: 5 -> 1 starting 2021-11-01
        ("v", "2014-12-31", 9.0, 9.0),
        ("v", "2015-01-01", 1.0, 5.0),
        ("v", "2021-10-29", 1.0, 5.0),
        ("v", "2021-10-31", 1.0, 5.0),
        ("v", "2021-11-01", 5.0, 1.0),
        ("v", "2023-12-31", 5.0, 1.0),
        ("v", "2024-01-02", 9.0, 9.0),
        # bu: 2 -> 1 starting 2022-03-16
        ("bu", "2014-12-31", 7.0, 7.0),
        ("bu", "2015-01-01", 1.0, 2.0),
        ("bu", "2022-03-15", 1.0, 2.0),
        ("bu", "2022-03-16", 2.0, 1.0),
        ("bu", "2023-12-31", 2.0, 1.0),
        ("bu", "2024-01-01", 7.0, 7.0),
        # lc: 50 throughout 2023-07-21 .. 2023-12-31
        ("lc", "2023-07-20", 20.0, 20.0),
        ("lc", "2023-07-21", 20.0, 50.0),
        ("lc", "2023-10-16", 20.0, 50.0),
        ("lc", "2023-12-31", 20.0, 50.0),
        ("lc", "2024-01-01", 20.0, 20.0),
        # Other symbols always fall back
        ("rb", "2021-10-29", 1.0, 1.0),
        ("rb", "2021-11-01", 3.5, 3.5),
        ("TA", "2022-03-15", 2.0, 2.0),
        ("au", "2023-07-21", 0.02, 0.02),
        ("pp", "2021-10-29", 1.0, 1.0),
    ],
)
def test_resolve_tick_size_boundaries_and_fallback(
    symbol: str, trade_date: str, fallback: float, expected: float
) -> None:
    assert resolve_tick_size(symbol, trade_date, fallback) == expected


def test_resolve_tick_size_input_types_and_timezone() -> None:
    assert resolve_tick_size("l", dt.date(2021, 10, 29), 1.0) == 5.0
    assert resolve_tick_size("l", np.datetime64("2021-11-01"), 5.0) == 1.0
    assert resolve_tick_size("L", pd.Timestamp("2021-10-29 14:30:00"), 1.0) == 5.0
    # 2021-10-31 16:30 UTC == 2021-11-01 00:30 Asia/Shanghai -> post-change tick 1.0
    utc_ts = pd.Timestamp("2021-10-31 16:30:00", tz="UTC")
    assert resolve_tick_size("v", utc_ts, 5.0) == 1.0
    # Missing/invalid dates fall back
    assert resolve_tick_size("l", None, 1.0) == 1.0
    assert resolve_tick_size("l", pd.NaT, 1.0) == 1.0
    assert resolve_tick_size("rb", "2021-10-29", None) is None


# =============================================================================
# 2. Matrix application tests
# =============================================================================


def test_build_tick_size_panel_matches_scalar() -> None:
    dates = pd.DatetimeIndex(
        [
            "2014-12-31",
            "2015-01-01",
            "2021-10-29",
            "2021-11-01",
            "2022-03-15",
            "2022-03-16",
            "2023-07-20",
            "2023-07-21",
            "2023-12-29",
            "2024-01-02",
        ],
        name="trade_date",
    )
    symbols = pd.Index(["l", "v", "bu", "lc", "rb"], name="symbol")
    base = {"l": 1.0, "v": 1.0, "bu": 1.0, "lc": 20.0, "rb": 1.0}

    panel = build_tick_size_panel(dates, symbols, base)
    assert panel.index.equals(dates)
    assert panel.columns.equals(symbols)
    assert panel.index.name == "trade_date"
    assert panel.columns.name == "symbol"

    for d in dates:
        for s in symbols:
            assert panel.loc[d, s] == resolve_tick_size(s, d, base[s])

    empty = build_tick_size_panel(pd.DatetimeIndex([]), symbols, base)
    assert empty.empty
    assert empty.columns.equals(symbols)


# =============================================================================
# 3. Phase 1 build_real_returns dual-leg rollover tests
# =============================================================================


@pytest.mark.parametrize(
    ("symbol", "exchange", "dates", "old_ym", "new_ym", "mult", "meta_ticks", "expected_tick"),
    [
        # l rolling before 2021-11-01 -> both legs use 5.0 even if meta says 1.0
        (
            "l",
            "DCE",
            ["2021-10-26", "2021-10-27", "2021-10-28", "2021-10-29"],
            (2022, 1),
            (2022, 5),
            5.0,
            (1.0, 1.0),
            5.0,
        ),
        # l rolling ON 2021-11-01 (prev day was 2021-10-29 with tick=5) -> both legs use 1.0
        (
            "l",
            "DCE",
            ["2021-10-27", "2021-10-28", "2021-10-29", "2021-11-01"],
            (2022, 1),
            (2022, 5),
            5.0,
            (5.0, 1.0),
            1.0,
        ),
        # v rolling before and on 2021-11-01
        (
            "v",
            "DCE",
            ["2021-10-26", "2021-10-27", "2021-10-28", "2021-10-29"],
            (2022, 1),
            (2022, 5),
            5.0,
            (1.0, 1.0),
            5.0,
        ),
        (
            "v",
            "DCE",
            ["2021-10-27", "2021-10-28", "2021-10-29", "2021-11-01"],
            (2022, 1),
            (2022, 5),
            5.0,
            (5.0, 1.0),
            1.0,
        ),
        # bu rolling on 2022-03-15 (2.0) vs 2022-03-16 (1.0)
        (
            "bu",
            "SHFE",
            ["2022-03-10", "2022-03-11", "2022-03-14", "2022-03-15"],
            (2022, 6),
            (2022, 9),
            10.0,
            (1.0, 1.0),
            2.0,
        ),
        (
            "bu",
            "SHFE",
            ["2022-03-11", "2022-03-14", "2022-03-15", "2022-03-16"],
            (2022, 6),
            (2022, 9),
            10.0,
            (2.0, 1.0),
            1.0,
        ),
        # lc rolling inside 2023-07-21..2023-12-31 -> both legs use 50.0 even if meta says 20.0
        (
            "lc",
            "GFEX",
            ["2023-10-11", "2023-10-12", "2023-10-13", "2023-10-16"],
            (2024, 1),
            (2024, 7),
            1.0,
            (20.0, 20.0),
            50.0,
        ),
    ],
)
def test_phase1_rollover_dual_legs_use_same_day_historical_tick(
    symbol: str,
    exchange: str,
    dates: list[str],
    old_ym: tuple[int, int],
    new_ym: tuple[int, int],
    mult: float,
    meta_ticks: tuple[float, float],
    expected_tick: float,
) -> None:
    raw, dom, meta = _build_roll_fixture(
        symbol,
        exchange,
        dates,
        old_ym,
        new_ym,
        old_mult=mult,
        new_mult=mult,
        old_meta_tick=meta_ticks[0],
        new_meta_tick=meta_ticks[1],
    )
    slip_ticks = 1.5
    ret = build_real_returns(
        raw,
        dom,
        multiplier=mult,
        tick_size=meta_ticks[1],
        contract_meta=meta,
        slippage_ticks_per_side=slip_ticks,
    )
    roll_row = ret.iloc[3]
    assert roll_row["return_status"] == "roll_ok"
    # Unified denominator: m_old * close_old_prev = mult * 1000.0
    base_notional = mult * 1000.0
    # Dual legs both use same-day expected_tick
    expected_slip_cny = slip_ticks * (expected_tick * mult + expected_tick * mult)
    expected_roll_cost = expected_slip_cny / base_notional
    assert roll_row["roll_cost"] == pytest.approx(expected_roll_cost, abs=1e-12)
    assert roll_row["real_ret"] == pytest.approx(
        roll_row["gross_ret"] - expected_roll_cost, abs=1e-12
    )


def test_phase1_fallback_for_other_symbol_and_non_historical_manual_params() -> None:
    # 1. Other symbol (rb) inside research window preserves per-contract manual/meta ticks
    raw_rb, dom_rb, meta_rb = _build_roll_fixture(
        "rb",
        "SHFE",
        ["2021-10-27", "2021-10-28", "2021-10-29", "2021-11-01"],
        (2022, 1),
        (2022, 5),
        old_mult=10.0,
        new_mult=20.0,
        old_meta_tick=1.0,
        new_meta_tick=0.5,
    )
    ret_rb = build_real_returns(
        raw_rb, dom_rb, multiplier=10.0, tick_size=1.0, contract_meta=meta_rb
    )
    expected_rb_cost = 1.5 * (1.0 * 10.0 + 0.5 * 20.0) / (10.0 * 1000.0)
    assert ret_rb.iloc[3]["roll_cost"] == pytest.approx(expected_rb_cost, abs=1e-12)

    # 2. Affected symbol (l) OUTSIDE research window preserves manually specified parameters
    raw_l, dom_l, meta_l = _build_roll_fixture(
        "l",
        "DCE",
        ["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08"],
        (2026, 5),
        (2026, 9),
        old_mult=5.0,
        new_mult=5.0,
        old_meta_tick=3.0,
        new_meta_tick=2.0,
    )
    ret_l_meta = build_real_returns(
        raw_l, dom_l, multiplier=5.0, tick_size=1.0, contract_meta=meta_l
    )
    expected_l_meta = 1.5 * (3.0 * 5.0 + 2.0 * 5.0) / (5.0 * 1000.0)
    assert ret_l_meta.iloc[3]["roll_cost"] == pytest.approx(expected_l_meta, abs=1e-12)

    ret_l_scalar = build_real_returns(raw_l, dom_l, multiplier=5.0, tick_size=4.0)
    expected_l_scalar = 1.5 * (4.0 * 5.0 + 4.0 * 5.0) / (5.0 * 1000.0)
    assert ret_l_scalar.iloc[3]["roll_cost"] == pytest.approx(expected_l_scalar, abs=1e-12)


# =============================================================================
# 4. Phase 2 market.prepare cost tests (same-day ticks, no shift on exit)
# =============================================================================


def test_phase2_market_prepare_costs_across_tick_change_and_roll() -> None:
    cfg = load_settings()["backtest"]
    comm_mult = cfg["commission_multiplier"]
    slip_ticks = cfg["slippage_ticks_per_side"]
    universe = load_universe()

    # l & v: roll right on 2021-11-01 (prev day 2021-10-29 had tick=5.0, roll day has tick=1.0)
    # Use distinct old_mult / new_mult on l to verify exit uses mult.shift() + SAME-DAY tick!
    dates_lv = ["2021-10-27", "2021-10-28", "2021-10-29", "2021-11-01"]
    l_inputs = _make_market_inputs_for_symbol(
        "l", "DCE", dates_lv, (2022, 1), (2022, 5), old_mult=5.0, new_mult=10.0, tick_fallback=1.0
    )
    v_inputs = _make_market_inputs_for_symbol(
        "v", "DCE", dates_lv, (2022, 1), (2022, 5), old_mult=5.0, new_mult=5.0, tick_fallback=1.0
    )
    rb_inputs = _make_market_inputs_for_symbol(
        "rb",
        "SHFE",
        dates_lv,
        (2022, 1),
        (2022, 5),
        old_mult=10.0,
        new_mult=10.0,
        tick_fallback=1.0,
    )
    combined_lv = tuple(
        pd.concat([a, b, c], ignore_index=True) for a, b, c in zip(l_inputs, v_inputs, rb_inputs)
    )
    m_lv = prepare(*combined_lv)

    d_pre = pd.Timestamp("2021-10-29")
    d_chg = pd.Timestamp("2021-11-01")

    # Pre-change day 2021-10-29: l and v both use tick=5.0 for entry and exit; rb uses 1.0
    for sym, mult_val, exp_tick in [("l", 5.0, 5.0), ("v", 5.0, 5.0), ("rb", 10.0, 1.0)]:
        open_val = m_lv.opening.loc[d_pre, sym]
        exp_entry = (2.0 + open_val * 0.0001) * comm_mult + mult_val * exp_tick * slip_ticks
        exp_exit = (3.0 + open_val * 0.0002) * comm_mult + mult_val * exp_tick * slip_ticks
        assert m_lv.entry.loc[d_pre, sym] == pytest.approx(exp_entry, abs=1e-12)
        assert m_lv.exit.loc[d_pre, sym] == pytest.approx(exp_exit, abs=1e-12)

    # Change + roll day 2021-11-01: exit MUST use same-day tick=1.0 (NOT prev day's 5.0!),
    # while still using old_mult (mult.shift()) for the closing leg.
    assert bool(m_lv.roll.loc[d_chg, "l"])
    l_open_new = m_lv.opening.loc[d_chg, "l"]  # 1100 * 10
    l_open_old = m_lv.notional.loc[d_pre, "l"] + m_lv.overnight.loc[d_chg, "l"]  # 1010 * 5
    exp_l_entry = (2.0 + l_open_new * 0.0001) * comm_mult + 10.0 * 1.0 * slip_ticks
    exp_l_exit = (3.0 + l_open_old * 0.0002) * comm_mult + 5.0 * 1.0 * slip_ticks
    assert m_lv.entry.loc[d_chg, "l"] == pytest.approx(exp_l_entry, abs=1e-12)
    assert m_lv.exit.loc[d_chg, "l"] == pytest.approx(exp_l_exit, abs=1e-12)
    # Explicitly verify exit did NOT take previous day's tick=5.0
    wrong_old_tick_exit = (3.0 + l_open_old * 0.0002) * comm_mult + 5.0 * 5.0 * slip_ticks
    assert m_lv.exit.loc[d_chg, "l"] != pytest.approx(wrong_old_tick_exit, abs=1e-6)

    # bu: roll right on 2022-03-16 (2022-03-15 uses 2.0; 2022-03-16 entry & exit both use 1.0)
    dates_bu = ["2022-03-11", "2022-03-14", "2022-03-15", "2022-03-16"]
    m_bu = prepare(
        *_make_market_inputs_for_symbol(
            "bu",
            "SHFE",
            dates_bu,
            (2022, 6),
            (2022, 9),
            old_mult=10.0,
            new_mult=10.0,
            tick_fallback=1.0,
        )
    )
    d_bu_pre = pd.Timestamp("2022-03-15")
    d_bu_chg = pd.Timestamp("2022-03-16")
    bu_pre_val = m_bu.opening.loc[d_bu_pre, "bu"]
    assert m_bu.entry.loc[d_bu_pre, "bu"] == pytest.approx(
        (2.0 + bu_pre_val * 0.0001) * comm_mult + 10.0 * 2.0 * slip_ticks, abs=1e-12
    )
    assert m_bu.exit.loc[d_bu_pre, "bu"] == pytest.approx(
        (3.0 + bu_pre_val * 0.0002) * comm_mult + 10.0 * 2.0 * slip_ticks, abs=1e-12
    )
    bu_old_val = m_bu.notional.loc[d_bu_pre, "bu"] + m_bu.overnight.loc[d_bu_chg, "bu"]
    bu_new_val = m_bu.opening.loc[d_bu_chg, "bu"]
    assert m_bu.entry.loc[d_bu_chg, "bu"] == pytest.approx(
        (2.0 + bu_new_val * 0.0001) * comm_mult + 10.0 * 1.0 * slip_ticks, abs=1e-12
    )
    assert m_bu.exit.loc[d_bu_chg, "bu"] == pytest.approx(
        (3.0 + bu_old_val * 0.0002) * comm_mult + 10.0 * 1.0 * slip_ticks, abs=1e-12
    )

    # lc: 2023-07-20 falls back to universe tick (20.0); 2023-07-21..2023-12-31 uses 50.0
    dates_lc = ["2023-07-19", "2023-07-20", "2023-07-21", "2023-07-24"]
    m_lc = prepare(
        *_make_market_inputs_for_symbol(
            "lc",
            "GFEX",
            dates_lc,
            (2024, 1),
            (2024, 7),
            old_mult=1.0,
            new_mult=1.0,
            tick_fallback=universe["lc"].tick_size,
        )
    )
    d_lc_pre = pd.Timestamp("2023-07-20")
    d_lc_start = pd.Timestamp("2023-07-21")
    d_lc_roll = pd.Timestamp("2023-07-24")
    lc_pre_val = m_lc.opening.loc[d_lc_pre, "lc"]
    assert m_lc.entry.loc[d_lc_pre, "lc"] == pytest.approx(
        (2.0 + lc_pre_val * 0.0001) * comm_mult + 1.0 * 20.0 * slip_ticks, abs=1e-12
    )
    lc_start_val = m_lc.opening.loc[d_lc_start, "lc"]
    assert m_lc.entry.loc[d_lc_start, "lc"] == pytest.approx(
        (2.0 + lc_start_val * 0.0001) * comm_mult + 1.0 * 50.0 * slip_ticks, abs=1e-12
    )
    assert m_lc.exit.loc[d_lc_start, "lc"] == pytest.approx(
        (3.0 + lc_start_val * 0.0002) * comm_mult + 1.0 * 50.0 * slip_ticks, abs=1e-12
    )
    lc_old_val = m_lc.notional.loc[d_lc_start, "lc"] + m_lc.overnight.loc[d_lc_roll, "lc"]
    lc_new_val = m_lc.opening.loc[d_lc_roll, "lc"]
    assert m_lc.entry.loc[d_lc_roll, "lc"] == pytest.approx(
        (2.0 + lc_new_val * 0.0001) * comm_mult + 1.0 * 50.0 * slip_ticks, abs=1e-12
    )
    assert m_lc.exit.loc[d_lc_roll, "lc"] == pytest.approx(
        (3.0 + lc_old_val * 0.0002) * comm_mult + 1.0 * 50.0 * slip_ticks, abs=1e-12
    )
