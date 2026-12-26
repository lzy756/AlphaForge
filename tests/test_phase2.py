"""Regression tests for point-in-time research and daily settlement."""

from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from alphaforge.config import load_settings
from alphaforge.evaluator.market import prepare, load_market, trade_legs
from alphaforge.evaluator.demo import example_frames
from alphaforge.evaluator.engine import performance, cross_section, orthogonality, gates
from alphaforge.factors.baseline import factors, combine, symmetric
from alphaforge.portfolio.constructor import simulate

CFG = load_settings()


@pytest.fixture(scope="module")
def frames():
    return example_frames()


@pytest.fixture(scope="module")
def market(frames):
    return prepare(*frames)


def test_proxy_is_lagged_and_separate(market, monkeypatch):
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from run_phase2 import inventory_scenario

    first, second, third = market.close.index[:3]
    proxy = pd.DataFrame(
        dict(
            symbol="m",
            obs_date=[first, second],
            effective_trade_date=[second, third],
            is_pre_listing_obs=[False, True],
            is_official_receipt=False,
            proxy_inventory_raw=[123, 100],
        )
    )
    with pytest.raises(ValueError, match="混用"):
        inventory_scenario(market, proxy)
    empty = replace(market, inventory=market.inventory.assign(m=np.nan))
    result, names = inventory_scenario(empty, proxy)
    assert names == ["m"] and result.inventory.m.dropna().to_dict() == {second: 123}
    assert empty.inventory.m.isna().all()
    for bad in [
        proxy.assign(effective_trade_date=first),
        proxy.assign(is_official_receipt=True),
        proxy.assign(proxy_inventory_raw=-1),
        proxy.assign(symbol="TA"),
    ]:
        with pytest.raises(ValueError, match="异常"):
            inventory_scenario(empty, bad)


def test_point_in_time(frames, market):
    cutoff = market.close.index[130]
    short = prepare(*(df.loc[df.trade_date <= cutoff] for df in frames))
    full = factors(market)
    assert set(full) == {
        "tsmom_20_60",
        "donchian_breakout_40",
        "term_structure_carry",
        "xs_momentum_rank_20",
        "oi_price_resonance",
        "inventory_change_20d",
    }
    partial = factors(short)
    for name, panel in full.items():
        pd.testing.assert_frame_equal(panel.loc[:cutoff], partial[name])
        assert not np.isinf(panel.to_numpy()).any()
    pd.testing.assert_frame_equal(combine(full).loc[:cutoff], combine(partial))


def test_late_inventory_and_missing_fees(frames):
    bars, returns, carry, inventory, costs = frames
    late = inventory.copy()
    late["available_at"] += pd.Timedelta(days=1)
    assert prepare(bars, returns, carry, late, costs).inventory.isna().all().all()
    with pytest.raises(ValueError, match="费率"):
        prepare(*frames[:-1], costs.iloc[:-1])


def test_oos_is_never_an_input(frames, tmp_path):
    (tmp_path / "alt").mkdir()
    paths = [
        "signal_bars",
        "real_returns",
        "alt/term_structure",
        "alt/warehouse_receipts",
        "trading_costs",
    ]
    for name, df in zip(paths, frames):
        bad = df.iloc[:2].assign(trade_date=pd.Timestamp("2024-01-02"), symbol="UNKNOWN")
        pd.concat([df, bad], ignore_index=True).to_parquet(tmp_path / f"{name}.parquet")
    assert load_market(tmp_path).close.index.max().year == 2022
    with pytest.raises(ValueError, match="OOS"):
        prepare(*(df.assign(trade_date=pd.Timestamp("2024-01-01")) for df in frames))


def test_roll_reversal_and_reduction():
    opened, closed = trade_legs(
        np.array([-2.0, 2.0, 2.0, 0.0]),
        np.array([-2.0, -1.0, 1.0, 1.0]),
        np.array([True, False, False, False]),
    )
    np.testing.assert_equal(opened, [2, 1, 0, 1])
    np.testing.assert_equal(closed, [2, 2, 1, 0])


def test_initial_loss_and_rank_ic():
    r = pd.Series([-0.1, 0.1, -0.05])
    stats = performance(r, pd.Series([1.0, 0.2, 0.0]))
    assert stats["max_drawdown"] == pytest.approx(0.1)
    assert stats["win_rate"] == pytest.approx(1 / 3)
    assert stats["payoff"] == pytest.approx(0.1 / 0.075)
    x = pd.DataFrame([[1, 2, 3, 4, 5], [5, 4, 3, 2, 1], [1, 2, 3, 4, 5]])
    xs = cross_section(x, -x * 0.01)
    assert xs["rank_ic"] == pytest.approx(1)
    assert xs["monotonicity"] == pytest.approx(1)
    assert xs["nav"]["LS"].iloc[-1] == pytest.approx(1.04**2)


def test_vif_and_four_gates():
    x = pd.Series(np.arange(20.0))
    assert orthogonality(x, pd.DataFrame({"clone": -x}))[1] == np.inf
    assert orthogonality(x, pd.DataFrame()) == (0.0, 1.0)
    stats = dict(
        sharpe=1.0, calmar=0.5, daily_turnover=0.35, profitable_ratio=0.6, profitable_sectors=4
    )

    def check(corr=0.49, vif=4.99, perturb=(0.7, 0.9)):
        return gates(stats, perturb, corr, vif, 4, CFG["evaluator"])

    assert all(check().values())
    assert not all(check(0.5).values())
    assert not all(check(vif=5).values())
    assert not all(check(perturb=(0.9, 0.69)).values())
    assert not all(check(perturb=(0.9, np.nan)).values())


def test_symmetric_whitening():
    x = np.random.default_rng(1).normal(size=(30, 3))
    y = symmetric(x)
    np.testing.assert_allclose(y.T @ y / len(y), np.eye(3), atol=1e-9)
    assert np.isfinite(symmetric(np.column_stack([x, x]))).all()


def test_simulation_limits_and_causality(market):
    signal = combine(factors(market))
    result = simulate(market, signal, CFG, discrete=True)
    assert result.lots.abs().sum().sum() > 0
    assert (result.lots % 1 == 0).all().all()
    assert result.lots["sc"].eq(0).all()
    assert result.risk.leverage.max() <= 3.00000001
    assert result.risk.margin.max() <= 0.35000001
    assert result.risk.sector_share.max() <= 0.35000001
    assert result.lots.ne(0).sum(axis=1).max() <= 8
    assert result.returns.equals(result.contributions.sum(axis=1))
    late = signal.copy()
    late.iloc[-1] *= -1
    pd.testing.assert_frame_equal(simulate(market, late, CFG, discrete=True).lots, result.lots)
    empty = replace(market, days=market.days * 0)
    assert not simulate(empty, signal, CFG, discrete=True).lots.any().any()


def test_missing_mark_freezes_until_actual_old_contract_exit(frames):
    from alphaforge.evaluator.engine import time_series

    bars, ret, carry, inv, fees = [f[f.symbol == "rb"].iloc[:52].copy() for f in frames]
    bars.loc[50:, "status"] = "missing_bar"
    ret.loc[50:, "return_status"] = "missing_bar"
    prior = bars.loc[49]
    common = dict(
        symbol="rb",
        last_date=prior.trade_date,
        old_contract_key=prior.dominant_contract_key,
        last_close=prior.close_raw,
        multiplier=10.0,
    )
    events = pd.DataFrame(
        [
            dict(**common, trade_date=bars.trade_date.iloc[50], action="hold"),
            dict(
                **common,
                trade_date=bars.trade_date.iloc[51],
                action="exit",
                exit_open=prior.close_raw - 100,
                tick=1.0,
                close_rate=0.0,
                close_fixed=2.0,
            ),
        ]
    )
    m = prepare(bars, ret, carry, inv, fees, events=events)
    assert m.close.iloc[-2:].isna().all().all()
    signal = pd.DataFrame(1.0, index=m.close.index, columns=m.close.columns)
    _, daily = time_series(m, signal, m.close.index[49], m.close.index[51])
    assert daily.iloc[-2] == 0.0
    assert daily.iloc[-1] == pytest.approx((-1000 - 15 - 2.4) / m.notional.iloc[48, 0])
    book = simulate(
        m,
        signal,
        CFG,
        discrete=False,
        constrained=False,
        start=m.close.index[49],
        end=m.close.index[51],
    )
    size = book.lots.iloc[0, 0]
    assert size > 0 and book.lots.iloc[1, 0] == size and book.lots.iloc[2, 0] == 0
    assert book.risk.cost_cny.iloc[1] == 0
    assert book.risk.cost_cny.iloc[2] == pytest.approx(size * 17.4)
    assert book.nav.iloc[2] - book.nav.iloc[1] == pytest.approx(-1017.4 * size / 100000)
    with pytest.raises(ValueError, match="不连续"):
        prepare(bars, ret, carry, inv, fees, events=events.iloc[1:])
    with pytest.raises(ValueError, match="期末"):
        time_series(m, signal, m.close.index[49], m.close.index[50])


def test_roll_cash_matches_hand_calculation(frames):
    from alphaforge.evaluator.engine import time_series

    # One short lot equivalent across a roll. Old close 3000, old open 3010,
    # new open 3100, new close 3120. The old and new legs earn 100 and 200 per long.
    bars, returns, carry, inv, fees = [f[f.symbol == "rb"].iloc[:71].copy() for f in frames]
    bars.loc[69, "close_raw"] = 3000.0
    returns.loc[69, ["close_raw", "notional_per_lot", "gross_ret"]] = [
        3000.0,
        30000.0,
        3000.0 / bars.loc[68, "close_raw"] - 1,
    ]
    bars.loc[70, ["open_raw", "close_raw", "roll_diff"]] = [3100.0, 3120.0, 90.0]
    returns.loc[70, ["close_raw", "notional_per_lot", "gross_ret"]] = [3120.0, 31200.0, 0.01]
    fees.loc[70, ["close_rate", "open_rate"]] = [0.0001, 0.0002]
    m = prepare(bars, returns, carry, inv, fees)
    assert m.overnight.iloc[-1, 0] == pytest.approx(100)
    assert m.intraday.iloc[-1, 0] == pytest.approx(200)
    old_cost = 15 + 1.2 * (2 + 30100 * 0.0001)
    new_cost = 15 + 1.2 * (2 + 31000 * 0.0002)
    assert m.exit.iloc[-1, 0] == pytest.approx(old_cost)
    assert m.entry.iloc[-1, 0] == pytest.approx(new_cost)
    signal = m.close * 0 - 1
    _, r = time_series(m, signal, m.close.index[-2], m.close.index[-1])
    assert r.iloc[-1] == pytest.approx(
        (-100 - old_cost) / m.notional.iloc[-3, 0] + (-200 - new_cost) / 30000
    )
    # A fresh short at the roll open must receive neither the gap nor the old exit fee.
    _, fresh = time_series(m, signal, m.close.index[-1], m.close.index[-1])
    assert fresh.iloc[0] == pytest.approx((-200 - new_cost) / 30000)


def test_illiquidity_holiday_and_price_cap(market):
    signal = market.close * 0 + 1
    end = signal.index[90]
    for restricted in [
        replace(market, opening=market.opening * 0 + 65001),
        replace(market, turnover=market.turnover * 0 + 499999999),
    ]:
        assert not simulate(restricted, signal, CFG, discrete=True, end=end).lots.any().any()
    holiday = replace(market, holiday=~market.holiday)
    book = simulate(holiday, signal, CFG, discrete=False, end=end)
    assert 0 < book.risk.leverage.max() <= 0.9 + 1e-9
    assert 0 < book.risk.margin.max() <= 0.105 + 1e-9
    two_sectors = signal.copy()
    two_sectors.loc[:, ~two_sectors.columns.isin(["rb", "hc", "TA", "MA"])] = 0
    book_two = simulate(market, two_sectors, CFG, discrete=True, end=end)
    assert book_two.lots.abs().sum().sum() > 0
    assert book_two.risk.sector_share.max() <= 0.35000001
    # Verify per-sector risk never exceeds 35% of the full portfolio risk budget.
    from alphaforge.portfolio.constructor import atr

    limits = CFG["portfolio"]
    names = market.close.columns
    sector_mat = pd.get_dummies(pd.Series(market.sectors).reindex(names), dtype=float).to_numpy()
    unit_atr = (atr(market).shift() * market.multiplier).loc[:end].fillna(0.0).to_numpy()
    equity_curve = book_two.nav.shift(fill_value=1.0).to_numpy() * limits["initial_capital_cny"]
    full_budget = limits["per_symbol_risk_budget"] * limits["max_active_positions"] * equity_curve
    sector_exp = (book_two.lots.abs().to_numpy() * unit_atr) @ sector_mat
    assert (sector_exp.max(axis=1) <= 0.35 * np.maximum(sector_exp.sum(axis=1), full_budget) + 1e-6).all()


def test_duplicate_and_inconsistent_rails(frames):
    bars, returns, *rest = frames
    with pytest.raises(ValueError, match="重复"):
        prepare(pd.concat([bars, bars.iloc[:1]]), returns, *rest)
    with pytest.raises(ValueError, match="收益与价格"):
        prepare(bars, returns.assign(gross_ret=returns.gross_ret + 0.1), *rest)


def test_factor_formulas():
    from alphaforge.factors.baseline import (
        donchian_breakout_40,
        inventory_change_20d,
        oi_price_resonance,
        standardize,
    )

    x = pd.DataFrame({"a": np.arange(1.0, 42.0)})
    assert donchian_breakout_40(x, x + 0.5, x - 0.5).iloc[-1, 0] == 1
    assert inventory_change_20d(x).iloc[20, 0] == -20
    assert oi_price_resonance(-x, x).iloc[20, 0] == -20
    assert inventory_change_20d(x * 0).isna().all().all()

    # Stateful Donchian: holds +1 after breakout without new highs, exits below 20d low.
    prices = np.concatenate([np.arange(100.0, 140.0), [145.0, 142.0, 141.0, 110.0]])
    c = pd.DataFrame({"a": prices})
    sig = donchian_breakout_40(c, c + 0.5, c - 0.5)
    assert sig.iloc[40, 0] == 1.0  # breakout day (efficiency == 1.0 >= 0.3)
    assert sig.iloc[41, 0] == 1.0  # sideways pullback stays long
    assert sig.iloc[42, 0] == 1.0  # still above 20d low
    assert sig.iloc[43, 0] == 0.0  # breaks below 20d low -> exits to flat

    # Zero-preserving standardization keeps strictly positive series positive even below mean.
    pos = pd.DataFrame({"a": np.concatenate([np.full(40, 10.0), [5.0]])})
    z = standardize(pos)
    assert z.iloc[-1, 0] > 0


def test_top8_hysteresis_buffer(market):
    # Pick 9 liquid small-contract symbols allowed under 100k constraints.
    eligible_cols = [
        c
        for c in market.close.columns
        if c.lower() not in ["sc", "cu", "au", "if", "ic", "ih", "im"]
    ][:9]
    assert len(eligible_cols) == 9
    day_hold, day_flip = market.close.index[80], market.close.index[81]
    sig = market.close * 0.0
    # Day 79 (effective on day 80): first 8 symbols get strong positive signals; 9th is 0.
    sig.loc[market.close.index[79], eligible_cols[:8]] = 0.8
    # Day 80 (effective on day 81): 8th drops slightly to 0.70 while 9th jumps to 0.85
    # (gap 0.15 < 0.25 hysteresis bonus -> 8th should stay held).
    sig.loc[day_hold, eligible_cols[:7]] = 0.8
    sig.loc[day_hold, eligible_cols[7]] = 0.70
    sig.loc[day_hold, eligible_cols[8]] = 0.85
    # Day 81 (effective on day 82): 8th flips sign to -0.80 -> must lose hysteresis and exit.
    sig.loc[day_flip, eligible_cols[:7]] = 0.8
    sig.loc[day_flip, eligible_cols[7]] = -0.80
    sig.loc[day_flip, eligible_cols[8]] = 0.85

    book = simulate(
        market,
        sig,
        CFG,
        discrete=False,
        constrained=True,
        start=market.close.index[79],
        end=market.close.index[82],
    )
    held_name, challenger = eligible_cols[7], eligible_cols[8]
    assert book.lots.loc[day_hold, held_name] > 0
    assert book.lots.loc[day_hold, challenger] == 0
    assert book.lots.loc[day_flip, held_name] > 0
    assert book.lots.loc[day_flip, challenger] == 0
    assert book.lots.loc[market.close.index[82], challenger] > 0
    assert book.lots.loc[market.close.index[82], held_name] <= 0


def test_report_roundtrip(market, tmp_path):
    import json
    from alphaforge.evaluator.benchmark import evaluate
    from alphaforge.evaluator.report import write_report

    report = evaluate(market)
    path = write_report(report, tmp_path, demo=True)
    html = path.read_text(encoding="utf-8")
    assert "合成样例" in html and "未过项目" in html and html.count("<details>") == 12
    data = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    assert data["demo"] is True
    check = write_report(report, tmp_path, demo=False, check_symbols=list(market.close.columns))
    assert "不用于业绩验收" in check.read_text(encoding="utf-8")
    assert json.loads(check.with_suffix(".json").read_text(encoding="utf-8"))["scope"] == (
        "integration_check_only"
    )
    for name in ["train", "validation"]:
        split = data["results"][name]
        assert len(split["factors"]) == 6
        for k, book in split["portfolios"].items():
            assert sum(book["attribution"].values()) == pytest.approx(
                book["stats"]["final_nav"] - 1
            )
            assert book["stats"]["cost_cny"] > 0
        nav = report[name]["nav"]
        daily = nav / nav.shift(fill_value=1) - 1
        for ref in ["free", "limited"]:
            assert split["tracking"][ref]["annual_error"] == pytest.approx(
                (daily.integer - daily[ref]).std() * np.sqrt(252)
            )


def test_phase1_pipeline_to_market(frames):
    from alphaforge.data.rollover import build_dominant_map, build_real_returns, build_signal_bars
    from alphaforge.data.schemas import RAW_DAILY_SCHEMA, enforce_schema

    dates = pd.bdate_range("2021-01-04", periods=4)
    records = []
    for month, prices, levels in [
        (5, [97.0, 99.0, 100.0, 102.0], [1000, 800, 700, 700]),
        (9, [105.0, 107.0, 110.0, 112.0], [500, 900, 1000, 1000]),
    ]:
        for date, close, volume in zip(dates, prices, levels):
            records.append(
                dict(
                    trade_date=date,
                    symbol="rb",
                    contract_key=f"SHFE.rb.2021{month:02}",
                    instrument_id=f"SHFE.rb21{month:02}",
                    delivery_year=2021,
                    delivery_month=month,
                    close=close,
                    open=close - 1,
                    high=close + 1,
                    low=close - 2,
                    volume=volume,
                    open_interest=volume,
                )
            )
    raw = enforce_schema(pd.DataFrame(records), RAW_DAILY_SCHEMA)
    mapping = build_dominant_map(raw, "rb")
    bars = build_signal_bars(raw, mapping)
    real = build_real_returns(raw, mapping, 10.0, 1.0)
    m = prepare(bars, real, *(df.iloc[:4] for df in frames[2:]))
    assert m.roll.iloc[-1, 0]
    assert m.close.iloc[-1, 0] == 102.0
    assert m.overnight.iloc[-1, 0] == pytest.approx(10.0)
    assert m.intraday.iloc[-1, 0] == pytest.approx(10.0)
