"""Daily open rebalance and close mark-to-market with explicit cash legs."""

from dataclasses import dataclass
from functools import lru_cache
from itertools import product

import numpy as np
import pandas as pd

from alphaforge.evaluator.market import Market, trade_legs
from alphaforge.evaluator.engine import YEAR


@dataclass
class Simulation:
    lots: pd.DataFrame
    contributions: pd.DataFrame
    risk: pd.DataFrame

    @property
    def returns(self):
        return self.contributions.sum(axis=1)

    @property
    def nav(self):
        return (1 + self.returns).cumprod()


def atr(m, n=20):
    previous = m.close.shift()
    tr = np.maximum(m.high, previous) - np.minimum(m.low, previous)
    return tr.rolling(n).mean()


def cap_sectors(target, unit, sector, limit, risk_budget=0.0):
    """Cap sector risk against portfolio risk budget, or water-fill when unset."""
    exposure = np.abs(target) * unit
    totals = exposure @ sector
    if risk_budget > 0:
        cap = limit * max(exposure.sum(), risk_budget)
        scale = np.minimum(1.0, cap / np.maximum(totals, 1e-12))
        return target * (sector @ scale)
    ordered = np.sort(totals)[::-1]
    if np.count_nonzero(ordered) * limit < 1 - 1e-12:
        return np.zeros_like(target)
    for k in range(len(ordered)):
        remainder = 1 - k * limit
        if remainder <= 0:
            break
        cap = limit * ordered[k:].sum() / remainder
        if ordered[k] <= cap + 1e-10:
            scale = np.minimum(1.0, cap / np.maximum(totals, 1e-12))
            return target * (sector @ scale)
    return np.zeros_like(target)


@lru_cache(maxsize=16)
def choices(n):
    return np.array(list(product((0.0, 1.0), repeat=n)))


def allocate(
    target,
    prev,
    unit,
    sector,
    opening,
    margin,
    entry,
    exit_cost,
    roll,
    equity,
    limits,
    discrete,
    scale,
):
    """Search neighboring integer allocations jointly and recheck post-fee limits."""
    ids = np.flatnonzero(target)
    empty = np.zeros_like(target)
    if not len(ids):
        return empty
    t, p, u = target[ids], prev[ids], unit[ids]
    if discrete:
        preferred = np.where((t * p > 0) & (abs(t - p) < 0.65) & ~roll[ids] & (scale == 1.0), p, t)
        low = np.floor(abs(preferred))
        candidates = (low + choices(len(ids))) * np.sign(t)
        # Also allow dropping a name entirely when a binding cap prevents rounding.
        candidates = np.vstack(
            [candidates, choices(len(ids)) * np.rint(abs(preferred)) * np.sign(t)]
        )
    else:
        candidates = t[None, :]
        preferred = t
    opened, closed = trade_legs(p, candidates, roll[ids])
    fixed = abs(prev) @ exit_cost - abs(p) @ exit_cost[ids]
    net = equity - fixed - opened @ entry[ids] - closed @ exit_cost[ids]
    exposure = abs(candidates) * u
    total = exposure.sum(axis=1)
    budget_ref = np.maximum(
        total,
        limits["per_symbol_risk_budget"]
        * limits["max_active_positions"]
        * np.maximum(net, 0.0)
        * scale,
    )
    feasible = (
        (net > 0)
        & ((exposure @ sector[ids]).max(axis=1) <= limits["max_sector_risk_share"] * budget_ref + 1e-9)
        & (exposure.max(axis=1) <= limits["per_symbol_risk_budget"] * net * scale + 1e-9)
        & (abs(candidates) @ opening[ids] <= limits["max_notional_leverage"] * net * scale + 1e-9)
        & (
            abs(candidates) @ (opening[ids] * margin[ids])
            <= limits["max_margin_utilization"] * net * scale + 1e-9
        )
    )
    if feasible.any():
        error = (((candidates - preferred) * u) ** 2).sum(axis=1)
        empty[ids] = candidates[np.argmin(np.where(feasible, error, np.inf))]
    return empty


def simulate(
    m: Market,
    signal: pd.DataFrame,
    cfg: dict,
    *,
    discrete: bool,
    start=None,
    end=None,
    constrained=True,
) -> Simulation:
    """Unrestricted fractional, constrained fractional, or constrained integer book."""
    if discrete and not constrained:
        raise ValueError("整数手必须启用风控")
    if not signal.index.equals(m.close.index) or not signal.columns.equals(m.close.columns):
        raise ValueError("信号与行情未对齐")
    limits = cfg["portfolio"]
    max_names = limits["max_active_positions"]
    if (
        not 1 <= max_names <= 8
        or not 0 < limits["max_sector_risk_share"] <= 0.35
        or not 0 < limits["max_notional_leverage"] <= 3
        or not 0 < limits["max_margin_utilization"] <= 0.35
        or not 0 < limits["max_contract_notional_cny"] <= 65000
        or not 0 <= limits["holiday_risk_reduction"]["target_scale"] <= 1
        or cfg["data"]["min_days_to_delivery_month"] < 30
    ):
        raise ValueError("超出十万元风控红线")
    capital = limits["initial_capital_cny"]
    equity = capital
    names = m.close.columns
    sector = pd.get_dummies(pd.Series(m.sectors).reindex(names), dtype=float).to_numpy()
    allowed = ~names.str.lower().isin(["sc", "cu", "au", "if", "ic", "ih", "im"])
    unit = (atr(m).shift() * m.multiplier).to_numpy()
    stale_risk = pd.DataFrame(unit).ffill().to_numpy()
    prior_value = m.notional.ffill().shift().to_numpy()
    prior_margin = m.margin.ffill().shift().to_numpy()
    locked, exit_only = m.locked.to_numpy(), m.exit_only.to_numpy()
    liquid = (m.turnover.rolling(20).mean().shift() >= limits["min_daily_turnover_cny"]).to_numpy()
    score = signal.shift().fillna(0).clip(-1, 1).to_numpy()
    start_i, stop_i = m.close.index.slice_locs(start, end)
    dates = m.close.index[start_i:stop_i]
    positions = np.zeros((len(dates), len(names)))
    pnl = np.zeros_like(positions)
    diagnostics = []
    prev = np.zeros(len(names))
    history = m.gross.fillna(0.0).to_numpy()
    holiday = limits["holiday_risk_reduction"]

    for j, i in enumerate(range(start_i, stop_i)):
        overnight, day, opening, margin, entry, exit_cost, roll, days, pre_holiday = (
            field.iloc[i].to_numpy()
            for field in (
                m.overnight,
                m.intraday,
                m.opening,
                m.margin,
                m.entry,
                m.exit,
                m.roll,
                m.days,
                m.holiday,
            )
        )
        held = prev != 0
        frozen = held & locked[i]
        if frozen.any() and j == len(dates) - 1:
            raise ValueError("期末持仓仍缺少可核验价格")
        if not np.isfinite((overnight + exit_cost)[held & ~frozen]).all():
            raise ValueError(f"{dates[j]} 持仓缺腿，无法盯市")
        gap = np.where(held & ~frozen, prev * overnight, 0.0)
        available = equity + gap.sum()
        if available <= 0:
            raise ValueError("隔夜损失耗尽权益")
        eligible = (unit[i] > 0) & (opening > 0) & np.isfinite(entry + margin + opening + unit[i])
        eligible &= (days >= cfg["data"]["min_days_to_delivery_month"]) & (score[i] != 0)
        eligible &= ~(locked[i] | exit_only[i])
        if constrained:
            eligible &= allowed & liquid[i] & (opening <= limits["max_contract_notional_cny"])
            same_dir_held = held & ~frozen & (prev * score[i] > 0)
            rank_score = np.where(
                eligible, abs(score[i]) + np.where(same_dir_held, 0.25, 0.0), -1.0
            )
            priority = np.argsort(-rank_score, kind="stable")
            eligible[priority[max(0, max_names - int(frozen.sum())) :]] = False
        price, margin, entry, exit_cost, u = (
            np.nan_to_num(a) for a in (opening, margin, entry, exit_cost, unit[i])
        )
        scale = holiday["target_scale"] if holiday["enabled"] and pre_holiday.any() else 1.0
        risk_equity = available
        if frozen.any():
            price[frozen] = prior_value[i, frozen]
            margin[frozen] = prior_margin[i, frozen]
            u[frozen] = stale_risk[i, frozen]
            if not np.isfinite((price + margin + u)[frozen]).all():
                raise ValueError("冻结仓位缺少上次风险参数")
            # Reserve the existing position's leverage and collateral before
            # sizing any liquid instrument. No exit commission until a fill.
            exposure = abs(prev[frozen]) * price[frozen]
            if constrained:
                risk_equity = max(
                    0.0,
                    available
                    - max(
                        exposure.sum() / limits["max_notional_leverage"],
                        exposure @ margin[frozen] / limits["max_margin_utilization"],
                    )
                    / max(scale, 1e-12),
                )
        target = np.zeros(len(names))
        target[eligible] = (
            score[i, eligible] * available * limits["per_symbol_risk_budget"] / u[eligible]
        )
        if constrained:
            port_budget = limits["per_symbol_risk_budget"] * max_names * risk_equity * scale
            target = cap_sectors(
                target, u, sector, limits["max_sector_risk_share"], risk_budget=port_budget
            )
        # Forecast portfolio volatility on trailing observations only.
        realized = history[max(0, i - 60) : i] @ (target * price)
        forecast = realized.std(ddof=1) * np.sqrt(YEAR) if len(realized) > 1 else 0
        if forecast > 0:
            adjustment = available * limits["target_annual_vol"] / forecast
            target *= min(1.0, adjustment) if constrained else adjustment
        target *= scale
        if constrained and np.any(target):
            # Reserve fees for a full close and re-open before scaling fractional lots.
            budget = max(0.0, risk_equity - abs(prev) @ exit_cost - abs(target) @ entry) * scale
            target *= min(
                1.0,
                limits["max_notional_leverage"] * budget / (abs(target) @ price),
                limits["max_margin_utilization"] * budget / (abs(target) @ (price * margin)),
                limits["per_symbol_risk_budget"] * budget / (abs(target) * u).max(),
            )
            target = allocate(
                target,
                prev,
                u,
                sector,
                price,
                margin,
                entry,
                exit_cost,
                roll,
                risk_equity,
                limits,
                discrete,
                scale,
            )

        target[frozen] = prev[frozen]
        opened, closed = trade_legs(prev, target, roll)
        fees = opened * entry + closed * exit_cost
        net = available - fees.sum()
        traded_today = (target != 0) & ~frozen
        if net <= 0 or not np.isfinite(day[traded_today]).all():
            raise ValueError("权益不足或缺少日内盯市价格")
        change = gap + np.where(traded_today, target * day, 0.0) - fees
        positions[j] = target
        pnl[j] = change / equity
        risk = (abs(target) * u) @ sector
        old_open = m.exit_value.iloc[i].to_numpy()
        traded = opened @ price + closed @ np.nan_to_num(old_open)
        port_budget_net = limits["per_symbol_risk_budget"] * max_names * net * scale
        diagnostics.append(
            dict(
                frozen_count=int(frozen.sum()),
                deferred_exits=int((held & exit_only[i]).sum()),
                leverage=abs(target) @ price / net,
                margin=abs(target) @ (price * margin) / net,
                sector_share=risk.max() / max(risk.sum(), port_budget_net) if risk.sum() else 0.0,
                turnover=traded / equity,
                cost_cny=fees.sum(),
            )
        )
        equity += change.sum()
        if equity <= 0:
            raise ValueError("日内损失耗尽权益")
        prev = target

    return Simulation(
        pd.DataFrame(positions, dates, names),
        pd.DataFrame(pnl, dates, names),
        pd.DataFrame(diagnostics, index=dates),
    )
