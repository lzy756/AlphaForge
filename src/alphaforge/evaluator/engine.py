"""Daily TS/XS diagnostics. Thresholds come from settings.yaml."""

import numpy as np
import pandas as pd

from alphaforge.evaluator.market import Market, trade_legs

YEAR = 252


def drawdown(nav):
    return 1 - nav / nav.cummax().clip(lower=1.0)


def ratio(a, b):
    return float(a / b) if np.isfinite(b) and b > 1e-12 else np.nan


def performance(returns, turnover):
    if returns.empty or not np.isfinite(returns).all():
        raise ValueError("收益样本为空或非有限值")
    nav = (1 + returns).cumprod()
    if nav.min() <= 0:
        raise ValueError("净值耗尽，停止回测")
    annual = nav.iloc[-1] ** (YEAR / len(nav)) - 1
    dd = drawdown(nav).max()
    return dict(
        annual_return=annual,
        sharpe=ratio(returns.mean() * np.sqrt(YEAR), returns.std()),
        sortino=ratio(returns.mean() * np.sqrt(YEAR), np.sqrt((returns.clip(upper=0) ** 2).mean())),
        calmar=ratio(annual, dd),
        max_drawdown=dd,
        win_rate=(returns > 0).mean(),
        payoff=ratio(returns[returns > 0].mean(), -returns[returns < 0].mean()),
        daily_turnover=turnover.mean(),
        annual_turnover=turnover.mean() * YEAR,
    )


def time_series(m: Market, signal, start, end):
    """Equal ex-ante risk by active instrument, one unit of book gross notional."""
    vol = m.gross.rolling(20).std()
    raw = np.sign(signal) / vol.where(vol > 1e-10)
    weights = raw.div(raw.abs().sum(axis=1).replace(0, np.nan), axis=0)
    lots = (weights / m.notional).shift().loc[start:end].fillna(0.0)
    locked = m.locked.loc[lots.index]
    # No fills on suspended bars. Keep exposure until the old contract can exit.
    lots = lots.mask(m.exit_only.loc[lots.index], 0.0).mask(locked).ffill().fillna(0.0)
    prev = lots.shift(fill_value=0.0)
    if (locked.iloc[-1] & lots.iloc[-1].ne(0)).any():
        raise ValueError("期末持仓仍缺少可核验价格")

    def at(frame):
        return frame.loc[lots.index]

    opened, closed = trade_legs(prev, lots, at(m.roll))

    def cash(size, amount):
        pnl = (size * at(amount)).where(size != 0, 0.0)
        if not np.isfinite(pnl.to_numpy()).all():
            raise ValueError("持仓缺少有效行情或费用，无法计算因子收益")
        return pnl

    pnl = (
        cash(prev.mask(locked, 0.0), m.overnight)
        + cash(lots.mask(locked, 0.0), m.intraday)
        - cash(opened, m.entry)
        - cash(closed, m.exit)
    )
    turnover = (cash(opened, m.opening) + cash(closed, m.exit_value)).sum(axis=1)
    daily = pnl.sum(axis=1)
    stats = performance(daily, turnover)
    # A sparse factor must not improve its breadth by ignoring losing symbols.
    active = vol.shift().loc[start:end].gt(1e-10).any()
    total = pnl.sum()[active]
    stats["profitable_ratio"] = (total > 0).mean()
    stats["profitable_sectors"] = int((total.groupby(m.sectors).sum() > 0).sum())
    return stats, daily


def cross_section(signal, intraday_returns):
    """Diagnostic gross next open-to-close labels, without crossing split edges."""
    x = signal.shift()
    y = intraday_returns
    mask = np.isfinite(x) & np.isfinite(y)
    rank = x.where(mask).rank(axis=1)
    n = rank.count(axis=1)

    def center(frame):
        return frame.sub(frame.mean(axis=1), axis=0)

    a, b = center(rank), center(y.where(mask).rank(axis=1))
    norm = np.sqrt((a * a).sum(axis=1) * (b * b).sum(axis=1))
    ic = (a * b).sum(axis=1).div(norm.where(norm > 0)).where(n >= 5).dropna()
    bins = np.floor((rank - 1).div(n.where(n >= 5), axis=0) * 5)
    groups = pd.DataFrame({f"Q{i + 1}": y.where(bins == i).mean(axis=1) for i in range(5)}).dropna()
    mono = np.nan
    if not groups.empty and groups.mean().nunique() > 1:
        mono = np.corrcoef(np.arange(5), groups.mean().rank())[0, 1]
    groups["LS"] = groups.Q5 - groups.Q1
    return dict(
        rank_ic=ic.mean(),
        icir=ratio(ic.mean(), ic.std()),
        ic_days=len(ic),
        monotonicity=mono,
        nav=(1 + groups).cumprod(),
    )


def orthogonality(candidate, vault):
    """Compare daily net returns to a reference library by date, including joint VIF."""
    if vault.shape[1] == 0:
        return 0.0, 1.0
    aligned = pd.concat([candidate, vault], axis=1).replace([np.inf, -np.inf], np.nan).dropna()
    if len(aligned) <= aligned.shape[1] or (aligned.std() < 1e-12).any():
        return np.inf, np.inf
    z = ((aligned - aligned.mean()) / aligned.std()).to_numpy()
    y, x = z[:, 0], z[:, 1:]
    corr = float(np.max(np.abs(x.T @ y / (len(y) - 1))))
    residual = y - x @ np.linalg.lstsq(x, y, rcond=None)[0]
    unexplained = residual @ residual / (y @ y)
    return corr, (1 / unexplained if unexplained > 1e-12 else np.inf)


def gates(stats, perturb, corr, vif, depth, rules):
    base = stats["sharpe"]
    limits = rules
    return {
        "performance": base >= limits["min_annualized_sharpe_train"]
        and stats["calmar"] >= limits["min_calmar_train"],
        "breadth": stats["profitable_ratio"] >= limits["min_profitable_symbol_ratio"]
        and stats["profitable_sectors"] >= limits["min_profitable_sectors"],
        "plateau": base > 0
        and len(perturb) == 2
        and all(
            np.isfinite(v) and v >= base * (1 - limits["param_plateau_drop_limit"]) for v in perturb
        ),
        "incremental": abs(corr) < limits["max_abs_corr_with_vault"] and vif < limits["max_vif"],
        "simplicity": depth <= limits["max_formula_depth"]
        and stats["daily_turnover"] <= limits["max_daily_turnover"],
    }
