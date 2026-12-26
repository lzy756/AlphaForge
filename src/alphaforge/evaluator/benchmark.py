"""Run frozen baselines separately on train and validation."""

import numpy as np
import pandas as pd

from alphaforge.config import load_settings
from alphaforge.factors.baseline import DEPTH, combine, factors, standardize
from alphaforge.portfolio.constructor import simulate
from .engine import YEAR, cross_section, drawdown, gates, orthogonality, performance, time_series
from .market import Market


def drawdown_period(nav):
    dd = drawdown(nav)
    trough = dd.idxmax()
    peak_value = max(1.0, nav.loc[:trough].max())
    peak = nav.loc[:trough].loc[lambda x: x == peak_value]
    recovered = nav.loc[trough:].loc[lambda x: x >= peak_value]
    return {
        "peak": str(peak.index[-1].date()) if len(peak) else "期初",
        "trough": str(trough.date()),
        "recovery": str(recovered.index[0].date()) if len(recovered) else "未修复",
        "depth": dd.max(),
    }


def portfolio_metrics(book, sectors):
    returns = book.returns
    stats = performance(returns, book.risk.turnover)
    stats.update(
        cost_cny=book.risk.cost_cny.sum(),
        max_leverage=book.risk.leverage.max(),
        max_margin=book.risk.margin.max(),
        max_sector=book.risk.sector_share.max(),
        active_days=int(book.lots.ne(0).any(axis=1).sum()),
        frozen_position_days=int(book.risk.frozen_count.sum()),
        deferred_exits=int(book.risk.deferred_exits.sum()),
        final_nav=book.nav.iloc[-1],
    )
    # Link each sector's daily contribution to starting equity, so totals add to NAV-1.
    linked = book.contributions.mul(book.nav.shift(fill_value=1.0), axis=0)
    attribution = linked.sum().groupby(sectors).sum().to_dict()
    years = {
        str(year): dict(total=(1 + r).prod() - 1, **performance(r, book.risk.turnover.loc[r.index]))
        for year, r in returns.groupby(returns.index.year)
    }
    return dict(
        stats=stats, attribution=attribution, years=years, drawdown=drawdown_period(book.nav)
    )


def evaluate(m: Market, vault: pd.DataFrame | None = None):
    """The vault, if supplied, is a date-indexed panel of reference net returns."""
    cfg = load_settings()
    train = cfg["splits"]["train"]
    vault = pd.DataFrame() if vault is None else vault.loc[train["start"] : train["end"]]
    signals = {name: standardize(value) for name, value in factors(m).items()}
    combined = combine(signals, standardized=True)
    perturb = {k: [] for k in signals}
    for scale in (0.8, 1.2):
        for key, raw in factors(m, scale).items():
            window = round(252 * scale) if key == "term_structure_carry" else 252
            variant = standardize(raw, window)
            stats, _ = time_series(m, variant, train["start"], train["end"])
            perturb[key].append(stats["sharpe"])

    results = {}
    for split in ("train", "validation"):
        bounds = cfg["splits"][split]
        start, end = bounds["start"], bounds["end"]
        idx = m.close.loc[start:end].index
        if len(idx) < 2:
            raise ValueError(f"{split} 缺少可评估样本")
        diagnostics, daily = {}, {}
        for key, x in signals.items():
            ts, r = time_series(m, x, start, end)
            daily[key] = r
            xs = cross_section(x.loc[idx], (m.intraday / m.opening).loc[idx])
            diagnostics[key] = dict(ts=ts, xs=xs)
            if split == "train":
                corr, vif = orthogonality(r, vault)
                diagnostics[key].update(
                    corr=corr,
                    vif=vif,
                    perturb=perturb[key],
                    depth=DEPTH[key],
                    gates=gates(ts, perturb[key], corr, vif, DEPTH[key], cfg["evaluator"]),
                )

        books = {
            name: simulate(
                m,
                combined,
                cfg,
                discrete=name == "integer",
                constrained=name != "free",
                start=start,
                end=end,
            )
            for name in ("free", "limited", "integer")
        }
        nav = pd.DataFrame({name: b.nav for name, b in books.items()})
        tracking = {}
        for ref in ("free", "limited"):
            delta = books["integer"].returns - books[ref].returns
            tracking[ref] = dict(
                annual_error=delta.std() * np.sqrt(YEAR),
                terminal_gap=nav.integer.iloc[-1] - nav[ref].iloc[-1],
                max_gap=(nav.integer - nav[ref]).abs().max(),
            )
        metrics = {k: portfolio_metrics(v, m.sectors) for k, v in books.items()}
        sharpe = metrics["integer"]["stats"]["sharpe"]
        coverage = {
            "years": sorted(set(map(int, idx.year))),
            "carry_symbols": int(m.carry.loc[idx].notna().any().sum()),
            "inventory_symbols": int(m.inventory.loc[idx].notna().any().sum()),
        }
        results[split] = dict(
            start=str(idx.min().date()),
            end=str(idx.max().date()),
            days=len(idx),
            symbols=int(m.close.loc[idx].notna().any().sum()),
            coverage=coverage,
            integer_sharpe_at_least_08=bool(np.isfinite(sharpe) and sharpe >= 0.8),
            reference_count=vault.shape[1],
            costs=cfg["backtest"],
            factors=diagnostics,
            correlations=pd.DataFrame(daily).corr(),
            nav=nav,
            tracking=tracking,
            portfolios=metrics,
        )
    return results
