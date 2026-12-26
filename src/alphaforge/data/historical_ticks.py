"""Trade-date historical tick size rules for the 2015-2023 research window.

Verified exchange rule changes inside ``2015-01-01`` .. ``2023-12-31``:
- ``l`` / ``v`` (DCE): ``5.0`` -> ``1.0`` effective trading date ``2021-11-01``.
- ``bu`` (SHFE): ``2.0`` -> ``1.0`` effective trading date ``2022-03-16``.
- ``lc`` (GFEX): ``50.0`` throughout ``2023-07-21`` .. ``2023-12-31``.
- ``au`` (SHFE): 0.05 -> 0.02 effective 2019-12-10.
- ``OI`` (CZCE): 2 -> 1 effective 2018-05-16.

All other symbols and dates outside these windows fall back to caller-provided
default/metadata tick sizes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd

_SHANGHAI_TZ = "Asia/Shanghai"

RESEARCH_START: pd.Timestamp = pd.Timestamp("2015-01-01")
RESEARCH_END: pd.Timestamp = pd.Timestamp("2023-12-31")


@dataclass(frozen=True)
class HistoricalTickRule:
    """Inclusive trade-date interval override for a symbol's minimum tick size."""

    symbol: str
    start_date: pd.Timestamp
    end_date: pd.Timestamp
    tick_size: float


HISTORICAL_TICK_RULES: tuple[HistoricalTickRule, ...] = (
    HistoricalTickRule("OI", RESEARCH_START, pd.Timestamp("2018-05-15"), 2.0),
    HistoricalTickRule("OI", pd.Timestamp("2018-05-16"), RESEARCH_END, 1.0),
    HistoricalTickRule("au", RESEARCH_START, pd.Timestamp("2019-12-09"), 0.05),
    HistoricalTickRule("au", pd.Timestamp("2019-12-10"), RESEARCH_END, 0.02),
    HistoricalTickRule("l", RESEARCH_START, pd.Timestamp("2021-10-31"), 5.0),
    HistoricalTickRule("l", pd.Timestamp("2021-11-01"), RESEARCH_END, 1.0),
    HistoricalTickRule("v", RESEARCH_START, pd.Timestamp("2021-10-31"), 5.0),
    HistoricalTickRule("v", pd.Timestamp("2021-11-01"), RESEARCH_END, 1.0),
    HistoricalTickRule("bu", RESEARCH_START, pd.Timestamp("2022-03-15"), 2.0),
    HistoricalTickRule("bu", pd.Timestamp("2022-03-16"), RESEARCH_END, 1.0),
    HistoricalTickRule("lc", pd.Timestamp("2023-07-21"), RESEARCH_END, 50.0),
)


def _index_rules(
    rules: Sequence[HistoricalTickRule],
) -> dict[str, tuple[HistoricalTickRule, ...]]:
    grouped: dict[str, list[HistoricalTickRule]] = {}
    for rule in rules:
        grouped.setdefault(rule.symbol.strip().casefold(), []).append(rule)
    return {sym: tuple(items) for sym, items in grouped.items()}


_RULES_BY_SYMBOL: dict[str, tuple[HistoricalTickRule, ...]] = _index_rules(HISTORICAL_TICK_RULES)


def _normalize_trade_date(value: Any) -> pd.Timestamp | None:
    if value is None:
        return None
    if type(value) is pd.Timestamp:
        if pd.isna(value):
            return None
        if value.tzinfo is not None:
            return value.tz_convert(_SHANGHAI_TZ).tz_localize(None).normalize()
        if (
            value.hour == 0
            and value.minute == 0
            and value.second == 0
            and value.microsecond == 0
            and value.nanosecond == 0
        ):
            return value
        return value.normalize()
    try:
        ts = pd.Timestamp(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(ts):
        return None
    if ts.tzinfo is not None:
        ts = ts.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    return ts.normalize()


def resolve_tick_size(
    symbol: str,
    trade_date: Any,
    fallback: float | None = None,
) -> float | None:
    """Resolve minimum tick size for ``(symbol, trade_date)``, else ``fallback``."""
    if not isinstance(symbol, str):
        return fallback
    rules = _RULES_BY_SYMBOL.get(symbol)
    if rules is None:
        rules = _RULES_BY_SYMBOL.get(symbol.strip().casefold())
        if rules is None:
            return fallback

    day = _normalize_trade_date(trade_date)
    if day is None:
        return fallback

    for rule in rules:
        if rule.start_date <= day <= rule.end_date:
            return rule.tick_size
    return fallback


def build_tick_size_panel(
    dates: pd.Index | Sequence[Any],
    symbols: pd.Index | Sequence[str],
    base_ticks: Mapping[str, float] | pd.Series,
) -> pd.DataFrame:
    """Build a ``(trade_date x symbol)`` tick-size matrix with historical overrides."""
    date_index = dates if isinstance(dates, pd.Index) else pd.Index(dates)
    symbol_index = symbols if isinstance(symbols, pd.Index) else pd.Index(symbols)

    n_dates = len(date_index)
    n_syms = len(symbol_index)
    if n_dates == 0 or n_syms == 0:
        return pd.DataFrame(
            np.empty((n_dates, n_syms), dtype="float64"),
            index=date_index,
            columns=symbol_index,
            dtype="float64",
        )

    base = np.array([float(base_ticks[s]) for s in symbol_index], dtype="float64")
    matrix = np.broadcast_to(base, (n_dates, n_syms)).copy()

    norm_dates = pd.DatetimeIndex(pd.to_datetime(date_index, errors="coerce"))
    if norm_dates.tz is not None:
        norm_dates = norm_dates.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    norm_dates = norm_dates.normalize()

    for col_idx, sym in enumerate(symbol_index):
        if not isinstance(sym, str):
            continue
        rules = _RULES_BY_SYMBOL.get(sym)
        if rules is None:
            rules = _RULES_BY_SYMBOL.get(sym.strip().casefold())
            if rules is None:
                continue
        for rule in rules:
            mask = (norm_dates >= rule.start_date) & (norm_dates <= rule.end_date)
            if mask.any():
                matrix[mask, col_idx] = rule.tick_size

    return pd.DataFrame(matrix, index=date_index, columns=symbol_index, dtype="float64")


__all__ = [
    "RESEARCH_START",
    "RESEARCH_END",
    "HistoricalTickRule",
    "HISTORICAL_TICK_RULES",
    "resolve_tick_size",
    "build_tick_size_panel",
]
