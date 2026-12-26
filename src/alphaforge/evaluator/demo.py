"""Deterministic synthetic fixtures only. No data lake reads or writes."""

import numpy as np
import pandas as pd

from alphaforge.config import load_universe


def example_frames():
    rng = np.random.default_rng(42)
    dates = pd.bdate_range("2021-01-04", "2022-12-30")
    specs = load_universe()
    rows = []
    n = len(dates)
    for s in ("rb", "hc", "TA", "MA", "m", "RM", "c", "jd", "SR", "CF", "si", "sc"):
        spec = specs[s]
        base = 500 if s == "sc" else 30000 / spec.multiplier
        cycle = np.arange(n) // 70
        gap = np.diff(cycle, prepend=0) * base * 0.03
        trend = 0.001 * np.sin(np.arange(n) / 35 + rng.uniform(0, 6))
        price = base * np.exp(np.cumsum(trend + rng.normal(0, 0.012, n)))
        opening = np.r_[base, price[:-1]] * (1 + rng.normal(0, 0.004, n))
        offset = gap.cumsum()
        notional = (price + offset) * spec.multiplier
        df = pd.DataFrame(
            dict(
                trade_date=dates,
                symbol=s,
                dominant_contract_key=s + pd.Series(cycle).astype(str),
                is_roll_day=gap != 0,
                status=np.where(np.arange(n) == 0, "warmup", "ok"),
                close_raw=price + offset,
                open_raw=opening + offset,
                high_raw=np.maximum(price, opening) + base * 0.005 + offset,
                low_raw=np.minimum(price, opening) - base * 0.005 + offset,
                roll_diff=gap,
                open_interest=rng.integers(50000, 90000, n),
                gross_ret=np.r_[np.nan, np.diff(price) * spec.multiplier / notional[:-1]],
                return_status=np.where(
                    np.arange(n) == 0, "warmup", np.where(gap != 0, "roll_ok", "ok")
                ),
                multiplier=spec.multiplier,
                notional_per_lot=notional,
                turnover_est_cny=1e9,
                days_to_exit=105 - np.arange(n) % 70,
                roll_yield=trend * 50 + rng.normal(0, 0.02, n),
                available_at=dates + pd.Timedelta(hours=18),
                warehouse_receipt=rng.integers(1000, 2000, n),
                open_fixed=2.0,
                close_fixed=2.0,
                open_rate=0.0,
                close_rate=0.0,
                margin_rate=0.12,
                pre_holiday=False,
            )
        )
        rows.append(df)
    from .market import INPUTS, KEY

    long = pd.concat(rows, ignore_index=True)
    return tuple(long[KEY + cols].copy() for cols in INPUTS.values())
