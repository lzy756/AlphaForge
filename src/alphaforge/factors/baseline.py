"""Six causal CTA baselines. Signals are available after the close."""

import numpy as np
import pandas as pd

from alphaforge.evaluator.market import Market

# Family weights and explicit operator depths for the hand-written formulas.
WEIGHTS = {
    "tsmom_20_60": 0.175,
    "donchian_breakout_40": 0.175,
    "term_structure_carry": 0.30,
    "xs_momentum_rank_20": 0.075,
    "oi_price_resonance": 0.20,
    "inventory_change_20d": 0.075,
}
DEPTH = dict(zip(WEIGHTS, [4, 4, 1, 3, 3, 3], strict=True))


def change(x, n):
    prev = x.shift(n)
    return x / prev.where(prev > 0) - 1


def tsmom_20_60(close, fast=20, slow=60):
    def scaled(n):
        vol = close.diff().rolling(n).std()
        return close.diff(n) / (vol.where(vol > 0) * np.sqrt(n))

    return (scaled(fast) + scaled(slow)) / 2


def donchian_breakout_40(close, high, low, n=40):
    exit_n = max(2, n // 2)
    upper = high.shift().rolling(n).max()
    lower = low.shift().rolling(n).min()
    exit_low = low.shift().rolling(exit_n).min()
    exit_high = high.shift().rolling(exit_n).max()
    distance = close.diff().abs().rolling(n).sum()
    efficiency = close.diff(n).abs() / distance.where(distance > 0)
    eff_ok = (efficiency >= 0.3).to_numpy()
    c = close.to_numpy()
    up = upper.to_numpy()
    lo = lower.to_numpy()
    el = exit_low.to_numpy()
    eh = exit_high.to_numpy()
    out = np.full_like(c, np.nan, dtype=float)
    state = np.zeros(c.shape[1], dtype=float)
    for i in range(len(c)):
        valid = np.isfinite(c[i]) & np.isfinite(up[i]) & np.isfinite(lo[i])
        long_out = valid & (state > 0) & np.isfinite(el[i]) & (c[i] < el[i])
        short_out = valid & (state < 0) & np.isfinite(eh[i]) & (c[i] > eh[i])
        state = np.where(long_out | short_out, 0.0, state)
        long_in = valid & (c[i] > up[i]) & eff_ok[i]
        short_in = valid & (c[i] < lo[i]) & eff_ok[i]
        state = np.where(long_in, 1.0, state)
        state = np.where(short_in, -1.0, state)
        state = np.where(~np.isfinite(c[i]), 0.0, state)
        out[i] = np.where(valid, state, np.nan)
    return pd.DataFrame(out, index=close.index, columns=close.columns)


def term_structure_carry(roll_yield):
    return roll_yield.copy()


def xs_momentum_rank_20(close, raw, n=20):
    momentum = close.diff(n) / raw.where(raw > 0)
    rank = momentum.rank(axis=1)
    count = momentum.count(axis=1)
    return (rank - 1).div((count - 1).where(count >= 2), axis=0) * 2 - 1


def oi_price_resonance(close, oi, n=20):
    return change(oi, n) * np.sign(close.diff(n))


def inventory_change_20d(inventory, n=20):
    return -change(inventory, n)


def factors(m: Market, scale: float = 1.0) -> dict[str, pd.DataFrame]:
    """Perturb each formula's lookbacks together. Raw carry has no free window."""

    def window(n):
        return max(2, round(n * scale))

    c = m.close
    return {
        "tsmom_20_60": tsmom_20_60(c, window(20), window(60)),
        "donchian_breakout_40": donchian_breakout_40(c, m.high, m.low, window(40)),
        "term_structure_carry": term_structure_carry(m.carry),
        "xs_momentum_rank_20": xs_momentum_rank_20(c, m.notional / m.multiplier, window(20)),
        "oi_price_resonance": oi_price_resonance(c, m.oi, window(20)),
        "inventory_change_20d": inventory_change_20d(m.inventory, window(20)),
    }


def standardize(x, window=252):
    """Zero-preserving trailing robust scaling (no pooled fit, preserves sign)."""
    x = x.replace([np.inf, -np.inf], np.nan)
    mad0 = x.abs().rolling(window, min_periods=20).median()
    rms = np.sqrt((x * x).rolling(window, min_periods=20).mean())
    scale = (1.4826 * mad0).where(mad0 > 1e-12, rms)
    clipped = x.clip(-3 * scale, 3 * scale)
    scale2 = np.sqrt((clipped * clipped).rolling(window, min_periods=20).mean())
    z = clipped / scale2.where(scale2 > 1e-12)
    return z.where(x != 0, 0.0).clip(-2, 2)


def symmetric(x: np.ndarray) -> np.ndarray:
    """Löwdin orthogonalization of columns, dropping numerically null modes."""
    eig, vec = np.linalg.eigh(x.T @ x / len(x))
    keep = eig > max(1.0, eig.max()) * 1e-10
    basis = vec[:, keep]
    return x @ (basis / np.sqrt(eig[keep])) @ basis.T


def combine(raw: dict[str, pd.DataFrame], *, standardized=False):
    """Whiten each date independently. Missing inputs receive no allocation."""
    x = np.stack(
        [(raw[k] if standardized else standardize(raw[k])).to_numpy() for k in WEIGHTS], axis=-1
    )
    out = np.zeros(x.shape[:2])
    for i, day in enumerate(x):
        valid = np.isfinite(day)
        active = valid.any(axis=1)
        if active.any():
            values = symmetric(np.where(valid[active], day[active], 0.0))
            out[i, active] = np.tanh((values * valid[active]) @ np.array(list(WEIGHTS.values())))
    sample = raw["tsmom_20_60"]
    return pd.DataFrame(out, index=sample.index, columns=sample.columns)
