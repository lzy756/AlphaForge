"""Verify active-contract alignment and report gaps without substituting prices."""

from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR, PROCESSED_DATA_DIR, REPORTS_DIR

KEYS = ["trade_date", "symbol"]
OHLC = ["open", "high", "low", "close"]


def reconcile(target, bars):
    bars = bars.sort_values(["symbol", "bar_start_at"])
    prices = bars[OHLC + ["volume", "open_interest"]]
    if (
        bars.duplicated(["symbol", "bar_start_at"]).any()
        or not bars.bar_start_at.eq(bars.bar_start_at.dt.floor("h")).all()
        or not bars.bar_end_at.eq(bars.bar_start_at + pd.Timedelta(hours=1)).all()
        or not bars.available_at.eq(bars.bar_end_at).all()
        or not bars.bar_start_at.dt.year.between(2015, 2023).all()
        or not bars.trade_date.dt.year.between(2015, 2023).all()
        or not np.isfinite(prices).all().all()
        or not bars.volume.gt(0).all()
        or not bars.open_interest.ge(0).all()
        or not bars.low.gt(0).all()
        or not all(bars[c].between(bars.low, bars.high).all() for c in ["open", "close"])
    ):
        raise ValueError("invalid hourly bars")
    matched = bars.merge(target, how="left", on=KEYS, validate="many_to_one")
    if (
        matched.dominant_contract.isna().any()
        or not matched.dominant_contract.eq(matched.instrument_id).all()
        or not matched.delivery_year.le(2023).all()
    ):
        raise ValueError("hourly contract differs from eligible dominant contract")
    daily = bars.groupby(KEYS).agg(dict(open="first", high="max", low="min", close="last"))
    check = target.merge(daily, on=KEYS, how="left", validate="one_to_one")
    check["status"] = "ok"
    for field in OHLC:
        same = np.isclose(check[field], check[field + "_raw"], rtol=0, atol=1e-7)
        check.loc[~same, "status"] = "ohlc_difference"
    check.loc[check.open.isna(), "status"] = "missing"
    check.loc[check.delivery_year.gt(2023), "status"] = "expiry_excluded"
    return check


def main():
    dom = pd.read_parquet(PROCESSED_DATA_DIR / "dominant_map.parquet")
    target = dom.loc[
        dom.status.isin(["ok", "warmup"]), KEYS + ["dominant_contract", "delivery_year"]
    ]
    raw = pd.read_parquet(
        PROCESSED_DATA_DIR / "signal_bars.parquet", columns=KEYS + [x + "_raw" for x in OHLC]
    )
    target = target.merge(raw, on=KEYS, how="left", validate="one_to_one")
    paths = [RAW_DATA_DIR / "60m" / f"{s}.parquet" for s in target.symbol.unique()]
    bars = pd.concat([pd.read_parquet(p) for p in paths if p.is_file()], ignore_index=True)
    check = reconcile(target, bars)
    exceptions = check.loc[check.status.ne("ok")]
    exceptions.to_csv(REPORTS_DIR / "intraday_exceptions.csv", index=False)
    print("bars", len(bars), "symbols", bars.symbol.nunique(), "target", len(target))
    print(check.status.value_counts().to_dict())
    print("close differences", int((check.close - check.close_raw).abs().gt(1e-7).sum()))
    print("missing", check[check.status.eq("missing")].symbol.value_counts().to_dict())


if __name__ == "__main__":
    main()
