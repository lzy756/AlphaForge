"""Audit actual dates, availability and exact fee matches without imputing data."""

from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import PROCESSED_DATA_DIR as ROOT, REPORTS_DIR
from alphaforge.data.schemas import write_parquet_atomic
from alphaforge.evaluator.market import INPUTS, KEY, load_market, prepare


def audit():
    tables = {name: pd.read_parquet(ROOT / f"{name}.parquet") for name in INPUTS}
    for name, df in tables.items():
        if df.duplicated(KEY).any() or not df.trade_date.between("2015-01-01", "2023-12-31").all():
            raise ValueError(name)
        if (
            "available_at" in df
            and not df.available_at.between(
                df.trade_date, df.trade_date + pd.Timedelta(hours=18)
            ).all()
        ):
            raise ValueError(f"{name}: timestamps")
    bars = tables["signal_bars"]
    ret = tables["real_returns"]
    if not bars[KEY + ["dominant_contract_key"]].equals(ret[KEY + ["dominant_contract_key"]]):
        raise ValueError("misaligned tracks")
    df = ret[KEY + ["dominant_contract", "is_roll_day", "return_status"]].copy()
    df["signal_status"] = bars.status
    df["valid"] = df.return_status.isin(["ok", "roll_ok", "warmup"]) & df.signal_status.isin(
        ["ok", "warmup"]
    )
    for name, flag in [
        ("trading_costs", "fees"),
        ("alt/term_structure", "carry"),
        ("alt/warehouse_receipts", "stock"),
    ]:
        df[flag] = pd.MultiIndex.from_frame(df[KEY]).isin(
            pd.MultiIndex.from_frame(tables[name][KEY])
        )
    df["missing_fee"] = df.valid & ~df.fees
    costs = tables["trading_costs"]
    df["estimated_fee"] = pd.MultiIndex.from_frame(df[KEY]).isin(
        pd.MultiIndex.from_frame(costs.loc[costs.fee_estimated, KEY])
    )
    df["missing_mark"] = ~df.valid
    df["missing_roll"] = df.is_roll_day & ~df.valid
    needed = df.loc[
        df.missing_fee | df.estimated_fee,
        KEY + ["dominant_contract", "is_roll_day", "estimated_fee"],
    ].copy()
    needed["close_contract"] = needed.dominant_contract.where(
        ~needed.is_roll_day, ret.loc[needed.index, "prev_contract"]
    )
    needed.rename(columns={"dominant_contract": "open_contract"}).to_csv(
        REPORTS_DIR / "research_fee_requests.csv", index=False, encoding="utf-8-sig"
    )
    df[df.missing_fee | df.missing_mark].to_csv(
        REPORTS_DIR / "research_gaps.csv", index=False, encoding="utf-8-sig"
    )
    audit = df.groupby("symbol")[
        [
            "valid",
            "fees",
            "estimated_fee",
            "missing_fee",
            "missing_mark",
            "missing_roll",
            "stock",
            "carry",
        ]
    ].sum()
    coverage = pd.read_csv(REPORTS_DIR / "research_coverage.csv").set_index("symbol")
    audit = coverage.join(audit)
    # A data-only read test with the common cost window. No performance-based selection.
    start = pd.Timestamp("2015-09-21")
    sub = df.loc[df.trade_date >= start]
    eligible = sub.groupby("symbol")[["missing_fee", "missing_mark"]].sum().eq(0).all(axis=1)
    audit["adapter_check"] = eligible
    audit.to_csv(REPORTS_DIR / "research_audit.csv", encoding="utf-8-sig")
    print(audit.select_dtypes("number").sum().to_dict())
    # Read-only smoke test after the last missing or estimated fee. Never feed this slice
    # to the benchmark or discard price gaps to make a backtest succeed.
    if not needed.empty:
        last_gap = needed.trade_date.max()
        if (df.valid & (df.trade_date > last_gap)).any():
            tail = prepare(*(t.loc[t.trade_date > last_gap] for t in tables.values()))
            print(
                "read check only",
                tail.close.index.min(),
                tail.close.shape,
                "unpriced rows",
                int((df.missing_mark & (df.trade_date > last_gap)).sum()),
            )
    print("eligible", eligible[eligible].index.tolist())
    if not eligible.any():
        raise ValueError("no usable instrument")
    check = ROOT / "adapter_check"
    for name, frame in tables.items():
        mask = (frame.trade_date >= start) & frame.symbol.isin(eligible[eligible].index)
        write_parquet_atomic(frame.loc[mask].reset_index(drop=True), check / f"{name}.parquet")
    market = load_market(check)
    print(
        "verified adapter input:",
        market.close.shape,
        market.close.index.min(),
        market.close.index.max(),
    )


if __name__ == "__main__":
    audit()
