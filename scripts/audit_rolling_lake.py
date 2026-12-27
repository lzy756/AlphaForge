"""Check the published rolling lake offline and report gaps by source and date."""
from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import (  # noqa: E402
    PROCESSED_DATA_DIR,
    REPORTS_DIR,
    get_baseline_symbols,
    get_research_symbols,
    load_universe,
)
from alphaforge.data.macro_context import load_phase3_context  # noqa: E402
from alphaforge.evaluator.market import load_market  # noqa: E402

TABLES = (
    "signal_bars", "real_returns", "dominant_map", "trading_costs", "alt/term_structure",
    "alt/macro_anchors", "alt/warehouse_receipts", "alt/broker_positions", "alt/spot_basis",
)
OPTIONAL_TABLES = ("alt/project_basis",)


def audit(root=PROCESSED_DATA_DIR / "rolling"):
    specs = load_universe()
    frozen = load_market()
    if set(frozen.close.columns) != set(get_baseline_symbols(specs)):
        raise ValueError("Phase 2 universe differs from the frozen baseline")
    coverage = {}
    dates = None
    table_names = list(TABLES) + [
        name for name in OPTIONAL_TABLES if (root / f"{name}.parquet").is_file()
    ]
    for name in table_names:
        frame = pd.read_parquet(root / f"{name}.parquet")
        keys = ["trade_date"] + (["symbol"] if "symbol" in frame else [])
        if frame.empty or frame.duplicated(keys).any() or frame[keys].isna().any().any():
            raise ValueError(f"Invalid keys in {name}")
        if dates is None:
            dates = pd.DatetimeIndex(sorted(frame.trade_date.unique()))
            end = dates[-1]
            expected = set(get_research_symbols(specs, as_of_date=end.date().isoformat()))
        if not frame.trade_date.isin(dates).all():
            raise ValueError(f"Dates outside the market calendar in {name}")
        if "symbol" in frame:
            listed = pd.to_datetime(frame.symbol.map({s: v.listing_date for s, v in specs.items()}))
            if listed.isna().any() or (frame.trade_date < listed).any():
                raise ValueError(f"Unknown or pre-listing observations in {name}")
        latest = frame[frame.trade_date == end]
        info = dict(rows=len(frame), last=str(frame.trade_date.max().date()),
                    sessions=frame.trade_date.nunique(), latest_rows=len(latest))
        if "symbol" in frame:
            info["symbols"] = frame.symbol.nunique()
            info["absent_on_last_day"] = sorted(expected - set(latest.symbol))
            spans = frame.groupby("symbol").trade_date.agg(["min", "max", "size"])
            info["by_symbol"] = {
                symbol: dict(first=str(first.date()), last=str(last.date()), sessions=int(count))
                for symbol, first, last, count in spans.itertuples()
            }
        if name in ("signal_bars", "real_returns", "dominant_map"):
            if set(latest.symbol) != expected or frame.trade_date.nunique() != len(dates):
                raise ValueError(f"Incomplete latest session or calendar in {name}")
            if frame.dominant_contract.str.endswith("F").any():
                raise ValueError(f"Monthly-average contract in {name}")
        if name == "trading_costs":
            projected = frame[frame.fee_source_open == "future-meta-last-known"]
            info["provisional_sessions"] = sorted(set(projected.trade_date.dt.strftime("%Y-%m-%d")))
            info["provisional_rows"] = len(projected)
        if name == "real_returns":
            recent = frame[frame.trade_date >= "2024-01-01"]
            info["since_2024"] = recent.return_status.value_counts().to_dict()
            extended = dates[dates >= "2024-01-01"]
            for symbol in expected:
                listed = pd.Timestamp(specs[symbol].listing_date)
                observed = recent.loc[recent.symbol.eq(symbol), "trade_date"]
                missing = extended[extended >= listed].difference(observed)
                if len(missing):
                    raise ValueError(f"{symbol} missing {len(missing)} sessions from {missing[0]}")
            valid = recent.return_status.isin(["ok", "roll_ok"])
            if (~valid & ~recent.return_status.eq("warmup")).any() or (
                recent.loc[valid, "gross_ret"].isna().any()
            ):
                raise ValueError("Missing or invalid return in the extended period")
            info["warmup_since_2024"] = int((~valid).sum())
            info["valid_returns_since_2024"] = int(valid.sum())
        if name == "alt/macro_anchors":
            if (frame.dxy_source_date >= frame.trade_date).any():
                raise ValueError("DXY timestamp violation")
            core = ["cn_10y_yield", "cn_1y_yield", "dxy_lag1", "usdcny", "hs300_close", "zz500_close"]
            if frame[core].isna().any().any() or len(frame) != len(dates):
                raise ValueError("Missing macro observations")
        coverage[name] = info

    for clock in ("15:15", "15:30", "17:59", "18:00"):
        cutoff = f"{end.date()} {clock}"
        ctx = load_phase3_context(root, as_of_date=cutoff)
        if ctx.market.close.index[-1] != end:
            raise ValueError(f"Missing close at {cutoff}")
        if clock < "15:30" and ctx.market.carry.iloc[-1].notna().any():
            raise ValueError(f"Premature carry at {cutoff}")
        delayed = (
            ctx.market.inventory,
            ctx.spot_basis_rate,
            ctx.project_basis_rate,
            ctx.macro_anchors,
        )
        if clock < "18:00" and any(t.iloc[-1].notna().any() for t in delayed):
            raise ValueError(f"Premature alternative data at {cutoff}")
    if ctx.market.inventory.iloc[-1].count() == 0 or ctx.market.carry.iloc[-1].count() == 0:
        raise ValueError("Latest inventory or carry is absent")
    return dict(
        last_session=str(end.date()), sessions=len(dates), research_symbols=len(expected),
        baseline_symbols=len(frozen.close.columns), baseline_end=str(frozen.close.index[-1].date()),
        quarters=len(ctx.quarterly_macro), last_quarter=ctx.quarterly_macro[-1]["quarter"],
        tables=coverage,
    )


if __name__ == "__main__":
    result = audit()
    path = REPORTS_DIR / "rolling_audit.json"
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(path)
    for key, info in result["tables"].items():
        print(key, info["last"], info["latest_rows"], "rows on last session")
