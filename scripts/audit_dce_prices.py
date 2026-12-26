"""Cross-check DCE close conflicts against exact contract-level 5m data and spot reports."""

from pathlib import Path
import sys
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import (
    RAW_DATA_DIR as RAW,
    PROCESSED_DATA_DIR as PROCESSED,
    REPORTS_DIR,
    load_universe,
)

KEY = ["trade_date", "contract_key"]


def audit():
    dom = pd.read_parquet(PROCESSED / "dominant_map.parquet")
    active = pd.MultiIndex.from_frame(dom[["trade_date", "dominant_contract_key"]])
    spot = pd.read_parquet(PROCESSED / "alt/spot_basis.parquet")
    frames = []
    for symbol, spec in load_universe().items():
        if spec.exchange != "DCE" or not spec.research_pool:
            continue
        folder = RAW / "research_build" / symbol
        conflicts = pd.read_parquet(folder / "close_conflicts.parquet")
        if conflicts.empty:
            continue
        bars = pd.read_parquet(RAW / "intraday_archive2" / "daily" / f"{symbol}.parquet")
        current = conflicts[
            KEY + ["symbol", "instrument_id", "close", "close_used", "origin", "origin_used"]
        ].copy()
        current = current.merge(
            bars[KEY + ["close"]].rename(columns={"close": "close_5m"}),
            how="left",
            on=KEY,
            validate="one_to_one",
        )
        current["is_dominant"] = pd.MultiIndex.from_frame(current[KEY]).isin(active)
        refs = spot[spot.symbol == symbol].set_index("trade_date").reindex(current.trade_date)
        code = current.instrument_id.str.split(".").str[-1].to_numpy()
        matching = np.where(
            refs.dom_contract.fillna("").to_numpy() == code,
            refs.dom_price,
            np.where(refs.near_contract.fillna("").to_numpy() == code, refs.near_price, np.nan),
        )
        current["spot_report_quote"] = matching
        current["check_5m"] = np.select(
            [
                current.close_5m.isna(),
                current.close_5m.eq(current.close_used),
                current.close_5m.eq(current.close),
            ],
            ["unavailable", "supports_selected", "supports_alternative"],
            default="neither",
        )
        frames.append(current)
    audit = pd.concat(frames, ignore_index=True).sort_values(
        ["trade_date", "symbol", "contract_key"]
    )
    audit.to_csv(REPORTS_DIR / "dce_close_review.csv", encoding="utf-8-sig", index=False)
    print(pd.crosstab(audit.check_5m, audit.is_dominant))
    print(
        "Spot comparator only",
        audit.spot_report_quote.notna().sum(),
        "selected",
        audit.spot_report_quote.eq(audit.close_used).sum(),
        "alternative",
        audit.spot_report_quote.eq(audit.close).sum(),
    )


if __name__ == "__main__":
    audit()
