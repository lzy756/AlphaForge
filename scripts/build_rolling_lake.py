"""Build a separate point-in-time research lake using the frozen Phase 2 history."""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import PROCESSED_DATA_DIR as BASE, RAW_DATA_DIR as RAW
from alphaforge.data.alt_loader import compute_term_structure_from_chain
from alphaforge.data.macro_loader import MacroAnchorLoader
from alphaforge.data.rollover import build_dual_track_for_symbol
from alphaforge.data.schemas import write_parquet_atomic

STAGE = RAW / "rolling"
DEST = BASE / "rolling"
KEY = ["trade_date", "symbol"]
TRACKS = ("dominant_map", "real_returns", "signal_bars", "alt/term_structure")
BOUNDARY = pd.Timestamp("2024-01-01")


def calendar():
    old = pd.read_parquet(BASE / "dominant_map.parquet", columns=["trade_date"])
    extension = pd.read_parquet(STAGE / "daily/rb.parquet", columns=["trade_date"])
    return pd.concat([old.trade_date, extension.trade_date]).drop_duplicates().sort_values(
        ignore_index=True
    )


def build_one(job):
    symbol, original, dates = job
    folder = STAGE if original else STAGE / "expansion"
    chain = pd.read_parquet(folder / "daily" / f"{symbol}.parquet")
    meta = pd.read_parquet(folder / "contract_meta.parquet", filters=[("symbol", "==", symbol)])
    if original:
        old = pd.read_parquet(RAW / "daily" / f"{symbol}.parquet")
        old_meta = pd.read_parquet(RAW / "contract_meta.parquet", filters=[("symbol", "==", symbol)])
        chain = pd.concat([old, chain[chain.trade_date >= BOUNDARY]], ignore_index=True)
        meta = pd.concat([old_meta, meta]).drop_duplicates("contract_key", keep="first")
    elif (STAGE / "exchange" / f"{symbol}.parquet").exists():
        # The exchange cache fills gaps in expired-contract coverage. The
        # settlement archive starts in 2016. Do not backfill unsupported fees.
        official = pd.read_parquet(STAGE / "exchange" / f"{symbol}.parquet")
        official = official[official.trade_date.between("2016-01-04", "2023-12-31")]
        chain = pd.concat([official, chain[chain.trade_date >= BOUNDARY]], ignore_index=True)
    if meta.instrument_id.str.endswith("F").any():
        raise ValueError(f"Unexpected monthly-average metadata for {symbol}")
    chain = chain.loc[
        (chain.volume > 0) & (chain.open_interest >= 0) & (chain.low > 0)
        & chain.open.between(chain.low, chain.high) & chain.close.between(chain.low, chain.high)
    ].sort_values(["trade_date", "contract_key"], ignore_index=True)
    if (chain.empty or chain.instrument_id.str.endswith("F").any() or not chain.symbol.eq(symbol).all()
            or chain.duplicated(["trade_date", "contract_key"]).any()
            or not chain.trade_date.isin(dates).all() or chain.trade_date.max() != dates.iloc[-1]):
        raise ValueError(f"Invalid or stale daily chain for {symbol}")
    tracks = build_dual_track_for_symbol(
        chain, symbol, contract_meta=meta, trading_calendar=dates
    )
    tracks["alt/term_structure"] = compute_term_structure_from_chain(
        chain, tracks["dominant_map"], meta
    )
    for name, frame in tracks.items():
        if original:
            frame = frame[frame.trade_date >= BOUNDARY]
        write_parquet_atomic(frame, STAGE / "built" / symbol / f"{name}.parquet")
    return symbol, str(chain.trade_date.min().date()), len(chain)


def assemble(symbols, name):
    old = pd.read_parquet(BASE / f"{name}.parquet")
    parts = [pd.read_parquet(STAGE / "built" / sym / f"{name}.parquet") for sym in symbols]
    frame = pd.concat([old, *parts], ignore_index=True).sort_values(KEY, ignore_index=True)
    if frame.duplicated(KEY).any():
        raise ValueError(f"Overlapping Phase 2 history in {name}")
    return frame


def fee_pair(fee):
    kind = str(fee.kind).lower()
    if "zero" in kind:
        return 0.0, 0.0
    if "cny" in kind:
        return float(fee.value), 0.0
    if "tenthousand" in kind or "ten_thousand" in kind:
        return 0.0, float(fee.value) / 10000
    raise ValueError(f"Unknown fee kind {kind}")


def price_contracts(ret, dates, baseline, archive):
    """Resolve both legs using the settlement schedule dated to each session."""
    old = pd.read_parquet(BASE / "trading_costs.parquet")
    active = ret.return_status.isin(["ok", "roll_ok", "warmup"])
    extra = ret[active & ((ret.trade_date >= BOUNDARY) | ~ret.symbol.isin(baseline))]
    last = dates.shift(-1).sub(dates).dt.days.ge(4)
    holidays = set(dates[last | last.shift(-1, fill_value=False)])
    existing_holidays = set(old.trade_date[old.pre_holiday])
    rows, missing = [], []
    for day, group in extra.groupby("trade_date"):
        states = {s.symbol: s for s in archive.all_on(day.date())}
        for row in group.itertuples():
            entry = states.get(row.dominant_contract)
            exit_leg = states.get(row.prev_contract) if row.is_roll_day else entry
            if entry is None or exit_leg is None:
                missing.append((day, row.symbol, row.dominant_contract, row.prev_contract))
                continue
            op, op_rate = fee_pair(entry.open_fee)
            cl, cl_rate = fee_pair(exit_leg.close_yesterday_fee)
            margin = max(entry.buy_margin_ratio, entry.sell_margin_ratio)
            holiday = day in (existing_holidays if day < BOUNDARY else holidays)
            estimated = day.date() > archive.generated_at.date()
            source = "future-meta-last-known" if estimated else "future-meta"
            rows.append((day, row.symbol, op, cl, op_rate, cl_rate, margin, source, source,
                         holiday, estimated, estimated))
    pd.DataFrame(missing, columns=KEY + ["contract", "previous"]).to_csv(
        STAGE / "missing_fees.csv", index=False
    )
    if missing:
        raise ValueError(f"{len(missing)} unmatched contract-days. See {STAGE / 'missing_fees.csv'}")
    columns = KEY + ["open_fixed", "close_fixed", "open_rate", "close_rate", "margin_rate",
                     "fee_source_open", "fee_source_close", "pre_holiday", "margin_estimated",
                     "fee_estimated"]
    out = pd.concat([old, pd.DataFrame(rows, columns=columns)], ignore_index=True)
    if len(out) != active.sum() or out.duplicated(KEY).any():
        raise ValueError("Incomplete cost coverage")
    return out.sort_values(KEY, ignore_index=True)


def sync_macro(dates):
    loader = MacroAnchorLoader(DEST)
    loader.alt_dir.mkdir(parents=True, exist_ok=True)
    if not loader.macro_anchors_path.exists():
        shutil.copyfile(BASE / "alt/macro_anchors.parquet", loader.macro_anchors_path)
    extension = dates[dates >= BOUNDARY]
    frame = loader.sync(BOUNDARY, dates.iloc[-1], trade_dates=extension)
    if loader.errors or not dates.isin(frame.trade_date).all():
        raise RuntimeError(f"Incomplete macro update: {loader.errors}")


def main():
    from alphaforge.config import get_baseline_symbols, get_research_symbols

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=5)
    parser.add_argument("--macro", action="store_true", help="Update financial indicators")
    parser.add_argument("--exchange-backfill", action="store_true",
                        help="Normalize the local exchange cache for the new symbols")
    parser.add_argument("--reuse-tracks", action="store_true", help="Re-price existing staging files")
    parser.add_argument("--allow-provisional", action="store_true",
                        help="Allow up to two sessions beyond fee archive, flagged as estimates")
    args = parser.parse_args()
    import future_meta

    archive_path = STAGE / "latest.fmeta.zst"
    archive = future_meta.FutureMeta.from_encoded_file(str(archive_path))
    dates = calendar()
    stale = dates[dates.dt.date > archive.generated_at.date()]
    if len(stale) > (2 if args.allow_provisional else 0):
        raise ValueError(f"Need newer fee archive. Current snapshot {archive.generated_at}")
    baseline = set(get_baseline_symbols())
    symbols = get_research_symbols(as_of_date=dates.iloc[-1].date().isoformat())
    if args.exchange_backfill:
        if args.reuse_tracks:
            parser.error("Backfill requires rebuilding tracks")
        from normalize_exchange_history import daily
        daily(symbols=set(symbols) - baseline, output=STAGE / "exchange")
    if args.macro:
        sync_macro(dates)
    if not args.reuse_tracks:
        with ProcessPoolExecutor(max_workers=args.workers) as pool:
            for result in pool.map(build_one, [(s, s in baseline, dates) for s in symbols]):
                print(*result, flush=True)
    tables = {name: assemble(symbols, name) for name in TRACKS}
    ret = tables["real_returns"]
    if set(ret[ret.trade_date.eq(dates.iloc[-1])].symbol) != set(symbols):
        raise ValueError("Missing latest session in tracks")
    tables["trading_costs"] = price_contracts(ret, dates, baseline, archive)
    tables["gap_execution"] = pd.read_parquet(BASE / "gap_execution.parquet")
    for name, frame in tables.items():
        write_parquet_atomic(frame, DEST / f"{name}.parquet")
    summary = dict(end=str(dates.iloc[-1].date()), days=len(dates), symbols=len(symbols),
                   rows=len(ret), fee_snapshot=str(archive.generated_at),
                   fee_sha256=hashlib.sha256(archive_path.read_bytes()).hexdigest(),
                   provisional_sessions=[str(d.date()) for d in stale])
    (DEST / "coverage.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(summary)


if __name__ == "__main__":
    main()
