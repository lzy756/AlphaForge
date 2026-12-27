"""Audit and assemble only historical research data staged by Neon and Tq."""

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import (
    RAW_DATA_DIR as RAW,
    PROCESSED_DATA_DIR as PROCESSED,
    REPORTS_DIR,
    load_universe,
)
from alphaforge.data.schemas import (
    RAW_DAILY_SCHEMA,
    CONTRACT_META_SCHEMA,
    SPOT_BASIS_SCHEMA,
    BROKER_POSITIONS_SCHEMA,
    WAREHOUSE_RECEIPTS_SCHEMA,
    write_parquet_atomic,
)
from alphaforge.data.rollover import build_dual_track_for_symbol
from alphaforge.data.historical_ticks import resolve_tick_size
from alphaforge.data.alt_loader import compute_term_structure_from_chain

COSTS = RAW / "neon_costs"
GFEX = RAW / "neon_gfex"
VENDOR = RAW / "tq_research"
SPECS = {s: spec for s, spec in load_universe().items() if spec.baseline_pool}
KEY = ["trade_date", "contract_key"]
DATES = ["2015-01-01", "2023-12-31"]
STAGE = RAW / "research_build"
DCE_COSTS = RAW / "dce_supplement" / "dce_contract_costs_2016_2023.parquet"


def ambiguous_sina_dates(bars, contracts, sessions):
    """Flag a previous delivery year's tail, without relabelling its prices.

    Only applies when the preceding contract's last parameter day and the
    labelled contract's first day are adjacent in the trading calendar.
    Missing fees alone are never a reason to remove a bar.
    """
    calendar_index = pd.DatetimeIndex(sessions)
    next_day = pd.Series(calendar_index[1:], index=calendar_index[:-1])
    spans = contracts.groupby("contract_id").trade_date.agg(["min", "max"])
    labelled = bars.instrument_id.str.split(".").str[-1]
    previous = (
        bars.symbol + ((bars.delivery_year - 1) * 100 + bars.delivery_month).astype(str).str[-4:]
    )
    end = previous.map(spans["max"])
    return (
        bars.symbol.isin(["i", "jd"])
        & bars.trade_date.between("2018-04-01", "2019-04-30")
        & bars.trade_date.dt.year.eq(bars.delivery_year - 1)
        & bars.trade_date.dt.month.eq(bars.delivery_month)
        & bars.trade_date.between(previous.map(spans["min"]), end)
        & end.map(next_day).eq(labelled.map(spans["min"]))
    )


def calendar():
    dates = pd.read_csv(
        COSTS / "trading_calendar_2015_2023.csv", parse_dates=["trade_date"]
    ).trade_date
    if not dates.is_unique or not dates.is_monotonic_increasing or not dates.between(*DATES).all():
        raise ValueError("invalid calendar")
    return dates


def quotes(symbol):
    spec = SPECS[symbol]
    sources = ["exchange_history", "neon", "tq_research"]
    if spec.exchange in ("DCE", "GFEX"):
        sources = ["tq_research", "neon"]
    if spec.exchange == "DCE":
        sources.append("intraday_archive2")
    pieces = []
    for source in sources:
        path = RAW / source / "daily" / f"{symbol}.parquet"
        if not path.is_file():
            continue
        df = pd.read_parquet(path)
        if (
            not df.trade_date.between(*DATES).all()
            or not df.symbol.eq(symbol).all()
            or df.duplicated(KEY).any()
        ):
            raise ValueError(path)
        valid = (
            (df.volume > 0)
            & (df.open_interest >= 0)
            & (df.low > 0)
            & df.open.between(df.low, df.high)
            & df.close.between(df.low, df.high)
        )
        part = df.loc[valid].copy()
        part["origin"] = source
        if source == "neon" and symbol in {"i", "jd"} and DCE_COSTS.is_file():
            contracts = pd.read_parquet(
                DCE_COSTS, columns=["trade_date", "contract_id"], filters=[("symbol", "=", symbol)]
            )
            contracts.trade_date = pd.to_datetime(contracts.trade_date)
            ambiguous = ambiguous_sina_dates(part, contracts, calendar())
            write_parquet_atomic(part.loc[ambiguous], STAGE / symbol / "ambiguous_dates.parquet")
            part = part.loc[~ambiguous]
        if source == "intraday_archive2":
            # Supplement only the early incomplete chain and the documented outage.
            # Keep all existing daily quotes first, even where the 5m close differs.
            early = part.trade_date.le("2019-04-23")
            prior = pd.concat(pieces, ignore_index=True).drop_duplicates(KEY)
            existing = pd.MultiIndex.from_frame(prior[KEY])
            overlap = pd.MultiIndex.from_frame(part[KEY]).isin(existing)
            comparison = part.loc[overlap].merge(prior, on=KEY, suffixes=("_5m", "_daily"))
            write_parquet_atomic(comparison, STAGE / symbol / "intraday_comparison.parquet")
            part = part.loc[early & ~overlap]
        pieces.append(part)
    if not pieces:
        raise ValueError(f"Missing {symbol}")
    all_rows = pd.concat(pieces, ignore_index=True)
    first = all_rows.drop_duplicates(KEY).sort_values(KEY)
    matches = all_rows.merge(first[KEY + ["close", "origin"]], on=KEY, suffixes=("", "_used"))
    conflicts = matches.loc[~np.isclose(matches.close, matches.close_used, atol=1e-7, rtol=0)]
    write_parquet_atomic(conflicts, STAGE / symbol / "close_conflicts.parquet")
    write_parquet_atomic(first[KEY + ["origin"]], STAGE / symbol / "origins.parquet")
    result = first.drop(columns="origin").reset_index(drop=True)
    write_parquet_atomic(result, RAW / "daily" / f"{symbol}.parquet", RAW_DAILY_SCHEMA)
    return result, len(conflicts)


def contract_meta(df, symbol):
    spec = SPECS[symbol]
    key = ["contract_key", "symbol", "instrument_id", "delivery_year", "delivery_month"]
    meta = df[key].drop_duplicates().copy()
    tq = pd.read_parquet(VENDOR / "contract_meta.parquet")
    tq = tq[tq.symbol.eq(symbol)].set_index("contract_key")
    meta["exchange"] = spec.exchange
    meta["delivery_month_start"] = pd.to_datetime(
        dict(year=meta.delivery_year, month=meta.delivery_month, day=1)
    )
    meta = meta.join(
        tq[["last_trade_date", "multiplier", "tick_size"]], on="contract_key", validate="one_to_one"
    )
    meta["multiplier"] = meta.multiplier.fillna(spec.multiplier)
    meta["tick_size"] = meta.tick_size.fillna(spec.tick_size)
    meta["exit_cutoff_date"] = meta[["delivery_month_start", "last_trade_date"]].min(axis=1)
    meta["expired"] = meta.delivery_month_start.lt(pd.Timestamp.today())
    meta["updated_at"] = pd.Timestamp.now(tz="Asia/Shanghai").tz_localize(None)
    write_parquet_atomic(meta, STAGE / symbol / "meta.parquet", CONTRACT_META_SCHEMA)
    return meta


def build(symbol):
    df, conflicts = quotes(symbol)
    meta = contract_meta(df, symbol)
    dates = calendar()
    if not df.trade_date.isin(dates).all():
        raise ValueError(f"{symbol} unexpected trade date")
    result = build_dual_track_for_symbol(df, symbol, contract_meta=meta, trading_calendar=dates)
    result["term"] = compute_term_structure_from_chain(df, result["dominant_map"], meta)
    result["term"]["source"] = "research_contract_chain"
    for key, value in result.items():
        write_parquet_atomic(value, STAGE / symbol / f"{key}.parquet")
    ret = result["real_returns"]
    return dict(
        symbol=symbol,
        exchange=SPECS[symbol].exchange,
        contracts=len(meta),
        start=df.trade_date.min().date(),
        end=df.trade_date.max().date(),
        rows=len(df),
        dates=df.trade_date.nunique(),
        valid_returns=ret.return_status.isin(["ok", "roll_ok"]).sum(),
        roll_days=ret.is_roll_day.sum(),
        term_rows=len(result["term"]),
        close_conflicts=conflicts,
        known_expiry=meta.last_trade_date.notna().sum(),
    )


def consolidate(symbols):
    for name, path in {
        "meta": RAW / "contract_meta.parquet",
        "dominant_map": PROCESSED / "dominant_map.parquet",
        "real_returns": PROCESSED / "real_returns.parquet",
        "signal_bars": PROCESSED / "signal_bars.parquet",
        "term": PROCESSED / "alt/term_structure.parquet",
    }.items():
        frame = pd.concat(
            [pd.read_parquet(STAGE / s / f"{name}.parquet") for s in symbols], ignore_index=True
        )
        keys = ["contract_key"] if name == "meta" else ["trade_date", "symbol"]
        if frame.duplicated(keys).any():
            raise ValueError(name)
        write_parquet_atomic(frame.sort_values(keys).reset_index(drop=True), path)
        print(name, len(frame))


def receipts():
    paths = [RAW / folder / "warehouse_receipts.parquet" for folder in ["exchange_history", "neon"]]
    paths.append(GFEX / "gfex_warehouse_receipts_2022_2023.parquet")
    paths.append(RAW / "czce_supplement" / "czce_warehouse_receipts_20150105_20151111.parquet")
    df = pd.concat([pd.read_parquet(p) for p in paths if p.exists()], ignore_index=True)
    if not df.trade_date.between(*DATES).all() or (df.warehouse_receipt < 0).any():
        raise ValueError("invalid warehouse data")
    df = df.dropna(subset=["warehouse_receipt", "available_at"]).drop_duplicates(
        ["trade_date", "symbol"]
    )
    df = df.sort_values(["symbol", "trade_date"]).reset_index(drop=True)
    df["receipt_chg"] = df.groupby("symbol").warehouse_receipt.diff()
    write_parquet_atomic(
        df, PROCESSED / "alt/warehouse_receipts.parquet", WAREHOUSE_RECEIPTS_SCHEMA
    )
    print("warehouse", len(df), df.symbol.nunique())


COST_KEYS = ["trade_date", "symbol", "contract_id"]
COST_FIELDS = ["open_fixed_cny", "close_fixed_cny", "open_rate", "close_rate", "margin_rate"]


def combine_cost_sources(sources):
    """Require matching terms on overlapping keys. Keep the first source's provenance."""
    frames = []
    for name, allowed, frame in sources:
        frame = frame.copy()
        frame["trade_date"] = pd.to_datetime(frame.trade_date)
        if not frame.trade_date.between(*DATES).all():
            raise ValueError(f"{name}: out-of-window settlement parameters")
        if (
            not frame.exchange.isin(allowed).all()
            or not frame.symbol.map({s: spec.exchange for s, spec in SPECS.items()})
            .eq(frame.exchange)
            .all()
        ):
            raise ValueError(f"{name}: unexpected exchange or instrument")
        if frame[COST_KEYS].isna().any().any() or frame.duplicated(COST_KEYS).any():
            raise ValueError(f"{name}: incomplete or duplicate exchange fee key")
        usable = frame.fee_mode.isin(["fixed", "rate", "mixed"])
        frame = frame.loc[usable, COST_KEYS + COST_FIELDS].dropna().copy()
        if not np.isfinite(frame[COST_FIELDS]).all().all() or (frame[COST_FIELDS] < 0).any().any():
            raise ValueError(f"{name}: invalid costs")
        frame["fee_source"] = name
        frames.append(frame)
    params = pd.concat(frames, ignore_index=True)
    shared = params[params.duplicated(COST_KEYS, keep=False)]
    if not shared.empty and (shared.groupby(COST_KEYS)[COST_FIELDS].nunique() > 1).any().any():
        raise ValueError("inconsistent overlapping settlement parameters")
    return (
        params.drop_duplicates(COST_KEYS)
        .set_index(COST_KEYS)
        .rename(columns={"open_fixed_cny": "open_fixed", "close_fixed_cny": "close_fixed"})
    )


def spot_basis():
    """Import only dated, verified reports. Missing publication days stay absent."""
    folder = RAW / "basis_supplement"
    path = folder / "spot_basis.parquet"
    if not path.is_file():
        return
    basis = pd.read_parquet(path)
    manifest = pd.read_json(folder / "evidence" / "manifest.jsonl", lines=True, convert_dates=False)
    manifest = manifest.loc[manifest.status == "ok"].drop_duplicates("trade_date", keep="last")
    manifest["trade_date"] = pd.to_datetime(manifest.trade_date)
    published = pd.to_datetime(manifest.page_publish_time, errors="coerce")
    manifest = manifest.loc[
        published.dt.normalize().eq(manifest.trade_date)
        & published.le(manifest.trade_date + pd.Timedelta(hours=18))
        & pd.to_datetime(manifest.page_date, errors="coerce").eq(manifest.trade_date)
        & manifest.unit_mismatches.fillna(0).eq(0)
    ]
    if (
        basis.empty
        or basis.duplicated(["symbol", "trade_date"]).any()
        or not basis.symbol.isin([s for s, spec in SPECS.items() if spec.research_pool]).all()
        or not basis.trade_date.between(*DATES).all()
        or not basis.trade_date.isin(calendar()).all()
        or not basis.trade_date.isin(manifest.trade_date).all()
        or not basis.available_at.eq(basis.trade_date + pd.Timedelta(hours=18)).all()
        or not basis.source.eq("100ppi_sf_day").all()
        or not basis.spot_price.gt(0).all()
        or not np.isfinite(basis.spot_price).all()
    ):
        raise ValueError("invalid spot basis dates, source or keys")
    for leg in ("near", "dom"):
        # The vendor occasionally prints zero quotes or truncated contract
        # identifiers. Retain the spot observation and only the verifiable legs.
        contract = basis[f"{leg}_contract"]
        digits = contract.str.extract(r"(\d+)$", expand=False)
        expected = basis.symbol.map(
            {s: 3 if spec.exchange == "CZCE" else 4 for s, spec in SPECS.items()}
        )
        valid = (
            contract.eq(basis.symbol + digits)
            & digits.str.len().eq(expected)
            & pd.to_numeric(digits.str[-2:], errors="coerce").between(1, 12)
            & basis[f"{leg}_price"].gt(0)
            & np.isfinite(basis[f"{leg}_price"])
        ).fillna(False)
        fields = [f"{leg}_{suffix}" for suffix in ("contract", "price", "basis", "basis_rate")]
        basis.loc[~valid, fields] = np.nan
        price = basis[f"{leg}_price"]
        if not np.allclose(
            price - basis.spot_price, basis[f"{leg}_basis"], equal_nan=True
        ) or not np.allclose(
            price / basis.spot_price - 1, basis[f"{leg}_basis_rate"], equal_nan=True
        ):
            raise ValueError(f"inconsistent {leg} basis")
    write_supplement(basis, "spot_basis", SPOT_BASIS_SCHEMA)


def write_supplement(frame, name, schema):
    output = PROCESSED / "alt" / f"{name}.parquet"
    keys = ["trade_date", "symbol"]
    if output.is_file():
        existing = pd.read_parquet(output)
        if (
            not pd.MultiIndex.from_frame(existing[keys])
            .isin(pd.MultiIndex.from_frame(frame[keys]))
            .all()
        ):
            raise ValueError(f"{name} supplement would drop existing records")
    write_parquet_atomic(frame, output, schema)
    print(name, len(frame), frame.symbol.nunique(), frame.trade_date.nunique())


def broker_positions():
    """Keep only complete CZCE variety rankings matching published totals."""
    folder = RAW / "seat_supplement"
    if not (folder / "broker_positions.parquet").is_file():
        return
    frame = pd.read_parquet(folder / "broker_positions.parquet")
    audit = pd.read_parquet(folder / "czce_rank_audit.parquet")
    keys = ["trade_date", "symbol", "source", "aggregation_scope"]
    verified = audit.loc[
        audit.official_total_present.eq(True)
        & audit.total_match.eq(True)
        & audit.n_rank_rows.eq(20)
        & audit.n_long_valid.eq(20)
        & audit.n_short_valid.eq(20)
        & audit.aggregation_scope.eq("variety_total"),
        keys,
    ]
    data = frame.merge(verified, on=keys, validate="one_to_one")
    if (
        data.empty
        or data.duplicated(["trade_date", "symbol"]).any()
        or not data.symbol.isin(
            [s for s, spec in SPECS.items() if spec.research_pool and spec.exchange == "CZCE"]
        ).all()
        or not data.trade_date.between(*DATES).all()
        or not data.trade_date.isin(calendar()).all()
        or not data.available_at.eq(data.trade_date + pd.Timedelta(hours=18)).all()
        or not data.broker_net_long.eq(data.long_oi_top20 - data.short_oi_top20).all()
    ):
        raise ValueError("invalid CZCE broker rankings")
    write_supplement(data, "broker_positions", BROKER_POSITIONS_SCHEMA)


# Frozen stress assumptions in CNY per lot per side, never input features.
# Max observed regular open/close through 2023, with the SR contract ceiling.
# MA's alternative 0.01% schedule costs <= 2.716 at the window's highest print.
CZCE_2015_CAPS = {
    "CF": 10.0,
    "FG": 15.0,
    "MA": 6.0,
    "OI": 6.0,
    "RM": 12.0,
    "SF": 9.0,
    "SM": 10.0,
    "SR": 4.0,
    "TA": 6.0,
}


def add_czce_estimates(params, legacy):
    """Fill only absent schedules with a verified same-day contract margin."""
    legacy = legacy.copy()
    legacy["trade_date"] = pd.to_datetime(legacy.trade_date)
    if (
        not legacy.trade_date.between("2015-01-05", "2015-09-18").all()
        or not legacy.exchange.eq("CZCE").all()
        or not legacy.symbol.isin(CZCE_2015_CAPS).all()
        or not legacy.fee_mode.eq("missing_in_legacy_clearparams").all()
        or legacy[COST_FIELDS[:-1]].notna().any().any()
    ):
        raise ValueError("unexpected legacy schedule; review before estimating fees")
    legacy["fee_mode"] = "fixed"
    legacy["open_fixed_cny"] = legacy["close_fixed_cny"] = legacy.symbol.map(CZCE_2015_CAPS)
    legacy["open_rate"] = legacy["close_rate"] = 0.0
    estimate = combine_cost_sources([("estimated_upper_2015", {"CZCE"}, legacy)])
    return pd.concat([params, estimate.loc[~estimate.index.isin(params.index)]])


def dce_stress_terms(daily):
    """2015-only research scenario, separate from observed DCE rates and margins."""
    # Per-product maxima of regular open/close fields from the frozen archive.
    fixed = {"c": 1.2, "cs": 1.5, "l": 2.0, "m": 1.5, "p": 2.5, "v": 2.0, "y": 2.5}
    rate = {"i": 0.00030, "j": 0.00072, "jm": 0.00072, "jd": 0.00030, "pp": 0.00024}
    early = daily.loc[daily.trade_date.dt.year.eq(2015)].copy()
    if not early.symbol.isin(set(fixed) | set(rate)).all():
        raise ValueError("unsupported DCE stress instrument")
    early["contract_id"] = early.instrument_id.str.split(".").str[-1]
    early["exchange"] = "DCE"
    early["fee_mode"] = np.where(early.symbol.isin(rate), "rate", "fixed")
    early["open_fixed_cny"] = early["close_fixed_cny"] = early.symbol.map(fixed).fillna(0.0)
    early["open_rate"] = early["close_rate"] = early.symbol.map(rate).fillna(0.0)
    early["margin_rate"] = np.where(early.symbol.isin(["j", "jm"]), 0.30, 0.20)
    return early[COST_KEYS + COST_FIELDS + ["exchange", "fee_mode"]]


def contract_costs():
    # Only the named, reviewed supplements are eligible. No directory scans.
    sources = [
        (
            "exchange",
            {"SHFE", "INE", "CZCE"},
            pd.read_parquet(COSTS / "all_exchanges_contract_costs_2015_2023.parquet"),
        )
    ]
    for name, exchange, path in [
        ("exchange", "GFEX", GFEX / "gfex_contract_costs_2022_2023.parquet"),
        ("exchange", "GFEX", GFEX / "gfex_costs_candidate.parquet"),
        ("future-meta", "DCE", DCE_COSTS),
        ("future-meta", "GFEX", RAW / "gfex_supplement" / "gfex_contract_costs_2022_2023.parquet"),
    ]:
        if path.is_file():
            sources.append((name, {exchange}, pd.read_parquet(path)))
    params = combine_cost_sources(sources)
    path = RAW / "czce_supplement" / "czce_contract_clearparams_20150105_20150918.parquet"
    if path.is_file():
        params = add_czce_estimates(params, pd.read_parquet(path))
    frames = [
        pd.read_parquet(
            RAW / "daily" / f"{s}.parquet",
            filters=[("trade_date", "<", pd.Timestamp("2016-01-01"))],
        )
        for s, spec in SPECS.items()
        if spec.research_pool and spec.exchange == "DCE"
    ]
    if any(not frame.empty for frame in frames):
        stress = dce_stress_terms(pd.concat(frames, ignore_index=True))
        extra = combine_cost_sources([("dce_stress_2015", {"DCE"}, stress)])
        params = pd.concat([params, extra.loc[~extra.index.isin(params.index)]])
    return params


def exit_events(ret, params):
    """Carry the last mark during short gaps, then exit the actual old contract.

    This independent execution table never contributes synthetic signal bars.
    If the old contract cannot be priced after five sessions, normal hard errors
    remain in effect for any outstanding position.
    """
    events = []
    for symbol, group in ret.groupby("symbol"):
        group = group.sort_values("trade_date").reset_index(drop=True)
        valid = group.return_status.isin(["ok", "roll_ok", "warmup"])
        starts = np.flatnonzero(~valid & valid.shift(fill_value=False))
        if not len(starts):
            continue
        raw = pd.read_parquet(RAW / "daily" / f"{symbol}.parquet").set_index(KEY)
        for start in starts:
            last = group.iloc[start - 1]
            previous = last.dominant_contract_key
            for i in range(start, min(len(group), start + 6)):
                day = group.trade_date.iloc[i]
                row = dict(
                    trade_date=day,
                    symbol=symbol,
                    old_contract_key=previous,
                    last_date=last.trade_date,
                    last_close=last.close_raw,
                    multiplier=last.multiplier,
                )
                quote = (day, previous)
                if quote not in raw.index:
                    if valid.iloc[i] or i == start + 5:
                        break
                    events.append(dict(**row, action="hold"))
                    continue
                price = raw.at[quote, "open"]
                key = (day, symbol, last.contract_id)
                if key not in params.index or not np.isfinite(price) or price <= 0:
                    break
                terms = params.loc[key]
                events.append(
                    dict(
                        **row,
                        action="exit",
                        exit_open=price,
                        tick=resolve_tick_size(symbol, day, fallback=SPECS[symbol].tick_size),
                        close_fixed=terms.close_fixed,
                        close_rate=terms.close_rate,
                        fee_source=terms.fee_source,
                    )
                )
                break
    return pd.DataFrame(events)


def costs():
    params = contract_costs()
    ret = pd.read_parquet(PROCESSED / "real_returns.parquet")
    ret["contract_id"] = ret.dominant_contract.str.split(".").str[-1]
    events = exit_events(ret, params)
    events.to_csv(REPORTS_DIR / "gap_execution.csv", index=False, encoding="utf-8-sig")
    write_parquet_atomic(events, PROCESSED / "gap_execution.parquet")
    opening = ret.join(
        params[["open_fixed", "open_rate", "margin_rate", "fee_source"]], on=COST_KEYS
    )
    opening["contract_id"] = opening.contract_id.where(
        ~opening.is_roll_day, opening.prev_contract.str.split(".").str[-1]
    )
    joined = opening.join(
        params[["close_fixed", "close_rate", "fee_source"]],
        on=COST_KEYS,
        lsuffix="_open",
        rsuffix="_close",
    )
    cols = [
        "trade_date",
        "symbol",
        "open_fixed",
        "close_fixed",
        "open_rate",
        "close_rate",
        "margin_rate",
        "fee_source_open",
        "fee_source_close",
    ]
    out = joined.loc[joined.return_status.isin(["ok", "roll_ok", "warmup"]), cols].dropna().copy()
    if (
        not out.margin_rate.between(0, 1, inclusive="right").all()
        or (out[cols[2:6]] < 0).any().any()
    ):
        raise ValueError("invalid trading costs")
    dates = calendar()
    # Two sessions before a scheduled break of at least three calendar days.
    last = dates.shift(-1).sub(dates).dt.days.ge(4)
    out["pre_holiday"] = out.trade_date.isin(dates[last | last.shift(-1, fill_value=False)])
    out["margin_estimated"] = out.fee_source_open.eq("dce_stress_2015")
    out["fee_estimated"] = (
        out[["fee_source_open", "fee_source_close"]]
        .isin(["estimated_upper_2015", "dce_stress_2015"])
        .any(axis=1)
    )
    audit = out.loc[out.fee_estimated].join(
        joined[["dominant_contract", "prev_contract", "is_roll_day"]]
    )
    audit["close_contract"] = audit.prev_contract.where(audit.is_roll_day, audit.dominant_contract)
    audit = audit.drop(columns="prev_contract")
    audit.to_csv(REPORTS_DIR / "estimated_fees.csv", index=False, encoding="utf-8-sig")
    audit.loc[audit.fee_source_open.eq("estimated_upper_2015")].to_csv(
        REPORTS_DIR / "czce_2015_fee_estimates.csv", index=False, encoding="utf-8-sig"
    )
    write_parquet_atomic(out.reset_index(drop=True), PROCESSED / "trading_costs.parquet")
    print("costs", len(out), out.symbol.nunique())


def main():
    symbols = [s for s, spec in SPECS.items() if spec.research_pool]
    if "--finish" not in sys.argv:
        write_parquet_atomic(calendar().to_frame(), RAW / "trading_calendar.parquet")
        with ProcessPoolExecutor(max_workers=5) as pool:
            rows = []
            for result in pool.map(build, symbols):
                rows.append(result)
                print(result["symbol"], result["rows"], result["valid_returns"], flush=True)
        pd.DataFrame(rows).to_csv(
            REPORTS_DIR / "research_coverage.csv", index=False, encoding="utf-8-sig"
        )
    consolidate(symbols)
    receipts()
    costs()
    broker_positions()
    spot_basis()


if __name__ == "__main__":
    main()
