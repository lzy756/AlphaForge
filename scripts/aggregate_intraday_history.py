"""Build exchange-calendar daily supplements and dominant hourly bars from dated 5m trades."""

from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR as RAW, PROCESSED_DATA_DIR, REPORTS_DIR, load_universe
from alphaforge.data.schemas import RAW_DAILY_SCHEMA, RAW_60M_SCHEMA, write_parquet_atomic

STAGE = RAW / "intraday_archive2"
SPECS = load_universe()
AGG = dict(open="first", high="max", low="min", close="last", volume="sum", open_interest="last")


def trading_dates(stamps, calendar):
    """Evening belongs to next session. Saturday after midnight belongs to Monday."""
    day = stamps.dt.normalize()
    night = stamps.dt.hour.ge(20)
    daytime = stamps.dt.hour.between(8, 16)
    target = day + pd.to_timedelta(night.astype(int), unit="D")
    sessions = pd.DatetimeIndex(calendar)
    pos = sessions.searchsorted(target)
    resolved = pd.Series(sessions.take(pos.clip(max=len(sessions) - 1)), index=stamps.index)
    valid = (pos < len(sessions)) & (night | stamps.dt.hour.lt(4) | (daytime & day.eq(resolved)))
    return resolved.where(valid)


def aggregate(frame, calendar, hourly):
    stamps = frame.datetime
    if (
        stamps.duplicated().any()
        or not stamps.is_monotonic_increasing
        or not stamps.between("2015-01-01", "2023-12-31 23:59:59").all()
        or (stamps.dt.minute % 5 != 0).any()
    ):
        raise ValueError("invalid 5m timestamps")
    days = trading_dates(stamps, calendar)
    traded = frame.volume.gt(0) & days.notna()
    valid = (
        frame.low.gt(0)
        & frame.open.between(frame.low, frame.high)
        & frame.close.between(frame.low, frame.high)
        & frame.open_interest.ge(0)
        & np.isfinite(frame[list(AGG)]).all(axis=1)
    )
    bad_days = days[traded & ~valid]
    use = traded & ~days.isin(bad_days)
    if hourly:
        grouped = frame.loc[use].groupby(
            [days[use].rename("trade_date"), stamps[use].dt.floor("h").rename("bar_start_at")]
        )
    else:
        # Exclude partial session files without the exchange's closing interval.
        complete = days[stamps.dt.hour.eq(14) & stamps.dt.minute.eq(55)]
        use &= days.isin(complete)
        grouped = frame.loc[use].groupby(days[use].rename("trade_date"))
    out = grouped.agg(AGG).reset_index()
    if hourly:
        out["bar_end_at"] = out.bar_start_at + pd.Timedelta(hours=1)
        out["available_at"] = out.bar_end_at
    return out


def work(task):
    symbol, hourly = task
    ex = SPECS[symbol].exchange
    calendar = pd.read_parquet(RAW / "trading_calendar.parquet").trade_date
    if hourly:
        dom = pd.read_parquet(
            PROCESSED_DATA_DIR / "dominant_map.parquet", filters=[("symbol", "=", symbol)]
        )
        dom = dom[dom.status.isin(["ok", "warmup"])]
        keys = dom.groupby("dominant_contract_key").trade_date.agg(list).to_dict()
    prefix = f"{ex}_{symbol.upper()}_{symbol.upper()}"
    chunks = []
    for path in sorted((STAGE / "contracts").glob(prefix + "????.csv.gz")):
        month = path.name[len(prefix) :][:4]
        if not month.isdigit() or not "1501" <= month <= "2312":
            raise ValueError(path.name)
        key = f"{ex}.{symbol}.20{month}"
        if hourly and key not in keys:
            continue
        df = pd.read_csv(path, parse_dates=["datetime"], usecols=["datetime", *AGG])
        out = aggregate(df, calendar, hourly)
        if hourly:
            out = out[out.trade_date.isin(keys[key])].copy()
        else:
            out["contract_key"] = key
            out["delivery_year"] = 2000 + int(month[:2])
            out["delivery_month"] = int(month[-2:])
        if out.empty:
            continue
        out["instrument_id"] = f"{ex}.{symbol}" + (month[-3:] if ex == "CZCE" else month)
        out["symbol"] = symbol
        chunks.append(out)
    if not chunks:
        return dict(
            symbol=symbol, rows=0, dates=0, target_days=len(dom) if hourly else len(calendar)
        )
    bars = pd.concat(chunks, ignore_index=True)
    if hourly:
        bars = bars.sort_values("bar_start_at").reset_index(drop=True)
        if bars.bar_start_at.duplicated().any() or not bars.bar_end_at.gt(bars.bar_start_at).all():
            raise ValueError(symbol)
        path = RAW / "60m" / f"{symbol}.parquet"
        if path.exists():
            existing = pd.read_parquet(path)
            if not existing.bar_start_at.isin(bars.bar_start_at).all():
                raise ValueError(f"{symbol}: refusing to drop existing hourly timestamps")
        write_parquet_atomic(bars, path, RAW_60M_SCHEMA)
    else:
        if bars.duplicated(["trade_date", "contract_key"]).any():
            raise ValueError(symbol)
        write_parquet_atomic(bars, STAGE / "daily" / f"{symbol}.parquet", RAW_DAILY_SCHEMA)
    return dict(
        symbol=symbol,
        rows=len(bars),
        dates=bars.trade_date.nunique(),
        start=bars.trade_date.min().date(),
        end=bars.trade_date.max().date(),
        target_days=len(dom) if hourly else len(calendar),
    )


if __name__ == "__main__":
    hourly = "--hourly" in sys.argv
    jobs = [
        (s, hourly) for s, v in SPECS.items() if v.research_pool and (hourly or v.exchange == "DCE")
    ]
    with ProcessPoolExecutor(max_workers=4) as pool:
        results = pd.DataFrame(pool.map(work, jobs))
    results.to_csv(
        REPORTS_DIR / ("intraday_coverage.csv" if hourly else "dce_derived_daily.csv"), index=False
    )
    print(results.to_string(index=False))
    print(results.rows.sum(), results.dates.sum())
