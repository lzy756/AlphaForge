"""Phase 1 adapter. All matrices are indexed by trade date and symbol."""

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from alphaforge.config import PROCESSED_DATA_DIR, load_settings, load_universe
from alphaforge.data.historical_ticks import build_tick_size_panel

KEY = ["trade_date", "symbol"]
FEES = ["open_fixed", "close_fixed", "open_rate", "close_rate", "margin_rate"]
_DAILY_CLOSE = pd.Timedelta(hours=15, minutes=15)
_ALT_RELEASE = pd.Timedelta(hours=18)
INPUTS = {
    "signal_bars": [
        "dominant_contract_key",
        "is_roll_day",
        "status",
        "open_raw",
        "high_raw",
        "low_raw",
        "close_raw",
        "roll_diff",
        "open_interest",
    ],
    "real_returns": [
        "dominant_contract_key",
        "is_roll_day",
        "return_status",
        "gross_ret",
        "close_raw",
        "multiplier",
        "notional_per_lot",
        "turnover_est_cny",
        "days_to_exit",
    ],
    "alt/term_structure": ["roll_yield", "available_at"],
    "alt/warehouse_receipts": ["warehouse_receipt", "available_at"],
    "trading_costs": [*FEES, "pre_holiday"],
}


@dataclass(frozen=True)
class Market:
    close: pd.DataFrame
    high: pd.DataFrame
    low: pd.DataFrame
    oi: pd.DataFrame
    carry: pd.DataFrame
    inventory: pd.DataFrame
    gross: pd.DataFrame
    overnight: pd.DataFrame
    intraday: pd.DataFrame
    opening: pd.DataFrame
    notional: pd.DataFrame
    multiplier: pd.DataFrame
    turnover: pd.DataFrame
    days: pd.DataFrame
    roll: pd.DataFrame
    margin: pd.DataFrame
    holiday: pd.DataFrame
    entry: pd.DataFrame
    exit: pd.DataFrame
    sectors: dict[str, str]
    locked: pd.DataFrame
    exit_only: pd.DataFrame
    exit_value: pd.DataFrame


def bounds():
    splits = load_settings()["splits"]
    start = pd.Timestamp(splits["train"]["start"])
    end = pd.Timestamp(splits["validation"]["end"])
    if not (
        start
        <= pd.Timestamp(splits["train"]["end"])
        < pd.Timestamp(splits["validation"]["start"])
        <= end
        < min(pd.Timestamp("2024-01-01"), pd.Timestamp(splits["oos_vault"]["start"]))
    ):
        raise ValueError("样本边界错误，禁止读取 OOS")
    return start, end


def load_market(root: Path = PROCESSED_DATA_DIR, *, exclude_dce_2015=False) -> Market:
    start, end = bounds()
    missing = [name for name in INPUTS if not (root / f"{name}.parquet").is_file()]
    if missing:
        raise FileNotFoundError(f"{root} 缺少 Parquet 文件 " + ", ".join(missing))
    filters = [("trade_date", ">=", start), ("trade_date", "<=", end)]
    gaps = root / "gap_execution.parquet"
    dce = {k for k, v in load_universe().items() if v.exchange == "DCE"}

    def read(path, columns=None):
        frame = pd.read_parquet(path, engine="pyarrow", columns=columns, filters=filters)
        if exclude_dce_2015:
            frame = frame.loc[~(frame.symbol.isin(dce) & frame.trade_date.dt.year.eq(2015))]
        return frame

    return prepare(
        *(read(root / f"{name}.parquet", KEY + cols) for name, cols in INPUTS.items()),
        events=read(gaps) if gaps.is_file() else None,
    )


def trade_legs(previous, target, roll):
    """Absolute contracts traded per leg, including rolls and reversals."""
    kept = np.where(roll | (previous * target <= 0), 0.0, np.minimum(abs(previous), abs(target)))
    return abs(target) - kept, abs(previous) - kept


def prepare(bars, returns, term, receipts, fees, *, events=None, cutoff=None) -> Market:
    start, phase2_end = bounds()
    universe = load_universe()
    settings = load_settings()["backtest"]

    if cutoff is None:
        end = phase2_end
        cutoff_time = None
    else:
        cutoff_time = pd.Timestamp(cutoff)
        if cutoff_time.tzinfo is not None:
            cutoff_time = cutoff_time.tz_convert("Asia/Shanghai").tz_localize(None)
        cutoff_day = cutoff_time.normalize()
        if cutoff_day < start:
            raise ValueError(
                f"as_of_date {cutoff_day.date()} is before research start {start.date()}"
            )
        before_close = cutoff_day < cutoff_time < cutoff_day + _DAILY_CLOSE
        end = cutoff_day - pd.Timedelta(days=1) if before_close else cutoff_day

    def indexed(frame):
        if not frame.trade_date.between(start, end).all():
            raise ValueError("输入超出研究范围，禁止 OOS")
        if (
            frame[KEY].isna().any().any()
            or not frame.trade_date.eq(frame.trade_date.dt.normalize()).all()
        ):
            raise ValueError("无效交易日或品种")
        indexed_frame = frame.set_index(KEY).sort_index()
        if not indexed_frame.index.is_unique:
            raise ValueError("交易日和品种键重复")
        return indexed_frame

    b, r, t, w, f = map(indexed, (bars, returns, term, receipts, fees))
    if b.empty or not b.index.equals(r.index):
        raise ValueError("双轨为空或交易日与品种不匹配")
    for col in ("dominant_contract_key", "is_roll_day", "close_raw"):
        if not b[col].equals(r[col]):
            raise ValueError(f"双轨字段不一致 {col}")
    if (
        not b.index.get_level_values("symbol")
        .isin([s for s, m in universe.items() if m.research_pool and
               (cutoff_time is not None or m.baseline_pool)])
        .all()
    ):
        raise ValueError("研究池外品种")
    f = f.reindex(b.index)
    valid = b.status.isin(["ok", "warmup"]) & r.return_status.isin(["ok", "warmup", "roll_ok"])
    if not valid.any():
        raise ValueError("双轨无有效行情")
    priced = valid & r.return_status.isin(["ok", "roll_ok"])
    if (
        not np.isfinite(r.gross_ret[priced]).all()
        or not np.isfinite(
            b.loc[valid, ["open_raw", "high_raw", "low_raw", "close_raw", "roll_diff"]]
        )
        .all()
        .all()
        or not np.isfinite(r.multiplier[valid]).all()
        or not r.is_roll_day[priced].equals(r.return_status[priced].eq("roll_ok").astype(bool))
        or b.dominant_contract_key[valid].isna().any()
    ):
        raise ValueError("双轨合约、换月或价格无效")
    active = f.loc[valid]
    missing_fees = active[FEES].isna().any(axis=1)
    if missing_fees.any():
        first_day, first_symbol = active.index[missing_fees][0]
        raise ValueError(
            f"费率、保证金或节前标记缺失或无效，共 {int(missing_fees.sum())} 个品种日缺少费用字段，"
            f"首项为 {first_day.date()} {first_symbol}"
        )
    if (
        not np.isfinite(active[FEES].to_numpy(dtype=float)).all()
        or (active[FEES] < 0).any().any()
        or not active.margin_rate.between(0, 1, inclusive="right").all()
        or not active.pre_holiday.isin([True, False]).all()
        or (active.groupby(level=0).pre_holiday.nunique() > 1).any()
    ):
        raise ValueError("费率、保证金或节前标记缺失或无效")
    if not np.allclose(r.notional_per_lot[valid], (r.close_raw * r.multiplier)[valid]):
        raise ValueError("名义价值与乘数不符")
    if (
        not (b.loc[valid, ["open_raw", "close_raw", "high_raw", "low_raw"]] > 0).all().all()
        or not (r.multiplier[valid] > 0).all()
    ):
        raise ValueError("价格与乘数必须为正")

    def panel(s):
        return s.where(valid).astype(float).unstack()

    def released(table, column):
        trade_dates = table.index.get_level_values("trade_date")
        released_mask = table.available_at <= trade_dates + _ALT_RELEASE
        if cutoff_time is not None and cutoff_time != cutoff_time.normalize():
            released_mask &= table.available_at <= cutoff_time
        return panel(table[column].where(released_mask).reindex(b.index))

    offset = panel(b.roll_diff).cumsum()
    close = panel(b.close_raw)
    symbols = close.columns
    mult = panel(r.multiplier)
    opening = panel(b.open_raw) * mult
    notional = panel(r.notional_per_lot)
    intraday = notional - opening
    gross = panel(r.gross_ret.where(r.return_status.isin(["ok", "roll_ok"])))
    roll = panel(r.is_roll_day).eq(1)
    contract = b.dominant_contract_key.unstack()
    changed = contract.ne(contract.shift()) & close.notna() & close.shift().notna()
    if ((changed != roll) & close.notna() & close.shift().notna()).any().any():
        raise ValueError("换月标志与合约切换不符")
    overnight = gross * notional.shift() - intraday
    # Ordinary overnight P&L is observable at the open. Cross-check the return rail.
    ordinary = ~roll & gross.notna() & close.shift().notna()
    direct = opening - notional.shift()
    if not np.allclose(overnight.where(ordinary, 0.0), direct.where(ordinary, 0.0), atol=1e-6):
        raise ValueError("非换月日收益与价格不符")
    overnight = overnight.where(roll, direct.where(gross.notna()))
    old_open = (notional.shift() + overnight).where(roll, opening)
    ticks = build_tick_size_panel(close.index, symbols, {s: universe[s].tick_size for s in symbols})

    def cost(side, value, multiplier):
        fee = panel(f[side + "_fixed"]) + value * panel(f[side + "_rate"])
        return (
            fee * settings["commission_multiplier"]
            + multiplier * ticks * settings["slippage_ticks_per_side"]
        )

    exit_cost = cost("close", old_open, mult.where(~roll, mult.shift()))
    locked = pd.DataFrame(False, index=close.index, columns=symbols)
    exit_only = locked.copy()
    if events is not None and not events.empty:
        if events.duplicated(KEY).any():
            raise ValueError("重复的缺报处理记录")
        for e in events.sort_values("trade_date").itertuples():
            key = (e.trade_date, e.symbol)
            prior = (e.last_date, e.symbol)
            if (
                key not in r.index
                or prior not in r.index
                or e.last_date >= e.trade_date
                or not valid.at[prior]
                or b.at[prior, "dominant_contract_key"] != e.old_contract_key
                or b.at[prior, "close_raw"] != e.last_close
                or r.at[prior, "multiplier"] != e.multiplier
            ):
                raise ValueError("缺报前合约或价格与双轨不符")
            between = locked.loc[e.last_date : e.trade_date, e.symbol].iloc[1:-1]
            if not between.all() or len(between) > 5:
                raise ValueError("缺报记录不连续")
            if e.action == "hold" and not valid.at[key]:
                locked.at[key] = True
                continue
            if (
                e.action != "exit"
                or e.exit_open <= 0
                or e.tick <= 0
                or min(e.close_fixed, e.close_rate) < 0
                or not np.isfinite([e.exit_open, e.tick, e.close_fixed, e.close_rate]).all()
            ):
                raise ValueError("缺报后的平仓参数无效")
            exit_only.at[key] = True
            old_open.at[key] = e.exit_open * e.multiplier
            overnight.at[key] = (e.exit_open - e.last_close) * e.multiplier
            exit_cost.at[key] = (e.close_fixed + old_open.at[key] * e.close_rate) * settings[
                "commission_multiplier"
            ] + e.tick * e.multiplier * settings["slippage_ticks_per_side"]

    return Market(
        close - offset,
        panel(b.high_raw) - offset,
        panel(b.low_raw) - offset,
        panel(b.open_interest),
        released(t, "roll_yield"),
        released(w, "warehouse_receipt"),
        gross,
        overnight,
        intraday,
        opening,
        notional,
        mult,
        panel(r.turnover_est_cny),
        panel(r.days_to_exit),
        roll,
        panel(f.margin_rate),
        panel(f.pre_holiday).eq(1),
        cost("open", opening, mult),
        exit_cost,
        {s: universe[s].sector for s in symbols},
        locked,
        exit_only,
        old_open,
    )
