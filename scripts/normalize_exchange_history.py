"""Normalize the verified 2015–2023 exchange cache without mixing in vendor estimates."""

import gzip
import json
import re
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR, load_universe  # noqa: E402
from alphaforge.data.schemas import (
    RAW_DAILY_SCHEMA,
    WAREHOUSE_RECEIPTS_SCHEMA,
    write_parquet_atomic,
)  # noqa: E402

CACHE = RAW_DATA_DIR / "exchange_history"
SPECS = load_universe()
NAMES = {spec.name: k for k, spec in SPECS.items()}
NAMES.update(
    {
        "铜": "cu",
        "铝": "al",
        "锌": "zn",
        "镍": "ni",
        "沥青": "bu",
        "石油沥青": "bu",
        "中质含硫原油": "sc",
        "丁二烯橡胶": "br",
        "天然橡胶": "ru",
        "白银": "ag",
        "黄金": "au",
    }
)
FIELDS = ["OPENPRICE", "HIGHESTPRICE", "LOWESTPRICE", "CLOSEPRICE", "VOLUME", "OPENINTEREST"]


def quote_rows(symbols=None):
    allowed = SPECS if symbols is None else symbols
    for path in sorted(CACHE.glob("kx*.dat.gz")):
        date = path.name[2:10]
        data = json.loads(gzip.decompress(path.read_bytes()))
        for row in data["o_curinstrument"]:
            code = row["PRODUCTID"].strip()
            if not code.endswith("_f") or code[:-2] not in allowed:
                continue
            month = str(row["DELIVERYMONTH"]).strip()
            if len(month) == 4 and month.isdigit():
                yield (
                    date,
                    code[:-2],
                    2000 + int(month[:2]),
                    int(month[2:]),
                    *(row.get(k) for k in FIELDS),
                )
    for path in sorted(CACHE.glob("cz*.txt.gz")):
        date = path.name[2:10]
        lines = gzip.decompress(path.read_bytes()).splitlines()
        for line in lines[1:]:
            cols = line.replace(b",", b"").split(b"|") if b"|" in line else line.split(b",")
            if len(cols) < 11:
                continue
            match = re.fullmatch(rb"([A-Z]+)(\d)(\d\d)", cols[0].strip())
            if not match or match[1].decode() not in allowed:
                continue
            symbol = match[1].decode()
            year = int(date[:4])
            delivery = year + (int(match[2]) - year) % 10
            if delivery > year + 2:
                raise ValueError((date, cols[0]))
            yield (
                date,
                symbol,
                delivery,
                int(match[3]),
                *(cols[j].decode("ascii", errors="ignore").strip() for j in (2, 3, 4, 5, 9, 10)),
            )


def daily(*, symbols=None, output=None):
    output = CACHE / "daily" if output is None else output
    df = pd.DataFrame(
        quote_rows(symbols),
        columns=[
            "trade_date",
            "symbol",
            "delivery_year",
            "delivery_month",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "open_interest",
        ],
    )
    df.trade_date = pd.to_datetime(df.trade_date, format="%Y%m%d")
    if (
        not df.trade_date.dt.year.between(2015, 2023).all()
        or not df.delivery_month.between(1, 12).all()
    ):
        raise ValueError("bad dates")
    for k in ["open", "high", "low", "close", "volume", "open_interest"]:
        df[k] = pd.to_numeric(df[k], errors="coerce")
    # Do not turn a settlement mark on a day without trades into a fill.
    df = df.loc[
        (df.volume > 0)
        & (df.open_interest >= 0)
        & (df.low > 0)
        & df.open.between(df.low, df.high)
        & df.close.between(df.low, df.high)
    ].copy()
    for code, group in df.groupby("symbol"):
        data = group.copy()
        exchange = SPECS[code].exchange
        ym = data.delivery_year * 100 + data.delivery_month
        months = (
            (data.delivery_year - data.trade_date.dt.year) * 12
            + data.delivery_month
            - data.trade_date.dt.month
        )
        if not months.between(0, 36).all():
            raise ValueError((code, "ambiguous contract"))
        data["contract_key"] = f"{exchange}.{code}." + ym.astype(str)
        data["instrument_id"] = (
            f"{exchange}.{code}" + ym.astype(str).str[-(3 if exchange == "CZCE" else 4) :]
        )
        if data.duplicated(["trade_date", "contract_key"]).any():
            raise ValueError(code)
        print(code, len(data), data.trade_date.min().date(), data.trade_date.max().date())
        write_parquet_atomic(data, output / f"{code}.parquet", RAW_DAILY_SCHEMA)


def stocks():
    rows = []
    for path in sorted(CACHE.glob("*dailystock.dat.gz")):
        date = path.name[:8]
        data = json.loads(gzip.decompress(path.read_bytes()))
        # Gold has a single consolidated depot instead of a separate total.
        gold = [row for row in data["o_cursor"] if row["VARNAME"].split("$$")[0].strip() == "黄金"]
        for row in data["o_cursor"]:
            label = row["WHABBRNAME"].split("$$")[0].strip()
            if label != "总计" and not (
                len(gold) == 1
                and row is gold[0]
                and label == "上期所交割库"
                and str(row.get("WGHTUNIT")) == "1"
            ):
                continue
            name = row["VARNAME"].split("$$")[0].strip()
            code = (row.get("VARID") or "").strip() or NAMES.get(re.sub("(仓库|厂库)$", "", name))
            if code in SPECS and str(row["WRTWGHTS"]).strip():
                rows.append((date, code, name, float(row["WRTWGHTS"])))
    df = pd.DataFrame(rows, columns=["trade_date", "symbol", "name", "warehouse_receipt"])
    df.trade_date = pd.to_datetime(df.trade_date, format="%Y%m%d")
    if (
        df.duplicated(["trade_date", "symbol", "name"]).any()
        or not df.trade_date.dt.year.between(2015, 2023).all()
    ):
        raise ValueError("duplicate stock rows")
    df = df.groupby(["symbol", "trade_date"], as_index=False).warehouse_receipt.sum()
    df["available_at"] = df.trade_date + pd.Timedelta(hours=18)
    df["receipt_chg"] = df.groupby("symbol").warehouse_receipt.diff()
    df["raw_symbol"] = df.symbol
    df["source"] = "SHFE_daily_stock"
    print("stock", len(df), df.symbol.unique())
    write_parquet_atomic(df, CACHE / "warehouse_receipts.parquet", WAREHOUSE_RECEIPTS_SCHEMA)


if __name__ == "__main__":
    stocks()
    daily()
