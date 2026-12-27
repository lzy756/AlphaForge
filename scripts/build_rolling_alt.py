"""Parse Phase 3 exchange files. Only published observations enter the panels."""
from collections import defaultdict
import json
from pathlib import Path
import re
import shutil
import sys

import pandas as pd
from lxml import html

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import neon_phase1 as legacy
from alphaforge.config import PROCESSED_DATA_DIR as BASE, RAW_DATA_DIR, load_universe
from alphaforge.data.schemas import (
    BROKER_POSITIONS_SCHEMA, WAREHOUSE_RECEIPTS_SCHEMA, write_parquet_atomic,
)

CACHE = RAW_DATA_DIR / "rolling/cache"
OUTPUT = BASE / "rolling/alt"
KEY = ["trade_date", "symbol"]


def stock_rows(path):
    """The combined SHFE/INE HTML report replaced daily JSON on 2025-11-18."""
    stamp = pd.Timestamp(path.stem)
    doc = html.fromstring(path.read_text(encoding="utf-8"))
    tables = doc.xpath("//table")
    if not tables or stamp.date().isoformat() not in tables[0].text_content():
        raise ValueError(f"Wrong stock date in {path}")
    codes = {**legacy.SHFE_RECEIPT_CN_MAP, **legacy.INE_RECEIPT_CN_MAP,
             "锡": "sn", "铅": "pb", "20号胶": "nr", "不锈钢": "ss"}
    totals = defaultdict(int)
    for table in tables[1:]:
        rows = table.xpath(".//tr")
        if len(rows) < 3:
            continue
        name = rows[1].text_content().split()[0]
        name = re.sub(r"[（(](仓库|厂库)[）)]$", "", name)
        code = codes.get(name)
        if code is None:
            continue
        last = rows[-1].text_content().split()
        if len(rows) > 3 and last[0] not in ("合计", "总计", "保税商品总计", "完税商品总计"):
            raise ValueError(f"Unknown stock layout {path} {name} {last}")
        totals[code] += float(last[-2].replace(",", ""))
    return [dict(trade_date=stamp, symbol=s, raw_symbol=s, warehouse_receipt=n,
                 available_at=stamp + pd.Timedelta(hours=18), source="shfe_ine_stock_html")
            for s, n in totals.items()]


def seat_rows(path, allowed):
    """Read CZCE variety totals, verifying each sum against all 20 members."""
    day = pd.Timestamp(path.stem)
    content = path.read_bytes()
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = content.decode("gb18030")
    if day.date().isoformat() not in text[:200]:
        raise ValueError(f"Wrong holding date in {path}")
    code = None
    for line in text.splitlines():
        s = line.strip()
        if s.startswith(("品种", "合约")):
            match = re.match(r"品种[:：]\s*[^A-Za-z0-9]*([A-Za-z]+)\b", s)
            code = match[1] if match else None
            if code == "PTA":
                code = "TA"
            ranks = []
            continue
        if not code or code not in allowed:
            continue
        fields = [c.strip().replace(",", "") for c in s.split("|")]
        if len(fields) < 10:
            continue
        if fields[0].isdigit():
            ranks.append(fields)
        if fields[0] != "合计":
            continue
        symbol, code = code, None
        if [r[0] for r in ranks] != [str(i) for i in range(1, 21)]:
            continue
        if not all(r[k] and r[k] != "-" for k in (1, 4, 7) for r in ranks):
            continue
        try:
            values = [sum(int(r[i]) for r in ranks) for i in (2, 5, 8, 6, 9)]
            if values[:3] != [int(fields[i]) for i in (2, 5, 8)]:
                continue
        except ValueError:
            continue
        vol, long, short, lc, sc = values
        yield dict(trade_date=day, symbol=symbol, raw_symbol=symbol,
                   aggregation_scope="variety_total", long_oi_top20=long, short_oi_top20=short,
                   long_oi_chg_top20=lc, short_oi_chg_top20=sc, broker_net_long=long-short,
                   broker_net_long_chg=lc-sc, vol_top20=vol, available_at=day + pd.Timedelta(hours=18),
                   source="czce_official_futuredataholding_dfs")


def merge_warehouse_receipt_history(existing, new):
    """Keep all existing rolling observations and add only new keys.

    The rolling table can contain published extras from the DCE official and
    extra-receipt candidates. A later cache refresh must not erase those rows.
    Overlapping keys are accepted only when the receipt value is unchanged.
    """
    existing = existing.copy() if existing is not None else pd.DataFrame(columns=new.columns)
    new = new.copy()
    if existing.duplicated(KEY).any():
        raise ValueError("Duplicate existing warehouse receipt keys")
    if new.duplicated(KEY).any():
        raise ValueError("Duplicate refreshed warehouse receipt keys")
    if not existing.empty and not new.empty:
        overlap = existing[KEY + ["warehouse_receipt"]].merge(
            new[KEY + ["warehouse_receipt"]], on=KEY, suffixes=("_old", "_new")
        )
        if not overlap.empty:
            conflict = (
                overlap["warehouse_receipt_old"] - overlap["warehouse_receipt_new"]
            ).abs().gt(1e-9)
            if conflict.any():
                first = overlap.loc[conflict].iloc[0]
                raise ValueError(
                    f"Conflicting warehouse receipt for {first.trade_date.date()} "
                    f"{first.symbol}: {first.warehouse_receipt_old} != {first.warehouse_receipt_new}"
                )
        incoming = new.merge(
            existing[KEY].drop_duplicates(), on=KEY, how="left", indicator=True
        )
        new = incoming.loc[incoming["_merge"].eq("left_only")].drop(columns="_merge")
    merged = pd.concat([existing, new], ignore_index=True).drop_duplicates(
        subset=KEY, keep="first"
    )
    if not merged.empty:
        merged = merged.sort_values(["symbol", "trade_date"], kind="mergesort")
        merged["receipt_chg"] = merged.groupby("symbol").warehouse_receipt.diff()
        merged = merged.sort_values(KEY, kind="mergesort").reset_index(drop=True)
    return merged


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    # Keep the audited history. Missing newer spot observations remain NULL.
    if not (OUTPUT / "spot_basis.parquet").exists():
        shutil.copyfile(BASE / "alt/spot_basis.parquet", OUTPUT / "spot_basis.parquet")
    specs = load_universe()
    dates = pd.read_parquet(CACHE.parent / "daily/rb.parquet").trade_date
    through = dates.max()
    by_ex = {e: {s for s, v in specs.items() if v.exchange == e}
             for e in ("CZCE", "SHFE", "INE", "GFEX")}
    records = []
    for ex, mapping in (("SHFE", legacy.SHFE_RECEIPT_CN_MAP), ("INE", legacy.INE_RECEIPT_CN_MAP)):
        folder = CACHE / (ex.lower() + "_receipts")
        part, _ = legacy.parse_shfe_or_ine_receipts(
            ex, folder, specs, by_ex[ex], mapping, ex.lower() + "_official_dailystock",
            through=min(through, pd.Timestamp("2025-11-17")),
        )
        records.extend(part)
    for p in (CACHE / "shfe_receipts").glob("*.json"):
        if p.stem >= "20251118":
            continue
        gold = [r for r in json.loads(p.read_text(encoding="utf8"))["o_cursor"]
                if r["VARID"].strip() == "au" and r["WHABBRNAME"].startswith("上期所交割库")]
        if len(gold) == 1:
            day = pd.Timestamp(p.stem)
            records.append(dict(trade_date=day, symbol="au", raw_symbol="au",
                                warehouse_receipt=float(gold[0]["WRTWGHTS"]),
                                available_at=day + pd.Timedelta(hours=18), source="shfe_gold"))
    for p in (CACHE / "stock").glob("*.html"):
        records.extend(stock_rows(p))
    for ex, fn in (("CZCE", legacy.parse_czce_receipts), ("GFEX", legacy.parse_gfex_receipts)):
        part, _ = fn(CACHE / (ex.lower() + "_receipts"), specs, by_ex[ex], through=through)
        records.extend(part)
    seats = [r for p in (CACHE / "seats").glob("*.txt") for r in seat_rows(p, by_ex["CZCE"])]
    for name, rows, schema in (("warehouse_receipts", records, WAREHOUSE_RECEIPTS_SCHEMA),
                               ("broker_positions", seats, BROKER_POSITIONS_SCHEMA)):
        new = pd.DataFrame(rows)
        new = new[new.trade_date.isin(dates) & new.symbol.isin(specs)]
        if new.duplicated(KEY).any() or new.trade_date.max() != through:
            raise ValueError(f"Duplicate or stale {name} records")
        old_parts = []
        for path in (OUTPUT / f"{name}.parquet", BASE / f"alt/{name}.parquet"):
            if path.is_file():
                old_parts.append(pd.read_parquet(path))
        if name == "warehouse_receipts":
            if (new.warehouse_receipt < 0).any() or (new.warehouse_receipt.isna().any()):
                raise ValueError("Negative receipts")
            old = None
            for part in old_parts:
                old = merge_warehouse_receipt_history(old, part)
            df = merge_warehouse_receipt_history(old, new)
        else:
            old = (
                pd.concat(old_parts, ignore_index=True).drop_duplicates(KEY, keep="first")
                if old_parts
                else pd.DataFrame(columns=new.columns)
            )
            df = pd.concat([old, new], ignore_index=True).drop_duplicates(
                subset=KEY, keep="first"
            )
            df = df.sort_values(KEY, kind="mergesort", ignore_index=True)
        write_parquet_atomic(df, OUTPUT / f"{name}.parquet", schema)
        print(name, len(df), new.trade_date.nunique(), new.symbol.nunique(), new.trade_date.max())


if __name__ == "__main__":
    main()
