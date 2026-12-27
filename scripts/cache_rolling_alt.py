"""Stage dated public exchange files. Resume by date, newest first.

Basis pages are acquired separately and exclusively by
scripts/cache_basis_chrome.py (Chrome CDP); they are not fetched here.
"""

from concurrent.futures import ThreadPoolExecutor
import sys
import threading
import time
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR  # noqa: E402

STAGE = RAW_DATA_DIR / "rolling"
CACHE = STAGE / "cache"
SOURCES = {
    "stock": "https://www.shfe.com.cn/data/tradedata/future/stockdata/dailystock_{d}/ZH/all.html",
    "shfe_receipts": "https://www.shfe.com.cn/data/tradedata/future/dailydata/{d}dailystock.dat",
    "ine_receipts": "https://www.ine.cn/data/tradedata/future/dailydata/{d}dailystock.dat",
    "czce_receipts": "https://www.czce.com.cn/cn/DFSStaticFiles/Future/{y}/{d}/FutureDataWhsheet.txt",
    "seats": "https://www.czce.com.cn/cn/DFSStaticFiles/Future/{y}/{d}/FutureDataHolding.txt",
    "gfex_receipts": "https://www.gfex.com.cn/u/interfacesWebTdWbillWeeklyQuotes/loadList",
}


def fetch(name, dates):
    folder = CACHE / name
    folder.mkdir(exist_ok=True, parents=True)
    stop = threading.Event()
    local = threading.local()
    ext = ".html" if name == "stock" else ".txt" if name in ("czce_receipts", "seats") else ".json"
    if name in ("shfe_receipts", "ine_receipts", "stock"):
        dates = [day for day in dates if (day >= pd.Timestamp("2025-11-18")) == (name == "stock")]

    def get(day):
        d = day.strftime("%Y%m%d")
        path = folder / (d + ext)
        if path.exists():
            return True
        if stop.is_set():
            return False
        if not hasattr(local, "client"):
            local.client = requests.Session()
        url = SOURCES[name].format(d=d, y=d[:4])
        try:
            time.sleep(0.12)
            if name == "gfex_receipts":
                r = local.client.post(url, data={"gen_date": d}, timeout=10)
            else:
                r = local.client.get(url, timeout=10)
            if r.status_code in (403, 412, 429):
                stop.set()
            r.raise_for_status()
            if ext == ".json" and not isinstance(r.json(), dict):
                return False
            if ext == ".txt" and b"<html" in r.content[:512].lower():
                return False
            if ext == ".html" and b"<table" not in r.content.lower():
                return False
            if not r.content:
                return False
            tmp = path.with_suffix(".part")
            tmp.write_bytes(r.content)
            tmp.replace(path)
            return True
        except requests.exceptions.SSLError:
            stop.set()
            return False
        except (requests.RequestException, ValueError):
            return False

    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(get, dates))
    print(name, sum(results), "/", len(results), flush=True)
    return all(results)


if __name__ == "__main__":
    calendar = pd.read_parquet(STAGE / "daily/rb.parquet").trade_date.drop_duplicates()
    days = calendar.sort_values(ascending=False).tolist()
    with ThreadPoolExecutor(max_workers=len(SOURCES)) as pool:
        ok = list(pool.map(lambda k: fetch(k, days), SOURCES))
    sys.exit(0 if all(ok) else 1)
