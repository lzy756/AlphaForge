"""Cache verified SHFE and INE daily files for the research years only."""

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import time
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "data/raw/exchange_history"
URL = "https://www.shfe.com.cn/data/tradedata/future/dailydata/"


def get_czce(item):
    date, _ = item
    key = (
        f"exchange/{date[:4]}/datadaily/{date}.txt"
        if date <= "20151111"
        else f"DFSStaticFiles/Future/{date[:4]}/{date}/FutureDataDaily.txt"
    )
    dest = CACHE / f"cz{date}.txt.gz"
    if dest.exists():
        return True
    try:
        with urllib.request.urlopen("https://www.czce.com.cn/cn/" + key, timeout=12) as response:
            content = response.read()
        if (
            f"{date[:4]}-{date[4:6]}-{date[6:]}".encode() not in content[:180]
            or b"<html" in content[:200]
        ):
            return False
        tmp = dest.with_suffix(".partial")
        tmp.write_bytes(gzip.compress(content))
        tmp.replace(dest)
        time.sleep(0.2)
        return True
    except OSError:
        return False


def get_file(item):
    date, kind = item
    name = f"kx{date}.dat" if kind == "daily" else f"{date}dailystock.dat"
    path = CACHE / (name + ".gz")
    if path.exists():
        return True
    for attempt in range(2):
        try:
            with urllib.request.urlopen(URL + name, timeout=10) as response:
                content = response.read()
            data = json.loads(content)
            if kind == "daily":
                stamp = "%04d%02d%02d" % tuple(
                    int(data["o_" + k]) for k in ("year", "month", "day")
                )
                rows = data["o_curinstrument"]
            else:
                stamp = str(data["o_tradingday"])
                rows = data["o_cursor"]
            if stamp != date or not rows:
                return False
            tmp = path.with_suffix(".partial")
            tmp.write_bytes(gzip.compress(content, compresslevel=3))
            tmp.replace(path)
            time.sleep(0.15)
            return True
        except (OSError, ValueError, KeyError):
            time.sleep(attempt + 1)
    return False


if __name__ == "__main__":
    CACHE.mkdir(exist_ok=True, parents=True)
    path = ROOT / ".venv/Lib/site-packages/akshare/data/calendar.json"
    days = [d for d in json.loads(path.read_text()) if "20150101" <= d < "20240101"]
    with ThreadPoolExecutor(max_workers=5) as workers:
        items = [(d, k) for d in reversed(days) for k in ("daily", "stock")]
        if "--czce" in sys.argv:
            items = [(d, "czce") for d in days]
            get_file = get_czce
        for i in range(0, len(items), 100):
            batch = items[i : i + 100]
            print(batch[0][0], sum(workers.map(get_file, batch)), "/", len(batch), flush=True)
