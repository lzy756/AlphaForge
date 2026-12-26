"""Download only pre-2024 expiring contract files from the public 5-minute archive."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import gzip
import hashlib
import json
import re
import sys
import threading
import time

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR, load_universe

ROOT = RAW_DATA_DIR / "intraday_archive2"
CACHE = ROOT / "contracts"
BASE = "https://raw.githubusercontent.com/Freddy-Hexas/china-futures-5min-2015-2025/main/"
STOP = threading.Event()
LOCAL = threading.local()


def plan():
    manifest = json.loads(
        (ROOT / "matched_contracts_2015_2023_manifest.json").read_text(encoding="utf-8")
    )
    work = {
        item["gh_path"]: (item["size_bytes"], item["git_blob_sha"])
        for item in manifest["matched_contracts"]
    }
    symbols = {
        s.upper()
        for s, spec in load_universe().items()
        if spec.exchange == "DCE" and spec.research_pool
    }
    for item in json.loads((ROOT / "dce_tree_in_sample.json").read_text(encoding="utf-8")):
        path = item["path"]
        if path.split("/")[2] in symbols and path[-8:-4] <= "2012":
            work[path] = (item["size"], item["sha"])
    extra = ROOT / "extra_warmup.json"
    if extra.exists():
        for item in json.loads(extra.read_text(encoding="utf-8")):
            work[item["path"]] = (item["size"], item["sha"])
    for path in work:
        if (
            not re.fullmatch(
                r"5min/(DCE|CZCE|SHFE|INE|GFEX)/([A-Za-z]+)/[A-Za-z]+[0-9]{4}\.csv", path
            )
            or not "1501" <= path[-8:-4] <= "2312"
        ):
            raise ValueError(path)
    return sorted(
        work.items(),
        key=lambda item: (
            "/DCE/" not in item[0],
            not "1904" <= item[0][-8:-4] <= "2005",
            item[0][-8:-4],
            item[0],
        ),
    )


def fetch(item):
    path, (size, sha) = item
    target = CACHE / (path[5:].replace("/", "_") + ".gz")
    if STOP.is_set() or target.exists():
        return
    if not hasattr(LOCAL, "session"):
        LOCAL.session = requests.Session()
    for delay in (0, 3, 10):
        if STOP.wait(delay):
            return
        try:
            res = LOCAL.session.get(BASE + path, timeout=(12, 55), allow_redirects=False)
            if res.status_code in (403, 412, 429, 567):
                STOP.set()
                return path, str(res.status_code)
            res.raise_for_status()
            raw = res.content
            if len(raw) != size or hashlib.sha1(f"blob {size}\0".encode() + raw).hexdigest() != sha:
                return path, "unexpected git blob"
            lines = raw.splitlines()
            if not lines[0].startswith(b"datetime,open,high,low,close,volume,money,open_interest"):
                return path, "unexpected header"
            rows = [line for line in lines[1:] if b"2015-01-01" <= line[:10] <= b"2023-12-31"]
            if not rows:
                return path, "empty"
            tmp = target.with_suffix(".part")
            tmp.write_bytes(gzip.compress(b"\n".join([lines[0], *rows]) + b"\n", compresslevel=2))
            tmp.replace(target)
            time.sleep(0.25)
            return
        except requests.RequestException as exc:
            reason = str(exc)[:100]
    return path, reason


if __name__ == "__main__":
    CACHE.mkdir(exist_ok=True)
    items = plan()
    print("contracts", len(items), flush=True)
    failures = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        for i, job in enumerate(as_completed([pool.submit(fetch, item) for item in items]), 1):
            error = job.result()
            if error:
                failures.append(error)
            if i % 200 == 0 or i == len(items):
                print(i, "completed", len(failures), "errors", flush=True)
                (ROOT / "download_errors.json").write_text(json.dumps(failures, indent=2))
    if STOP.is_set():
        raise SystemExit("Stopped at access restriction")
