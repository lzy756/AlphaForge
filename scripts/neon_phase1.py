#!/usr/bin/env python
"""Phase 1 real futures all-contract daily OHLCV and registered warehouse receipts fetcher.

Strictly limited to research period 2015-01-01 .. 2023-12-31 (NO OOS >= 2024-01-01).
Only writes to data/raw/neon/ (cache, quarantine, source_manifest.json, daily/{symbol}.parquet,
warehouse_receipts.parquet). Does not modify existing code, configs, or user files.

Sources:
- SHFE daily & warehouse receipts: official SHFE JSON archives (www.shfe.com.cn)
- INE daily & warehouse receipts: official INE JSON archives (www.ine.cn)
- CZCE daily & warehouse receipts: official CZCE daily TXT / XLS archives (www.czce.com.cn)
- GFEX daily & warehouse receipts: official GFEX JSON endpoints (www.gfex.com.cn)
- DCE daily: official dce.com.cn returns HTTP 412 anti-bot (not bypassed); public fallback uses
  Sina Finance individual contract daily K-line API (same endpoint as AkShare futures_zh_daily_sina),
  strictly filtered to 2015-01-01 .. 2023-12-31.
- DCE warehouse receipts: blocked by dce.com.cn HTTP 412 anti-bot; recorded as unresolved.

Supports full resumability via on-disk raw cache and optional --budget-seconds checkpointing.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import io
import json
import os
import re
import sys
import tempfile
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import pandas as pd
import requests

# Ensure project src/ is importable without modifying environment
ROOT_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from akshare.futures import cons as ak_cons  # noqa: E402
from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    RAW_DAILY_PK,
    RAW_DAILY_SCHEMA,
    WAREHOUSE_RECEIPTS_PK,
    WAREHOUSE_RECEIPTS_SCHEMA,
    build_tq_contract_id,
    make_contract_key,
    normalize_symbol_code,
    parse_contract_delivery,
    upsert_parquet,
    write_parquet_atomic,
)

# Hard OOS guardrails
MIN_RESEARCH_DATE = pd.Timestamp("2015-01-01")
MAX_RESEARCH_DATE = pd.Timestamp("2023-12-31")

OUT_ROOT = ROOT_DIR / "data" / "raw" / "neon"
CACHE_ROOT = OUT_ROOT / "cache"
DAILY_DIR = OUT_ROOT / "daily"
QUARANTINE_DIR = OUT_ROOT / "quarantine"
RECEIPTS_PATH = OUT_ROOT / "warehouse_receipts.parquet"
MANIFEST_PATH = OUT_ROOT / "source_manifest.json"

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}

# Explicit Chinese name -> canonical symbol mapping for SHFE & INE receipts (2015-2023)
SHFE_RECEIPT_CN_MAP: dict[str, str] = {
    "铜": "cu",
    "阴极铜": "cu",
    "铝": "al",
    "锌": "zn",
    "镍": "ni",
    "黄金": "au",
    "金": "au",
    "白银": "ag",
    "银": "ag",
    "螺纹钢": "rb",
    "螺纹钢仓库": "rb",
    "螺纹钢厂库": "rb",
    "热轧卷板": "hc",
    "热轧卷板仓库": "hc",
    "热轧卷板厂库": "hc",
    "燃料油": "fu",
    "燃料油仓库": "fu",
    "燃料油厂库": "fu",
    "石油沥青": "bu",
    "沥青": "bu",
    "沥青仓库": "bu",
    "沥青厂库": "bu",
    "天然橡胶": "ru",
    "合成橡胶": "br",
    "丁二烯橡胶": "br",
    "丁二烯橡胶仓库": "br",
    "丁二烯橡胶厂库": "br",
    "纸浆": "sp",
    "纸浆仓库": "sp",
    "纸浆厂库": "sp",
    "漂白硫酸盐针叶木浆": "sp",
    "氧化铝": "ao",
    "氧化铝仓库": "ao",
    "氧化铝厂库": "ao",
}

INE_RECEIPT_CN_MAP: dict[str, str] = {
    "中质含硫原油": "sc",
    "原油": "sc",
    "低硫燃料油": "lu",
    "低硫燃料油仓库": "lu",
    "低硫燃料油厂库": "lu",
}

_THREAD_LOCAL = threading.local()


def get_session() -> requests.Session:
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=32, pool_maxsize=32)
        sess.mount("http://", adapter)
        sess.mount("https://", adapter)
        sess.headers.update(DEFAULT_HEADERS)
        _THREAD_LOCAL.session = sess
    return sess


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def to_float(val: Any) -> float:
    if val is None:
        return float("nan")
    if isinstance(val, (int, float)):
        return float(val)
    text = str(val).strip().replace(",", "")
    if text in {"", "-", "--", "null", "None", "nan", "NaN"}:
        return float("nan")
    try:
        return float(text)
    except ValueError:
        return float("nan")


def get_trading_days(start_date: str, end_date: str) -> list[str]:
    s_ts = pd.Timestamp(start_date).normalize()
    e_ts = pd.Timestamp(end_date).normalize()
    if s_ts < MIN_RESEARCH_DATE or e_ts > MAX_RESEARCH_DATE:
        raise ValueError(
            f"Date range [{start_date}, {end_date}] violates strict research bounds "
            f"[{MIN_RESEARCH_DATE.date()}, {MAX_RESEARCH_DATE.date()}]"
        )
    if s_ts > e_ts:
        raise ValueError("start_date must be <= end_date")
    s_str = s_ts.strftime("%Y%m%d")
    e_str = e_ts.strftime("%Y%m%d")
    cal = ak_cons.get_calendar()
    return sorted(d for d in cal if s_str <= d <= e_str)


def research_bars(content: bytes) -> bytes:
    """Discard out-of-window contract bars at the ingestion boundary, before caching."""
    start, end = content.find(b"["), content.rfind(b"]")
    if start < 0 or end <= start:
        return b"(null)"
    records = json.loads(content[start : end + 1])
    keep = [r for r in records if "2015-01-01" <= r.get("d", "") <= "2023-12-31"]
    return json.dumps(keep, separators=(",", ":")).encode()


def fetch_url_cached(
    cache_path: Path,
    url: str,
    *,
    method: str = "GET",
    data: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
    timeout: float = 10.0,
    retries: int = 3,
    min_valid_bytes: int = 10,
    allow_404_marker: bool = True,
) -> tuple[str, bytes | None]:
    """Fetch URL with on-disk atomic cache. Returns (status, content)."""
    miss_path = cache_path.with_suffix(cache_path.suffix + ".miss")
    if cache_path.exists():
        return "cached", cache_path.read_bytes()
    if allow_404_marker and miss_path.exists():
        return "cached_miss", None

    sess = get_session()
    last_err = "unknown"
    for attempt in range(retries):
        try:
            if method == "POST":
                resp = sess.post(url, data=data, params=params, timeout=timeout)
            else:
                resp = sess.get(url, params=params, timeout=timeout)
            if resp.status_code == 200:
                content = resp.content
                if len(content) < min_valid_bytes:
                    if allow_404_marker:
                        atomic_write_bytes(miss_path, b"empty")
                    return "miss", None
                # Reject HTML error pages for JSON/TXT endpoints
                head = content[:200].lower()
                if cache_path.suffix in {".json", ".dat", ".txt"} and (
                    b"<html" in head or b"<!doctype html" in head
                ):
                    if allow_404_marker:
                        atomic_write_bytes(miss_path, b"html_404")
                    return "miss", None
                if cache_path.parent.name == "dce_sina_daily":
                    content = research_bars(content)
                atomic_write_bytes(cache_path, content)
                return "fetched", content
            if resp.status_code in {404, 410}:
                if allow_404_marker:
                    atomic_write_bytes(miss_path, f"http_{resp.status_code}".encode())
                return "miss", None
            if resp.status_code == 412:
                return "blocked_412", None
            last_err = f"http_{resp.status_code}"
        except Exception as exc:
            last_err = f"{type(exc).__name__}"
        time.sleep(0.4 * (attempt + 1))
    return f"error:{last_err}", None


def run_batch_download(
    items: list[tuple[str, Any]],
    worker_fn: Any,
    *,
    workers: int,
    deadline: float | None,
    label: str,
) -> dict[str, int]:
    """Run concurrent downloads with cooperative deadline checkpointing."""
    stats: dict[str, int] = defaultdict(int)
    total = len(items)
    if total == 0:
        return dict(stats)

    t0 = time.time()
    stop_event = threading.Event()

    def _wrapped(item: tuple[str, Any]) -> str:
        if stop_event.is_set():
            return "budget_skipped"
        if deadline is not None and time.time() >= deadline:
            stop_event.set()
            return "budget_skipped"
        return worker_fn(item)

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_wrapped, it) for it in items]
        done_cnt = 0
        for fut in concurrent.futures.as_completed(futs):
            st = fut.result()
            stats[st] += 1
            done_cnt += 1
            if done_cnt % 500 == 0 or done_cnt == total:
                elapsed = time.time() - t0
                print(
                    f"  [{label}] {done_cnt}/{total} ({elapsed:.1f}s) "
                    f"fetched={stats['fetched']} cached={stats['cached']} "
                    f"miss={stats['miss'] + stats['cached_miss']} "
                    f"skip={stats['budget_skipped']} err={sum(v for k, v in stats.items() if k.startswith('error'))}",
                    flush=True,
                )
    return dict(stats)


# =============================================================================
# Exchange Fetchers
# =============================================================================


def fetch_shfe_daily(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    cache_dir = CACHE_ROOT / "shfe_daily"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        url = f"https://www.shfe.com.cn/data/tradedata/future/dailydata/kx{d}.dat"
        st, _ = fetch_url_cached(cache_dir / f"{d}.json", url, timeout=10.0)
        return st

    return run_batch_download(
        [(d, None) for d in days], _work, workers=workers, deadline=deadline, label="SHFE daily"
    )


def fetch_ine_daily(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    # INE crude oil listed 2018-03-26
    ine_days = [d for d in days if d >= "20180326"]
    cache_dir = CACHE_ROOT / "ine_daily"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        url = f"https://www.ine.cn/data/tradedata/future/dailydata/kx{d}.dat"
        st, _ = fetch_url_cached(cache_dir / f"{d}.json", url, timeout=10.0)
        return st

    return run_batch_download(
        [(d, None) for d in ine_days], _work, workers=workers, deadline=deadline, label="INE daily"
    )


def fetch_czce_daily(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    cache_dir = CACHE_ROOT / "czce_daily"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        y = d[:4]
        if d > "20151111":
            url = f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{y}/{d}/FutureDataDaily.txt"
        else:
            url = f"http://www.czce.com.cn/cn/exchange/{y}/datadaily/{d}.txt"
        st, _ = fetch_url_cached(cache_dir / f"{d}.txt", url, timeout=10.0)
        return st

    return run_batch_download(
        [(d, None) for d in days], _work, workers=workers, deadline=deadline, label="CZCE daily"
    )


def fetch_gfex_daily(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    # GFEX silicon metal listed 2022-12-22
    gfex_days = [d for d in days if d >= "20221222"]
    cache_dir = CACHE_ROOT / "gfex_daily"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        url = "http://www.gfex.com.cn/u/interfacesWebTiDayQuotes/loadList"
        st, _ = fetch_url_cached(
            cache_dir / f"{d}.json",
            url,
            method="POST",
            data={"trade_date": d, "trade_type": "0"},
            timeout=10.0,
        )
        return st

    return run_batch_download(
        [(d, None) for d in gfex_days],
        _work,
        workers=workers,
        deadline=deadline,
        label="GFEX daily",
    )


def fetch_dce_sina_daily(
    dce_symbols: list[str],
    workers: int,
    deadline: float | None,
) -> dict[str, int]:
    """Fetch DCE individual contracts via public Sina Finance API (strictly <= 2023-12-31 parsed).

    Note: Sina pruned older expired contracts (~2015-2018); we probe 1901..2412 (contracts that
    traded during 2018-2023). Any 2024+ bars in 24xx contracts are strictly discarded at parse time.
    """
    cache_dir = CACHE_ROOT / "dce_sina_daily"
    contracts: list[tuple[str, str]] = []
    # Check delivery YYMM 1901..2412
    for sym in dce_symbols:
        for yy in range(19, 25):
            for mm in range(1, 13):
                code = f"{sym.upper()}{yy:02d}{mm:02d}"
                contracts.append((sym, code))

    def _work(item: tuple[str, Any]) -> str:
        sym, code = item
        url = (
            "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/"
            f"var%20_{code}=/InnerFuturesNewService.getDailyKLine"
        )
        st, content = fetch_url_cached(
            cache_dir / f"{code}.json",
            url,
            params={"symbol": code},
            timeout=8.0,
            retries=2,
            min_valid_bytes=15,
        )
        # If Sina returned /*...*/var _CODE=(null); mark as empty miss to avoid re-parsing
        if st == "fetched" and content is not None and b"(null)" in content:
            try:
                (cache_dir / f"{code}.json").unlink(missing_ok=True)
                atomic_write_bytes(cache_dir / f"{code}.json.miss", b"sina_null")
            except OSError:
                pass
            return "miss"
        return st

    return run_batch_download(
        contracts, _work, workers=workers, deadline=deadline, label="DCE Sina daily"
    )


def fetch_shfe_receipts(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    cache_dir = CACHE_ROOT / "shfe_receipts"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        url = f"https://www.shfe.com.cn/data/tradedata/future/dailydata/{d}dailystock.dat"
        st, _ = fetch_url_cached(cache_dir / f"{d}.json", url, timeout=10.0)
        return st

    return run_batch_download(
        [(d, None) for d in days], _work, workers=workers, deadline=deadline, label="SHFE receipts"
    )


def fetch_ine_receipts(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    ine_days = [d for d in days if d >= "20180326"]
    cache_dir = CACHE_ROOT / "ine_receipts"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        url = f"https://www.ine.cn/data/tradedata/future/dailydata/{d}dailystock.dat"
        st, _ = fetch_url_cached(cache_dir / f"{d}.json", url, timeout=10.0)
        return st

    return run_batch_download(
        [(d, None) for d in ine_days],
        _work,
        workers=workers,
        deadline=deadline,
        label="INE receipts",
    )


def fetch_gfex_receipts(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    gfex_days = [d for d in days if d >= "20221222"]
    cache_dir = CACHE_ROOT / "gfex_receipts"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        url = "http://www.gfex.com.cn/u/interfacesWebTdWbillWeeklyQuotes/loadList"
        st, _ = fetch_url_cached(
            cache_dir / f"{d}.json",
            url,
            method="POST",
            data={"gen_date": d},
            timeout=10.0,
        )
        return st

    return run_batch_download(
        [(d, None) for d in gfex_days],
        _work,
        workers=workers,
        deadline=deadline,
        label="GFEX receipts",
    )


def fetch_czce_receipts(days: list[str], workers: int, deadline: float | None) -> dict[str, int]:
    # Post-2015-11-11 CZCE provides clean .txt / .xls; try .txt first (10x faster to parse), fallback .xls
    czce_days = [d for d in days if d > "20151111"]
    cache_dir = CACHE_ROOT / "czce_receipts"

    def _work(item: tuple[str, Any]) -> str:
        d = item[0]
        y = d[:4]
        txt_path = cache_dir / f"{d}.txt"
        xls_path = cache_dir / f"{d}.xls"
        if txt_path.exists() or xls_path.exists():
            return "cached"
        if (
            txt_path.with_suffix(".txt.miss").exists()
            and xls_path.with_suffix(".xls.miss").exists()
        ):
            return "cached_miss"
        url_txt = f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{y}/{d}/FutureDataWhsheet.txt"
        st, _ = fetch_url_cached(txt_path, url_txt, timeout=8.0, retries=2)
        if st in {"fetched", "cached"}:
            return st
        url_xls = f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{y}/{d}/FutureDataWhsheet.xls"
        st2, _ = fetch_url_cached(xls_path, url_xls, timeout=10.0, retries=2, min_valid_bytes=500)
        return st2

    return run_batch_download(
        [(d, None) for d in czce_days],
        _work,
        workers=workers,
        deadline=deadline,
        label="CZCE receipts",
    )


# =============================================================================
# Parsers & Strict Validators
# =============================================================================


def parse_shfe_or_ine_daily(
    exchange: str,
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    rows_by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows_by_sym, quarantine

    for path in sorted(cache_dir.glob("*.json")):
        d = path.stem
        if not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > MAX_RESEARCH_DATE:
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            quarantine.append(
                {
                    "exchange": exchange,
                    "trade_date": d,
                    "reason": f"json_error:{exc}",
                    "raw": path.name,
                }
            )
            continue
        instruments = payload.get("o_curinstrument") or []
        for rec in instruments:
            dm = str(rec.get("DELIVERYMONTH") or "").strip()
            if not re.fullmatch(r"\d{4}", dm):
                continue  # skip 小计/总计/summary rows
            pid = str(rec.get("PRODUCTID") or "").strip()
            raw_code = re.sub(r"_f$", "", pid, flags=re.I).strip()
            if not raw_code:
                continue
            sym = normalize_symbol_code(raw_code, universe)
            if sym not in allowed_syms:
                continue  # not in our universe for this exchange
            iid = f"{exchange}.{sym}{dm}"
            parsed = parse_contract_delivery(iid, exchange, min_trade_date=td, max_trade_date=td)
            if parsed is None:
                quarantine.append(
                    {
                        "exchange": exchange,
                        "trade_date": d,
                        "reason": "delivery_validation_failed",
                        "raw": f"{iid}|{pid}|{dm}",
                    }
                )
                continue
            dy, dm_int = parsed
            ck = make_contract_key(exchange, sym, dy, dm_int)
            rows_by_sym[sym].append(
                {
                    "trade_date": td,
                    "symbol": sym,
                    "contract_key": ck,
                    "instrument_id": iid,
                    "delivery_year": dy,
                    "delivery_month": dm_int,
                    "open": to_float(rec.get("OPENPRICE")),
                    "high": to_float(rec.get("HIGHESTPRICE")),
                    "low": to_float(rec.get("LOWESTPRICE")),
                    "close": to_float(rec.get("CLOSEPRICE")),
                    "volume": to_float(rec.get("VOLUME")),
                    "open_interest": to_float(rec.get("OPENINTEREST")),
                    "upper_limit": float("nan"),
                    "lower_limit": float("nan"),
                }
            )
    return rows_by_sym, quarantine


def parse_czce_daily(
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    rows_by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows_by_sym, quarantine

    code_re = re.compile(r"^([A-Za-z]+)(\d+)$")
    for path in sorted(cache_dir.glob("*.txt")):
        d = path.stem
        if not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > MAX_RESEARCH_DATE:
            continue
        raw_bytes = path.read_bytes()
        text = None
        for enc in ("utf-8-sig", "gb18030", "gbk"):
            try:
                text = raw_bytes.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        if text is None:
            quarantine.append(
                {"exchange": "CZCE", "trade_date": d, "reason": "decode_error", "raw": path.name}
            )
            continue
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        if len(lines) < 2:
            continue
        delim = "|" if "|" in lines[1] or (len(lines) > 2 and "|" in lines[2]) else ","
        for ln in lines[1:]:
            parts = [p.strip() for p in ln.split(delim)]
            if len(parts) < 11:
                continue
            c_raw = parts[0]
            m = code_re.fullmatch(c_raw)
            if not m:
                continue  # header or 小计/总计
            raw_sym, digits = m.group(1), m.group(2)
            sym = normalize_symbol_code(raw_sym, universe)
            if sym not in allowed_syms:
                continue
            iid = f"CZCE.{sym}{digits}"
            parsed = parse_contract_delivery(iid, "CZCE", min_trade_date=td, max_trade_date=td)
            if parsed is None:
                quarantine.append(
                    {
                        "exchange": "CZCE",
                        "trade_date": d,
                        "reason": "czce_delivery_disambig_failed",
                        "raw": f"{iid}|{c_raw}",
                    }
                )
                continue
            dy, dm_int = parsed
            ck = make_contract_key("CZCE", sym, dy, dm_int)
            # Columns: 0=合约代码, 1=昨结算, 2=今开盘, 3=最高价, 4=最低价, 5=今收盘, 6=今结算, 7=涨跌1, 8=涨跌2, 9=成交量, 10=持仓量
            rows_by_sym[sym].append(
                {
                    "trade_date": td,
                    "symbol": sym,
                    "contract_key": ck,
                    "instrument_id": build_tq_contract_id("CZCE", sym, dy, dm_int),
                    "delivery_year": dy,
                    "delivery_month": dm_int,
                    "open": to_float(parts[2]),
                    "high": to_float(parts[3]),
                    "low": to_float(parts[4]),
                    "close": to_float(parts[5]),
                    "volume": to_float(parts[9]),
                    "open_interest": to_float(parts[10]),
                    "upper_limit": float("nan"),
                    "lower_limit": float("nan"),
                }
            )
    return rows_by_sym, quarantine


def parse_gfex_daily(
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    rows_by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows_by_sym, quarantine

    for path in sorted(cache_dir.glob("*.json")):
        d = path.stem
        if not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > MAX_RESEARCH_DATE:
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            quarantine.append(
                {
                    "exchange": "GFEX",
                    "trade_date": d,
                    "reason": f"json_error:{exc}",
                    "raw": path.name,
                }
            )
            continue
        for rec in payload.get("data") or []:
            dm = str(rec.get("delivMonth") or "").strip()
            if not re.fullmatch(r"\d{4}", dm):
                continue
            raw_sym = str(rec.get("varietyOrder") or "").strip()
            sym = normalize_symbol_code(raw_sym, universe)
            if sym not in allowed_syms:
                continue
            iid = f"GFEX.{sym}{dm}"
            parsed = parse_contract_delivery(iid, "GFEX", min_trade_date=td, max_trade_date=td)
            if parsed is None:
                quarantine.append(
                    {
                        "exchange": "GFEX",
                        "trade_date": d,
                        "reason": "delivery_validation_failed",
                        "raw": iid,
                    }
                )
                continue
            dy, dm_int = parsed
            ck = make_contract_key("GFEX", sym, dy, dm_int)
            rows_by_sym[sym].append(
                {
                    "trade_date": td,
                    "symbol": sym,
                    "contract_key": ck,
                    "instrument_id": iid,
                    "delivery_year": dy,
                    "delivery_month": dm_int,
                    "open": to_float(rec.get("open")),
                    "high": to_float(rec.get("high")),
                    "low": to_float(rec.get("low")),
                    "close": to_float(rec.get("close")),
                    "volume": to_float(rec.get("volumn")),
                    "open_interest": to_float(rec.get("openInterest")),
                    "upper_limit": float("nan"),
                    "lower_limit": float("nan"),
                }
            )
    return rows_by_sym, quarantine


def parse_dce_sina_daily(
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    rows_by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows_by_sym, quarantine

    code_re = re.compile(r"^([A-Za-z]+)(\d{4})$")
    for path in sorted(cache_dir.glob("*.json")):
        code = path.stem
        m = code_re.fullmatch(code)
        if not m:
            continue
        raw_sym, dm = m.group(1), m.group(2)
        sym = normalize_symbol_code(raw_sym, universe)
        if sym not in allowed_syms:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        l_idx = text.find("[")
        r_idx = text.rfind("]")
        if l_idx == -1 or r_idx == -1 or r_idx <= l_idx:
            continue
        try:
            records = json.loads(text[l_idx : r_idx + 1])
        except Exception as exc:
            quarantine.append(
                {"exchange": "DCE", "trade_date": "", "reason": f"sina_json_err:{exc}", "raw": code}
            )
            continue
        if not isinstance(records, list) or not records:
            continue

        iid = f"DCE.{sym}{dm}"
        valid_bars: list[tuple[pd.Timestamp, dict[str, Any]]] = []
        for rec in records:
            ds = str(rec.get("d") or "").strip()
            try:
                td = pd.Timestamp(ds).normalize()
            except Exception:
                continue
            # STRICT OOS GUARDRAIL: drop any bar outside 2015-01-01 .. 2023-12-31
            if td < MIN_RESEARCH_DATE or td > MAX_RESEARCH_DATE:
                continue
            valid_bars.append((td, rec))
        if not valid_bars:
            continue

        min_td = min(x[0] for x in valid_bars)
        max_td = max(x[0] for x in valid_bars)
        parsed = parse_contract_delivery(iid, "DCE", min_trade_date=min_td, max_trade_date=max_td)
        if parsed is None:
            quarantine.append(
                {
                    "exchange": "DCE",
                    "trade_date": f"{min_td.date()}..{max_td.date()}",
                    "reason": "dce_delivery_validation_failed",
                    "raw": iid,
                }
            )
            continue
        dy, dm_int = parsed
        ck = make_contract_key("DCE", sym, dy, dm_int)
        for td, rec in valid_bars:
            rows_by_sym[sym].append(
                {
                    "trade_date": td,
                    "symbol": sym,
                    "contract_key": ck,
                    "instrument_id": iid,
                    "delivery_year": dy,
                    "delivery_month": dm_int,
                    "open": to_float(rec.get("o")),
                    "high": to_float(rec.get("h")),
                    "low": to_float(rec.get("l")),
                    "close": to_float(rec.get("c")),
                    "volume": to_float(rec.get("v")),
                    "open_interest": to_float(rec.get("p")),
                    "upper_limit": float("nan"),
                    "lower_limit": float("nan"),
                }
            )
    return rows_by_sym, quarantine


def parse_shfe_or_ine_receipts(
    exchange: str,
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
    cn_map: dict[str, str],
    source_name: str,
    *,
    through: pd.Timestamp = MAX_RESEARCH_DATE,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows, quarantine

    for path in sorted(cache_dir.glob("*.json")):
        d = path.stem
        if not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > through:
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            quarantine.append(
                {
                    "exchange": exchange,
                    "trade_date": d,
                    "reason": f"json_err:{exc}",
                    "raw": path.name,
                }
            )
            continue
        cursor = payload.get("o_cursor") or []
        # Aggregate totals per symbol (e.g. 沥青仓库 + 沥青厂库 -> bu)
        agg_qty: dict[str, float] = defaultdict(float)
        agg_chg: dict[str, float] = defaultdict(float)
        agg_raw: dict[str, str] = {}
        seen_any: set[str] = set()
        for rec in cursor:
            if str(rec.get("ROWSTATUS") or "").strip() != "2":
                continue
            wh = str(rec.get("WHABBRNAME") or "").strip()
            # Take grand total rows (总计$$Total), skip sub-totals like 保税商品总计/完税商品总计
            if not wh.startswith("总计"):
                continue
            varid = str(rec.get("VARID") or "").strip()
            varname = str(rec.get("VARNAME") or "").strip()
            cn_name = varname.split("$$")[0].strip()
            sym = None
            if varid:
                cand = normalize_symbol_code(varid, universe)
                if cand in allowed_syms:
                    sym = cand
            if sym is None and cn_name in cn_map:
                cand = cn_map[cn_name]
                if cand in allowed_syms:
                    sym = cand
            if sym is None:
                # Non-universe varieties (e.g. pb, sn, wr, nr, bc) -> skip if known non-universe, else quarantine
                if cn_name not in {
                    "铅",
                    "锡",
                    "线材",
                    "不锈钢",
                    "不锈钢仓库",
                    "不锈钢厂库",
                    "20号胶",
                    "国际铜",
                }:
                    quarantine.append(
                        {
                            "exchange": exchange,
                            "trade_date": d,
                            "reason": "unmapped_receipt_variety",
                            "raw": f"{varid}|{varname}",
                        }
                    )
                continue
            qty = to_float(rec.get("WRTWGHTS"))
            chg = to_float(rec.get("WRTCHANGE"))
            if pd.isna(qty):
                quarantine.append(
                    {
                        "exchange": exchange,
                        "trade_date": d,
                        "reason": "nan_receipt_qty",
                        "raw": f"{sym}|{varname}|{rec.get('WRTWGHTS')}",
                    }
                )
                continue
            agg_qty[sym] += qty
            if not pd.isna(chg):
                agg_chg[sym] += chg
            agg_raw[sym] = varid or cn_name
            seen_any.add(sym)

        avail = td + pd.Timedelta(hours=18)
        for sym in sorted(seen_any):
            rows.append(
                {
                    "trade_date": td,
                    "symbol": sym,
                    "raw_symbol": agg_raw[sym],
                    "warehouse_receipt": agg_qty[sym],
                    "receipt_chg": agg_chg[sym],
                    "available_at": avail,
                    "source": source_name,
                }
            )
    return rows, quarantine


def parse_gfex_receipts(
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
    *,
    through: pd.Timestamp = MAX_RESEARCH_DATE,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows, quarantine

    for path in sorted(cache_dir.glob("*.json")):
        d = path.stem
        if not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > through:
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            quarantine.append(
                {"exchange": "GFEX", "trade_date": d, "reason": f"json_err:{exc}", "raw": path.name}
            )
            continue
        avail = td + pd.Timedelta(hours=18)
        for rec in payload.get("data") or []:
            vname = str(rec.get("variety") or "").strip()
            vorder = str(rec.get("varietyOrder") or "").strip()
            if not vorder or not vname.endswith("小计"):
                continue
            sym = normalize_symbol_code(vorder, universe)
            if sym not in allowed_syms:
                continue
            qty = to_float(rec.get("wbillQty"))
            chg = to_float(rec.get("diff"))
            if pd.isna(qty):
                continue
            rows.append(
                {
                    "trade_date": td,
                    "symbol": sym,
                    "raw_symbol": vorder,
                    "warehouse_receipt": qty,
                    "receipt_chg": chg,
                    "available_at": avail,
                    "source": "gfex_official_wbill",
                }
            )
    return rows, quarantine


def parse_czce_receipts(
    cache_dir: Path,
    universe: dict[str, Any],
    allowed_syms: set[str],
    *,
    through: pd.Timestamp = MAX_RESEARCH_DATE,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    if not cache_dir.exists():
        return rows, quarantine

    var_re = re.compile(r"品种[:：]\s*[^A-Za-z]*([A-Za-z]{2,3})")
    # Parse .txt files first, then .xls files if no .txt for that date
    txt_dates: set[str] = set()
    for path in sorted(cache_dir.glob("*.txt")):
        d = path.stem
        if not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > through:
            continue
        txt_dates.add(d)
        raw_bytes = path.read_bytes()
        text = None
        for enc in ("utf-8-sig", "gb18030", "gbk"):
            try:
                text = raw_bytes.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        if text is None:
            quarantine.append(
                {"exchange": "CZCE", "trade_date": d, "reason": "decode_err", "raw": path.name}
            )
            continue
        avail = td + pd.Timedelta(hours=18)
        cur_sym: str | None = None
        cur_raw: str = ""
        quantities: list[int] = []
        chg_idx: int | None = None
        for ln in text.splitlines():
            s = ln.strip()
            if not s:
                continue
            if s.startswith("品种"):
                m = var_re.search(s)
                if m:
                    raw_code = m.group(1).upper()
                    cand = "TA" if raw_code == "PTA" else normalize_symbol_code(raw_code, universe)
                    cur_sym = cand if cand in allowed_syms else None
                    cur_raw = raw_code
                else:
                    cur_sym = None
                quantities = []
                chg_idx = None
                continue
            if cur_sym is None:
                continue
            parts = [p.strip() for p in s.split("|")]
            if not quantities:
                for i, p in enumerate(parts):
                    if "仓单数量" in p:
                        quantities.append(i)
                    elif "当日增减" in p or "增减" in p:
                        chg_idx = i
                continue
            if parts[0].startswith("总计") and len(parts) > max(quantities):
                qty = sum(to_float(parts[i]) for i in quantities)
                chg = (
                    to_float(parts[chg_idx])
                    if (chg_idx is not None and len(parts) > chg_idx)
                    else float("nan")
                )
                if not pd.isna(qty):
                    rows.append(
                        {
                            "trade_date": td,
                            "symbol": cur_sym,
                            "raw_symbol": cur_raw,
                            "warehouse_receipt": qty,
                            "receipt_chg": chg,
                            "available_at": avail,
                            "source": "czce_official_whsheet",
                        }
                    )
                cur_sym = None  # done with this variety

    for path in sorted(cache_dir.glob("*.xls")):
        d = path.stem
        if d in txt_dates or not re.fullmatch(r"\d{8}", d):
            continue
        td = pd.Timestamp(d)
        if td < MIN_RESEARCH_DATE or td > through:
            continue
        try:
            df = pd.read_excel(io.BytesIO(path.read_bytes()), engine="xlrd")
        except Exception as exc:
            quarantine.append(
                {"exchange": "CZCE", "trade_date": d, "reason": f"xls_err:{exc}", "raw": path.name}
            )
            continue
        avail = td + pd.Timedelta(hours=18)
        col0 = df.iloc[:, 0].astype(str).str.strip()
        starts = df.index[col0.str.startswith("品种")].tolist()
        starts.append(len(df))
        for i in range(len(starts) - 1):
            block = df.iloc[starts[i] : starts[i + 1]]
            title = str(block.iloc[0, 0])
            m = var_re.search(title)
            if not m:
                continue
            raw_code = m.group(1).upper()
            sym = normalize_symbol_code(raw_code, universe)
            if sym not in allowed_syms:
                continue
            sub = block.iloc[1:].dropna(axis=0, how="all").dropna(axis=1, how="all")
            if len(sub) < 2:
                continue
            headers = [str(x).strip() for x in sub.iloc[0].tolist()]
            qty_idx = next((idx for idx, h in enumerate(headers) if "仓单数量" in h), None)
            chg_idx = next((idx for idx, h in enumerate(headers) if "增减" in h), None)
            if qty_idx is None:
                continue
            body = sub.iloc[1:]
            tot_rows = body[body.iloc[:, 0].astype(str).str.strip().str.startswith("总计")]
            if tot_rows.empty:
                continue
            last_tot = tot_rows.iloc[-1]
            qty = to_float(last_tot.iloc[qty_idx])
            chg = to_float(last_tot.iloc[chg_idx]) if chg_idx is not None else float("nan")
            if not pd.isna(qty):
                rows.append(
                    {
                        "trade_date": td,
                        "symbol": sym,
                        "raw_symbol": raw_code,
                        "warehouse_receipt": qty,
                        "receipt_chg": chg,
                        "available_at": avail,
                        "source": "czce_official_whsheet",
                    }
                )
    return rows, quarantine


# =============================================================================
# Main Orchestrator
# =============================================================================


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Neon Phase 1 Real Futures Daily & Receipts Fetcher (2015-2023)"
    )
    parser.add_argument("--start-date", default="2015-01-01")
    parser.add_argument("--end-date", default="2023-12-31")
    parser.add_argument(
        "--exchanges",
        default="shfe,ine,gfex,czce,dce",
        help="Comma-separated exchanges: shfe,ine,gfex,czce,dce",
    )
    parser.add_argument(
        "--tasks",
        default="daily,receipts",
        help="Comma-separated tasks: daily,receipts",
    )
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--budget-seconds", type=float, default=0.0, help="0 = no limit")
    parser.add_argument(
        "--parse-only", action="store_true", help="Skip HTTP downloads, parse existing cache only"
    )
    args = parser.parse_args()

    t_start = time.time()
    deadline = (t_start + args.budget_seconds) if args.budget_seconds > 0 else None

    days = get_trading_days(args.start_date, args.end_date)
    exchanges = [x.strip().lower() for x in args.exchanges.split(",") if x.strip()]
    tasks = {x.strip().lower() for x in args.tasks.split(",") if x.strip()}

    universe = load_universe()
    syms_by_ex: dict[str, set[str]] = defaultdict(set)
    for code, meta in universe.items():
        ex = meta.exchange.upper()
        syms_by_ex[ex].add(code)

    print(
        f"Neon Phase 1: {len(days)} trading days ({days[0]}..{days[-1]}), "
        f"exchanges={exchanges}, tasks={sorted(tasks)}, workers={args.workers}",
        flush=True,
    )

    fetch_stats: dict[str, dict[str, int]] = {}
    if not args.parse_only:
        # Allocate download phases in priority order
        if "daily" in tasks:
            if "shfe" in exchanges:
                fetch_stats["shfe_daily"] = fetch_shfe_daily(days, args.workers, deadline)
            if "ine" in exchanges:
                fetch_stats["ine_daily"] = fetch_ine_daily(days, args.workers, deadline)
            if "gfex" in exchanges:
                fetch_stats["gfex_daily"] = fetch_gfex_daily(days, args.workers, deadline)
            if "czce" in exchanges:
                fetch_stats["czce_daily"] = fetch_czce_daily(days, args.workers, deadline)
            if "dce" in exchanges:
                fetch_stats["dce_sina_daily"] = fetch_dce_sina_daily(
                    sorted(syms_by_ex["DCE"]), args.workers, deadline
                )
        if "receipts" in tasks:
            if "shfe" in exchanges:
                fetch_stats["shfe_receipts"] = fetch_shfe_receipts(days, args.workers, deadline)
            if "ine" in exchanges:
                fetch_stats["ine_receipts"] = fetch_ine_receipts(days, args.workers, deadline)
            if "gfex" in exchanges:
                fetch_stats["gfex_receipts"] = fetch_gfex_receipts(days, args.workers, deadline)
            if "czce" in exchanges:
                fetch_stats["czce_receipts"] = fetch_czce_receipts(days, args.workers, deadline)

    # Parse all cached data and write standardized Parquets
    print("Parsing cached raw files and writing standardized Parquets...", flush=True)
    all_daily_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
    daily_quarantine: list[dict[str, Any]] = []

    for ex_name, parser_call in [
        (
            "SHFE",
            lambda: parse_shfe_or_ine_daily(
                "SHFE", CACHE_ROOT / "shfe_daily", universe, syms_by_ex["SHFE"]
            ),
        ),
        (
            "INE",
            lambda: parse_shfe_or_ine_daily(
                "INE", CACHE_ROOT / "ine_daily", universe, syms_by_ex["INE"]
            ),
        ),
        ("GFEX", lambda: parse_gfex_daily(CACHE_ROOT / "gfex_daily", universe, syms_by_ex["GFEX"])),
        ("CZCE", lambda: parse_czce_daily(CACHE_ROOT / "czce_daily", universe, syms_by_ex["CZCE"])),
        (
            "DCE",
            lambda: parse_dce_sina_daily(
                CACHE_ROOT / "dce_sina_daily", universe, syms_by_ex["DCE"]
            ),
        ),
    ]:
        rows_map, q_rows = parser_call()
        for sym, rlist in rows_map.items():
            all_daily_rows[sym].extend(rlist)
        daily_quarantine.extend(q_rows)

    DAILY_DIR.mkdir(parents=True, exist_ok=True)
    daily_summary: dict[str, dict[str, Any]] = {}
    total_daily_rows = 0
    for sym in sorted(universe.keys()):
        rlist = all_daily_rows.get(sym, [])
        out_path = DAILY_DIR / f"{sym}.parquet"
        if rlist:
            df_new = pd.DataFrame(rlist)
            # Final strict OOS guardrail assertion
            assert (df_new["trade_date"] >= MIN_RESEARCH_DATE).all()
            assert (df_new["trade_date"] <= MAX_RESEARCH_DATE).all()
            merged = upsert_parquet(
                out_path,
                df_new,
                pk_cols=RAW_DAILY_PK,
                schema=RAW_DAILY_SCHEMA,
                sort_cols=["trade_date", "delivery_year", "delivery_month", "contract_key"],
            )
            total_daily_rows += len(merged)
            daily_summary[sym] = {
                "exchange": universe[sym].exchange,
                "rows": int(len(merged)),
                "contracts": int(merged["contract_key"].nunique()),
                "trading_days": int(merged["trade_date"].nunique()),
                "min_date": str(merged["trade_date"].min().date()),
                "max_date": str(merged["trade_date"].max().date()),
            }
        elif out_path.exists():
            existing = pd.read_parquet(out_path)
            total_daily_rows += len(existing)
            daily_summary[sym] = {
                "exchange": universe[sym].exchange,
                "rows": int(len(existing)),
                "contracts": int(existing["contract_key"].nunique()) if not existing.empty else 0,
                "trading_days": int(existing["trade_date"].nunique()) if not existing.empty else 0,
                "min_date": str(existing["trade_date"].min().date())
                if not existing.empty
                else None,
                "max_date": str(existing["trade_date"].max().date())
                if not existing.empty
                else None,
            }

    # Parse receipts
    receipt_rows: list[dict[str, Any]] = []
    receipt_quarantine: list[dict[str, Any]] = []
    for rows_part, q_part in [
        parse_shfe_or_ine_receipts(
            "SHFE",
            CACHE_ROOT / "shfe_receipts",
            universe,
            syms_by_ex["SHFE"],
            SHFE_RECEIPT_CN_MAP,
            "shfe_official_dailystock",
        ),
        parse_shfe_or_ine_receipts(
            "INE",
            CACHE_ROOT / "ine_receipts",
            universe,
            syms_by_ex["INE"],
            INE_RECEIPT_CN_MAP,
            "ine_official_dailystock",
        ),
        parse_gfex_receipts(CACHE_ROOT / "gfex_receipts", universe, syms_by_ex["GFEX"]),
        parse_czce_receipts(CACHE_ROOT / "czce_receipts", universe, syms_by_ex["CZCE"]),
    ]:
        receipt_rows.extend(rows_part)
        receipt_quarantine.extend(q_part)

    receipt_summary: dict[str, Any] = {"total_rows": 0, "symbols": {}}
    if receipt_rows:
        df_rec = pd.DataFrame(receipt_rows)
        assert (df_rec["trade_date"] >= MIN_RESEARCH_DATE).all()
        assert (df_rec["trade_date"] <= MAX_RESEARCH_DATE).all()
        merged_rec = upsert_parquet(
            RECEIPTS_PATH,
            df_rec,
            pk_cols=WAREHOUSE_RECEIPTS_PK,
            schema=WAREHOUSE_RECEIPTS_SCHEMA,
            sort_cols=["trade_date", "symbol"],
        )
        receipt_summary["total_rows"] = int(len(merged_rec))
        receipt_summary["min_date"] = str(merged_rec["trade_date"].min().date())
        receipt_summary["max_date"] = str(merged_rec["trade_date"].max().date())
        for sym, grp in merged_rec.groupby("symbol"):
            receipt_summary["symbols"][str(sym)] = {
                "exchange": universe[str(sym)].exchange if str(sym) in universe else "",
                "rows": int(len(grp)),
                "min_date": str(grp["trade_date"].min().date()),
                "max_date": str(grp["trade_date"].max().date()),
                "source": str(grp["source"].iloc[0]),
            }
    elif RECEIPTS_PATH.exists():
        existing_rec = pd.read_parquet(RECEIPTS_PATH)
        receipt_summary["total_rows"] = int(len(existing_rec))

    # Save quarantine tables if any
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    if daily_quarantine:
        write_parquet_atomic(
            pd.DataFrame(daily_quarantine), QUARANTINE_DIR / "daily_quarantine.parquet"
        )
    if receipt_quarantine:
        write_parquet_atomic(
            pd.DataFrame(receipt_quarantine), QUARANTINE_DIR / "receipt_quarantine.parquet"
        )

    # Write manifest
    manifest = {
        "generated_at": dt.datetime.now().isoformat(timespec="seconds"),
        "research_bounds": {"min_date": "2015-01-01", "max_date": "2023-12-31"},
        "elapsed_seconds": round(time.time() - t_start, 2),
        "sources": {
            "SHFE_daily": "https://www.shfe.com.cn/data/tradedata/future/dailydata/kx{YYYYMMDD}.dat",
            "INE_daily": "https://www.ine.cn/data/tradedata/future/dailydata/kx{YYYYMMDD}.dat",
            "CZCE_daily_post_20151111": "http://www.czce.com.cn/cn/DFSStaticFiles/Future/{YYYY}/{YYYYMMDD}/FutureDataDaily.txt",
            "CZCE_daily_pre_20151112": "http://www.czce.com.cn/cn/exchange/{YYYY}/datadaily/{YYYYMMDD}.txt",
            "GFEX_daily": "http://www.gfex.com.cn/u/interfacesWebTiDayQuotes/loadList",
            "DCE_daily_fallback": "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var%20_{CODE}=/InnerFuturesNewService.getDailyKLine (official dce.com.cn blocked HTTP 412 anti-bot)",
            "SHFE_receipts": "https://www.shfe.com.cn/data/tradedata/future/dailydata/{YYYYMMDD}dailystock.dat",
            "INE_receipts": "https://www.ine.cn/data/tradedata/future/dailydata/{YYYYMMDD}dailystock.dat",
            "GFEX_receipts": "http://www.gfex.com.cn/u/interfacesWebTdWbillWeeklyQuotes/loadList",
            "CZCE_receipts": "http://www.czce.com.cn/cn/DFSStaticFiles/Future/{YYYY}/{YYYYMMDD}/FutureDataWhsheet.{txt|xls}",
            "DCE_receipts": "UNRESOLVED: official dce.com.cn blocked HTTP 412 anti-bot (瑞数); EastMoney futures_inventory_em only serves recent ~67 days (2026 OOS, excluded)",
        },
        "fetch_stats": fetch_stats,
        "daily_total_rows": total_daily_rows,
        "daily_symbols_covered": len(daily_summary),
        "daily_symbols_total_universe": len(universe),
        "daily_summary": daily_summary,
        "receipts_summary": receipt_summary,
        "quarantine_counts": {
            "daily": len(daily_quarantine),
            "receipts": len(receipt_quarantine),
        },
    }
    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_bytes(
        MANIFEST_PATH, json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    )

    print(
        f"DONE in {time.time() - t_start:.1f}s | daily_rows={total_daily_rows} "
        f"({len(daily_summary)}/{len(universe)} symbols) | receipt_rows={receipt_summary['total_rows']} "
        f"| quarantine=(daily:{len(daily_quarantine)}, receipts:{len(receipt_quarantine)})",
        flush=True,
    )


if __name__ == "__main__":
    main()
