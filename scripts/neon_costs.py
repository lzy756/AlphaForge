"""Fetch verifiable historical Chinese commodity futures exchange costs (2015-2023).

Strictly non-interactive, read-only with respect to existing project files, and
restricted to public official exchange settlement parameter endpoints for
2015-01-01 through 2023-12-31 (never fetches 2024+ OOS data, never backfills
historical gaps with current rates, never bypasses anti-bot challenges, and
never writes data/processed/trading_costs.parquet).

Outputs are written exclusively under data/raw/neon_costs/.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import akshare as ak
import pandas as pd
import requests
import yaml
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = Path(__file__).resolve().parents[1]
UNIVERSE_PATH = ROOT / "config" / "universe.yaml"
OUT_DIR = ROOT / "data" / "raw" / "neon_costs"
EVIDENCE_DIR = OUT_DIR / "evidence"

START_DATE = "2015-01-01"
END_DATE = "2023-12-31"
OOS_BOUNDARY = "2024-01-01"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
}

CONTRACT_COLUMNS = [
    "trade_date",
    "exchange",
    "symbol",
    "contract_id",
    "settle_price",
    "fee_mode",
    "open_fixed_cny",
    "close_fixed_cny",
    "open_rate",
    "close_rate",
    "close_today_fixed_cny",
    "close_today_rate",
    "close_today_note",
    "margin_rate",
    "spec_long_margin_rate",
    "spec_short_margin_rate",
    "hedge_long_margin_rate",
    "hedge_short_margin_rate",
    "source_url",
]


def make_session(pool_size: int = 24) -> requests.Session:
    session = requests.Session()
    session.headers.update(HEADERS)
    retry = Retry(
        total=3,
        backoff_factor=0.4,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size, max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def load_universe_symbols() -> dict[str, dict[str, Any]]:
    with UNIVERSE_PATH.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    return raw["symbols"]


def get_trading_dates(start: str, end: str) -> list[str]:
    if start < "2015-01-01" or end >= OOS_BOUNDARY:
        raise ValueError(f"Date range {start}..{end} violates 2015-2023 in-sample boundary")
    cal = ak.calendar_trade_date_hist_sina()
    s = pd.to_datetime(cal["trade_date"])
    s = s[(s >= pd.Timestamp(start)) & (s <= pd.Timestamp(end))].sort_values()
    return s.dt.strftime("%Y%m%d").tolist()


def to_float(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    txt = str(val).strip().replace(",", "").replace("%", "")
    if not txt or txt in {"-", "--", "N/A", "null", "None"}:
        return None
    try:
        return float(txt)
    except ValueError:
        return None


def parse_shfe_ine_payload(
    trade_date: str,
    exchange: str,
    url: str,
    payload: dict[str, Any],
    allowed_symbols: set[str],
) -> list[dict[str, Any]]:
    rows = payload.get("o_cursor") or []
    out: list[dict[str, Any]] = []
    td = f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:8]}"
    for r in rows:
        inst = str(r.get("INSTRUMENTID") or "").strip()
        if not inst or not re.match(r"^[A-Za-z]+\d+$", inst):
            continue
        m = re.match(r"^([A-Za-z]+)", inst)
        if not m:
            continue
        sym = m.group(1).lower()
        if sym not in allowed_symbols:
            continue
        # Official SHFE/INE frontend definition:
        # TRADEFEERATIO is in per-mille (‰), TRADEFEEUNIT is in CNY/lot (元/手).
        # SPECLONGMARGINRATIO / SPECSHORTMARGINRATIO are decimals (0.07 = 7%).
        fee_permille = to_float(r.get("TRADEFEERATIO")) or 0.0
        fee_unit = to_float(r.get("TRADEFEEUNIT")) or 0.0
        open_rate = fee_permille * 1e-3
        open_fixed = fee_unit
        if open_fixed > 0 and open_rate > 0:
            fee_mode = "mixed"
        elif open_rate > 0:
            fee_mode = "rate"
        elif open_fixed > 0:
            fee_mode = "fixed"
        else:
            fee_mode = "zero_or_unknown"

        spec_long = to_float(r.get("SPECLONGMARGINRATIO"))
        spec_short = to_float(r.get("SPECSHORTMARGINRATIO"))
        hedge_long = to_float(r.get("HEDGLONGMARGINRATIO"))
        hedge_short = to_float(r.get("HEDGSHORTMARGINRATIO"))
        margins = [x for x in (spec_long, spec_short) if x is not None]
        margin_rate = max(margins) if margins else None

        is_unitoday = r.get("ISUNITODAY")
        ct_note = (
            f"js_dat_no_close_today_field;ISUNITODAY={is_unitoday}"
            if is_unitoday is not None
            else "js_dat_no_close_today_field"
        )
        out.append(
            {
                "trade_date": td,
                "exchange": exchange,
                "symbol": sym,
                "contract_id": inst,
                "settle_price": to_float(r.get("SETTLEMENTPRICE")),
                "fee_mode": fee_mode,
                "open_fixed_cny": open_fixed,
                "close_fixed_cny": open_fixed,
                "open_rate": open_rate,
                "close_rate": open_rate,
                "close_today_fixed_cny": None,
                "close_today_rate": None,
                "close_today_note": ct_note,
                "margin_rate": margin_rate,
                "spec_long_margin_rate": spec_long,
                "spec_short_margin_rate": spec_short,
                "hedge_long_margin_rate": hedge_long,
                "hedge_short_margin_rate": hedge_short,
                "source_url": url,
            }
        )
    return out


def fetch_shfe_ine_day(
    session: requests.Session,
    exchange: str,
    trade_date: str,
    allowed_symbols: set[str],
    save_raw_dates: set[str],
) -> tuple[str, int, list[dict[str, Any]], dict[str, Any] | None]:
    host = "www.shfe.com.cn" if exchange == "SHFE" else "www.ine.cn"
    url = f"https://{host}/data/tradedata/future/dailydata/js{trade_date}.dat"
    try:
        resp = session.get(url, timeout=12)
    except Exception:
        return trade_date, -1, [], None
    if resp.status_code != 200:
        return trade_date, resp.status_code, [], None
    raw_bytes = resp.content
    evidence_meta = None
    if trade_date in save_raw_dates:
        fname = f"{exchange.lower()}_js{trade_date}.dat"
        (EVIDENCE_DIR / fname).write_bytes(raw_bytes)
        evidence_meta = {
            "exchange": exchange,
            "trade_date": trade_date,
            "file": f"evidence/{fname}",
            "url": url,
            "bytes": len(raw_bytes),
            "sha256": sha256_bytes(raw_bytes),
        }
    try:
        payload = resp.json()
    except Exception:
        return trade_date, -2, [], evidence_meta
    rows = parse_shfe_ine_payload(trade_date, exchange, url, payload, allowed_symbols)
    return trade_date, 200, rows, evidence_meta


def parse_czce_text(
    trade_date: str,
    url: str,
    text: str,
    allowed_symbols: set[str],
) -> list[dict[str, Any]]:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    header_idx = None
    for idx, ln in enumerate(lines[:5]):
        if "|" in ln and "合约代码" in ln:
            header_idx = idx
            break
    if header_idx is None:
        return []
    cols = [c.strip() for c in lines[header_idx].split("|")]
    col_map = {name: i for i, name in enumerate(cols)}
    td = f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:8]}"
    out: list[dict[str, Any]] = []

    def get_cell(parts: list[str], candidates: list[str]) -> str | None:
        for c in candidates:
            idx = col_map.get(c)
            if idx is not None and idx < len(parts):
                return parts[idx].strip()
        return None

    has_ct_half_col = "平今手续费减半" in col_map
    ct_col_name = next(
        (c for c in ("日内平今仓交易手续费", "平今仓手续费", "平今手续费减半") if c in col_map),
        "",
    )

    for ln in lines[header_idx + 1 :]:
        if "|" not in ln:
            continue
        parts = [p.strip() for p in ln.split("|")]
        inst = parts[col_map["合约代码"]] if col_map["合约代码"] < len(parts) else ""
        if not inst or not re.match(r"^[A-Za-z]+\d+$", inst):
            continue
        m = re.match(r"^([A-Za-z]+)", inst)
        if not m:
            continue
        sym = m.group(1).upper()
        if sym not in allowed_symbols:
            continue

        settle_price = to_float(get_cell(parts, ["当日结算价"]))
        # Margin columns evolved: buy/sell margin(%) in 2015-2019 -> single margin(%) in 2020-2023
        m_single = to_float(get_cell(parts, ["交易保证金率(%)"]))
        m_buy = to_float(get_cell(parts, ["买交易保证金率(%)"]))
        m_sell = to_float(get_cell(parts, ["卖交易保证金率(%)"]))
        if m_single is not None:
            spec_long = m_single / 100.0
            spec_short = m_single / 100.0
        else:
            spec_long = (m_buy / 100.0) if m_buy is not None else None
            spec_short = (m_sell / 100.0) if m_sell is not None else None
        margins = [x for x in (spec_long, spec_short) if x is not None]
        margin_rate = max(margins) if margins else None

        fee_val = to_float(get_cell(parts, ["交易手续费"]))
        fee_type_raw = get_cell(parts, ["手续费收取方式"]) or ""
        # CZCE added 手续费收取方式 in 2023; prior to 2023 all listed CZCE commodity futures
        # in our universe were charged fixed CNY/lot (绝对值). When 手续费收取方式 == 比例值,
        # CZCE reports rate in ten-thousandths (万分之X, i.e., * 1e-4).
        is_ratio = "比例" in fee_type_raw
        if is_ratio:
            fee_mode = "rate"
            open_fixed = 0.0
            open_rate = (fee_val * 1e-4) if fee_val is not None else None
        else:
            fee_mode = "fixed"
            open_fixed = fee_val
            open_rate = 0.0

        ct_raw = get_cell(parts, ["日内平今仓交易手续费", "平今仓手续费", "平今手续费减半"])
        ct_fixed = None
        ct_rate = None
        ct_note = f"{ct_col_name}={ct_raw}" if ct_col_name else ""
        if has_ct_half_col:
            # 2015-09-21 to 2017: column literally named '平今手续费减半' with Y/N
            if ct_raw == "Y" and fee_val is not None:
                ct_fixed = fee_val * 0.5
                ct_rate = 0.0
            elif ct_raw == "N" and fee_val is not None:
                ct_fixed = fee_val
                ct_rate = 0.0
        else:
            ct_num = to_float(ct_raw)
            if ct_num is not None:
                if is_ratio:
                    ct_fixed = 0.0
                    ct_rate = ct_num * 1e-4
                else:
                    ct_fixed = ct_num
                    ct_rate = 0.0

        out.append(
            {
                "trade_date": td,
                "exchange": "CZCE",
                "symbol": sym,
                "contract_id": inst,
                "settle_price": settle_price,
                "fee_mode": fee_mode,
                "open_fixed_cny": open_fixed,
                "close_fixed_cny": open_fixed,
                "open_rate": open_rate,
                "close_rate": open_rate,
                "close_today_fixed_cny": ct_fixed,
                "close_today_rate": ct_rate,
                "close_today_note": ct_note,
                "margin_rate": margin_rate,
                "spec_long_margin_rate": spec_long,
                "spec_short_margin_rate": spec_short,
                "hedge_long_margin_rate": None,
                "hedge_short_margin_rate": None,
                "source_url": url,
            }
        )
    return out


def fetch_czce_day(
    session: requests.Session,
    trade_date: str,
    allowed_symbols: set[str],
    save_raw_dates: set[str],
) -> tuple[str, int, list[dict[str, Any]], dict[str, Any] | None]:
    url = (
        f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/"
        f"{trade_date[:4]}/{trade_date}/FutureDataClearParams.txt"
    )
    try:
        resp = session.get(url, timeout=12)
    except Exception:
        return trade_date, -1, [], None
    if resp.status_code != 200:
        return trade_date, resp.status_code, [], None
    raw_bytes = resp.content
    evidence_meta = None
    if trade_date in save_raw_dates:
        fname = f"czce_FutureDataClearParams_{trade_date}.txt"
        (EVIDENCE_DIR / fname).write_bytes(raw_bytes)
        evidence_meta = {
            "exchange": "CZCE",
            "trade_date": trade_date,
            "file": f"evidence/{fname}",
            "url": url,
            "bytes": len(raw_bytes),
            "sha256": sha256_bytes(raw_bytes),
        }
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        text = raw_bytes.decode("gbk", errors="replace")
    rows = parse_czce_text(trade_date, url, text, allowed_symbols)
    return trade_date, 200, rows, evidence_meta


def fetch_gfex_day(
    session: requests.Session,
    trade_date: str,
    allowed_symbols: set[str],
    save_raw_dates: set[str],
) -> tuple[str, int, list[dict[str, Any]], dict[str, Any] | None]:
    url = "http://www.gfex.com.cn/u/interfacesWebTiFutAndOptSettle/loadList"
    try:
        resp = session.post(url, data={"trade_date": trade_date, "trade_type": "0"}, timeout=12)
    except Exception:
        return trade_date, -1, [], None
    if resp.status_code != 200:
        return trade_date, resp.status_code, [], None
    raw_bytes = resp.content
    try:
        payload = resp.json()
    except Exception:
        return trade_date, -2, [], None
    data_list = payload.get("data") or []
    if not data_list:
        return trade_date, 204, [], None

    evidence_meta = None
    if trade_date in save_raw_dates:
        fname = f"gfex_settle_{trade_date}.json"
        (EVIDENCE_DIR / fname).write_bytes(raw_bytes)
        evidence_meta = {
            "exchange": "GFEX",
            "trade_date": trade_date,
            "file": f"evidence/{fname}",
            "url": f"{url}?trade_date={trade_date}&trade_type=0",
            "bytes": len(raw_bytes),
            "sha256": sha256_bytes(raw_bytes),
        }

    td = f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:8]}"
    out: list[dict[str, Any]] = []
    for item in data_list:
        inst = str(item.get("contractId") or "").strip()
        if not inst or "-" in inst:
            continue
        sym = str(item.get("varietyOrder") or "").strip().lower()
        if sym not in allowed_symbols:
            continue
        style = str(item.get("style") or "").strip()
        is_ratio = "比例" in style
        # Official GFEX ywcs.js specification:
        # '绝对值' -> CNY/lot (元/手); '比例值' -> ten-thousandths (万分之X, * 1e-4).
        open_v = to_float(item.get("openFee"))
        offset_v = to_float(item.get("offsetFee"))
        short_open_v = to_float(item.get("shortOpenFee"))
        short_offset_v = to_float(item.get("shortOffsetFee"))

        if is_ratio:
            fee_mode = "rate"
            open_fixed = 0.0
            close_fixed = 0.0
            open_rate = (open_v * 1e-4) if open_v is not None else None
            close_rate = (offset_v * 1e-4) if offset_v is not None else None
            ct_fixed = 0.0
            ct_rate = (short_offset_v * 1e-4) if short_offset_v is not None else None
        else:
            fee_mode = "fixed"
            open_fixed = open_v
            close_fixed = offset_v
            open_rate = 0.0
            close_rate = 0.0
            ct_fixed = short_offset_v
            ct_rate = 0.0

        spec_long = to_float(item.get("specBuyRate"))
        spec_short = to_float(item.get("specSellRate"))
        hedge_long = to_float(item.get("hedgeBuyRate"))
        hedge_short = to_float(item.get("hedgeSellRate"))
        margins = [x for x in (spec_long, spec_short) if x is not None]
        margin_rate = max(margins) if margins else None

        out.append(
            {
                "trade_date": td,
                "exchange": "GFEX",
                "symbol": sym,
                "contract_id": inst,
                "settle_price": to_float(item.get("clearPrice")),
                "fee_mode": fee_mode,
                "open_fixed_cny": open_fixed,
                "close_fixed_cny": close_fixed,
                "open_rate": open_rate,
                "close_rate": close_rate,
                "close_today_fixed_cny": ct_fixed,
                "close_today_rate": ct_rate,
                "close_today_note": f"style={style};shortOpenFee={short_open_v};shortOffsetFee={short_offset_v}",
                "margin_rate": margin_rate,
                "spec_long_margin_rate": spec_long,
                "spec_short_margin_rate": spec_short,
                "hedge_long_margin_rate": hedge_long,
                "hedge_short_margin_rate": hedge_short,
                "source_url": f"{url} (POST trade_date={trade_date}&trade_type=0)",
            }
        )
    return trade_date, 200, out, evidence_meta


def collect_exchange_evidence(session: requests.Session) -> list[dict[str, Any]]:
    """Archive official unit definitions, notice indexes, and DCE HTTP 412 evidence."""
    items: list[dict[str, Any]] = []

    # 1. GFEX official unit specification from ywcs.js
    try:
        r = session.get("http://www.gfex.com.cn/gfex/xhtml/js/ywcs.js", timeout=10)
        if r.status_code == 200:
            lines = [
                ln.strip()
                for ln in r.content.decode("utf-8", errors="replace").splitlines()
                if any(
                    k in ln
                    for k in [
                        "万分之",
                        "openFee",
                        "offsetFee",
                        "shortOpenFee",
                        "shortOffsetFee",
                        "specBuyRate",
                        "interfacesWebTiFutAndOptSettle",
                    ]
                )
            ]
            txt = "\n".join(lines).encode("utf-8")
            p = EVIDENCE_DIR / "gfex_official_unit_spec_from_ywcs_js.txt"
            p.write_bytes(txt)
            items.append(
                {
                    "exchange": "GFEX",
                    "kind": "unit_specification",
                    "file": f"evidence/{p.name}",
                    "url": "http://www.gfex.com.cn/gfex/xhtml/js/ywcs.js",
                    "sha256": sha256_bytes(txt),
                }
            )
    except Exception:
        pass

    # 2. SHFE official frontend column unit labels from dailyandweeklydata page
    try:
        r = session.get("https://www.shfe.com.cn/reports/tradedata/dailyandweeklydata/", timeout=10)
        if r.status_code == 200:
            body = r.content.decode("utf-8", errors="replace")
            matches = re.findall(
                r'prop="(?:TRADEFEERATIO|TRADEFEEUNIT|SPECLONGMARGINRATIO|SPECSHORTMARGINRATIO)"[^\n]{0,200}',
                body,
            )
            txt = "\n".join(matches[:24]).encode("utf-8")
            p = EVIDENCE_DIR / "shfe_official_unit_spec_from_dailydata_html.txt"
            p.write_bytes(txt)
            items.append(
                {
                    "exchange": "SHFE",
                    "kind": "unit_specification",
                    "file": f"evidence/{p.name}",
                    "url": "https://www.shfe.com.cn/reports/tradedata/dailyandweeklydata/",
                    "sha256": sha256_bytes(txt),
                }
            )
    except Exception:
        pass

    # 3. SHFE monthly settlement parameter adjustment notices (2015-2023 index)
    try:
        notices: list[dict[str, str]] = []
        base = "https://www.shfe.com.cn/reports/businessdata/adjtomonthlysettlementprm/"
        for page in range(1, 10):
            url = base if page == 1 else f"{base}index_{page}.html"
            r = session.get(url, timeout=10)
            if r.status_code != 200:
                break
            body = r.content.decode("utf-8", errors="replace")
            found = re.findall(r'href="(\./(\d{6})/t\d+_\d+\.html)"[^>]*>([^<]+)<', body)
            for rel, ym, title in found:
                yr = int(ym[:4])
                if 2015 <= yr <= 2023:
                    notices.append(
                        {
                            "publish_ym": ym,
                            "title": title.strip(),
                            "url": base + rel.lstrip("./"),
                        }
                    )
            if found and all(int(ym[:4]) < 2015 for _, ym, _ in found):
                break
        if notices:
            # Deduplicate while preserving order
            seen: set[str] = set()
            dedup = []
            for n in notices:
                if n["url"] not in seen:
                    seen.add(n["url"])
                    dedup.append(n)
            raw_json = json.dumps(dedup, ensure_ascii=False, indent=2).encode("utf-8")
            p = EVIDENCE_DIR / "shfe_monthly_settlement_adj_notices_2015_2023.json"
            p.write_bytes(raw_json)
            items.append(
                {
                    "exchange": "SHFE",
                    "kind": "official_notice_index",
                    "count": len(dedup),
                    "file": f"evidence/{p.name}",
                    "url": base,
                    "sha256": sha256_bytes(raw_json),
                }
            )
    except Exception:
        pass

    # 4. DCE non-bypassed HTTP 412 probe evidence
    dce_checks = []
    for u in [
        "http://www.dce.com.cn/dce/channel/list/180.html",
        "http://www.dce.com.cn/dcereport/publicweb/tradepara/dayTradPara",
        "http://www.dce.com.cn/dcereport/publicweb/dailystat/settleParam",
    ]:
        try:
            r = session.get(u, timeout=8)
            dce_checks.append(
                {
                    "url": u,
                    "http_status": r.status_code,
                    "content_length": len(r.content),
                    "note": "HTTP 412 RuiShu anti-bot JS challenge; not bypassed per policy"
                    if r.status_code == 412
                    else f"HTTP {r.status_code}",
                }
            )
        except Exception as exc:
            dce_checks.append({"url": u, "error": str(exc)})
    dce_bytes = json.dumps(dce_checks, ensure_ascii=False, indent=2).encode("utf-8")
    p = EVIDENCE_DIR / "dce_probe_evidence.json"
    p.write_bytes(dce_bytes)
    items.append(
        {
            "exchange": "DCE",
            "kind": "access_block_evidence",
            "file": f"evidence/{p.name}",
            "sha256": sha256_bytes(dce_bytes),
        }
    )
    return items


def build_symbol_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate contract-level records to daily symbol diagnostics (NOT formal trading_costs.parquet).

    Near-delivery contracts carry elevated exchange margins (often 15%-20%) and occasionally
    different fees; therefore we expose min/median/max across contracts AND the contract_id
    with minimum margin (typically active non-delivery months) for auditability. Phase 2 should
    join the contract-level table directly on (trade_date, dominant_contract_key).
    """
    if df.empty:
        return pd.DataFrame()
    grouped = (
        df.groupby(["trade_date", "exchange", "symbol"], as_index=False)
        .agg(
            contract_count=("contract_id", "nunique"),
            fee_modes=("fee_mode", lambda s: ",".join(sorted(set(s.dropna())))),
            open_fixed_min=("open_fixed_cny", "min"),
            open_fixed_median=("open_fixed_cny", "median"),
            open_fixed_max=("open_fixed_cny", "max"),
            open_rate_min=("open_rate", "min"),
            open_rate_median=("open_rate", "median"),
            open_rate_max=("open_rate", "max"),
            close_today_fixed_min=("close_today_fixed_cny", "min"),
            close_today_fixed_max=("close_today_fixed_cny", "max"),
            close_today_rate_min=("close_today_rate", "min"),
            close_today_rate_max=("close_today_rate", "max"),
            margin_rate_min=("margin_rate", "min"),
            margin_rate_median=("margin_rate", "median"),
            margin_rate_max=("margin_rate", "max"),
        )
        .sort_values(["trade_date", "exchange", "symbol"])
    )
    return grouped


def run(start: str, end: str, workers: int) -> None:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    universe = load_universe_symbols()
    by_exch: dict[str, set[str]] = {}
    for sym, meta in universe.items():
        exch = meta["exchange"].upper()
        norm = sym.upper() if exch == "CZCE" else sym.lower()
        by_exch.setdefault(exch, set()).add(norm)

    dates = get_trading_dates(start, end)
    # Save trading calendar (strictly 2015-2023) with calendar gap >= 3 days flag
    cal_df = pd.DataFrame({"trade_date": pd.to_datetime(dates, format="%Y%m%d")})
    cal_df["next_trade_date"] = cal_df["trade_date"].shift(-1)
    cal_df["calendar_gap_to_next_day"] = (cal_df["next_trade_date"] - cal_df["trade_date"]).dt.days
    cal_df["is_before_multi_day_holiday"] = cal_df["calendar_gap_to_next_day"] >= 4
    cal_df["trade_date"] = cal_df["trade_date"].dt.strftime("%Y-%m-%d")
    cal_df["next_trade_date"] = cal_df["next_trade_date"].dt.strftime("%Y-%m-%d")
    cal_df.to_csv(OUT_DIR / "trading_calendar_2015_2023.csv", index=False)

    session = make_session(pool_size=max(24, workers * 2))

    # Official exchange launch / archive start boundaries (strictly within 2015-2023):
    # SHFE: all dates 2015-01-05..2023-12-29
    # INE: launched 2018-03-26 (sc)
    # CZCE: DFSStaticFiles archive begins 2015-09-21
    # GFEX: launched 2022-12-22 (si)
    exch_dates = {
        "SHFE": [d for d in dates if d >= "20150105"],
        "INE": [d for d in dates if d >= "20180326"],
        "CZCE": [d for d in dates if d >= "20150921"],
        "GFEX": [d for d in dates if d >= "20221222"],
    }
    raw_evidence_dates = {
        "SHFE": {"20150105", "20190603", "20231229"},
        "INE": {"20180326", "20200622", "20231229"},
        "CZCE": {
            "20150921",
            "20180102",
            "20200102",
            "20210104",
            "20220104",
            "20230103",
            "20231229",
        },
        "GFEX": {"20221222", "20230721", "20231229"},
    }

    print(
        "Fetching 2015-2023 daily settlement parameters: "
        + ", ".join(f"{k}={len(v)} days" for k, v in exch_dates.items()),
        flush=True,
    )

    all_rows: dict[str, list[dict[str, Any]]] = {k: [] for k in exch_dates}
    status_counts: dict[str, dict[str, int]] = {k: {} for k in exch_dates}
    failed_dates: dict[str, list[str]] = {k: [] for k in exch_dates}
    evidence_files: list[dict[str, Any]] = []

    tasks = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for exch, dlist in exch_dates.items():
            allowed = by_exch.get(exch, set())
            save_set = raw_evidence_dates[exch]
            for d in dlist:
                if exch in ("SHFE", "INE"):
                    fut = pool.submit(fetch_shfe_ine_day, session, exch, d, allowed, save_set)
                elif exch == "CZCE":
                    fut = pool.submit(fetch_czce_day, session, d, allowed, save_set)
                else:
                    fut = pool.submit(fetch_gfex_day, session, d, allowed, save_set)
                tasks.append((exch, fut))

        for exch, fut in tasks:
            d, code, rows, ev = fut.result()
            k = str(code)
            status_counts[exch][k] = status_counts[exch].get(k, 0) + 1
            if code == 200 and rows:
                all_rows[exch].extend(rows)
            elif code != 200:
                failed_dates[exch].append(d)
            if ev:
                evidence_files.append(ev)

    # Collect unit specs, notices, and DCE block evidence
    evidence_files.extend(collect_exchange_evidence(session))

    # Write per-exchange and combined parquet files
    dfs: list[pd.DataFrame] = []
    file_stats: dict[str, dict[str, Any]] = {}
    for exch, fname in [
        ("SHFE", "shfe_contract_costs_2015_2023.parquet"),
        ("INE", "ine_contract_costs_2018_2023.parquet"),
        ("CZCE", "czce_contract_costs_2015_2023.parquet"),
        ("GFEX", "gfex_contract_costs_2022_2023.parquet"),
    ]:
        df = pd.DataFrame(all_rows[exch], columns=CONTRACT_COLUMNS)
        if not df.empty:
            df = df.sort_values(["trade_date", "symbol", "contract_id"]).reset_index(drop=True)
            # Enforce strict <= 2023-12-31 boundary
            assert df["trade_date"].max() <= END_DATE, f"OOS leak detected in {exch}"
            assert df["trade_date"].min() >= START_DATE, f"Pre-2015 leak detected in {exch}"
        out_path = OUT_DIR / fname
        df.to_parquet(out_path, engine="pyarrow", index=False)
        dfs.append(df)
        file_stats[exch] = {
            "file": fname,
            "rows": int(len(df)),
            "unique_dates": int(df["trade_date"].nunique()) if not df.empty else 0,
            "unique_symbols": int(df["symbol"].nunique()) if not df.empty else 0,
            "min_date": str(df["trade_date"].min()) if not df.empty else None,
            "max_date": str(df["trade_date"].max()) if not df.empty else None,
            "http_status_counts": status_counts[exch],
            "failed_date_count": len(failed_dates[exch]),
            "failed_dates_sample": sorted(failed_dates[exch])[:15],
        }

    combined = pd.concat([d for d in dfs if not d.empty], ignore_index=True)
    combined = combined.sort_values(
        ["trade_date", "exchange", "symbol", "contract_id"]
    ).reset_index(drop=True)
    combined.to_parquet(
        OUT_DIR / "all_exchanges_contract_costs_2015_2023.parquet",
        engine="pyarrow",
        index=False,
    )

    sym_summary = build_symbol_summary(combined)
    sym_summary.to_parquet(
        OUT_DIR / "symbol_daily_costs_summary_2015_2023.parquet",
        engine="pyarrow",
        index=False,
    )

    # Build 48-symbol universe coverage report
    cov_rows = []
    for sym, meta in universe.items():
        exch = meta["exchange"].upper()
        norm = sym.upper() if exch == "CZCE" else sym.lower()
        sub = combined[(combined["exchange"] == exch) & (combined["symbol"] == norm)]
        if not sub.empty:
            first_d = str(sub["trade_date"].min())
            last_d = str(sub["trade_date"].max())
            n_days = int(sub["trade_date"].nunique())
            n_rows = int(len(sub))
            ct_cov = int(
                (sub["close_today_fixed_cny"].notna() | sub["close_today_rate"].notna()).sum()
            )
            fee_modes = ",".join(sorted(set(sub["fee_mode"].dropna())))
            if exch == "CZCE" and first_d == "2015-09-21":
                gap = (
                    "Missing 2015-01-05..2015-09-18 (CZCE DFSStaticFiles archive begins 2015-09-21)"
                )
            elif exch in ("SHFE", "INE"):
                gap = "No close-today discount field in daily js{date}.dat (standard fee + margin fully covered)"
            else:
                gap = "None within listed period"
            status = "verified_official_daily"
        else:
            first_d, last_d, n_days, n_rows, ct_cov, fee_modes = None, None, 0, 0, 0, ""
            if exch == "DCE":
                status = "gap_dce_http412_antibot"
                gap = "DCE official site returns HTTP 412 RuiShu JS challenge; not bypassed per policy"
            else:
                status = "missing"
                gap = "No rows returned"
        cov_rows.append(
            {
                "symbol": sym,
                "name": meta["name"],
                "exchange": exch,
                "sector": meta["sector"],
                "status": status,
                "first_date": first_d,
                "last_date": last_d,
                "covered_trading_days": n_days,
                "contract_day_rows": n_rows,
                "fee_modes_observed": fee_modes,
                "close_today_numeric_rows": ct_cov,
                "gap_or_limitation": gap,
            }
        )
    cov_df = pd.DataFrame(cov_rows)
    cov_df.to_csv(OUT_DIR / "coverage_by_symbol.csv", index=False, encoding="utf-8-sig")

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(time.time() - t0, 2),
        "research_window": {"start": start, "end": end, "oos_excluded_from": OOS_BOUNDARY},
        "universe_symbol_count": len(universe),
        "covered_symbol_count": int((cov_df["status"] == "verified_official_daily").sum()),
        "gap_symbol_count": int((cov_df["status"] != "verified_official_daily").sum()),
        "total_contract_day_rows": int(len(combined)),
        "exchanges": file_stats,
        "dce_gap": {
            "symbol_count": len(by_exch.get("DCE", set())),
            "symbols": sorted(by_exch.get("DCE", set())),
            "reason": "dce.com.cn web/API endpoints return HTTP 412 (RuiShu anti-bot challenge). Not bypassed per compliance rules; current fee rates not backfilled.",
        },
        "unit_verification": {
            "SHFE": "TRADEFEERATIO in per-mille (‰, multiplied by 1e-3 for decimal rate); TRADEFEEUNIT in CNY/lot; SPECLONGMARGINRATIO/SPECSHORTMARGINRATIO already decimal (0.07 = 7%). Verified from shfe.com.cn/reports/tradedata/dailyandweeklydata/.",
            "INE": "Identical schema to SHFE (TRADEFEERATIO in ‰, TRADEFEEUNIT in CNY/lot, margin ratios decimal).",
            "CZCE": "Margin in % (divided by 100 for decimal). When 手续费收取方式 == 比例值 (introduced 2023), fee & close-today fee are in ten-thousandths (万分之X, multiplied by 1e-4); when 绝对值 (and pre-2023), CNY/lot. 2015-09-21..2017 used 平今手续费减半 (Y/N); 2018+ explicit numeric close-today fee.",
            "GFEX": "Verified from gfex.com.cn/gfex/xhtml/js/ywcs.js: style == 比例值 is ten-thousandths (万分之X, * 1e-4), 绝对值 is CNY/lot. openFee=开仓, offsetFee=平仓(平昨), shortOpenFee=短线开仓, shortOffsetFee=短线平仓(平今), specBuyRate/specSellRate=投机保证金率(decimal).",
        },
        "evidence_files": evidence_files,
        "notes": [
            "Formal data/processed/trading_costs.parquet is NOT modified or created.",
            "No current fee rates were used to backfill historical dates.",
            "No OOS (2024+) data was accessed or stored.",
            "Phase 2 daily backtest should join all_exchanges_contract_costs_2015_2023.parquet on (trade_date, dominant_contract_key) once Phase 1 signal_bars and DCE/CZCE-2015H1 gaps are resolved.",
        ],
    }
    (OUT_DIR / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    # Human-readable README inside data/raw/neon_costs/
    readme_lines = [
        "# Historical Futures Exchange Transaction Costs (2015-2023, Raw Verified Staging)",
        "",
        f"- Generated UTC: `{manifest['generated_at_utc']}`",
        f"- Research Window: `{start}` to `{end}` (strictly excludes 2024+ OOS)",
        f"- Covered Universe Symbols: **{manifest['covered_symbol_count']} / {manifest['universe_symbol_count']}**",
        f"- Total Contract-Day Records: **{manifest['total_contract_day_rows']:,}**",
        "- Formal `data/processed/trading_costs.parquet`: **NOT written** (staging only)",
        "",
        "## Exchange Coverage Summary",
        "",
        "| Exchange | Symbols Covered | Date Range | Trading Days | Contract-Day Rows | Close-Today (平今) | Primary Source |",
        "| --- | ---: | --- | ---: | ---: | --- | --- |",
    ]
    exch_meta = {
        "SHFE": (
            "14",
            "Not in daily `js*.dat` (monthly adj notices indexed)",
            "`https://www.shfe.com.cn/data/tradedata/future/dailydata/js{YYYYMMDD}.dat`",
        ),
        "INE": (
            "2",
            "Not in daily `js*.dat`",
            "`https://www.ine.cn/data/tradedata/future/dailydata/js{YYYYMMDD}.dat`",
        ),
        "CZCE": (
            "14",
            "Explicit (`平今手续费减半` 2015-2017; numeric 2018-2023)",
            "`http://www.czce.com.cn/cn/DFSStaticFiles/Future/{YYYY}/{YYYYMMDD}/FutureDataClearParams.txt`",
        ),
        "GFEX": (
            "2",
            "Explicit (`shortOpenFee` / `shortOffsetFee`)",
            "`POST http://www.gfex.com.cn/u/interfacesWebTiFutAndOptSettle/loadList`",
        ),
    }
    for exch in ("SHFE", "INE", "CZCE", "GFEX"):
        st = file_stats[exch]
        n_sym, ct_desc, src = exch_meta[exch]
        readme_lines.append(
            f"| {exch} | {st['unique_symbols']}/{n_sym} | {st['min_date']} ~ {st['max_date']} | "
            f"{st['unique_dates']} | {st['rows']:,} | {ct_desc} | {src} |"
        )
    readme_lines.append(
        "| DCE | 0/16 | N/A | 0 | 0 | N/A | Blocked by HTTP 412 RuiShu anti-bot (`dce.com.cn`) |"
    )
    readme_lines.extend(
        [
            "",
            "## Explicit Gaps",
            "",
            "1. **DCE (16 symbols)**: `i, jm, j, v, l, pp, eg, eb, pg, m, y, p, c, cs, jd, lh`. Official `dce.com.cn` pages/APIs return HTTP 412 RuiShu JS challenge. Not bypassed per compliance policy; not backfilled with current fees.",
            "2. **CZCE 2015-01-05 to 2015-09-18**: Official `DFSStaticFiles/Future/.../FutureDataClearParams.txt` archive starts `2015-09-21`. Earlier 2015 dates return HTTP 404 (legacy `.htm` paths return HTTP 412).",
            "3. **SHFE & INE close-today (平今) rates**: Daily `js{YYYYMMDD}.dat` publishes standard open/close-yesterday fee (`TRADEFEERATIO`, `TRADEFEEUNIT`) and margin ratios (`SPECLONGMARGINRATIO`, `SPECSHORTMARGINRATIO`), without a numeric close-today discount field. Phase 2 daily model defers close-today to Phase 4 (`docs/PHASE2_DESIGN.md`).",
            "",
            "## Files",
            "",
            "- `all_exchanges_contract_costs_2015_2023.parquet`: Combined contract-level daily official parameters.",
            "- `shfe_contract_costs_2015_2023.parquet`, `ine_contract_costs_2018_2023.parquet`, `czce_contract_costs_2015_2023.parquet`, `gfex_contract_costs_2022_2023.parquet`: Per-exchange raw normalized tables.",
            "- `symbol_daily_costs_summary_2015_2023.parquet`: Daily per-symbol min/median/max diagnostic summary across listed contracts.",
            "- `coverage_by_symbol.csv`: 48-symbol universe audit table.",
            "- `trading_calendar_2015_2023.csv`: Official trading calendar (2015-2023) with multi-day holiday boundary flags.",
            "- `manifest.json`: Machine-readable provenance, unit specs, HTTP status counts, and SHA-256 hashes of raw evidence.",
            "- `evidence/`: Verbatim raw exchange samples, official unit specification extracts, SHFE 2015-2023 monthly adjustment notice index, and DCE HTTP 412 probe log.",
        ]
    )
    (OUT_DIR / "README.md").write_text("\n".join(readme_lines) + "\n", encoding="utf-8")

    print(
        f"DONE in {manifest['elapsed_seconds']}s | "
        f"symbols={manifest['covered_symbol_count']}/{manifest['universe_symbol_count']} | "
        f"rows={manifest['total_contract_day_rows']:,}",
        flush=True,
    )
    for exch, st in file_stats.items():
        print(
            f"  {exch}: dates={st['unique_dates']} ({st['min_date']}..{st['max_date']}) "
            f"syms={st['unique_symbols']} rows={st['rows']:,} "
            f"status={st['http_status_counts']} failed={st['failed_date_count']}",
            flush=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch 2015-2023 official futures exchange costs.")
    parser.add_argument("--start", default=START_DATE, help="Start date YYYY-MM-DD (>= 2015-01-01)")
    parser.add_argument("--end", default=END_DATE, help="End date YYYY-MM-DD (<= 2023-12-31)")
    parser.add_argument("--workers", type=int, default=20, help="Concurrent HTTP workers")
    args = parser.parse_args()
    run(args.start, args.end, args.workers)


if __name__ == "__main__":
    main()
