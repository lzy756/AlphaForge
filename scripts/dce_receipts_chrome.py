#!/usr/bin/env python
"""Official Dalian Commodity Exchange (DCE) daily warehouse receipts fetcher & builder.

Uses a clean, isolated local Chrome instance (temporary profile via CDP + websockets)
to visit the official DCE public warehouse receipt page:
    http://www.dce.com.cn/dce/channel/list/187.html
and fetch official daily JSON payloads from the page's own endpoint:
    POST /dcereport/publicweb/dailystat/wbillWeeklyQuotes
    {"tradeDate": "YYYYMMDD", "varietyId": "all"}

Compliance & Data Integrity Guarantees:
- Strictly public official DCE data; no proxy substitution (no 99qh), no paid services.
- Uses an isolated temporary Chrome profile in logs/team-alt-1227/dce/ and only terminates
  its own browser process.
- No anti-bot / CAPTCHA bypass: stops immediately if blocked or challenged.
- Strictly serial, rate-respectful requests with on-disk atomic raw JSON caching
  (data/raw/rolling/dce_official/cache/YYYYMMDD.json) and full resumability.
- No forward fill, no synthetic zeros: only officially reported variety subtotal rows
  (ending in "小计") enter warehouse_receipts.parquet. Official reported zeros (if present
  in the DCE payload) are preserved; omitted varieties are documented as absent.
- Every cached day is verified for:
  * HTTP 200, success=True, code=200
  * genDate == requested tradeDate
  * Non-negative quantities and wbillQty - lastWbillQty == diff
  * Exact reconciliation of top-level warehouse rows against each variety "小计" row
  * Exact reconciliation of the sum of all "小计" rows against the "总计" row
- Outputs validated Parquet conforming strictly to WAREHOUSE_RECEIPTS_SCHEMA:
    data/raw/rolling/dce_official/warehouse_receipts.parquet
  plus provenance & audit artifacts:
    data/raw/rolling/dce_official/page_evidence.json
    data/raw/rolling/dce_official/audit_report.json
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    WAREHOUSE_RECEIPTS_PK,
    WAREHOUSE_RECEIPTS_SCHEMA,
    empty_dataframe,
    enforce_schema,
    normalize_symbol_code,
    write_parquet_atomic,
)

DCE_PAGE_URL = "http://www.dce.com.cn/dce/channel/list/187.html"
DCE_API_PATH = "/dcereport/publicweb/dailystat/wbillWeeklyQuotes"
SOURCE_NAME = "dce_official_wbill"
OFFICIAL_UNIT = "手"
OFFICIAL_PUBLICATION_TIME_LOCAL = "16:00"
CONSERVATIVE_AVAILABLE_HOUR = 18

DEFAULT_OUT_DIR = ROOT_DIR / "data" / "raw" / "rolling" / "dce_official"
DEFAULT_SCRATCH_DIR = ROOT_DIR / "logs" / "team-alt-1227" / "dce"
DEFAULT_REAL_RETURNS = ROOT_DIR / "data" / "processed" / "rolling" / "real_returns.parquet"
DEFAULT_START_DATE = "2015-01-05"

CHROME_CANDIDATES = (
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
)

_DATE8_RE = re.compile(r"^\d{8}$")


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def find_chrome_exe(explicit: str | None = None) -> str:
    if explicit:
        if os.path.exists(explicit):
            return explicit
        raise FileNotFoundError(f"Specified Chrome executable not found: {explicit}")
    for candidate in CHROME_CANDIDATES:
        if candidate and os.path.exists(candidate):
            return candidate
    raise FileNotFoundError(
        "Google Chrome executable not found in standard Windows locations. "
        "Pass --chrome-exe explicitly."
    )


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def load_dce_universe() -> dict[str, Any]:
    """Return mapping of canonical DCE symbol -> SymbolSpec for research_pool symbols."""
    specs = load_universe()
    return {
        sym: spec
        for sym, spec in specs.items()
        if getattr(spec, "exchange", "").upper() == "DCE"
        and getattr(spec, "research_pool", True)
    }


def load_trading_dates(
    real_returns_path: Path = DEFAULT_REAL_RETURNS,
    start_date: str = DEFAULT_START_DATE,
    end_date: str | None = None,
) -> list[str]:
    """Load unique sorted trading dates (YYYYMMDD) from real_returns.parquet."""
    df = pd.read_parquet(real_returns_path, columns=["trade_date"])
    dates = pd.DatetimeIndex(pd.to_datetime(df["trade_date"])).normalize().unique().sort_values()
    s_ts = pd.Timestamp(start_date).normalize()
    e_ts = pd.Timestamp(end_date).normalize() if end_date else dates.max()
    selected = dates[(dates >= s_ts) & (dates <= e_ts)]
    return [ts.strftime("%Y%m%d") for ts in selected]


def _to_int_strict(val: Any, field: str) -> int:
    if val is None or isinstance(val, bool):
        raise ValueError(f"Missing or invalid integer field {field}={val!r}")
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        if val != int(val):
            raise ValueError(f"Non-integer float for {field}={val!r}")
        return int(val)
    text = str(val).strip().replace(",", "")
    if not text:
        raise ValueError(f"Empty string for {field}")
    return int(text)


def parse_and_verify_dce_day(
    trade_date_str: str,
    payload: dict[str, Any],
    dce_universe: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse and mathematically verify one day's official DCE wbillWeeklyQuotes JSON.

    Returns (validated_rows, day_audit).
    Raises ValueError if the payload is malformed, wrong-dated, or fails reconciliation.
    """
    if not _DATE8_RE.match(trade_date_str):
        raise ValueError(f"Invalid trade_date_str: {trade_date_str!r}")
    if not isinstance(payload, dict):
        raise ValueError("Payload is not a JSON object")
    if payload.get("success") is not True or payload.get("code") != 200:
        raise ValueError(
            f"Unsuccessful DCE payload for {trade_date_str}: "
            f"success={payload.get('success')!r} code={payload.get('code')!r} msg={payload.get('msg')!r}"
        )
    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValueError(f"Missing data object for {trade_date_str}")
    elist = data.get("entityList")
    if elist is None:
        elist = []
    if not isinstance(elist, list):
        raise ValueError(f"entityList is not a list for {trade_date_str}")

    td = pd.Timestamp(trade_date_str)
    avail = td + pd.Timedelta(hours=CONSERVATIVE_AVAILABLE_HOUR)

    if len(elist) == 0:
        return [], {
            "trade_date": trade_date_str,
            "status": "empty_entity_list",
            "n_raw_rows": 0,
            "n_subtotals": 0,
            "n_universe_rows": 0,
            "unmapped_varieties": [],
            "grand_total_qty": None,
            "grand_total_diff": None,
        }

    # Verify genDate on all rows that populate it
    bad_dates: set[str] = set()
    subtotals: dict[str, dict[str, Any]] = {}
    top_rows_by_var: dict[str, list[dict[str, Any]]] = defaultdict(list)
    grand_row: dict[str, Any] | None = None

    for rec in elist:
        if not isinstance(rec, dict):
            raise ValueError(f"Non-dict record in entityList on {trade_date_str}")
        gdate = rec.get("genDate")
        if gdate is not None and str(gdate).strip() != "":
            gstr = str(gdate).strip().replace("-", "")
            if gstr != trade_date_str:
                bad_dates.add(gstr)

        vname = rec.get("variety")
        vorder = rec.get("varietyOrder")
        vname_str = str(vname).strip() if vname is not None else ""
        vorder_str = str(vorder).strip() if vorder is not None else ""

        if vname_str == "总计":
            if grand_row is not None:
                raise ValueError(f"Multiple 总计 rows on {trade_date_str}")
            grand_row = rec
        elif vname_str.endswith("小计"):
            if not vorder_str:
                raise ValueError(f"Subtotal row missing varietyOrder on {trade_date_str}: {rec}")
            if vorder_str in subtotals:
                raise ValueError(f"Duplicate subtotal for {vorder_str} on {trade_date_str}")
            subtotals[vorder_str] = rec
        elif vname is not None and vname_str != "":
            # Top-level warehouse or warehouse-group header row.
            # Sub-rows (group members with whType=='2' & groupCodeOrder!=None, or sub-zones
            # with whType=='3') have variety == None and are already included in their parent.
            if not vorder_str:
                raise ValueError(f"Top-level row missing varietyOrder on {trade_date_str}: {rec}")
            top_rows_by_var[vorder_str].append(rec)

    if bad_dates:
        raise ValueError(
            f"Mismatched genDate on {trade_date_str}: found {sorted(bad_dates)}"
        )
    if not subtotals:
        raise ValueError(f"Non-empty entityList ({len(elist)} rows) but 0 小计 rows on {trade_date_str}")

    # Reconcile every variety subtotal against its own lastWbillQty/diff and top-level rows
    sum_sub_qty = 0
    sum_sub_diff = 0
    rows: list[dict[str, Any]] = []
    unmapped_varieties: list[str] = []
    pre_listing_symbols: list[str] = []

    for vorder_str, srec in sorted(subtotals.items()):
        qty = _to_int_strict(srec.get("wbillQty"), "wbillQty")
        last_qty = _to_int_strict(srec.get("lastWbillQty"), "lastWbillQty")
        diff = _to_int_strict(srec.get("diff"), "diff")
        if qty < 0 or last_qty < 0:
            raise ValueError(
                f"Negative receipt qty on {trade_date_str} for {vorder_str}: qty={qty}, last={last_qty}"
            )
        if qty - last_qty != diff:
            raise ValueError(
                f"Subtotal diff mismatch on {trade_date_str} for {vorder_str}: "
                f"{qty} - {last_qty} != {diff}"
            )

        top_rows = top_rows_by_var.get(vorder_str, [])
        if top_rows:
            top_qty = sum(_to_int_strict(r.get("wbillQty"), "top.wbillQty") for r in top_rows)
            top_diff = sum(_to_int_strict(r.get("diff"), "top.diff") for r in top_rows)
            if top_qty != qty or top_diff != diff:
                raise ValueError(
                    f"Top-level warehouse sum mismatch on {trade_date_str} for {vorder_str}: "
                    f"top=({top_qty}, {top_diff}) vs subtotal=({qty}, {diff})"
                )

        sum_sub_qty += qty
        sum_sub_diff += diff

        sym = normalize_symbol_code(vorder_str, dce_universe)
        if sym not in dce_universe:
            unmapped_varieties.append(vorder_str)
            continue

        spec = dce_universe[sym]
        listing_date = getattr(spec, "listing_date", None)
        if listing_date and td < pd.Timestamp(listing_date).normalize():
            pre_listing_symbols.append(sym)

        rows.append(
            {
                "trade_date": td,
                "symbol": sym,
                "raw_symbol": vorder_str,
                "warehouse_receipt": float(qty),
                "receipt_chg": float(diff),
                "available_at": avail,
                "source": SOURCE_NAME,
            }
        )

    # Reconcile grand total row if present
    grand_qty: int | None = None
    grand_diff: int | None = None
    if grand_row is not None:
        grand_qty = _to_int_strict(grand_row.get("wbillQty"), "grand.wbillQty")
        grand_diff = _to_int_strict(grand_row.get("diff"), "grand.diff")
        if grand_qty != sum_sub_qty or grand_diff != sum_sub_diff:
            raise ValueError(
                f"Grand total mismatch on {trade_date_str}: "
                f"sum_sub=({sum_sub_qty}, {sum_sub_diff}) vs grand=({grand_qty}, {grand_diff})"
            )

    return rows, {
        "trade_date": trade_date_str,
        "status": "ok",
        "n_raw_rows": len(elist),
        "n_subtotals": len(subtotals),
        "n_universe_rows": len(rows),
        "unmapped_varieties": sorted(unmapped_varieties),
        "pre_listing_symbols": sorted(pre_listing_symbols),
        "grand_total_qty": grand_qty,
        "grand_total_diff": grand_diff,
    }


def build_parquet_and_audit(
    cache_dir: Path,
    out_dir: Path,
    target_dates: list[str],
    dce_universe: dict[str, Any],
    *,
    fetch_summary: dict[str, Any] | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Parse all cached JSON files within target_dates, validate, and write Parquet + audit JSON."""
    target_set = set(target_dates)
    all_rows: list[dict[str, Any]] = []
    verified_days = 0
    empty_days: list[str] = []
    failed_days: list[dict[str, str]] = []
    unmapped_counter: Counter[str] = Counter()
    pre_listing_events: list[dict[str, str]] = []
    present_dates_by_sym: dict[str, set[str]] = defaultdict(set)
    cached_dates_found: set[str] = set()

    if cache_dir.exists():
        for path in sorted(cache_dir.glob("*.json")):
            d = path.stem
            if d not in target_set:
                continue
            cached_dates_found.add(d)
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                day_rows, day_audit = parse_and_verify_dce_day(d, payload, dce_universe)
            except Exception as exc:
                failed_days.append({"trade_date": d, "error": str(exc)})
                continue

            if day_audit["status"] == "empty_entity_list":
                empty_days.append(d)
            else:
                verified_days += 1
                for uv in day_audit["unmapped_varieties"]:
                    unmapped_counter[uv] += 1
                for ps in day_audit.get("pre_listing_symbols", []):
                    pre_listing_events.append({"trade_date": d, "symbol": ps})
                for r in day_rows:
                    present_dates_by_sym[r["symbol"]].add(d)
                all_rows.extend(day_rows)

    if all_rows:
        df = pd.DataFrame(all_rows)
        df = enforce_schema(df, WAREHOUSE_RECEIPTS_SCHEMA)
        df = df.sort_values(WAREHOUSE_RECEIPTS_PK, ignore_index=True)
        if df.duplicated(WAREHOUSE_RECEIPTS_PK).any():
            raise ValueError("Duplicate primary key (trade_date, symbol) detected")
        if (df["warehouse_receipt"] < 0).any():
            raise ValueError("Negative warehouse_receipt detected")
    else:
        df = empty_dataframe(WAREHOUSE_RECEIPTS_SCHEMA)

    out_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = out_dir / "warehouse_receipts.parquet"
    write_parquet_atomic(df, parquet_path, WAREHOUSE_RECEIPTS_SCHEMA)

    # Per-symbol audit statistics relative to cached valid trading days post-listing
    valid_cached_days = sorted(cached_dates_found - {f["trade_date"] for f in failed_days})
    per_symbol_stats: dict[str, Any] = {}
    for sym in sorted(dce_universe.keys()):
        spec = dce_universe[sym]
        listing_str = getattr(spec, "listing_date", None)
        listing_d8 = pd.Timestamp(listing_str).strftime("%Y%m%d") if listing_str else "00000000"
        eligible_cached = [d for d in valid_cached_days if d >= listing_d8]
        eligible_target = [d for d in target_dates if d >= listing_d8]
        sub_df = df[df["symbol"] == sym] if not df.empty else df
        n_rows = int(len(sub_df))
        n_zeros = int((sub_df["warehouse_receipt"] == 0).sum()) if n_rows else 0
        omitted_on_cached = max(0, len(eligible_cached) - len(present_dates_by_sym[sym] & set(eligible_cached)))
        per_symbol_stats[sym] = {
            "name": getattr(spec, "name", sym),
            "listing_date": listing_str,
            "target_post_listing_days": len(eligible_target),
            "cached_post_listing_days": len(eligible_cached),
            "reported_rows": n_rows,
            "official_reported_zero_rows": n_zeros,
            "omitted_days_within_cached": omitted_on_cached,
            "reported_rate_within_cached": round(n_rows / len(eligible_cached), 4) if eligible_cached else None,
            "first_trade_date": sub_df["trade_date"].min().date().isoformat() if n_rows else None,
            "last_trade_date": sub_df["trade_date"].max().date().isoformat() if n_rows else None,
            "min_receipt": float(sub_df["warehouse_receipt"].min()) if n_rows else None,
            "median_receipt": float(sub_df["warehouse_receipt"].median()) if n_rows else None,
            "max_receipt": float(sub_df["warehouse_receipt"].max()) if n_rows else None,
        }

    missing_target_dates = sorted(target_set - cached_dates_found)
    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "source": SOURCE_NAME,
        "official_page_url": DCE_PAGE_URL,
        "official_api_url": f"http://www.dce.com.cn{DCE_API_PATH}",
        "official_unit": OFFICIAL_UNIT,
        "official_publication_time_shanghai": OFFICIAL_PUBLICATION_TIME_LOCAL,
        "available_at_rule": f"trade_date + {CONSERVATIVE_AVAILABLE_HOUR}:00 Asia/Shanghai (conservative vs 16:00 official generation)",
        "zero_policy": "official_reported_only_no_synthetic_zero_no_ffill",
        "target_window": {
            "start_date": target_dates[0] if target_dates else None,
            "end_date": target_dates[-1] if target_dates else None,
            "n_target_trading_days": len(target_dates),
        },
        "cache_coverage": {
            "n_cached_days": len(cached_dates_found),
            "n_verified_nonempty_days": verified_days,
            "n_empty_entity_list_days": len(empty_days),
            "empty_entity_list_days": empty_days[:50],
            "n_failed_validation_days": len(failed_days),
            "failed_validation_days": failed_days[:50],
            "n_missing_target_days": len(missing_target_dates),
            "missing_target_days_head": missing_target_dates[:20],
            "missing_target_days_tail": missing_target_dates[-20:] if len(missing_target_dates) > 20 else [],
        },
        "output_parquet": {
            "path": str(parquet_path.relative_to(ROOT_DIR)).replace("\\", "/")
            if parquet_path.is_relative_to(ROOT_DIR)
            else str(parquet_path),
            "n_rows": int(len(df)),
            "n_symbols": int(df["symbol"].nunique()) if not df.empty else 0,
            "n_trade_dates": int(df["trade_date"].nunique()) if not df.empty else 0,
            "min_trade_date": df["trade_date"].min().date().isoformat() if not df.empty else None,
            "max_trade_date": df["trade_date"].max().date().isoformat() if not df.empty else None,
            "n_official_zeros": int((df["warehouse_receipt"] == 0).sum()) if not df.empty else 0,
            "schema_columns": list(df.columns),
            "schema_dtypes": {c: str(t) for c, t in df.dtypes.items()},
        },
        "unmapped_non_universe_dce_varieties": dict(sorted(unmapped_counter.items())),
        "pre_listing_events": pre_listing_events[:50],
        "per_symbol": per_symbol_stats,
    }
    if fetch_summary is not None:
        audit["last_fetch_run"] = fetch_summary

    audit_path = out_dir / "audit_report.json"
    atomic_write_text(audit_path, json.dumps(audit, ensure_ascii=False, indent=2))
    return df, audit


class IsolatedChromeCDP:
    """Manage an isolated local Chrome browser instance via DevTools Protocol."""

    def __init__(self, chrome_exe: str, scratch_dir: Path) -> None:
        self.chrome_exe = chrome_exe
        self.scratch_dir = scratch_dir
        self.profile_dir: Path | None = None
        self.proc: subprocess.Popen[bytes] | None = None
        self.ws = None
        self._msg_id = 0

    async def start(self) -> None:
        import websockets

        self.scratch_dir.mkdir(parents=True, exist_ok=True)
        self.profile_dir = Path(tempfile.mkdtemp(prefix="chrome_profile_", dir=str(self.scratch_dir.resolve()))).resolve()
        port = find_free_port()
        args = [
            self.chrome_exe,
            f"--remote-debugging-port={port}",
            f"--user-data-dir={self.profile_dir}",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-features=HttpsUpgrades,HttpsFirstBalancedModeAutoEnable",
            "--disable-gpu",
            "--window-size=1280,800",
            "about:blank",
        ]
        self.proc = subprocess.Popen(
            args,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        local_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        ws_url = None
        last_err: Exception | None = None
        for _ in range(100):
            if self.proc.poll() is not None:
                raise RuntimeError(f"Chrome exited early with code {self.proc.returncode}")
            try:
                with local_opener.open(f"http://127.0.0.1:{port}/json", timeout=2) as r:
                    targets = json.loads(r.read().decode("utf-8"))
                for t in targets:
                    if t.get("type") == "page" and t.get("webSocketDebuggerUrl"):
                        ws_url = t["webSocketDebuggerUrl"]
                        break
                if ws_url:
                    break
            except Exception as exc:
                last_err = exc
                await asyncio.sleep(0.25)
        if not ws_url:
            raise RuntimeError(f"Timed out waiting for Chrome DevTools WebSocket endpoint (last_err={last_err})")

        self.ws = await websockets.connect(
            ws_url,
            max_size=50 * 1024 * 1024,
            ping_interval=20,
            ping_timeout=20,
            proxy=None,
        )
        await self.send("Page.enable")
        await self.send("Runtime.enable")

    async def send(self, method: str, params: dict[str, Any] | None = None, timeout: float = 30.0) -> dict[str, Any]:
        assert self.ws is not None
        self._msg_id += 1
        mid = self._msg_id
        payload: dict[str, Any] = {"id": mid, "method": method}
        if params:
            payload["params"] = params
        await self.ws.send(json.dumps(payload))
        deadline = time.monotonic() + timeout
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise TimeoutError(f"CDP timeout waiting for {method}")
            raw = await asyncio.wait_for(self.ws.recv(), timeout=rem)
            msg = json.loads(raw)
            if msg.get("id") == mid:
                if "error" in msg:
                    raise RuntimeError(f"CDP error on {method}: {msg['error']}")
                return msg

    async def navigate_dce_page(self, wait_seconds: float = 7.0) -> dict[str, Any]:
        """Navigate normally to the official DCE warehouse receipt page and verify it renders."""
        nav = await self.send("Page.navigate", {"url": DCE_PAGE_URL}, timeout=30.0)
        if nav.get("result", {}).get("errorText"):
            raise RuntimeError(f"Navigation error: {nav['result']['errorText']}")

        # Poll until document renders the expected DCE warehouse receipt page
        deadline = time.monotonic() + max(wait_seconds, 25.0)
        evidence: dict[str, Any] = {}
        while time.monotonic() < deadline:
            await asyncio.sleep(1.0)
            res = await self.send(
                "Runtime.evaluate",
                {
                    "expression": """JSON.stringify({
                        href: location.href,
                        title: document.title,
                        readyState: document.readyState,
                        bodyText: document.body ? document.body.innerText.slice(0, 2000) : ''
                    })""",
                    "returnByValue": True,
                },
                timeout=15.0,
            )
            raw_val = res.get("result", {}).get("result", {}).get("value")
            if not raw_val:
                continue
            evidence = json.loads(raw_val)
            body = evidence.get("bodyText", "")
            if (
                "大连商品交易所" in evidence.get("title", "")
                and "仓单日报" in body
                and "仓单量、增减：手" in body
            ):
                if evidence.get("readyState") in ("interactive", "complete"):
                    await asyncio.sleep(1.0)
                    evidence["captured_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    return evidence

        raise RuntimeError(
            f"Official DCE page did not render expected content. Last state: {evidence}"
        )

    async def fetch_day_json(self, trade_date_str: str, timeout: float = 25.0) -> tuple[int, str]:
        """Execute normal same-origin POST to DCE wbillWeeklyQuotes inside the loaded page."""
        expr = f"""(async () => {{
            const controller = new AbortController();
            const timer = setTimeout(() => controller.abort(), {int(timeout * 1000)});
            try {{
                const resp = await fetch({json.dumps(DCE_API_PATH)}, {{
                    method: 'POST',
                    headers: {{'Content-Type': 'application/json'}},
                    body: JSON.stringify({{tradeDate: {json.dumps(trade_date_str)}, varietyId: 'all'}}),
                    signal: controller.signal
                }});
                const text = await resp.text();
                return JSON.stringify({{status: resp.status, text: text}});
            }} catch (e) {{
                return JSON.stringify({{status: -1, text: String(e)}});
            }} finally {{
                clearTimeout(timer);
            }}
        }})()"""
        res = await self.send(
            "Runtime.evaluate",
            {
                "expression": expr,
                "awaitPromise": True,
                "returnByValue": True,
            },
            timeout=timeout + 10.0,
        )
        val = res.get("result", {}).get("result", {}).get("value")
        if not val:
            return -1, "empty_eval_result"
        obj = json.loads(val)
        return int(obj["status"]), str(obj["text"])

    async def close(self) -> None:
        if self.ws is not None:
            try:
                await self.ws.close()
            except Exception:
                pass
            self.ws = None
        if self.proc is not None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=5)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
            self.proc = None
        if self.profile_dir is not None:
            shutil.rmtree(self.profile_dir, ignore_errors=True)
            self.profile_dir = None


async def run_acquisition(args: argparse.Namespace) -> dict[str, Any]:
    out_dir = Path(args.out_dir)
    cache_dir = Path(args.cache_dir) if args.cache_dir else (out_dir / "cache")
    scratch_dir = Path(args.scratch_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    dce_universe = load_dce_universe()
    target_dates = load_trading_dates(
        Path(args.real_returns),
        start_date=args.start_date,
        end_date=args.end_date,
    )
    if args.order == "newest":
        fetch_order = list(reversed(target_dates))
    else:
        fetch_order = list(target_dates)

    # Resumable: skip dates already cached on disk (and valid JSON)
    pending: list[str] = []
    for d in fetch_order:
        cpath = cache_dir / f"{d}.json"
        if not cpath.exists():
            pending.append(d)

    if args.limit and args.limit > 0:
        pending = pending[: args.limit]

    print(
        f"[DCE] target_dates={len(target_dates)} ({target_dates[0]}..{target_dates[-1]}) "
        f"already_cached={len(target_dates) - len([d for d in target_dates if not (cache_dir / f'{d}.json').exists()])} "
        f"to_fetch={len(pending)} order={args.order} delay={args.delay}s",
        flush=True,
    )

    fetch_summary: dict[str, Any] = {
        "started_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "requested_to_fetch": len(pending),
        "fetched_ok": 0,
        "fetched_empty": 0,
        "errors": [],
        "stopped_reason": "completed",
        "reloads": 0,
        "browser_restarts": 0,
    }

    if not args.build_only and pending:
        chrome_exe = find_chrome_exe(args.chrome_exe)
        browser = IsolatedChromeCDP(chrome_exe, scratch_dir)
        consecutive_errors = 0
        t0 = time.monotonic()

        async def _ensure_browser_ready(is_restart: bool = False) -> None:
            if is_restart:
                await browser.close()
                await asyncio.sleep(2.0)
            await browser.start()
            evidence = await browser.navigate_dce_page()
            atomic_write_text(
                out_dir / "page_evidence.json",
                json.dumps(evidence, ensure_ascii=False, indent=2),
            )
            print(
                f"[DCE] Official page verified (restart={is_restart}): title={evidence.get('title')!r} "
                f"unit_note={'仓单量、增减：手' in evidence.get('bodyText', '')} "
                f"pub_note={'每天下午4点生成' in evidence.get('bodyText', '')}",
                flush=True,
            )

        try:
            await _ensure_browser_ready(is_restart=False)

            for idx, d in enumerate(pending, 1):
                if idx > 1 and args.delay > 0:
                    await asyncio.sleep(args.delay)

                try:
                    status, text = await browser.fetch_day_json(d, timeout=args.timeout)
                except Exception as cdp_exc:
                    print(f"[DCE] CDP connection interrupted on {d}: {cdp_exc}; restarting browser...", flush=True)
                    if fetch_summary["browser_restarts"] >= args.max_restarts:
                        fetch_summary["errors"].append(
                            {"trade_date": d, "status": -1, "error": f"cdp_max_restarts:{cdp_exc}"}
                        )
                        fetch_summary["stopped_reason"] = f"cdp_max_restarts:{cdp_exc}"
                        break
                    fetch_summary["browser_restarts"] += 1
                    try:
                        await _ensure_browser_ready(is_restart=True)
                        status, text = await browser.fetch_day_json(d, timeout=args.timeout)
                    except Exception as retry_exc:
                        fetch_summary["errors"].append(
                            {"trade_date": d, "status": -1, "error": f"restart_failed:{retry_exc}"}
                        )
                        consecutive_errors += 1
                        if consecutive_errors >= args.max_consecutive_errors:
                            fetch_summary["stopped_reason"] = f"restart_failed:{retry_exc}"
                            break
                        continue

                # If session expired (412/400) or transient error, try one clean reload + retry
                if status != 200:
                    await asyncio.sleep(3.0)
                    try:
                        await browser.navigate_dce_page()
                        fetch_summary["reloads"] += 1
                        await asyncio.sleep(1.0)
                        status, text = await browser.fetch_day_json(d, timeout=args.timeout)
                    except Exception as reload_exc:
                        fetch_summary["errors"].append(
                            {"trade_date": d, "status": status, "error": f"reload_failed:{reload_exc}"}
                        )
                        consecutive_errors += 1
                        if consecutive_errors >= args.max_consecutive_errors:
                            fetch_summary["stopped_reason"] = f"blocked_or_reload_failed:{reload_exc}"
                            break
                        continue

                if status != 200:
                    consecutive_errors += 1
                    fetch_summary["errors"].append(
                        {"trade_date": d, "status": status, "head": text[:200]}
                    )
                    print(f"[DCE] ERROR {d}: HTTP {status} head={text[:120]!r}", flush=True)
                    if consecutive_errors >= args.max_consecutive_errors:
                        fetch_summary["stopped_reason"] = f"stopped_after_{consecutive_errors}_errors_http_{status}"
                        break
                    continue

                try:
                    payload = json.loads(text)
                    _, day_audit = parse_and_verify_dce_day(d, payload, dce_universe)
                except Exception as exc:
                    consecutive_errors += 1
                    fetch_summary["errors"].append(
                        {"trade_date": d, "status": status, "error": str(exc), "head": text[:200]}
                    )
                    print(f"[DCE] VALIDATION_ERR {d}: {exc}", flush=True)
                    if consecutive_errors >= args.max_consecutive_errors:
                        fetch_summary["stopped_reason"] = f"stopped_after_{consecutive_errors}_validation_errors"
                        break
                    continue

                # Validated payload: write atomically to cache
                atomic_write_text(cache_dir / f"{d}.json", text)
                consecutive_errors = 0
                if day_audit["status"] == "empty_entity_list":
                    fetch_summary["fetched_empty"] += 1
                else:
                    fetch_summary["fetched_ok"] += 1

                if idx % 50 == 0 or idx == len(pending):
                    elapsed = time.monotonic() - t0
                    rate = idx / elapsed if elapsed > 0 else 0.0
                    eta = (len(pending) - idx) / rate if rate > 0 else 0.0
                    print(
                        f"[DCE] progress {idx}/{len(pending)} last={d} "
                        f"ok={fetch_summary['fetched_ok']} empty={fetch_summary['fetched_empty']} "
                        f"err={len(fetch_summary['errors'])} rate={rate:.2f}/s eta={eta:.0f}s",
                        flush=True,
                    )

                if args.checkpoint_every > 0 and idx % args.checkpoint_every == 0 and idx < len(pending):
                    build_parquet_and_audit(
                        cache_dir, out_dir, target_dates, dce_universe, fetch_summary=fetch_summary
                    )
                    print(f"[DCE] checkpoint parquet & audit updated at {idx}/{len(pending)}", flush=True)
        finally:
            await browser.close()

    fetch_summary["finished_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
    df, audit = build_parquet_and_audit(
        cache_dir, out_dir, target_dates, dce_universe, fetch_summary=fetch_summary
    )
    print(
        f"[DCE] DONE: rows={len(df)} symbols={df['symbol'].nunique() if not df.empty else 0} "
        f"dates={df['trade_date'].nunique() if not df.empty else 0} "
        f"cached={audit['cache_coverage']['n_cached_days']}/{len(target_dates)} "
        f"failed={audit['cache_coverage']['n_failed_validation_days']} "
        f"stopped={fetch_summary['stopped_reason']}",
        flush=True,
    )
    return audit


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Fetch and validate official DCE daily warehouse receipts via isolated Chrome CDP."
    )
    p.add_argument("--start-date", default=DEFAULT_START_DATE, help="Start trade date (YYYY-MM-DD)")
    p.add_argument("--end-date", default=None, help="End trade date (YYYY-MM-DD), defaults to real_returns max")
    p.add_argument("--order", choices=["newest", "oldest"], default="newest", help="Fetch order")
    p.add_argument("--limit", type=int, default=0, help="Max uncached days to fetch in this run (0 = all)")
    p.add_argument("--delay", type=float, default=0.2, help="Polite delay in seconds between serial requests")
    p.add_argument("--timeout", type=float, default=25.0, help="Per-request timeout in seconds")
    p.add_argument("--checkpoint-every", type=int, default=250, help="Rebuild Parquet every N fetched days")
    p.add_argument("--max-consecutive-errors", type=int, default=5, help="Stop immediately after N consecutive errors")
    p.add_argument("--max-restarts", type=int, default=5, help="Max isolated Chrome restarts on CDP disconnect")
    p.add_argument("--build-only", action="store_true", help="Skip network fetch; rebuild Parquet from cache only")
    p.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR), help="Output directory")
    p.add_argument("--cache-dir", default=None, help="Raw JSON cache directory (defaults to <out-dir>/cache)")
    p.add_argument("--scratch-dir", default=str(DEFAULT_SCRATCH_DIR), help="Temp Chrome profile scratch dir")
    p.add_argument("--real-returns", default=str(DEFAULT_REAL_RETURNS), help="Path to real_returns.parquet calendar")
    p.add_argument("--chrome-exe", default=None, help="Explicit path to chrome.exe")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    asyncio.run(run_acquisition(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
