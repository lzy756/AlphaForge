"""Fetch official GFEX daily warehouse receipt JSONs (2024-01-02..2026-12-25) via isolated local Chrome.

Outputs:
- Raw JSON files: data/raw/rolling/cache/gfex_receipts/YYYYMMDD.json
- Evidence log:   logs/team-alt-1227/gfchrome/evidence.jsonl

Compliance & safety:
- Uses a dedicated temporary Chrome profile under logs/team-alt-1227/gfchrome/ and cleans it up.
- Only terminates its own Chrome subprocess.
- Never disables TLS verification; GFEX portal natively serves over HTTP.
- No bypass of verification or anti-bot challenges; stops cleanly on HTTP 403/412/429/567 or HTML challenge.
- Validates HTTP status, JSON schema, returned gen_date, non-empty subtotal rows before atomic save.
- Resumable: skips dates whose existing cached JSON passes full validation.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import websockets

ROOT_DIR = Path(__file__).resolve().parents[1]
RB_PARQUET = ROOT_DIR / "data" / "raw" / "rolling" / "daily" / "rb.parquet"
REAL_RETURNS_PARQUET = ROOT_DIR / "data" / "processed" / "rolling" / "real_returns.parquet"
RECEIPTS_EXTRA_DIR = ROOT_DIR / "data" / "raw" / "rolling" / "receipts_extra"
CACHE_DIR = ROOT_DIR / "data" / "raw" / "rolling" / "cache" / "gfex_receipts"
SCRATCH_DIR = ROOT_DIR / "logs" / "team-alt-1227" / "gfchrome"
EVIDENCE_PATH = SCRATCH_DIR / "evidence.jsonl"

CHROME_CANDIDATES = [
    Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe"),
    Path(r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"),
]

GFEX_PAGE_URL = "http://www.gfex.com.cn/gfex/cdrb/hqsj_tjsj.shtml"
GFEX_WBILL_PATH = "/u/interfacesWebTdWbillWeeklyQuotes/loadList"
GFEX_WBILL_URL = f"http://www.gfex.com.cn{GFEX_WBILL_PATH}"

START_DATE = "2024-01-01"
END_DATE = "2026-12-25"
REJECT_STATUSES = {403, 412, 429, 567}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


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


def append_evidence(record: dict[str, Any]) -> None:
    EVIDENCE_PATH.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False) + "\n"
    with EVIDENCE_PATH.open("a", encoding="utf-8") as f:
        f.write(line)


def find_chrome_exe() -> str:
    for cand in CHROME_CANDIDATES:
        if cand.is_file():
            return str(cand)
    found = shutil.which("chrome") or shutil.which("google-chrome")
    if found:
        return found
    raise FileNotFoundError("Google Chrome executable not found in standard Windows locations.")


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def load_target_dates(start_date: str = START_DATE, end_date: str = END_DATE) -> list[str]:
    rb = pd.read_parquet(RB_PARQUET, columns=["trade_date"])
    rb_dates = pd.to_datetime(rb["trade_date"]).dt.normalize().dropna().unique()
    upper = pd.Timestamp(end_date)
    if REAL_RETURNS_PARQUET.is_file():
        rr = pd.read_parquet(REAL_RETURNS_PARQUET, columns=["trade_date"])
        rr_max = pd.to_datetime(rr["trade_date"]).max()
        if pd.notna(rr_max) and rr_max < upper:
            upper = rr_max.normalize()
    lower = pd.Timestamp(start_date)
    filtered = sorted(pd.Timestamp(d) for d in rb_dates if lower <= pd.Timestamp(d) <= upper)
    return [d.strftime("%Y%m%d") for d in filtered]


def check_dsh_receipts_extra_complete(target_dates: list[str]) -> tuple[bool, str]:
    """Return (True, detail) only if data/raw/rolling/receipts_extra already has verified full GFEX days."""
    if not RECEIPTS_EXTRA_DIR.exists():
        return False, "receipts_extra_absent"
    target_set = set(target_dates)
    for pq in sorted(RECEIPTS_EXTRA_DIR.rglob("*.parquet")):
        try:
            df = pd.read_parquet(pq)
        except Exception:
            continue
        if "trade_date" not in df.columns or "symbol" not in df.columns:
            continue
        syms = df["symbol"].astype(str).str.lower()
        gfex_rows = df[syms.isin({"si", "lc", "ps"})]
        if gfex_rows.empty:
            continue
        covered = set(pd.to_datetime(gfex_rows["trade_date"]).dt.strftime("%Y%m%d").unique())
        if target_set.issubset(covered):
            return True, f"{pq.relative_to(ROOT_DIR)} covers all {len(target_set)} GFEX dates"
    return False, "receipts_extra_incomplete_or_no_gfex"


def to_float(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        v = float(val)
        return None if pd.isna(v) else v
    s = str(val).strip().replace(",", "")
    if not s or s in {"-", "--", "null", "None", "nan", "NaN"}:
        return None
    try:
        v = float(s)
        return None if pd.isna(v) else v
    except ValueError:
        return None


def validate_gfex_wbill_payload(raw_bytes: bytes, expected_date: str) -> tuple[bool, str, dict[str, Any]]:
    """Validate raw GFEX warehouse receipt JSON response for expected_date (YYYYMMDD)."""
    if not raw_bytes or len(raw_bytes) < 20:
        return False, "empty_or_too_short", {}
    head = raw_bytes[:200].lstrip().lower()
    if head.startswith(b"<") or b"<html" in head or b"<!doctype" in head or b"<script" in head:
        return False, "html_or_js_response", {}

    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except Exception as exc:
        return False, f"json_decode_error:{exc}", {}

    if not isinstance(payload, dict):
        return False, "json_not_object", {}

    code = str(payload.get("code", "")).strip()
    if code != "0":
        return False, f"bad_code:{code}", {"code": code, "msg": payload.get("msg")}

    param = payload.get("param")
    gen_date_val = param.get("gen_date") if isinstance(param, dict) else None
    if isinstance(gen_date_val, list):
        returned_dates = [str(x).strip() for x in gen_date_val]
    elif gen_date_val is not None:
        returned_dates = [str(gen_date_val).strip()]
    else:
        returned_dates = []
    if expected_date not in returned_dates:
        return False, f"date_mismatch:expected={expected_date},got={returned_dates}", {
            "param_gen_date": returned_dates,
            "code": code,
        }

    data = payload.get("data")
    if not isinstance(data, list) or len(data) == 0:
        return False, "empty_data_list", {
            "param_gen_date": returned_dates,
            "code": code,
            "row_count": 0,
        }

    subtotals: dict[str, float] = {}
    for rec in data:
        if not isinstance(rec, dict):
            return False, "non_dict_row_in_data", {}
        vname = str(rec.get("variety") or "").strip()
        vorder = str(rec.get("varietyOrder") or "").strip().lower()
        if vorder and vname.endswith("小计"):
            qty = to_float(rec.get("wbillQty"))
            if qty is None or qty < 0:
                return False, f"invalid_subtotal_qty:{vorder}={rec.get('wbillQty')}", {}
            subtotals[vorder] = qty

    if not subtotals:
        return False, "no_subtotal_rows", {
            "param_gen_date": returned_dates,
            "code": code,
            "row_count": len(data),
        }

    meta = {
        "code": code,
        "msg": payload.get("msg"),
        "param_gen_date": returned_dates,
        "server_time_ms": payload.get("time"),
        "row_count": len(data),
        "subtotals": subtotals,
    }
    return True, "ok", meta


async def cdp_send(ws: Any, msg_id: int, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {"id": msg_id, "method": method}
    if params:
        payload["params"] = params
    await ws.send(json.dumps(payload))
    while True:
        raw = await ws.recv()
        msg = json.loads(raw)
        if msg.get("id") == msg_id:
            if "error" in msg:
                raise RuntimeError(f"CDP error on {method}: {msg['error']}")
            return msg


async def wait_for_gfex_page(ws: Any, mid: int, timeout_s: float = 20.0) -> tuple[int, dict[str, Any]]:
    deadline = time.monotonic() + timeout_s
    last_info: dict[str, Any] = {}
    while time.monotonic() < deadline:
        res = await cdp_send(
            ws,
            mid,
            "Runtime.evaluate",
            {
                "expression": (
                    "JSON.stringify({"
                    "href: location.href, "
                    "title: document.title, "
                    "readyState: document.readyState, "
                    "cookieLen: document.cookie.length"
                    "})"
                ),
                "returnByValue": True,
            },
        )
        mid += 1
        val = res.get("result", {}).get("result", {}).get("value")
        if val:
            try:
                last_info = json.loads(val)
            except Exception:
                last_info = {"raw": val}
            href = str(last_info.get("href") or "")
            title = str(last_info.get("title") or "")
            ready = str(last_info.get("readyState") or "")
            if "www.gfex.com.cn" in href and ("仓单" in title or "广州期货交易所" in title) and ready == "complete":
                await asyncio.sleep(1.5)
                return mid, last_info
        await asyncio.sleep(0.5)
    return mid, last_info


async def fetch_one_date_via_cdp(ws: Any, mid: int, date_str: str) -> tuple[int, dict[str, Any]]:
    if not re.fullmatch(r"\d{8}", date_str):
        raise ValueError(f"Invalid date string: {date_str}")
    expr = f"""(async () => {{
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), 20000);
        try {{
            const body = new URLSearchParams({{gen_date: '{date_str}'}});
            const r = await fetch('{GFEX_WBILL_PATH}', {{
                method: 'POST',
                headers: {{
                    'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
                    'X-Requested-With': 'XMLHttpRequest'
                }},
                body: body.toString(),
                signal: ctrl.signal
            }});
            const text = await r.text();
            return JSON.stringify({{
                ok: true,
                status: r.status,
                contentType: r.headers.get('content-type') || '',
                text: text
            }});
        }} catch (e) {{
            return JSON.stringify({{
                ok: false,
                error: String(e)
            }});
        }} finally {{
            clearTimeout(timer);
        }}
    }})()"""
    res = await cdp_send(
        ws,
        mid,
        "Runtime.evaluate",
        {
            "expression": expr,
            "awaitPromise": True,
            "returnByValue": True,
        },
    )
    mid += 1
    val = res.get("result", {}).get("result", {}).get("value")
    if not val:
        return mid, {"ok": False, "error": f"empty_cdp_result:{res}"}
    return mid, json.loads(val)


async def run_fetcher(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    SCRATCH_DIR.mkdir(parents=True, exist_ok=True)

    target_dates = load_target_dates(args.start_date, args.end_date)
    if args.limit > 0:
        target_dates = target_dates[: args.limit]
    total = len(target_dates)
    print(
        f"[gfex_chrome] Target dates: {total} ({target_dates[0]}..{target_dates[-1]}) | "
        f"cache_dir={CACHE_DIR.relative_to(ROOT_DIR)}",
        flush=True,
    )

    if not args.force:
        already_done, detail = check_dsh_receipts_extra_complete(target_dates)
        if already_done:
            print(f"[gfex_chrome] Skipping fetch: {detail}", flush=True)
            return 0

    # Resume check: validate any existing cached files first
    pending_dates: list[str] = []
    resumed_count = 0
    invalid_existing = 0
    for d in target_dates:
        fp = CACHE_DIR / f"{d}.json"
        if not args.force and fp.is_file():
            ok, reason, _ = validate_gfex_wbill_payload(fp.read_bytes(), d)
            if ok:
                resumed_count += 1
                continue
            invalid_existing += 1
            print(f"[gfex_chrome] Existing file invalid ({d}: {reason}), will re-fetch", flush=True)
        pending_dates.append(d)

    print(
        f"[gfex_chrome] Resume scan: valid_cached={resumed_count}, invalid_existing={invalid_existing}, "
        f"pending={len(pending_dates)}",
        flush=True,
    )
    if not pending_dates:
        print(f"[gfex_chrome] All {total} dates already cached and validated.", flush=True)
        return 0

    chrome_exe = find_chrome_exe()
    profile_dir = Path(tempfile.mkdtemp(prefix="profile_", dir=str(SCRATCH_DIR)))
    port = find_free_port()
    chrome_args = [
        chrome_exe,
        f"--remote-debugging-port={port}",
        f"--user-data-dir={profile_dir}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-features=HttpsUpgrades,HttpsFirstBalancedModeAutoEnable",
        "--disable-gpu",
        "--window-size=1280,800",
        "about:blank",
    ]
    proc = subprocess.Popen(chrome_args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    fetched = 0
    failed = 0
    stopped_reason: str | None = None
    consecutive_errors = 0

    try:
        ws_url = None
        for _ in range(60):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/json", timeout=2) as r:
                    targets = json.loads(r.read().decode("utf-8"))
                for t in targets:
                    if t.get("type") == "page" and t.get("webSocketDebuggerUrl"):
                        ws_url = t["webSocketDebuggerUrl"]
                        break
                if ws_url:
                    break
            except Exception:
                time.sleep(0.2)
        if not ws_url:
            raise RuntimeError("Chrome DevTools target not ready within timeout.")

        async with websockets.connect(ws_url, max_size=50 * 1024 * 1024) as ws:
            mid = 1
            await cdp_send(ws, mid, "Page.enable")
            mid += 1
            await cdp_send(ws, mid, "Runtime.enable")
            mid += 1
            await cdp_send(ws, mid, "Page.navigate", {"url": GFEX_PAGE_URL})
            mid += 1
            mid, page_info = await wait_for_gfex_page(ws, mid, timeout_s=25.0)
            print(f"[gfex_chrome] Page ready: {json.dumps(page_info, ensure_ascii=False)}", flush=True)

            if "www.gfex.com.cn" not in str(page_info.get("href") or ""):
                raise RuntimeError(f"Failed to load official GFEX page: {page_info}")

            for idx, d in enumerate(pending_dates, start=1):
                raw_bytes: bytes | None = None
                http_status: int | None = None
                content_type = ""
                err_msg = ""
                valid = False
                val_meta: dict[str, Any] = {}
                rejected = False

                for attempt in range(1, args.retries + 1):
                    mid, resp = await fetch_one_date_via_cdp(ws, mid, d)
                    if not resp.get("ok"):
                        err_msg = f"fetch_error:{resp.get('error')}"
                        if attempt < args.retries:
                            await asyncio.sleep(2.0 * attempt)
                            continue
                        break

                    http_status = int(resp.get("status", 0))
                    content_type = str(resp.get("contentType") or "")
                    text = str(resp.get("text") or "")
                    raw_bytes = text.encode("utf-8")

                    if http_status in REJECT_STATUSES:
                        err_msg = f"http_rejected_{http_status}"
                        rejected = True
                        break

                    if http_status != 200:
                        err_msg = f"http_status_{http_status}"
                        if http_status >= 500 and attempt < args.retries:
                            await asyncio.sleep(2.0 * attempt)
                            continue
                        break

                    valid, reason, val_meta = validate_gfex_wbill_payload(raw_bytes, d)
                    if valid:
                        err_msg = ""
                        break
                    err_msg = f"validation_failed:{reason}"
                    if reason == "html_or_js_response":
                        rejected = True
                        break
                    if attempt < args.retries:
                        await asyncio.sleep(1.5 * attempt)

                out_file = CACHE_DIR / f"{d}.json"
                if valid and raw_bytes is not None:
                    atomic_write_bytes(out_file, raw_bytes)
                    fetched += 1
                    consecutive_errors = 0
                    append_evidence(
                        {
                            "ts_utc": utc_now_iso(),
                            "trade_date": d,
                            "action": "fetched",
                            "url": GFEX_WBILL_URL,
                            "referer": GFEX_PAGE_URL,
                            "http_status": http_status,
                            "content_type": content_type,
                            "bytes": len(raw_bytes),
                            "sha256": sha256_bytes(raw_bytes),
                            "code": val_meta.get("code"),
                            "param_gen_date": val_meta.get("param_gen_date"),
                            "server_time_ms": val_meta.get("server_time_ms"),
                            "row_count": val_meta.get("row_count"),
                            "subtotals": val_meta.get("subtotals"),
                            "output_path": str(out_file.relative_to(ROOT_DIR)).replace("\\", "/"),
                        }
                    )
                else:
                    failed += 1
                    consecutive_errors += 1
                    snippet = raw_bytes[:300].decode("utf-8", errors="replace") if raw_bytes else ""
                    append_evidence(
                        {
                            "ts_utc": utc_now_iso(),
                            "trade_date": d,
                            "action": "rejected" if rejected else "failed",
                            "url": GFEX_WBILL_URL,
                            "referer": GFEX_PAGE_URL,
                            "http_status": http_status,
                            "content_type": content_type,
                            "bytes": len(raw_bytes) if raw_bytes else 0,
                            "error": err_msg,
                            "body_snippet": snippet,
                        }
                    )
                    print(
                        f"[gfex_chrome] FAIL date={d} status={http_status} err={err_msg}",
                        flush=True,
                    )
                    if rejected:
                        stopped_reason = f"stopped_on_rejection:{err_msg}@date={d}"
                        print(f"[gfex_chrome] Stopping immediately: {stopped_reason}", flush=True)
                        break
                    if consecutive_errors >= 5:
                        stopped_reason = f"stopped_on_consecutive_errors:{consecutive_errors}@date={d}"
                        print(f"[gfex_chrome] Stopping immediately: {stopped_reason}", flush=True)
                        break

                done_total = resumed_count + idx
                if idx % args.log_every == 0 or idx == len(pending_dates):
                    elapsed = time.monotonic() - t0
                    rate = idx / elapsed if elapsed > 0 else 0.0
                    eta_s = (len(pending_dates) - idx) / rate if rate > 0 else 0.0
                    syms_str = ",".join(
                        f"{k}:{int(v)}" for k, v in sorted(val_meta.get("subtotals", {}).items())
                    )
                    print(
                        f"[gfex_chrome] progress {done_total}/{total} (batch {idx}/{len(pending_dates)}) | "
                        f"fetched={fetched} resumed={resumed_count} failed={failed} | "
                        f"last={d} [{syms_str}] | elapsed={elapsed:.1f}s eta={eta_s:.0f}s",
                        flush=True,
                    )

                if idx < len(pending_dates):
                    delay = args.sleep_min + random.random() * max(0.0, args.sleep_max - args.sleep_min)
                    await asyncio.sleep(delay)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        shutil.rmtree(profile_dir, ignore_errors=True)

    elapsed = time.monotonic() - t0
    print(
        f"[gfex_chrome] DONE elapsed={elapsed:.1f}s total={total} resumed={resumed_count} "
        f"fetched={fetched} failed={failed} stopped={stopped_reason}",
        flush=True,
    )
    return 0 if (failed == 0 and stopped_reason is None) else 2


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Cache GFEX warehouse receipts via isolated local Chrome.")
    p.add_argument("--start-date", default=START_DATE)
    p.add_argument("--end-date", default=END_DATE)
    p.add_argument("--sleep-min", type=float, default=0.35, help="Minimum polite pause (s) between requests")
    p.add_argument("--sleep-max", type=float, default=0.55, help="Maximum polite pause (s) between requests")
    p.add_argument("--retries", type=int, default=3, help="Retries for transient network/5xx errors")
    p.add_argument("--log-every", type=int, default=25, help="Progress log cadence in dates")
    p.add_argument("--limit", type=int, default=0, help="Optional max dates for smoke test (0 = all)")
    p.add_argument("--force", action="store_true", help="Re-fetch even if cached file already validates")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    rc = asyncio.run(run_fetcher(args))
    sys.exit(rc)


if __name__ == "__main__":
    main()
