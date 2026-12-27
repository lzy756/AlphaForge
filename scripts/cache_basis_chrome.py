"""Acquire 2024+ 100ppi daily spot-basis pages with a real local Chrome via CDP.

Assigned step A (see logs/team-alt-1227/PLAN.md):
- Target calendar: unique trading days >= 2024-01-01 from
  data/raw/rolling/daily/rb.parquet (723 days through 2026-12-25).
- Newest first, one serial browser, moderate pacing, resumable cache.
- Output verified UTF-8 document HTML to data/raw/rolling/cache/basis/YYYYMMDD.html
  for step B. Evidence lives in data/raw/rolling/basis_fetch/.
- Chrome is launched as the installed stable binary with an isolated temporary
  profile and driven over CDP with the venv `websockets` package. No existing
  browser tabs/profiles are touched.
- Each page is verified against the expected date (header table + title) and
  must contain the 100ppi comparison table (or an explicit 暂无数据 table).
  Wrong dates / missing tables are rejected, explicit blocks stop the run.

Chrome CDP is the only supported page transport. If Chrome cannot start, the
run records concrete launch evidence and stops; it never fetches a page through
another transport. The websockets sync client is entered/exited through its
context-manager API, and Chrome is launched without a wildcard remote-origins
flag or custom browser identification headers. Run `--transport chrome` outside
the restricted sandbox.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Callable

from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CALENDAR_PATH = PROJECT_ROOT / "data" / "raw" / "rolling" / "daily" / "rb.parquet"
CACHE_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "cache" / "basis"
EVIDENCE_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "basis_fetch"
REJECTED_DIR = EVIDENCE_DIR / "rejected"
MANIFEST_PATH = EVIDENCE_DIR / "manifest.jsonl"
SUMMARY_PATH = EVIDENCE_DIR / "summary.json"
CHROME_FAILURE_PATH = EVIDENCE_DIR / "chrome_launch_failure.json"
SCRATCH_DIR = PROJECT_ROOT / "logs" / "team-alt-1227" / "browser"

MIN_DATE = dt.date(2024, 1, 1)
URL_TEMPLATE = "https://www.100ppi.com/sf/day-{date_str}.html"
SOURCE_TAG = "100ppi_sf_day"

BLOCK_KEYWORDS = (
    "验证码",
    "访问过于频繁",
    "禁止访问",
    "captcha",
    "access denied",
    "waf",
    "人机验证",
    "安全验证",
)

BLOCKED_HTTP_STATUSES = frozenset({403, 429, 451, 503})

EXCHANGE_HEADERS = {
    "上海期货交易所",
    "郑州商品交易所",
    "大连商品交易所",
    "广州期货交易所",
    "上海国际能源交易中心",
}

CHROME_CANDIDATES = [
    Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe"),
    Path(r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"),
    Path(os.environ.get("LOCALAPPDATA", "")) / "Google/Chrome/Application/chrome.exe",
]

READY_JS = r"""
(() => {
  const body = document.body;
  const text = body ? (body.innerText || "") : "";
  return JSON.stringify({
    href: location.href,
    title: document.title || "",
    ready: document.readyState,
    tableCount: document.querySelectorAll("table").length,
    bodyText: text.slice(0, 8000)
  });
})()
"""

HTML_JS = r"""
(() => {
  const dt = document.doctype ? ("<!DOCTYPE " + document.doctype.name + ">\n") : "";
  return dt + document.documentElement.outerHTML;
})()
"""


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def cache_path(day: dt.date) -> Path:
    return CACHE_DIR / f"{day:%Y%m%d}.html"


def url_for(day: dt.date) -> str:
    return URL_TEMPLATE.format(date_str=day.isoformat())


def load_calendar_days() -> list[dt.date]:
    import pandas as pd

    if not CALENDAR_PATH.exists():
        raise FileNotFoundError(f"missing calendar source: {CALENDAR_PATH}")
    df = pd.read_parquet(CALENDAR_PATH, columns=["trade_date"])
    dates = pd.to_datetime(df["trade_date"], errors="coerce").dropna().dt.date
    return sorted({d for d in dates if d >= MIN_DATE})


def load_manifest_latest() -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    if not MANIFEST_PATH.exists():
        return latest
    with MANIFEST_PATH.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            d = obj.get("trade_date")
            if d:
                latest[str(d)] = obj
    return latest


def append_manifest(entry: dict[str, Any]) -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    with MANIFEST_PATH.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        fh.flush()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def atomic_write_json(path: Path, payload: Any) -> None:
    data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    atomic_write_bytes(path, data)


def count_commodity_rows(main_table: Any) -> int:
    count = 0
    for tr in main_table.find_all("tr"):
        if tr.find_parent("table") is not main_table:
            continue
        cells = tr.find_all(["th", "td"], recursive=False)
        vals = [c.get_text(" ", strip=True) for c in cells]
        if len(vals) < 7:
            continue
        first = vals[0].strip()
        if first in {"商品", "价格", ""} or first in EXCHANGE_HEADERS:
            continue
        count += 1
    return count


def detect_block(visible_text: str, title: str = "") -> str | None:
    hay = (title + "\n" + visible_text).lower()
    for kw in BLOCK_KEYWORDS:
        if kw.lower() in hay:
            return kw
    return None


def verify_page(
    html_text: str,
    expected_day: dt.date,
    visible_text: str | None = None,
    title: str | None = None,
) -> dict[str, Any]:
    """Verify a page's date, timestamp and comparison table strictly."""
    soup = BeautifulSoup(html_text, "lxml")
    page_title = (
        title if title is not None else (soup.title.get_text(" ", strip=True) if soup.title else "")
    )
    if visible_text is None:
        visible_text = soup.get_text(" ", strip=True)

    block_kw = detect_block(visible_text[:20000], page_title)
    if block_kw:
        return {
            "status": "blocked",
            "error": f"anti_bot_keyword:{block_kw}",
            "page_title": page_title,
            "page_date": "",
            "page_publish_time": "",
            "page_unit_header": "",
            "table_count": len(soup.find_all("table")),
            "commodity_rows": 0,
        }

    tables = soup.find_all("table")
    result: dict[str, Any] = {
        "status": "no_table",
        "error": "",
        "page_title": page_title,
        "page_date": "",
        "page_publish_time": "",
        "page_unit_header": "",
        "table_count": len(tables),
        "commodity_rows": 0,
    }

    title_date = ""
    m_title = re.search(r"(\d{4})年(\d{2})月(\d{2})日", page_title)
    if m_title:
        title_date = f"{m_title.group(1)}-{m_title.group(2)}-{m_title.group(3)}"

    if len(tables) < 2:
        result["error"] = f"expected>=2_tables_got_{len(tables)}"
        return result

    header_text = tables[0].get_text(" ", strip=True)
    m_dt = re.search(r"(\d{4})年(\d{2})月(\d{2})日\s*(\d{2}:\d{2})?", header_text)
    if m_dt:
        result["page_date"] = f"{m_dt.group(1)}-{m_dt.group(2)}-{m_dt.group(3)}"
        if m_dt.group(4):
            result["page_publish_time"] = f"{result['page_date']} {m_dt.group(4)}"
        else:
            result["page_publish_time"] = result["page_date"]
    unit_m = re.search(r"单位[:：]\s*([^\s<]+)", header_text)
    if unit_m:
        result["page_unit_header"] = unit_m.group(1)

    if result["page_date"] != expected_day.isoformat():
        result["status"] = "date_mismatch"
        result["error"] = (
            f"expected_{expected_day.isoformat()}_got_{result['page_date'] or 'empty'}"
        )
        return result
    if title_date and title_date != expected_day.isoformat():
        result["status"] = "date_mismatch"
        result["error"] = f"title_expected_{expected_day.isoformat()}_got_{title_date}"
        return result

    main_table = tables[1]
    main_text = main_table.get_text(" ", strip=True)
    header_slice = main_text[:600]
    if not all(k in header_slice for k in ("商品", "现货")):
        result["error"] = "main_table_header_missing"
        return result
    if not any(k in header_slice for k in ("最近合约", "主力合约")):
        result["error"] = "main_table_contract_header_missing"
        return result

    commodity_rows = count_commodity_rows(main_table)
    result["commodity_rows"] = commodity_rows
    if "暂无数据" in main_text and commodity_rows == 0:
        result["status"] = "no_data"
        result["error"] = ""
        return result
    if commodity_rows == 0:
        result["error"] = "no_commodity_rows"
        return result

    result["status"] = "ok"
    result["error"] = ""
    return result


class ChromeLaunchError(RuntimeError):
    pass


class CdpClient:
    def __init__(self, ws: Any) -> None:
        self.ws = ws
        self._next_id = 0
        self._events: list[dict[str, Any]] = []

    def clear_events(self) -> None:
        self._events.clear()

    def _send(self, method: str, params: dict[str, Any] | None) -> int:
        self._next_id += 1
        mid = self._next_id
        self.ws.send(
            json.dumps(
                {"id": mid, "method": method, "params": params or {}},
                ensure_ascii=False,
            )
        )
        return mid

    def command(
        self, method: str, params: dict[str, Any] | None = None, timeout: float = 30.0
    ) -> dict[str, Any]:
        mid = self._send(method, params)
        end = time.monotonic() + timeout
        while True:
            remain = end - time.monotonic()
            if remain <= 0:
                raise TimeoutError(f"CDP command timeout: {method}")
            msg = json.loads(self.ws.recv(timeout=remain))
            if msg.get("id") == mid:
                if "error" in msg:
                    raise RuntimeError(f"CDP error for {method}: {msg['error']}")
                return msg.get("result", {})
            if "method" in msg:
                self._events.append(msg)

    def pump_events(self, handler: Callable[[dict[str, Any]], Any], timeout: float = 30.0) -> Any:
        end = time.monotonic() + timeout
        while self._events:
            msg = self._events.pop(0)
            res = handler(msg)
            if res is not None:
                return res
        while True:
            remain = end - time.monotonic()
            if remain <= 0:
                raise TimeoutError("CDP event wait timeout")
            msg = json.loads(self.ws.recv(timeout=remain))
            if "method" not in msg:
                continue
            res = handler(msg)
            if res is not None:
                return res


class ChromeTransport:
    name = "chrome_cdp"

    def __init__(
        self,
        chrome_exe: Path,
        headed: bool,
        timeout: float,
        run_id: str,
    ) -> None:
        self.chrome_exe = chrome_exe
        self.headed = headed
        self.timeout = timeout
        self.run_id = run_id
        self.proc: subprocess.Popen[bytes] | None = None
        self.profile_dir: Path | None = None
        self.log_path: Path | None = None
        self.log_fh: Any = None
        self.ws: Any = None
        self.ws_stack: ExitStack | None = None
        self.client: CdpClient | None = None
        self._log_tail_cache = ""
        self.meta: dict[str, Any] = {}

    def log_tail(self, limit: int = 2000) -> str:
        if self.log_path and self.log_path.exists():
            try:
                return self.log_path.read_text(encoding="utf-8", errors="replace")[-limit:]
            except OSError:
                return self._log_tail_cache
        return self._log_tail_cache

    def start(self) -> None:
        if not self.chrome_exe.exists():
            raise ChromeLaunchError(f"chrome executable not found: {self.chrome_exe}")
        from websockets.sync.client import connect

        SCRATCH_DIR.mkdir(parents=True, exist_ok=True)
        self.profile_dir = Path(
            tempfile.mkdtemp(prefix=f"chrome_profile_{self.run_id}_", dir=str(SCRATCH_DIR))
        )
        self.log_path = SCRATCH_DIR / f"{self.profile_dir.name}.log"
        self.log_fh = self.log_path.open("w", encoding="utf-8")
        args = [
            str(self.chrome_exe),
            "--remote-debugging-port=0",
            f"--user-data-dir={self.profile_dir}",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-background-networking",
            "--disable-component-update",
            "--disable-sync",
            "--disable-extensions",
            "--disable-background-mode",
            "--window-size=1366,900",
            "--lang=zh-CN",
        ]
        if not self.headed:
            args.append("--headless=new")
        args.append("about:blank")
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        self.proc = subprocess.Popen(
            args,
            stdout=self.log_fh,
            stderr=subprocess.STDOUT,
            creationflags=creationflags,
        )
        port_file = self.profile_dir / "DevToolsActivePort"
        deadline = time.monotonic() + 20.0
        lines: list[str] = []
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log_fh.flush()
                raise ChromeLaunchError(
                    f"chrome exited before DevTools port (rc={self.proc.returncode}); "
                    f"stderr_tail={self.log_tail(600)!r}"
                )
            if port_file.exists():
                lines = port_file.read_text(encoding="utf-8", errors="replace").splitlines()
                if lines:
                    break
            time.sleep(0.2)
        if not lines:
            self.log_fh.flush()
            raise ChromeLaunchError(
                f"timeout waiting for DevToolsActivePort; stderr_tail={self.log_tail(600)!r}"
            )
        port = int(lines[0])
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/json/list", timeout=5) as resp:
            targets = json.loads(resp.read().decode("utf-8"))
        page = next((t for t in targets if t.get("type") == "page"), None)
        if not page or not page.get("webSocketDebuggerUrl"):
            raise ChromeLaunchError(f"no page target in fresh profile: {targets!r}")
        self.ws_stack = ExitStack()
        try:
            self.ws = self.ws_stack.enter_context(
                connect(page["webSocketDebuggerUrl"], max_size=None, open_timeout=10)
            )
        except Exception:
            self.ws_stack.close()
            self.ws_stack = None
            raise
        self.client = CdpClient(self.ws)
        self.client.command("Page.enable", timeout=10)
        self.client.command("Network.enable", timeout=10)
        self.client.command("Runtime.enable", timeout=10)
        self.meta = {
            "chrome_exe": str(self.chrome_exe),
            "profile_dir": str(self.profile_dir),
            "log_path": str(self.log_path),
            "headed": self.headed,
            "page_target_url": page.get("url"),
        }

    def fetch(self, day: dt.date) -> dict[str, Any]:
        assert self.client is not None
        url = url_for(day)
        self.client.clear_events()
        try:
            nav = self.client.command(
                "Page.navigate", {"url": url}, timeout=max(30.0, self.timeout)
            )
        except Exception as exc:
            return {
                "ok": False,
                "status": "transport_error",
                "error": f"navigate_command:{exc!r}",
                "http_status": None,
                "final_url": url,
                "transport": self.name,
            }
        if nav.get("errorText"):
            return {
                "ok": False,
                "status": "transport_error",
                "error": f"navigate_error:{nav['errorText']}",
                "http_status": None,
                "final_url": url,
                "transport": self.name,
            }
        frame_id = nav.get("frameId")
        state: dict[str, Any] = {
            "http_status": None,
            "final_url": url,
            "loading_error": None,
        }

        def on_event(msg: dict[str, Any]) -> str | None:
            method = msg.get("method")
            params = msg.get("params", {})
            if method == "Network.responseReceived":
                if params.get("type") == "Document" and (
                    frame_id is None or params.get("frameId") == frame_id
                ):
                    resp = params.get("response", {})
                    state["http_status"] = resp.get("status")
                    state["final_url"] = resp.get("url") or url
            elif method == "Network.loadingFailed":
                if params.get("type") == "Document" and (
                    frame_id is None or params.get("frameId") == frame_id
                ):
                    state["loading_error"] = params.get("errorText") or "loading_failed"
                    return "failed"
            elif method == "Page.loadEventFired":
                return "load"
            return None

        try:
            self.client.pump_events(on_event, timeout=max(20.0, self.timeout))
        except TimeoutError:
            pass

        read_info: dict[str, Any] = {}
        deadline = time.monotonic() + min(12.0, max(5.0, self.timeout))
        while state["http_status"] not in BLOCKED_HTTP_STATUSES and time.monotonic() < deadline:
            try:
                r = self.client.command(
                    "Runtime.evaluate",
                    {"expression": READY_JS, "returnByValue": True},
                    timeout=10,
                )
                raw = (r.get("result") or {}).get("value")
                if isinstance(raw, str) and raw:
                    read_info = json.loads(raw)
                    if read_info.get("ready") == "complete" and (
                        int(read_info.get("tableCount") or 0) >= 2
                        or "暂无数据" in (read_info.get("bodyText") or "")
                    ):
                        break
            except Exception:
                pass
            time.sleep(0.3)

        try:
            r = self.client.command(
                "Runtime.evaluate",
                {"expression": HTML_JS, "returnByValue": True},
                timeout=20,
            )
            if r.get("exceptionDetails"):
                return {
                    "ok": False,
                    "status": "transport_error",
                    "error": f"js_extract_exception:{r['exceptionDetails']!r}",
                    "http_status": state["http_status"],
                    "final_url": state["final_url"],
                    "transport": self.name,
                }
            html_text = (r.get("result") or {}).get("value")
        except Exception as exc:
            return {
                "ok": False,
                "status": "transport_error",
                "error": f"html_extract:{exc!r}",
                "http_status": state["http_status"],
                "final_url": state["final_url"],
                "transport": self.name,
            }
        if not isinstance(html_text, str) or not html_text:
            status_code = state["http_status"]
            if status_code in BLOCKED_HTTP_STATUSES:
                return {
                    "ok": False,
                    "status": "blocked_http",
                    "error": f"http_{status_code}",
                    "http_status": status_code,
                    "final_url": state["final_url"] or read_info.get("href") or url,
                    "raw_bytes": None,
                    "transport": self.name,
                    "transport_meta": self.meta,
                }
            return {
                "ok": False,
                "status": "transport_error",
                "error": "empty_document_html",
                "http_status": state["http_status"],
                "final_url": state["final_url"],
                "transport": self.name,
            }
        status_code = state["http_status"]
        if status_code in BLOCKED_HTTP_STATUSES:
            return {
                "ok": False,
                "status": "blocked_http",
                "error": f"http_{status_code}",
                "http_status": status_code,
                "final_url": state["final_url"] or read_info.get("href") or url,
                "html_text": html_text,
                "raw_bytes": html_text.encode("utf-8"),
                "visible_text": read_info.get("bodyText"),
                "title": read_info.get("title"),
                "transport": self.name,
                "transport_meta": self.meta,
            }
        return {
            "ok": True,
            "status": "fetched",
            "http_status": state["http_status"],
            "final_url": state["final_url"] or read_info.get("href") or url,
            "html_text": html_text,
            "visible_text": read_info.get("bodyText"),
            "title": read_info.get("title"),
            "loading_error": state.get("loading_error"),
            "transport": self.name,
            "transport_meta": self.meta,
        }

    def close(self) -> None:
        stack = self.ws_stack
        self.ws_stack = None
        self.ws = None
        self.client = None
        if stack is not None:
            try:
                stack.close()
            except Exception:
                pass
        proc = self.proc
        if proc is not None:
            try:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
            except Exception:
                pass
            self.proc = None
        if self.log_fh is not None:
            try:
                self.log_fh.close()
            except Exception:
                pass
            self.log_fh = None
        if self.profile_dir is not None:
            for _ in range(6):
                shutil.rmtree(self.profile_dir, ignore_errors=True)
                if not self.profile_dir.exists():
                    break
                time.sleep(0.5)
            self.profile_dir = None


def choose_chrome_exe(override: str | None) -> Path:
    if override:
        p = Path(override)
        if not p.exists():
            raise FileNotFoundError(f"--chrome-exe not found: {p}")
        return p
    env_exe = os.environ.get("CHROME_EXE")
    if env_exe and Path(env_exe).exists():
        return Path(env_exe)
    for cand in CHROME_CANDIDATES:
        if cand.exists():
            return cand
    raise FileNotFoundError("no installed Chrome executable found")


def record_chrome_failure(run_id: str, chrome: ChromeTransport, exc: Exception) -> dict[str, Any]:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "recorded_at_utc": utc_now(),
        "run_id": run_id,
        "chrome_exe": str(chrome.chrome_exe),
        "chrome_exe_exists": chrome.chrome_exe.exists(),
        "error_type": type(exc).__name__,
        "error": str(exc),
        "stderr_log_path": str(chrome.log_path) if chrome.log_path else None,
        "stderr_tail": chrome.log_tail(2000),
        "note": (
            "Chrome failed to launch or connect before any page could be "
            "opened. No page was fetched and the run stopped."
        ),
    }
    atomic_write_json(CHROME_FAILURE_PATH, payload)
    return payload


def verify_cached_file(day: dt.date) -> dict[str, Any] | None:
    path = cache_path(day)
    if not path.exists():
        return None
    try:
        html_bytes = path.read_bytes()
        html_text = html_bytes.decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    ver = verify_page(html_text, day)
    if ver["status"] in {"ok", "no_data"}:
        ver["sha256"] = sha256_bytes(html_bytes)
        ver["bytes"] = len(html_bytes)
        return ver
    return None


def build_summary(
    calendar_days: list[dt.date],
    manifest: dict[str, dict[str, Any]],
    last_run: dict[str, Any],
) -> dict[str, Any]:
    cal_iso = [d.isoformat() for d in calendar_days]
    cal_set = set(cal_iso)
    latest: dict[str, dict[str, Any]] = {}
    for d, rec in manifest.items():
        if d in cal_set:
            latest[d] = rec
    status_counts: dict[str, int] = {}
    transport_counts: dict[str, int] = {}
    cached_ok = 0
    cached_no_data = 0
    missing: list[str] = []
    total_rows = 0
    for d in cal_iso:
        rec = latest.get(d)
        p = cache_path(dt.date.fromisoformat(d))
        valid_file = False
        if p.exists() and rec and rec.get("status") in {"ok", "no_data"}:
            try:
                valid_file = sha256_bytes(p.read_bytes()) == rec.get("sha256")
            except OSError:
                valid_file = False
        if not rec:
            missing.append(d)
            continue
        status = str(rec.get("status"))
        status_counts[status] = status_counts.get(status, 0) + 1
        if status in {"ok", "no_data"} and valid_file:
            transport_counts[str(rec.get("transport"))] = (
                transport_counts.get(str(rec.get("transport")), 0) + 1
            )
            if status == "ok":
                cached_ok += 1
                total_rows += int(rec.get("commodity_rows") or 0)
            else:
                cached_no_data += 1
        else:
            missing.append(d)
    return {
        "generated_at_utc": utc_now(),
        "source": SOURCE_TAG,
        "url_template": URL_TEMPLATE,
        "target_min_date": calendar_days[0].isoformat() if calendar_days else None,
        "target_max_date": calendar_days[-1].isoformat() if calendar_days else None,
        "target_unique_trading_days": len(calendar_days),
        "cache_dir": str(CACHE_DIR.relative_to(PROJECT_ROOT)),
        "cached_files_ok": cached_ok,
        "cached_files_no_data": cached_no_data,
        "cached_valid_total": cached_ok + cached_no_data,
        "cached_commodity_rows": total_rows,
        "remaining_dates_count": len(missing),
        "remaining_dates_newest_first": sorted(missing, reverse=True)[:60],
        "latest_manifest_status_counts": status_counts,
        "valid_transport_counts": transport_counts,
        "chrome_launch_failure_present": CHROME_FAILURE_PATH.exists(),
        "last_run": last_run,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Resumable 100ppi daily basis acquisition (Chrome CDP, newest first)."
    )
    p.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Maximum number of new calendar dates to fetch this run (0 = all).",
    )
    p.add_argument(
        "--dates",
        default="",
        help="Optional comma-separated YYYYMMDD dates (must be in calendar), newest-first.",
    )
    p.add_argument(
        "--delay",
        type=float,
        default=1.0,
        help="Base polite delay in seconds after each fetched page (default 1.0).",
    )
    p.add_argument(
        "--jitter",
        type=float,
        default=0.3,
        help="Random extra delay in seconds (default 0.3).",
    )
    p.add_argument(
        "--transport",
        choices=["chrome"],
        default="chrome",
        help="Page transport; only Chrome CDP is supported (default: chrome).",
    )
    p.add_argument("--chrome-exe", default=None, help="Override Chrome executable path.")
    p.add_argument(
        "--headed",
        action="store_true",
        help="Launch Chrome with a visible window instead of --headless=new.",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="Per-request/navigation timeout in seconds (default 30).",
    )
    p.add_argument(
        "--max-consecutive-errors",
        type=int,
        default=3,
        help="Stop after this many consecutive non-blocking failures (default 3).",
    )
    p.add_argument(
        "--summary-every",
        type=int,
        default=25,
        help="Rewrite summary.json every N fetched pages (default 25).",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    t_start = time.monotonic()
    run_id = dt.datetime.now().strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:6]
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    all_days = load_calendar_days()
    if len(all_days) != 723:
        print(
            f"WARNING: calendar has {len(all_days)} unique trading days >= 2024 (expected 723)",
            file=sys.stderr,
        )
    day_map = {d: d for d in all_days}
    if args.dates:
        requested: list[dt.date] = []
        for token in args.dates.split(","):
            token = token.strip()
            if not token:
                continue
            d = dt.datetime.strptime(token, "%Y%m%d").date()
            if d not in day_map:
                raise SystemExit(
                    f"--dates contains {d.isoformat()} which is not in the "
                    f"rb.parquet trading calendar >= {MIN_DATE.isoformat()}"
                )
            requested.append(d)
        target_days = sorted(set(requested), reverse=True)
    else:
        target_days = list(reversed(all_days))  # newest first

    manifest = load_manifest_latest()

    # Recover any valid cache file that lacks a valid manifest record (crash window).
    done: set[dt.date] = set()
    for day in target_days:
        ds = day.isoformat()
        rec = manifest.get(ds)
        path = cache_path(day)
        if rec and rec.get("status") in {"ok", "no_data"} and path.exists():
            try:
                if sha256_bytes(path.read_bytes()) == rec.get("sha256"):
                    done.add(day)
                    continue
            except OSError:
                pass
        if path.exists() and not rec:
            ver = verify_cached_file(day)
            if ver is not None:
                recovered = {
                    "run_id": run_id,
                    "trade_date": ds,
                    "url": url_for(day),
                    "transport": "cache_recovered",
                    "fetched_at_utc": utc_now(),
                    "http_status": None,
                    "final_url": url_for(day),
                    "status": ver["status"],
                    "error": "",
                    "page_date": ver["page_date"],
                    "page_publish_time": ver["page_publish_time"],
                    "page_unit_header": ver["page_unit_header"],
                    "page_title": ver["page_title"],
                    "table_count": ver["table_count"],
                    "commodity_rows": ver["commodity_rows"],
                    "sha256": ver["sha256"],
                    "bytes": ver["bytes"],
                    "cached_path": str(path.relative_to(PROJECT_ROOT)),
                    "attempts": 0,
                    "recovered_from_cache": True,
                }
                append_manifest(recovered)
                manifest[ds] = recovered
                done.add(day)

    pending = [d for d in target_days if d not in done]
    if args.limit and args.limit > 0:
        pending = pending[: args.limit]
    if not pending:
        summary = build_summary(
            all_days,
            manifest,
            {
                "run_id": run_id,
                "stop_reason": "nothing_to_fetch",
                "elapsed_sec": round(time.monotonic() - t_start, 2),
                "fetched_this_run": 0,
            },
        )
        atomic_write_json(SUMMARY_PATH, summary)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    # Chrome CDP is the only supported transport (serial).
    chrome_exe = choose_chrome_exe(args.chrome_exe)
    chrome_obj = ChromeTransport(
        chrome_exe=chrome_exe,
        headed=args.headed,
        timeout=args.timeout,
        run_id=run_id,
    )
    try:
        chrome_obj.start()
    except Exception as exc:
        evidence = record_chrome_failure(run_id, chrome_obj, exc)
        chrome_obj.close()
        print(
            "Chrome CDP transport failed; stopping because it is the only supported transport.",
            file=sys.stderr,
        )
        print(json.dumps(evidence, ensure_ascii=False, indent=2), file=sys.stderr)
        return 2
    transport = chrome_obj

    stop_reason = "completed"
    fetched_this_run = 0
    consecutive_errors = 0
    statuses_this_run: dict[str, int] = {}
    rejections: list[dict[str, Any]] = []
    total_pending = len(pending)

    try:
        for idx, day in enumerate(pending, start=1):
            ds = day.isoformat()
            url = url_for(day)
            attempts = 0
            final_entry: dict[str, Any] | None = None
            final_stop = False
            while attempts < 2:
                attempts += 1
                fetched_at = utc_now()
                fetch = transport.fetch(day)
                fetch_status = fetch.get("status")
                transport_meta = fetch.get("transport_meta") or transport.meta
                base_entry: dict[str, Any] = {
                    "run_id": run_id,
                    "trade_date": ds,
                    "url": url,
                    "transport": fetch.get("transport", transport.name),
                    "transport_meta": transport_meta,
                    "fetched_at_utc": fetched_at,
                    "http_status": fetch.get("http_status"),
                    "final_url": fetch.get("final_url"),
                    "page_date": "",
                    "page_publish_time": "",
                    "page_unit_header": "",
                    "page_title": "",
                    "table_count": 0,
                    "commodity_rows": 0,
                    "sha256": "",
                    "bytes": 0,
                    "cached_path": "",
                    "attempts": attempts,
                }
                if not fetch.get("ok"):
                    base_entry["status"] = str(fetch_status or "transport_error")
                    base_entry["error"] = str(fetch.get("error") or "")
                    base_entry["accepted"] = False
                    raw = fetch.get("raw_bytes")
                    if raw is not None and (
                        base_entry["status"] in {"blocked_http", "blocked_redirect"}
                    ):
                        ev_path = REJECTED_DIR / f"{day:%Y%m%d}_{run_id}.html"
                        atomic_write_bytes(ev_path, raw)
                        base_entry["rejected_evidence_path"] = str(
                            ev_path.relative_to(PROJECT_ROOT)
                        )
                    final_entry = base_entry
                    # Explicit blocks stop immediately; redirect blocks stop too.
                    if base_entry["status"] in {
                        "blocked_http",
                        "blocked_redirect",
                        "blocked",
                    }:
                        final_stop = True
                        break
                    # Retry request/transport errors and 5xx once; 4xx no retry.
                    hs = base_entry.get("http_status")
                    retryable = base_entry["status"] in {
                        "request_error",
                        "transport_error",
                    } or (isinstance(hs, int) and hs >= 500 and hs not in {503})
                    if retryable and attempts < 2:
                        time.sleep(min(5.0, args.delay * 2.0 + random.uniform(0.2, 0.8)))
                        continue
                    break

                html_text = fetch["html_text"]
                ver = verify_page(
                    html_text,
                    day,
                    visible_text=fetch.get("visible_text"),
                    title=fetch.get("title"),
                )
                # Ensure output cache is canonical UTF-8.
                html_bytes = html_text.encode("utf-8")
                base_entry.update(
                    {
                        "status": ver["status"],
                        "error": ver["error"],
                        "page_date": ver["page_date"],
                        "page_publish_time": ver["page_publish_time"],
                        "page_unit_header": ver["page_unit_header"],
                        "page_title": ver["page_title"],
                        "table_count": ver["table_count"],
                        "commodity_rows": ver["commodity_rows"],
                        "sha256": sha256_bytes(html_bytes),
                        "bytes": len(html_bytes),
                    }
                )
                if ver["status"] in {"ok", "no_data"}:
                    path = cache_path(day)
                    atomic_write_bytes(path, html_bytes)
                    base_entry["cached_path"] = str(path.relative_to(PROJECT_ROOT))
                    base_entry["accepted"] = True
                    final_entry = base_entry
                    break
                # Rejected pages: save evidence, never write cache.
                ev_path = REJECTED_DIR / f"{day:%Y%m%d}_{run_id}.html"
                atomic_write_bytes(ev_path, html_bytes)
                base_entry["rejected_evidence_path"] = str(ev_path.relative_to(PROJECT_ROOT))
                base_entry["accepted"] = False
                final_entry = base_entry
                if ver["status"] == "blocked":
                    final_stop = True
                    break
                if attempts < 2:
                    time.sleep(min(5.0, args.delay * 2.0 + random.uniform(0.2, 0.8)))
                    continue
                break

            assert final_entry is not None
            status = str(final_entry["status"])
            accepted = bool(final_entry.get("accepted"))
            statuses_this_run[status] = statuses_this_run.get(status, 0) + 1
            append_manifest(final_entry)
            manifest[ds] = final_entry
            fetched_this_run += 1

            if accepted:
                consecutive_errors = 0
            elif status in {"blocked", "blocked_http", "blocked_redirect"}:
                consecutive_errors = 0
            else:
                consecutive_errors += 1
                rejections.append(
                    {
                        "trade_date": ds,
                        "status": status,
                        "error": final_entry.get("error", ""),
                        "attempts": final_entry.get("attempts", attempts),
                    }
                )

            print(
                f"[{idx}/{total_pending}] {ds} status={status} "
                f"rows={final_entry.get('commodity_rows', 0)} "
                f"http={final_entry.get('http_status')} "
                f"transport={final_entry.get('transport')} "
                f"attempts={final_entry.get('attempts', attempts)}",
                flush=True,
            )

            if args.summary_every > 0 and fetched_this_run % args.summary_every == 0:
                summary = build_summary(
                    all_days,
                    manifest,
                    {
                        "run_id": run_id,
                        "stop_reason": "in_progress",
                        "elapsed_sec": round(time.monotonic() - t_start, 2),
                        "fetched_this_run": fetched_this_run,
                        "statuses_this_run": statuses_this_run,
                    },
                )
                atomic_write_json(SUMMARY_PATH, summary)

            if final_stop:
                stop_reason = f"blocked:{status}:{final_entry.get('error', '')}"
                break
            if consecutive_errors >= args.max_consecutive_errors:
                stop_reason = f"consecutive_errors:{consecutive_errors}"
                break

            if idx < total_pending:
                time.sleep(args.delay + random.uniform(0.0, max(0.0, args.jitter)))
    finally:
        try:
            transport.close()
        except Exception:
            pass

    summary = build_summary(
        all_days,
        manifest,
        {
            "run_id": run_id,
            "stop_reason": stop_reason,
            "elapsed_sec": round(time.monotonic() - t_start, 2),
            "fetched_this_run": fetched_this_run,
            "statuses_this_run": statuses_this_run,
            "rejections": rejections[:50],
            "requested_dates": [d.isoformat() for d in target_days] if args.dates else None,
            "limit": args.limit,
            "delay": args.delay,
            "jitter": args.jitter,
            "transport_requested": args.transport,
            "transport_used": transport.name,
        },
    )
    atomic_write_json(SUMMARY_PATH, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if stop_reason.startswith("blocked") or stop_reason.startswith("consecutive_errors"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
