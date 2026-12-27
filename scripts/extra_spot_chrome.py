"""Acquire verified 100ppi daily benchmark spot prices for missing basis symbols.

Step J (Phase 3 data completion, 2026-12-27):
- Investigates the 9 research symbols absent from the main 52-symbol 100ppi
  ``/sf/day-YYYY-MM-DD.html`` collection:
  ``AP, CJ, PK, ao, b, cs, lu, nr, sc``.
- Only emits series with an exact, audited CNY spot benchmark match on public
  100ppi pages (no wrong-grade proxies, no USD benchmarks like WTI/Brent or
  380CST USD fuel oil, no 1-off dealer quotes, no forward fill).
- Currently verified exact match:
  - ``cs`` (DCE 玉米淀粉, CNY/ton): ``生意社玉米淀粉基准价`` (pid=3107,
    ``/rawmex/detail-1209.html``, public paginated archive
    ``https://www.100ppi.com/news/list--1217-3107-{page}.html``, 50 dated rows
    per page, published daily at ``08:30`` Asia/Shanghai <= ``18:00``).
- Uses installed local Chrome with an isolated temporary profile over CDP
  (``websockets.sync.client``), never touching personal profiles, paywalls, or
  anti-bot challenges.
- Writes ONLY under ``data/raw/rolling/extra_spot/`` (cache, per-observation
  evidence JSONs, audit JSON, and independent ``project_basis.parquet`` with
  identical ``SPOT_BASIS_SCHEMA`` and explicit per-series ``source``) and
  scratch profiles/logs under ``logs/team-alt-1227/extra_spot/``.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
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
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from alphaforge.config import get_research_symbols, load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    SPOT_BASIS_PK,
    SPOT_BASIS_SCHEMA,
    empty_dataframe,
    enforce_schema,
    write_parquet_atomic,
)

DEFAULT_OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "extra_spot"
DEFAULT_SCRATCH_DIR = PROJECT_ROOT / "logs" / "team-alt-1227" / "extra_spot"
DEFAULT_REAL_RETURNS = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

DEFAULT_MIN_DATE = dt.date(2024, 1, 1)
PUBLISH_CUTOFF_HOUR = 18
PUBLISH_CUTOFF_MINUTE = 0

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
    liCount: document.querySelectorAll("li").length,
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


@dataclass(frozen=True)
class BenchmarkSeriesSpec:
    symbol: str
    raw_symbol: str
    exchange: str
    product_id: int
    rawmex_id: int
    list_url_template: str
    expected_unit: str
    quality_grade: str
    source_name: str
    futures_unit: str
    unit_factor: float = 1.0


# Verified exact-match 100ppi benchmark series among the 9 missing symbols.
VERIFIED_SERIES: dict[str, BenchmarkSeriesSpec] = {
    "cs": BenchmarkSeriesSpec(
        symbol="cs",
        raw_symbol="玉米淀粉",
        exchange="DCE",
        product_id=3107,
        rawmex_id=1209,
        list_url_template="https://www.100ppi.com/news/list--1217-3107-{page}.html",
        expected_unit="元/吨",
        quality_grade="国产玉米淀粉（国家一级标准）",
        source_name="100ppi_news_benchmark_cs+rolling_real_returns_close_raw",
        futures_unit="元/吨",
        unit_factor=1.0,
    ),
}

# Explicit audit findings for all 9 symbols absent from main /sf/day collection.
MISSING_SYMBOL_INVESTIGATION: dict[str, dict[str, Any]] = {
    "cs": {
        "name": "玉米淀粉",
        "exchange": "DCE",
        "status": "verified_exact_match",
        "matched_series": "生意社玉米淀粉基准价 (pid=3107, rawmex/detail-1209)",
        "unit": "元/吨 (CNY/ton, matches DCE cs)",
        "publish_schedule": "08:30 Asia/Shanghai (<= 18:00 lock)",
        "archive_url": "https://www.100ppi.com/news/list--1217-3107-{page}.html",
        "constraint": "None for 2024-2026; 50 dated daily benchmark items per listing page.",
    },
    "AP": {
        "name": "苹果",
        "exchange": "CZCE",
        "status": "unavailable_on_100ppi",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "Absent from 100ppi benchmark catalogs (monitor: 448 commodities, monitor2: 445, "
            "ppi portals: 282). futures.100ppi.com/list-11-2328-1.html carries only CZCE "
            "futures OHLC/settlement data, no public spot benchmark."
        ),
    },
    "CJ": {
        "name": "红枣",
        "exchange": "CZCE",
        "status": "unavailable_on_100ppi",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "Absent from 100ppi benchmark catalogs (monitor/monitor2/ppi = 0 matches). "
            "futures.100ppi.com/list-11-2350-1.html carries only CZCE futures data."
        ),
    },
    "PK": {
        "name": "花生",
        "exchange": "CZCE",
        "status": "unavailable_on_100ppi",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "Absent from 100ppi benchmark catalogs (monitor/monitor2/ppi = 0 matches). "
            "futures.100ppi.com/list-11-2363-1.html carries only CZCE futures data."
        ),
    },
    "ao": {
        "name": "氧化铝",
        "exchange": "SHFE",
        "status": "unavailable_on_100ppi",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "Absent from 100ppi benchmark catalogs (only aluminum ingot '铝'/al and "
            "unrelated aluminum chemicals such as 氟化铝/聚合氯化铝 exist; no alumina benchmark)."
        ),
    },
    "b": {
        "name": "黄大豆2号",
        "exchange": "DCE",
        "status": "rejected_grade_mismatch",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "100ppi only publishes '大豆' (/vane/detail-769.html, ~5084 CNY/t on 2026-12-25), "
            "which is domestic non-GMO food-grade soybean already mapped to DCE 'a' (豆一). "
            "DCE 'b' (豆二, ~3775 CNY/t) is imported crushing soybean; reusing '大豆' would be "
            "a disguised wrong-grade proxy."
        ),
    },
    "lu": {
        "name": "低硫燃料油",
        "exchange": "INE",
        "status": "rejected_grade_currency_mismatch",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "100ppi publishes only '燃料油' (/vane/detail-387.html, ~6787.50 CNY/t domestic "
            "tax-inclusive 180CST already mapped to SHFE 'fu') and '燃料油380CST' "
            "(/vane/detail-1310.html, ~679.50 USD/t high-sulfur in USD). Neither matches "
            "INE 'lu' (0.5% low-sulfur bonded marine fuel oil, CNY/t, ~4320)."
        ),
    },
    "nr": {
        "name": "20号胶",
        "exchange": "INE",
        "status": "rejected_grade_tax_mismatch",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "100ppi publishes only '天然橡胶' (/vane/detail-586.html, ~19833.33 CNY/t domestic "
            "tax-inclusive SCRWF/SVR3L already mapped to SHFE 'ru'). No bonded tax-exclusive "
            "TSR20 ('20号胶', INE 'nr' ~17400 CNY/t) benchmark exists."
        ),
    },
    "sc": {
        "name": "原油",
        "exchange": "INE",
        "status": "rejected_unrelated_international_grade",
        "matched_series": None,
        "unit": None,
        "publish_schedule": None,
        "archive_url": None,
        "constraint": (
            "100ppi publishes only international 'WTI原油' (/vane/detail-1036.html) and "
            "'Brent原油' (/vane/detail-1127.html) in USD/bbl; no INE bonded medium sour crude "
            "CNY/bbl (~568) benchmark exists. WTI/Brent are explicitly excluded."
        ),
    },
}


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_bytes(
        path,
        json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
    )


def detect_block(visible_text: str, title: str = "") -> str | None:
    hay = (title + "\n" + visible_text).lower()
    for kw in BLOCK_KEYWORDS:
        if kw.lower() in hay:
            return kw
    return None


def choose_chrome_exe(override: str | None = None) -> Path:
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

    def pump_events(
        self, handler: Callable[[dict[str, Any]], Any], timeout: float = 30.0
    ) -> Any:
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
    """Isolated local Chrome CDP page fetcher (never touches user profiles)."""

    name = "chrome_cdp"

    def __init__(
        self,
        chrome_exe: Path,
        scratch_dir: Path = DEFAULT_SCRATCH_DIR,
        headed: bool = False,
        timeout: float = 25.0,
        run_id: str | None = None,
    ) -> None:
        self.chrome_exe = chrome_exe
        self.scratch_dir = scratch_dir
        self.headed = headed
        self.timeout = timeout
        self.run_id = run_id or uuid.uuid4().hex[:10]
        self.proc: subprocess.Popen[bytes] | None = None
        self.profile_dir: Path | None = None
        self.log_path: Path | None = None
        self.log_fh: Any = None
        self.ws: Any = None
        self.ws_stack: ExitStack | None = None
        self.client: CdpClient | None = None
        self.meta: dict[str, Any] = {}

    def log_tail(self, limit: int = 1500) -> str:
        if self.log_path and self.log_path.exists():
            try:
                return self.log_path.read_text(encoding="utf-8", errors="replace")[-limit:]
            except OSError:
                return ""
        return ""

    def start(self) -> None:
        if not self.chrome_exe.exists():
            raise ChromeLaunchError(f"chrome executable not found: {self.chrome_exe}")
        from websockets.sync.client import connect

        self.scratch_dir.mkdir(parents=True, exist_ok=True)
        self.profile_dir = Path(
            tempfile.mkdtemp(
                prefix=f"extra_spot_profile_{self.run_id}_",
                dir=str(self.scratch_dir),
            )
        )
        self.log_path = self.scratch_dir / f"{self.profile_dir.name}.log"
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
                    f"chrome exited before DevToolsActivePort (rc={self.proc.returncode}); "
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
            raise ChromeLaunchError(f"no page target in isolated profile: {targets!r}")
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
        }

    def fetch_url(self, url: str) -> dict[str, Any]:
        assert self.client is not None
        self.client.clear_events()
        try:
            nav = self.client.command(
                "Page.navigate", {"url": url}, timeout=max(25.0, self.timeout)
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
            self.client.pump_events(on_event, timeout=max(18.0, self.timeout))
        except TimeoutError:
            pass

        read_info: dict[str, Any] = {}
        deadline = time.monotonic() + min(10.0, max(4.0, self.timeout))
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
                    if read_info.get("ready") == "complete":
                        break
            except Exception:
                pass
            time.sleep(0.25)

        try:
            r = self.client.command(
                "Runtime.evaluate",
                {"expression": HTML_JS, "returnByValue": True},
                timeout=15,
            )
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

        status_code = state["http_status"]
        if status_code in BLOCKED_HTTP_STATUSES:
            return {
                "ok": False,
                "status": "blocked_http",
                "error": f"http_{status_code}",
                "http_status": status_code,
                "final_url": state["final_url"] or read_info.get("href") or url,
                "html_text": html_text if isinstance(html_text, str) else "",
                "transport": self.name,
            }
        if not isinstance(html_text, str) or not html_text:
            return {
                "ok": False,
                "status": "transport_error",
                "error": "empty_document_html",
                "http_status": status_code,
                "final_url": state["final_url"],
                "transport": self.name,
            }
        block_kw = detect_block(read_info.get("bodyText", ""), read_info.get("title", ""))
        if block_kw:
            return {
                "ok": False,
                "status": "blocked",
                "error": f"anti_bot_keyword:{block_kw}",
                "http_status": status_code,
                "final_url": state["final_url"] or read_info.get("href") or url,
                "html_text": html_text,
                "transport": self.name,
            }
        return {
            "ok": True,
            "status": "fetched",
            "http_status": status_code,
            "final_url": state["final_url"] or read_info.get("href") or url,
            "html_text": html_text,
            "title": read_info.get("title", ""),
            "transport": self.name,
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
                time.sleep(0.4)
            self.profile_dir = None


def _normalize_abs_url(href: str, base: str = "https://www.100ppi.com/news/") -> str:
    h = href.strip()
    if h.startswith("http://") or h.startswith("https://"):
        return h
    if h.startswith("/"):
        return "https://www.100ppi.com" + h
    return base + h


def parse_benchmark_listing_html(
    html_text: str,
    spec: BenchmarkSeriesSpec,
    page_num: int,
    listing_url: str,
) -> dict[str, Any]:
    """Strictly parse a 100ppi benchmark news listing page.

    Verifies commodity name, benchmark tag, explicit CNY unit, exact date match
    between title, publish timestamp, and detail URL, and publish time <= 18:00.
    """
    soup = BeautifulSoup(html_text, "lxml")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    visible = soup.get_text(" ", strip=True)
    block_kw = detect_block(visible[:20000], title)
    if block_kw:
        return {
            "status": "blocked",
            "error": f"anti_bot_keyword:{block_kw}",
            "page": page_num,
            "listing_url": listing_url,
            "observations": [],
            "rejected": [],
            "has_next_page": False,
        }

    title_re = re.compile(
        r"^(?P<month>\d{1,2})月(?P<day>\d{1,2})日生意社"
        + re.escape(spec.raw_symbol)
        + r"基准价为(?P<price>\d+(?:\.\d+)?)(?P<unit>元/吨)$"
    )
    pub_re = re.compile(
        r"(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})\s+(?P<hour>\d{2}):(?P<minute>\d{2})"
    )
    detail_url_re = re.compile(r"detail-(?P<ymd>\d{8})-(?P<aid>\d+)\.html")

    observations: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for li in soup.find_all("li"):
        li_text = li.get_text(" ", strip=True)
        if "基准价为" not in li_text:
            continue
        detail_link = None
        for a in li.find_all("a", href=True):
            if "detail-" in a["href"]:
                detail_link = a
                break
        if detail_link is None:
            rejected.append({"reason": "missing_detail_link", "text": li_text[:200]})
            continue

        item_title = detail_link.get_text(" ", strip=True)
        m_title = title_re.match(item_title)
        if not m_title:
            rejected.append(
                {
                    "reason": "title_pattern_or_unit_mismatch",
                    "title": item_title,
                    "text": li_text[:200],
                }
            )
            continue

        m_pub = pub_re.search(li_text)
        if not m_pub:
            rejected.append(
                {
                    "reason": "missing_publish_timestamp",
                    "title": item_title,
                    "text": li_text[:200],
                }
            )
            continue

        pub_year = int(m_pub.group("year"))
        pub_month = int(m_pub.group("month"))
        pub_day = int(m_pub.group("day"))
        pub_hour = int(m_pub.group("hour"))
        pub_minute = int(m_pub.group("minute"))
        try:
            pub_date = dt.date(pub_year, pub_month, pub_day)
        except ValueError:
            rejected.append({"reason": "invalid_publish_date", "text": li_text[:200]})
            continue

        title_month = int(m_title.group("month"))
        title_day = int(m_title.group("day"))
        if (title_month, title_day) != (pub_month, pub_day):
            rejected.append(
                {
                    "reason": "title_publish_date_mismatch",
                    "title": item_title,
                    "publish_time": m_pub.group(0),
                }
            )
            continue

        detail_url = _normalize_abs_url(detail_link["href"])
        m_url = detail_url_re.search(detail_url)
        if not m_url or m_url.group("ymd") != pub_date.strftime("%Y%m%d"):
            rejected.append(
                {
                    "reason": "detail_url_date_mismatch",
                    "title": item_title,
                    "detail_url": detail_url,
                    "publish_date": pub_date.isoformat(),
                }
            )
            continue

        if (pub_hour, pub_minute) > (PUBLISH_CUTOFF_HOUR, PUBLISH_CUTOFF_MINUTE):
            rejected.append(
                {
                    "reason": "publish_time_after_1800",
                    "trade_date": pub_date.isoformat(),
                    "publish_time": m_pub.group(0),
                }
            )
            continue

        raw_price = float(m_title.group("price"))
        unit = m_title.group("unit")
        if not math.isfinite(raw_price) or raw_price <= 0 or unit != spec.expected_unit:
            rejected.append(
                {
                    "reason": "invalid_price_or_unit",
                    "title": item_title,
                    "unit": unit,
                }
            )
            continue

        observations.append(
            {
                "trade_date": pub_date.isoformat(),
                "symbol": spec.symbol,
                "raw_symbol": spec.raw_symbol,
                "raw_spot_price": raw_price,
                "spot_price": raw_price * spec.unit_factor,
                "unit": unit,
                "quality_grade": spec.quality_grade,
                "publish_time": f"{pub_date.isoformat()} {pub_hour:02d}:{pub_minute:02d}",
                "article_id": m_url.group("aid"),
                "detail_url": detail_url,
                "listing_page": page_num,
                "listing_url": listing_url,
                "listing_title": item_title,
                "listing_item_text": li_text,
            }
        )

    has_next_page = any(
        a.get_text(" ", strip=True) == "下一页" for a in soup.find_all("a", href=True)
    )
    status = "ok" if observations else "empty"
    return {
        "status": status,
        "error": "",
        "page": page_num,
        "listing_url": listing_url,
        "page_title": title,
        "observations": observations,
        "rejected": rejected,
        "has_next_page": has_next_page,
    }


def parse_benchmark_detail_html(
    html_text: str,
    spec: BenchmarkSeriesSpec,
    expected_date: dt.date,
) -> dict[str, Any]:
    """Verify an individual 100ppi benchmark detail article against listing data."""
    soup = BeautifulSoup(html_text, "lxml")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    text = soup.get_text("\n", strip=True)
    block_kw = detect_block(text[:20000], title)
    if block_kw:
        return {"status": "blocked", "error": f"anti_bot_keyword:{block_kw}"}

    pub_m = re.search(
        r"(\d{4})年(\d{1,2})月(\d{1,2})日\s+(\d{1,2}):(\d{2})",
        text,
    )
    if not pub_m:
        return {"status": "parse_error", "error": "missing_detail_publish_time"}
    pub_date = dt.date(int(pub_m.group(1)), int(pub_m.group(2)), int(pub_m.group(3)))
    pub_hour = int(pub_m.group(4))
    pub_minute = int(pub_m.group(5))
    publish_time = f"{pub_date.isoformat()} {pub_hour:02d}:{pub_minute:02d}"

    if pub_date != expected_date:
        return {
            "status": "date_mismatch",
            "error": f"expected_{expected_date.isoformat()}_got_{pub_date.isoformat()}",
            "publish_time": publish_time,
        }
    if (pub_hour, pub_minute) > (PUBLISH_CUTOFF_HOUR, PUBLISH_CUTOFF_MINUTE):
        return {
            "status": "timestamp_invalid",
            "error": f"publish_time_after_1800:{publish_time}",
            "publish_time": publish_time,
        }

    body_re = re.compile(
        rf"{expected_date.month}月{expected_date.day}日[，,]\s*生意社"
        + re.escape(spec.raw_symbol)
        + r"基准价为(\d+(?:\.\d+)?)(元/吨)"
    )
    body_m = body_re.search(text)
    if not body_m:
        return {
            "status": "parse_error",
            "error": "missing_detail_benchmark_sentence",
            "publish_time": publish_time,
        }
    spot_price = float(body_m.group(1)) * spec.unit_factor
    unit = body_m.group(2)
    if not math.isfinite(spot_price) or spot_price <= 0 or unit != spec.expected_unit:
        return {
            "status": "unit_or_price_invalid",
            "error": f"price={spot_price},unit={unit}",
            "publish_time": publish_time,
        }
    return {
        "status": "ok",
        "error": "",
        "trade_date": pub_date.isoformat(),
        "publish_time": publish_time,
        "spot_price": spot_price,
        "unit": unit,
        "page_title": title,
    }


def _validate_contract_series(
    frame: pd.DataFrame,
    universe: dict[str, Any],
) -> pd.Series:
    exchanges = frame["symbol"].map({s: spec.exchange for s, spec in universe.items()})
    expected_len = frame["symbol"].map(
        {s: 3 if spec.exchange == "CZCE" else 4 for s, spec in universe.items()}
    )
    text = frame["dominant_contract"].fillna("").astype(str).str.strip()
    parts = text.str.extract(r"^([A-Za-z]+)\.([A-Za-z]+)(\d+)$")
    prefix = parts[0].str.upper()
    sym_part = parts[1]
    digits = parts[2]
    month = pd.to_numeric(digits.str[-2:], errors="coerce")
    valid = (
        prefix.fillna("").eq(exchanges.fillna(""))
        & sym_part.fillna("").eq(frame["symbol"].astype(str))
        & digits.fillna("").str.len().eq(expected_len)
        & month.between(1, 12)
    )
    return valid.fillna(False)


def build_extra_project_basis(
    observations_by_symbol: dict[str, dict[str, dict[str, Any]]],
    real_returns: pd.DataFrame,
    universe: dict[str, Any],
    min_date: dt.date = DEFAULT_MIN_DATE,
    max_date: dt.date | None = None,
) -> tuple[pd.DataFrame, dict[str, Any], list[dict[str, Any]]]:
    """Join verified extra spot observations with real_returns dominant close_raw.

    Mirrors ``scripts/build_rolling_basis.py::build_project_basis`` strictly:
    - Identical ``SPOT_BASIS_SCHEMA``
    - ``dom_contract = real_returns.dominant_contract``
    - ``dom_price = real_returns.close_raw``
    - ``dom_basis = dom_price - spot_price``
    - ``dom_basis_rate = dom_price / spot_price - 1.0``
    - ``near_*`` fields left missing (NA / NaN)
    - ``available_at = trade_date + 18:00`` Asia/Shanghai wall clock
    - Explicit separate ``source`` name per series
    - Zero forward fill; only dates present in BOTH verified benchmark & real_returns.
    """
    rr = real_returns.copy()
    rr["trade_date"] = pd.to_datetime(rr["trade_date"]).dt.normalize()
    if max_date is None:
        target_end = rr["trade_date"].max().normalize()
    else:
        target_end = pd.Timestamp(max_date).normalize()
    min_ts = pd.Timestamp(min_date).normalize()

    research_set = set(get_research_symbols(universe))
    rr = rr[
        rr["symbol"].isin(research_set)
        & rr["trade_date"].ge(min_ts)
        & rr["trade_date"].le(target_end)
    ].copy()
    if rr.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("real_returns has duplicate (trade_date, symbol) keys")
    rr["dominant_contract"] = rr["dominant_contract"].astype("string")
    rr["close_raw"] = pd.to_numeric(rr["close_raw"], errors="coerce")
    rr["_valid_contract"] = _validate_contract_series(rr, universe)
    rr["_valid_close"] = np.isfinite(rr["close_raw"]) & rr["close_raw"].gt(0)

    rr_lookup: dict[tuple[str, str], dict[str, Any]] = {}
    for _, row in rr.iterrows():
        key = (str(row["symbol"]), pd.Timestamp(row["trade_date"]).strftime("%Y-%m-%d"))
        rr_lookup[key] = {
            "dominant_contract": row["dominant_contract"],
            "close_raw": float(row["close_raw"]) if pd.notna(row["close_raw"]) else float("nan"),
            "valid_contract": bool(row["_valid_contract"]),
            "valid_close": bool(row["_valid_close"]),
            "return_status": str(row["return_status"]) if "return_status" in rr.columns else "",
        }

    records: list[dict[str, Any]] = []
    evidence_records: list[dict[str, Any]] = []
    excluded_by_symbol: dict[str, dict[str, int]] = {}
    per_symbol_stats: dict[str, dict[str, Any]] = {}

    for sym, obs_map in sorted(observations_by_symbol.items()):
        if sym not in VERIFIED_SERIES:
            raise ValueError(f"Unverified symbol cannot be emitted: {sym}")
        spec = VERIFIED_SERIES[sym]
        excl_counts: dict[str, int] = {}
        accepted_dates: set[str] = set()
        sym_rr_dates = sorted(
            d for (s, d) in rr_lookup.keys() if s == sym
        )
        for day_str, obs in sorted(obs_map.items()):
            day_ts = pd.Timestamp(day_str).normalize()
            if day_ts < min_ts or day_ts > target_end:
                excl_counts["outside_target_window"] = excl_counts.get("outside_target_window", 0) + 1
                continue
            spot_price = float(obs["spot_price"])
            if not math.isfinite(spot_price) or spot_price <= 0:
                excl_counts["invalid_spot_price"] = excl_counts.get("invalid_spot_price", 0) + 1
                continue
            rr_row = rr_lookup.get((sym, day_str))
            if rr_row is None:
                excl_counts["non_trading_day_or_missing_real_returns"] = (
                    excl_counts.get("non_trading_day_or_missing_real_returns", 0) + 1
                )
                continue
            if not rr_row["valid_contract"] or not rr_row["valid_close"]:
                excl_counts["invalid_real_returns_leg"] = (
                    excl_counts.get("invalid_real_returns_leg", 0) + 1
                )
                continue

            dom_contract = str(rr_row["dominant_contract"])
            dom_price = float(rr_row["close_raw"])
            dom_basis = dom_price - spot_price
            dom_basis_rate = dom_price / spot_price - 1.0
            avail_ts = day_ts + pd.Timedelta(hours=18)

            records.append(
                {
                    "trade_date": day_ts,
                    "symbol": sym,
                    "raw_symbol": spec.raw_symbol,
                    "spot_price": spot_price,
                    "near_contract": pd.NA,
                    "near_price": float("nan"),
                    "dom_contract": dom_contract,
                    "dom_price": dom_price,
                    "near_basis": float("nan"),
                    "dom_basis": dom_basis,
                    "near_basis_rate": float("nan"),
                    "dom_basis_rate": dom_basis_rate,
                    "available_at": avail_ts,
                    "source": spec.source_name,
                }
            )
            accepted_dates.add(day_str)
            evidence_records.append(
                {
                    **obs,
                    "available_at": avail_ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "source": spec.source_name,
                    "dom_contract": dom_contract,
                    "dom_price": dom_price,
                    "dom_basis": dom_basis,
                    "dom_basis_rate": dom_basis_rate,
                    "return_status": rr_row["return_status"],
                }
            )

        excluded_by_symbol[sym] = excl_counts
        missing_trading_days = [d for d in sym_rr_dates if d not in accepted_dates]
        per_symbol_stats[sym] = {
            "source": spec.source_name,
            "target_trading_days": len(sym_rr_dates),
            "accepted_rows": len(accepted_dates),
            "coverage_ratio": round(len(accepted_dates) / len(sym_rr_dates), 6)
            if sym_rr_dates
            else 0.0,
            "min_trade_date": min(accepted_dates) if accepted_dates else None,
            "max_trade_date": max(accepted_dates) if accepted_dates else None,
            "missing_trading_days_count": len(missing_trading_days),
            "missing_trading_days_sample": missing_trading_days[:30],
            "excluded_counts": excl_counts,
        }

    if not records:
        out = empty_dataframe(SPOT_BASIS_SCHEMA)
    else:
        out = enforce_schema(pd.DataFrame.from_records(records), SPOT_BASIS_SCHEMA)
        out = out.sort_values(
            by=SPOT_BASIS_PK, kind="mergesort", na_position="last"
        ).reset_index(drop=True)

    # Strict invariants matching scripts/build_rolling_basis.py
    if not out.empty:
        if out.duplicated(subset=SPOT_BASIS_PK).any():
            raise ValueError("Extra project basis has duplicate primary keys")
        if not out["available_at"].eq(out["trade_date"] + pd.Timedelta(hours=18)).all():
            raise ValueError("Extra project basis availability lock violated")
        if not out["spot_price"].gt(0).all() or not np.isfinite(out["spot_price"]).all():
            raise ValueError("Invalid spot_price in extra project basis")
        if not out["dom_price"].gt(0).all() or not np.isfinite(out["dom_price"]).all():
            raise ValueError("Invalid dom_price in extra project basis")
        if not np.allclose(out["dom_price"] - out["spot_price"], out["dom_basis"]):
            raise ValueError("Inconsistent dom_basis")
        if not np.allclose(
            out["dom_price"] / out["spot_price"] - 1.0, out["dom_basis_rate"]
        ):
            raise ValueError("Inconsistent dom_basis_rate")
        if not out["near_contract"].isna().all() or out["near_price"].notna().any():
            raise ValueError("Near leg must remain missing in project_basis")

    audit = {
        "rows": int(len(out)),
        "unique_symbols": int(out["symbol"].nunique()) if not out.empty else 0,
        "min_trade_date": (
            out["trade_date"].min().strftime("%Y-%m-%d") if not out.empty else None
        ),
        "max_trade_date": (
            out["trade_date"].max().strftime("%Y-%m-%d") if not out.empty else None
        ),
        "target_window": [min_ts.strftime("%Y-%m-%d"), target_end.strftime("%Y-%m-%d")],
        "per_symbol": per_symbol_stats,
    }
    return out, audit, evidence_records


def _select_detail_verification_dates(
    dates: list[str], count: int
) -> list[str]:
    if count <= 0 or not dates:
        return []
    ordered = sorted(dates)
    if len(ordered) <= count:
        return ordered
    if count == 1:
        return [ordered[-1]]
    indices = sorted(
        {round(i * (len(ordered) - 1) / (count - 1)) for i in range(count)}
    )
    return [ordered[i] for i in indices]


def fetch_series_via_chrome(
    spec: BenchmarkSeriesSpec,
    out_dir: Path,
    transport: ChromeTransport | None,
    min_date: dt.date = DEFAULT_MIN_DATE,
    max_pages: int = 25,
    delay: float = 0.9,
    jitter: float = 0.25,
    verify_details: int = 5,
    use_cache: bool = True,
) -> dict[str, Any]:
    """Fetch paginated benchmark listing pages and spot-check detail articles."""
    cache_dir = out_dir / "cache" / spec.symbol
    cache_dir.mkdir(parents=True, exist_ok=True)

    observations: dict[str, dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    rejected_items: list[dict[str, Any]] = []
    pages_fetched_live = 0
    pages_loaded_cache = 0
    pages_meta: list[dict[str, Any]] = []
    stopped_reason = "completed"

    for page in range(1, max_pages + 1):
        url = spec.list_url_template.format(page=page)
        cpath = cache_dir / f"list_p{page:03d}.html"
        from_cache = False
        fetched_at = utc_now()
        http_status: int | None = None

        if use_cache and cpath.exists():
            html_bytes = cpath.read_bytes()
            html_text = html_bytes.decode("utf-8", errors="replace")
            from_cache = True
            pages_loaded_cache += 1
        else:
            if transport is None:
                stopped_reason = "cache_only_no_transport"
                break
            res = transport.fetch_url(url)
            http_status = res.get("http_status")
            if not res.get("ok"):
                stopped_reason = f"{res.get('status')}:{res.get('error')}"
                pages_meta.append(
                    {
                        "page": page,
                        "url": url,
                        "status": res.get("status"),
                        "error": res.get("error"),
                        "http_status": http_status,
                    }
                )
                break
            html_text = res["html_text"]
            html_bytes = html_text.encode("utf-8")
            atomic_write_bytes(cpath, html_bytes)
            pages_fetched_live += 1

        parsed = parse_benchmark_listing_html(html_text, spec, page, url)
        if parsed["status"] == "blocked":
            stopped_reason = f"blocked:{parsed.get('error')}"
            pages_meta.append(
                {
                    "page": page,
                    "url": url,
                    "status": "blocked",
                    "error": parsed.get("error"),
                }
            )
            break

        html_sha = sha256_bytes(html_bytes)
        rel_cache = str(cpath.relative_to(PROJECT_ROOT).as_posix()) if cpath.is_relative_to(PROJECT_ROOT) else str(cpath)
        obs_list = parsed["observations"]
        rejected_items.extend(parsed["rejected"])

        page_dates: list[str] = []
        for obs in obs_list:
            d = obs["trade_date"]
            page_dates.append(d)
            enriched = {
                **obs,
                "listing_cache_file": rel_cache,
                "listing_html_sha256": html_sha,
                "fetched_from_cache": from_cache,
                "fetched_at_utc": fetched_at,
                "detail_verified": False,
            }
            if d in observations:
                prev = observations[d]
                if not math.isclose(prev["spot_price"], enriched["spot_price"], rel_tol=0.0, abs_tol=1e-9):
                    conflicts.append(
                        {
                            "trade_date": d,
                            "prev_price": prev["spot_price"],
                            "new_price": enriched["spot_price"],
                            "page": page,
                        }
                    )
            else:
                observations[d] = enriched

        min_page_date = min(page_dates) if page_dates else None
        max_page_date = max(page_dates) if page_dates else None
        pages_meta.append(
            {
                "page": page,
                "url": url,
                "cache_file": rel_cache,
                "sha256": html_sha,
                "from_cache": from_cache,
                "http_status": http_status,
                "observations": len(obs_list),
                "rejected": len(parsed["rejected"]),
                "min_date": min_page_date,
                "max_date": max_page_date,
            }
        )

        if not obs_list:
            stopped_reason = "empty_listing_page"
            break
        if min_page_date is not None and dt.date.fromisoformat(min_page_date) < min_date:
            stopped_reason = "reached_min_date"
            break
        if not parsed["has_next_page"]:
            stopped_reason = "last_page_reached"
            break
        if not from_cache and delay > 0:
            time.sleep(delay + random.uniform(0.0, max(0.0, jitter)))

    # Remove any conflicting dates from observations so we never emit ambiguous values.
    for c in conflicts:
        observations.pop(c["trade_date"], None)

    # Spot-check detail pages across the target window.
    in_window_dates = [
        d for d in observations.keys() if dt.date.fromisoformat(d) >= min_date
    ]
    sample_dates = _select_detail_verification_dates(in_window_dates, verify_details)
    detail_verifications: list[dict[str, Any]] = []
    detail_failures: list[dict[str, Any]] = []

    for d in sample_dates:
        obs = observations[d]
        aid = obs["article_id"]
        durl = obs["detail_url"]
        dpath = cache_dir / f"detail_{d.replace('-', '')}_{aid}.html"
        d_from_cache = False
        if use_cache and dpath.exists():
            d_bytes = dpath.read_bytes()
            d_html = d_bytes.decode("utf-8", errors="replace")
            d_from_cache = True
        else:
            if transport is None:
                continue
            res = transport.fetch_url(durl)
            if not res.get("ok"):
                detail_failures.append(
                    {
                        "trade_date": d,
                        "detail_url": durl,
                        "status": res.get("status"),
                        "error": res.get("error"),
                    }
                )
                if res.get("status") in {"blocked", "blocked_http"}:
                    stopped_reason = f"detail_blocked:{res.get('error')}"
                    break
                continue
            d_html = res["html_text"]
            d_bytes = d_html.encode("utf-8")
            atomic_write_bytes(dpath, d_bytes)
            if delay > 0:
                time.sleep(delay + random.uniform(0.0, max(0.0, jitter)))

        d_parsed = parse_benchmark_detail_html(d_html, spec, dt.date.fromisoformat(d))
        d_sha = sha256_bytes(d_bytes)
        rel_dpath = str(dpath.relative_to(PROJECT_ROOT).as_posix()) if dpath.is_relative_to(PROJECT_ROOT) else str(dpath)

        matched = (
            d_parsed.get("status") == "ok"
            and math.isclose(float(d_parsed["spot_price"]), float(obs["spot_price"]), abs_tol=1e-9)
            and d_parsed["publish_time"] == obs["publish_time"]
            and d_parsed["unit"] == obs["unit"]
        )
        ver_entry = {
            "trade_date": d,
            "detail_url": durl,
            "detail_cache_file": rel_dpath,
            "detail_html_sha256": d_sha,
            "from_cache": d_from_cache,
            "status": d_parsed.get("status"),
            "error": d_parsed.get("error", ""),
            "listing_spot_price": obs["spot_price"],
            "detail_spot_price": d_parsed.get("spot_price"),
            "listing_publish_time": obs["publish_time"],
            "detail_publish_time": d_parsed.get("publish_time"),
            "detail_unit": d_parsed.get("unit"),
            "exact_match": matched,
        }
        detail_verifications.append(ver_entry)
        if matched:
            obs["detail_verified"] = True
            obs["detail_cache_file"] = rel_dpath
            obs["detail_html_sha256"] = d_sha
            obs["detail_publish_time"] = d_parsed["publish_time"]
            obs["detail_spot_price"] = d_parsed["spot_price"]
            obs["detail_unit"] = d_parsed["unit"]
        else:
            detail_failures.append(ver_entry)

    return {
        "symbol": spec.symbol,
        "raw_symbol": spec.raw_symbol,
        "observations": observations,
        "conflicts": conflicts,
        "rejected_items_count": len(rejected_items),
        "rejected_items_sample": rejected_items[:30],
        "pages_fetched_live": pages_fetched_live,
        "pages_loaded_cache": pages_loaded_cache,
        "pages_meta": pages_meta,
        "stopped_reason": stopped_reason,
        "detail_verifications": detail_verifications,
        "detail_failures": detail_failures,
    }


def write_per_observation_evidence(
    out_dir: Path, evidence_records: list[dict[str, Any]]
) -> dict[str, Any]:
    """Write one JSON evidence file per accepted observation plus a JSONL index."""
    ev_root = out_dir / "evidence"
    ev_root.mkdir(parents=True, exist_ok=True)
    jsonl_path = out_dir / "observations_evidence.jsonl"
    written = 0
    lines: list[str] = []
    for rec in evidence_records:
        sym = str(rec["symbol"])
        ymd = str(rec["trade_date"]).replace("-", "")
        target = ev_root / sym / f"{ymd}.json"
        atomic_write_json(target, rec)
        lines.append(json.dumps(rec, ensure_ascii=False))
        written += 1
    atomic_write_bytes(jsonl_path, ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8"))
    return {
        "evidence_dir": str(ev_root.relative_to(PROJECT_ROOT).as_posix())
        if ev_root.is_relative_to(PROJECT_ROOT)
        else str(ev_root),
        "jsonl_path": str(jsonl_path.relative_to(PROJECT_ROOT).as_posix())
        if jsonl_path.is_relative_to(PROJECT_ROOT)
        else str(jsonl_path),
        "files_written": written,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Acquire verified 100ppi extra spot benchmarks via isolated Chrome CDP."
    )
    p.add_argument(
        "--symbols",
        default="cs",
        help="Comma-separated verified symbols to fetch (default: cs).",
    )
    p.add_argument(
        "--min-date",
        default=DEFAULT_MIN_DATE.isoformat(),
        help="Earliest trade date to target (YYYY-MM-DD, default 2024-01-01).",
    )
    p.add_argument(
        "--max-pages",
        type=int,
        default=25,
        help="Maximum listing pages per symbol (default 25).",
    )
    p.add_argument(
        "--verify-details",
        type=int,
        default=5,
        help="Number of detail articles to spot-check per symbol (default 5).",
    )
    p.add_argument(
        "--delay",
        type=float,
        default=0.8,
        help="Polite delay in seconds between live Chrome page loads (default 0.8).",
    )
    p.add_argument(
        "--jitter",
        type=float,
        default=0.25,
        help="Random jitter added to delay (default 0.25).",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=25.0,
        help="Per-page CDP navigation timeout in seconds (default 25.0).",
    )
    p.add_argument(
        "--out-dir",
        default=str(DEFAULT_OUT_DIR),
        help="Output directory under data/raw/rolling/extra_spot.",
    )
    p.add_argument(
        "--real-returns",
        default=str(DEFAULT_REAL_RETURNS),
        help="Path to canonical rolling real_returns.parquet.",
    )
    p.add_argument(
        "--chrome-exe",
        default=None,
        help="Optional explicit Chrome executable path.",
    )
    p.add_argument(
        "--headed",
        action="store_true",
        help="Launch visible Chrome window instead of headless=new.",
    )
    p.add_argument(
        "--cache-only",
        action="store_true",
        help="Build strictly from cached HTML without launching Chrome.",
    )
    p.add_argument(
        "--no-cache",
        action="store_true",
        help="Re-fetch pages live instead of reading existing cache.",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    started = time.monotonic()
    args = parse_args(argv)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    min_date = dt.date.fromisoformat(args.min_date)
    requested_symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    for sym in requested_symbols:
        if sym not in VERIFIED_SERIES:
            raise SystemExit(
                f"Symbol {sym!r} has no verified exact-match 100ppi benchmark. "
                f"Verified symbols: {sorted(VERIFIED_SERIES)}"
            )

    transport: ChromeTransport | None = None
    chrome_failure: dict[str, Any] | None = None
    fetch_results: dict[str, dict[str, Any]] = {}
    observations_by_symbol: dict[str, dict[str, dict[str, Any]]] = {}

    try:
        if not args.cache_only:
            chrome_exe = choose_chrome_exe(args.chrome_exe)
            transport = ChromeTransport(
                chrome_exe=chrome_exe,
                scratch_dir=DEFAULT_SCRATCH_DIR,
                headed=args.headed,
                timeout=args.timeout,
            )
            try:
                transport.start()
            except Exception as exc:
                chrome_failure = {
                    "recorded_at_utc": utc_now(),
                    "chrome_exe": str(chrome_exe),
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "stderr_tail": transport.log_tail(1500),
                }
                atomic_write_json(out_dir / "chrome_launch_failure.json", chrome_failure)
                print(json.dumps({"status": "chrome_launch_failed", **chrome_failure}, ensure_ascii=False))
                return 2

        for sym in requested_symbols:
            spec = VERIFIED_SERIES[sym]
            res = fetch_series_via_chrome(
                spec=spec,
                out_dir=out_dir,
                transport=transport,
                min_date=min_date,
                max_pages=args.max_pages,
                delay=args.delay,
                jitter=args.jitter,
                verify_details=args.verify_details,
                use_cache=not args.no_cache,
            )
            fetch_results[sym] = {
                k: v for k, v in res.items() if k != "observations"
            }
            observations_by_symbol[sym] = res["observations"]
    finally:
        if transport is not None:
            transport.close()

    universe = load_universe()
    real_returns = pd.read_parquet(args.real_returns)
    project_df, build_audit, evidence_records = build_extra_project_basis(
        observations_by_symbol=observations_by_symbol,
        real_returns=real_returns,
        universe=universe,
        min_date=min_date,
    )

    # Gate writing project_basis.parquet on full verification.
    all_detail_failures = [
        f
        for res in fetch_results.values()
        for f in res.get("detail_failures", [])
    ]
    all_detail_checks = [
        v
        for res in fetch_results.values()
        for v in res.get("detail_verifications", [])
    ]
    any_conflicts = any(res.get("conflicts") for res in fetch_results.values())
    verified_ok = (
        not project_df.empty
        and not all_detail_failures
        and not any_conflicts
        and (args.verify_details == 0 or len(all_detail_checks) > 0)
    )

    parquet_path = out_dir / "project_basis.parquet"
    evidence_summary: dict[str, Any] = {"files_written": 0}
    if verified_ok:
        write_parquet_atomic(project_df, parquet_path, SPOT_BASIS_SCHEMA)
        evidence_summary = write_per_observation_evidence(out_dir, evidence_records)

    audit_payload = {
        "generated_at_utc": utc_now(),
        "elapsed_sec": round(time.monotonic() - started, 2),
        "verified_ok": verified_ok,
        "parquet_written": verified_ok,
        "parquet_path": (
            str(parquet_path.relative_to(PROJECT_ROOT).as_posix())
            if verified_ok and parquet_path.is_relative_to(PROJECT_ROOT)
            else (str(parquet_path) if verified_ok else None)
        ),
        "evidence": evidence_summary,
        "requested_symbols": requested_symbols,
        "symbol_investigation": MISSING_SYMBOL_INVESTIGATION,
        "fetch_results": fetch_results,
        "project_basis_audit": build_audit,
    }
    atomic_write_json(out_dir / "audit.json", audit_payload)
    print(
        json.dumps(
            {
                "verified_ok": verified_ok,
                "rows": build_audit["rows"],
                "min_trade_date": build_audit["min_trade_date"],
                "max_trade_date": build_audit["max_trade_date"],
                "detail_checks": len(all_detail_checks),
                "detail_failures": len(all_detail_failures),
                "evidence_files_written": evidence_summary["files_written"],
                "elapsed_sec": audit_payload["elapsed_sec"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if verified_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
