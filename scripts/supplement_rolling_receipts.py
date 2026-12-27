#!/usr/bin/env python
"""Backfill non-DCE rolling warehouse receipts from official exchange archives.

Outputs only *additional* validated observations to::

    data/raw/rolling/receipts_extra/warehouse_receipts.parquet

Scope:
- GFEX: 2024-01-02 .. latest rolling trading day (si, lc, ps), from the official
  GFEX warehouse-receipt daily JSON endpoint (HTTP; HTTPS certificate does not
  match the host, so TLS verification is never disabled).
- SHFE / INE / CZCE: missing observations before 2024 for Phase 3 additions,
  reparsed from local official legacy caches.  SHFE/INE legacy JSON has no VARID
  before 2023-11-17 for some varieties and uses a single ``合计`` subtotal row
  before the first ``总计`` row for ag/ss.  The parser maps the official Chinese
  names explicitly and accepts a subtotal as the published variety total only
  when it is the only subtotal and equals the sum of all detail rows.
- A baseline gap discovered during the audit: SHFE silver (ag) 2015-01-05 ..
  2020-05-21 is reported only through the official ``合计`` row in the legacy
  archive.  These rows are also written as additional validated rows and are
  marked ``baseline_gap_fill`` in the audit.  SHFE silver raw ``WRTWGHTS`` is
  published in kilograms (千克), unlike pb/sn/ss in tonnes; raw numbers are
  retained without conversion and the unit is recorded separately for ag.
- GFEX ``wbillQty`` is retained as the raw exchange-published quantity; the
  cached official JSON/page evidence does not state a unit label, so no
  unsupported unit (lots/tonnes) is asserted and no conversion is applied.

No DCE data are touched; no canonical/Phase 2 tables are modified; no rows are
forward-filled, synthesised, or zero-filled unless zero is actually reported by
the exchange.  Absent disclosures are recorded in ``absent_disclosures.csv``.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import os
import re
import sys
import tempfile
import time
from collections import defaultdict
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
SCRIPTS = ROOT / "scripts"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import neon_phase1 as legacy  # noqa: E402
from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    WAREHOUSE_RECEIPTS_SCHEMA,
    enforce_schema,
    normalize_symbol_code,
    write_parquet_atomic,
)

# ---------------------------------------------------------------------------
# Paths and constants
# ---------------------------------------------------------------------------

STAGE = ROOT / "data" / "raw" / "rolling"
EXTRA_DIR = STAGE / "receipts_extra"
GFEX_CACHE_DIR = EXTRA_DIR / "cache" / "gfex_receipts"
GFEX_META_DIR = EXTRA_DIR / "cache" / "gfex_receipts_meta"
OUTPUT_PARQUET = EXTRA_DIR / "warehouse_receipts.parquet"

ROLLING_RECEIPTS = ROOT / "data" / "processed" / "rolling" / "alt" / "warehouse_receipts.parquet"
PHASE2_RECEIPTS = ROOT / "data" / "processed" / "alt" / "warehouse_receipts.parquet"
REAL_RETURNS = ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
ROLLING_CALENDAR_FILE = STAGE / "daily" / "rb.parquet"

LEGACY_CACHE = ROOT / "data" / "raw" / "neon" / "cache"
LEGACY_GFEX_CACHE = ROOT / "data" / "raw" / "neon_gfex" / "raw_wbill"
ROLLING_CZCE_CACHE = STAGE / "cache" / "czce_receipts"
CHROME_GFEX_CACHE_DIR = STAGE / "cache" / "gfex_receipts"

GFEX_URL = "http://www.gfex.com.cn/u/interfacesWebTdWbillWeeklyQuotes/loadList"
GFEX_REPORT_PAGE = "http://www.gfex.com.cn/gfex/cdrb/hqsj_tjsj.shtml"
GFEX_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-CN,zh;q=0.9",
    "Referer": GFEX_REPORT_PAGE,
}

GFEX_TARGETS: dict[str, str] = {"si": "工业硅", "lc": "碳酸锂", "ps": "多晶硅"}

# SHFE legacy names for Phase 3 additions and the baseline ag gap.
SHFE_LEGACY_TARGETS: dict[str, tuple[str, ...]] = {
    "pb": ("铅",),
    "sn": ("锡",),
    "ss": ("不锈钢",),
    "ag": ("白银", "银"),
}
INE_LEGACY_TARGETS: dict[str, tuple[str, ...]] = {"nr": ("20号胶",)}

UNITS: dict[str, tuple[str, str]] = {
    "SHFE": (
        "吨",
        "SHFE dailystock WRTWGHTS raw published warehouse receipt quantity; "
        "pb/sn/ss are in metric tonnes (吨); symbol-specific unit rows override "
        "this default (ag is in 千克); no conversion",
    ),
    "INE": (
        "吨",
        "INE dailystock WRTWGHTS, published raw quantity in metric tonnes; no conversion",
    ),
    "CZCE": (
        "张",
        "CZCE FutureDataWhsheet 仓单数量 in warehouse receipts (张); no conversion to tonnes",
    ),
    "GFEX": (
        "原始发布量",
        "GFEX official wbillQty/lastWbillQty/diff are raw exchange-published quantities; "
        "the cached JSON and official report-page evidence do not state a unit label, so "
        "no unit is asserted and no conversion is applied",
    ),
}

# Symbol-specific overrides take precedence over the exchange default.  SHFE
# silver is the only added SHFE symbol whose raw WRTWGHTS is published in kg.
SYMBOL_UNITS: dict[tuple[str, str], tuple[str, str]] = {
    ("SHFE", "ag"): (
        "千克",
        "SHFE dailystock WRTWGHTS for silver (ag) is the exchange's published raw "
        "warehouse receipt quantity in kilograms (千克/kg), NOT tonnes; raw values are "
        "retained without conversion. Verified against data/raw/rolling/cache/stock/"
        "20261225.html (白银 单位：千克) and continuous legacy raw WRTWGHTS in "
        "data/raw/neon/cache/shfe_receipts/20200521.json (合计=2010363) and "
        "20200522.json (总计=2007088; change -3275 matches WRTCHANGE).",
    ),
}


def _unit_for(exchange: str, symbol: str) -> tuple[str, str]:
    override = SYMBOL_UNITS.get((exchange, symbol))
    if override is not None:
        return override
    return UNITS.get(exchange, ("", ""))


class BlockedSourceError(RuntimeError):
    """Raised when the public source explicitly blocks ordinary access."""


# ---------------------------------------------------------------------------
# Small IO / parsing helpers
# ---------------------------------------------------------------------------


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _atomic_write_text(path: Path, text: str) -> None:
    _atomic_write_bytes(path, text.encode("utf-8"))


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def _to_number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return float(value)
    text = str(value).strip().replace(",", "")
    if text in {"", "-", "--", "null", "None", "nan", "NaN"}:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def _decode_text(content: bytes) -> str:
    for encoding in ("utf-8-sig", "gb18030", "gbk"):
        try:
            return content.decode(encoding)
        except UnicodeDecodeError:
            continue
    return content.decode("gb18030", errors="replace")


def _write_csv_atomic(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    os.close(fd)
    try:
        with open(tmp_name, "w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow(row)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _issue(
    issues: list[dict[str, Any]],
    *,
    trade_date: Any,
    exchange: str,
    symbol: str,
    stage: str,
    code: str,
    detail: str,
    severity: str = "error",
    evidence: str = "",
) -> None:
    if isinstance(trade_date, pd.Timestamp):
        day = trade_date.date().isoformat()
    elif trade_date is None:
        day = ""
    else:
        day = str(trade_date)
    issues.append(
        {
            "trade_date": day,
            "exchange": exchange,
            "symbol": symbol,
            "stage": stage,
            "code": code,
            "detail": detail,
            "severity": severity,
            "evidence": evidence,
        }
    )


# ---------------------------------------------------------------------------
# GFEX payload validation and parsing
# ---------------------------------------------------------------------------


def verify_gfex_payload(payload: Any, day: Any) -> None:
    """Verify response shape and that the returned trade date matches ``day``."""
    expected_day = pd.Timestamp(day).normalize().strftime("%Y%m%d")
    if not isinstance(payload, dict):
        raise ValueError(f"GFEX payload is not a JSON object for {expected_day}")
    if str(payload.get("code")) != "0":
        raise ValueError(
            f"GFEX returned code={payload.get('code')!r} msg={payload.get('msg')!r} for {expected_day}"
        )
    param = payload.get("param")
    if not isinstance(param, dict):
        raise ValueError(f"GFEX payload missing param for {expected_day}")
    gen_dates = param.get("gen_date")
    if isinstance(gen_dates, list):
        ok_date = any(str(item).strip() == expected_day for item in gen_dates)
    else:
        ok_date = str(gen_dates).strip() == expected_day
    if not ok_date:
        raise ValueError(
            f"GFEX wrong date response: expected {expected_day}, got {gen_dates!r}"
        )
    if not isinstance(payload.get("data"), list):
        raise ValueError(f"GFEX payload missing data list for {expected_day}")


def gfex_variety_presence(data: list[Any]) -> dict[str, str]:
    """Classify what GFEX disclosed for each target variety on one day."""
    presence: dict[str, str] = {}
    for symbol, name in GFEX_TARGETS.items():
        records = [
            rec
            for rec in data
            if isinstance(rec, dict)
            and str(rec.get("varietyOrder") or "").strip().lower() == symbol
        ]
        if not records:
            presence[symbol] = "no_variety_rows"
            continue
        subtotals = [
            rec
            for rec in records
            if str(rec.get("variety") or "").strip() == f"{name}小计"
        ]
        if not subtotals:
            presence[symbol] = "no_subtotal"
        elif len(subtotals) > 1:
            presence[symbol] = "duplicate_subtotal"
        elif _to_number(subtotals[0].get("wbillQty")) is None:
            presence[symbol] = "null_subtotal"
        else:
            presence[symbol] = "subtotal_present"
    return presence


def parse_gfex_payload(
    day: Any,
    payload: dict[str, Any],
    *,
    raw_cache: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse one verified GFEX daily payload; return (rows, issues).

    Only explicitly published subtotal rows (``<variety>小计``) are used.
    A subtotal is accepted only when its numeric quantity equals the sum of all
    detail warehouse rows for that variety.  No subtotal means no row (absent),
    never zero.
    """
    verify_gfex_payload(payload, day)
    trade_date = pd.Timestamp(day).normalize()
    date_str = trade_date.strftime("%Y%m%d")
    evidence_path = (
        raw_cache
        or f"data/raw/rolling/receipts_extra/cache/gfex_receipts/{date_str}.json"
    )
    data = payload.get("data") or []
    issues: list[dict[str, Any]] = []
    rows: list[dict[str, Any]] = []

    by_order: dict[str, list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for index, rec in enumerate(data):
        if not isinstance(rec, dict):
            continue
        order = str(rec.get("varietyOrder") or "").strip().lower()
        if order:
            by_order[order].append((index, rec))

    # Cross-check the all-variety grand total when possible; this is a warning,
    # not a replacement for the per-variety detail/subtotal check.
    total_recs = [
        rec
        for rec in data
        if isinstance(rec, dict)
        and str(rec.get("variety") or "").strip() == "总计"
        and not str(rec.get("varietyOrder") or "").strip()
    ]
    if len(total_recs) == 1:
        total_qty = _to_number(total_recs[0].get("wbillQty"))
        subtotal_qtys: list[float | None] = []
        for rec in data:
            if not isinstance(rec, dict):
                continue
            if (
                str(rec.get("varietyOrder") or "").strip()
                and str(rec.get("variety") or "").strip().endswith("小计")
            ):
                subtotal_qtys.append(_to_number(rec.get("wbillQty")))
        if total_qty is not None and subtotal_qtys and all(v is not None for v in subtotal_qtys):
            subtotal_sum = sum(v for v in subtotal_qtys if v is not None)
            if abs(total_qty - subtotal_sum) > 1e-6:
                _issue(
                    issues,
                    trade_date=trade_date,
                    exchange="GFEX",
                    symbol="*",
                    stage="gfex_parse",
                    code="grand_total_mismatch",
                    detail=f"总计={total_qty} != sum(小计)={subtotal_sum}",
                    severity="warning",
                    evidence=evidence_path,
                )

    for symbol, name in GFEX_TARGETS.items():
        records = by_order.get(symbol, [])
        if not records:
            continue
        subtotal_rows = [
            (index, rec)
            for index, rec in records
            if str(rec.get("variety") or "").strip() == f"{name}小计"
        ]
        detail_rows = [
            (index, rec)
            for index, rec in records
            if str(rec.get("variety") or "").strip() != f"{name}小计"
        ]
        if not subtotal_rows:
            if detail_rows:
                _issue(
                    issues,
                    trade_date=trade_date,
                    exchange="GFEX",
                    symbol=symbol,
                    stage="gfex_parse",
                    code="missing_subtotal_with_details",
                    detail=f"{name} has {len(detail_rows)} detail rows but no 小计 row",
                    evidence=evidence_path,
                )
            continue
        if len(subtotal_rows) != 1:
            _issue(
                issues,
                trade_date=trade_date,
                exchange="GFEX",
                symbol=symbol,
                stage="gfex_parse",
                code="duplicate_subtotal",
                detail=f"{name} has {len(subtotal_rows)} 小计 rows",
                evidence=evidence_path,
            )
            continue

        subtotal_index, subtotal = subtotal_rows[0]
        qty = _to_number(subtotal.get("wbillQty"))
        if qty is None:
            _issue(
                issues,
                trade_date=trade_date,
                exchange="GFEX",
                symbol=symbol,
                stage="gfex_parse",
                code="null_subtotal_qty",
                detail=f"{name} 小计 wbillQty={subtotal.get('wbillQty')!r}",
                evidence=evidence_path,
            )
            continue
        if qty < 0:
            _issue(
                issues,
                trade_date=trade_date,
                exchange="GFEX",
                symbol=symbol,
                stage="gfex_parse",
                code="negative_subtotal_qty",
                detail=f"{name} 小计 wbillQty={qty}",
                evidence=evidence_path,
            )
            continue

        detail_qtys: list[float] = []
        detail_bad = False
        for _, detail in detail_rows:
            value = _to_number(detail.get("wbillQty"))
            if value is None or value < 0:
                detail_bad = True
                break
            detail_qtys.append(value)
        if detail_bad:
            _issue(
                issues,
                trade_date=trade_date,
                exchange="GFEX",
                symbol=symbol,
                stage="gfex_parse",
                code="invalid_detail_qty",
                detail=f"{name} has non-numeric or negative detail wbillQty",
                evidence=evidence_path,
            )
            continue
        if abs(sum(detail_qtys) - qty) > 1e-6:
            _issue(
                issues,
                trade_date=trade_date,
                exchange="GFEX",
                symbol=symbol,
                stage="gfex_parse",
                code="subtotal_detail_mismatch",
                detail=(
                    f"{name} 小计={qty} detail_sum={sum(detail_qtys)} "
                    f"detail_rows={len(detail_qtys)}"
                ),
                evidence=evidence_path,
            )
            continue

        chg = _to_number(subtotal.get("diff"))
        if chg is None:
            _issue(
                issues,
                trade_date=trade_date,
                exchange="GFEX",
                symbol=symbol,
                stage="gfex_parse",
                code="null_subtotal_diff",
                detail=f"{name} 小计 diff={subtotal.get('diff')!r}; receipt_chg left NaN",
                severity="warning",
                evidence=evidence_path,
            )

        rows.append(
            {
                "trade_date": trade_date,
                "symbol": symbol,
                "raw_symbol": symbol,
                "warehouse_receipt": qty,
                "receipt_chg": float("nan") if chg is None else chg,
                "available_at": trade_date + pd.Timedelta(hours=18),
                "source": "gfex_official_wbill",
                "_audit": {
                    "scope": "gfex_2024_plus",
                    "raw_cache": evidence_path,
                    "raw_locator": (
                        f"data[].varietyOrder={symbol}; "
                        f"variety={name}小计 (data index {subtotal_index}); "
                        f"{len(detail_qtys)} detail rows"
                    ),
                    "total_basis": "published_subtotal_validated_against_details",
                    "validation_note": (
                        f"sum(detail wbillQty)={sum(detail_qtys):g} == subtotal={qty:g}"
                    ),
                },
            }
        )
    return rows, issues


# ---------------------------------------------------------------------------
# GFEX fetch with resumable cache and timestamped evidence
# ---------------------------------------------------------------------------


def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def _cache_meta(
    day: pd.Timestamp,
    path: Path,
    *,
    cache_hit: bool,
    http_status: int | None,
    fetched_at_utc: str,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    content = path.read_bytes()
    meta: dict[str, Any] = {
        "trade_date": day.date().isoformat(),
        "expected_gen_date": day.strftime("%Y%m%d"),
        "url": GFEX_URL,
        "method": "POST",
        "request_data": {"gen_date": day.strftime("%Y%m%d")},
        "http_status": http_status,
        "cache_hit": cache_hit,
        "fetched_at_utc": fetched_at_utc,
        "bytes": len(content),
        "sha256": _sha256(content),
    }
    if extra:
        meta.update(extra)
    return meta


def _load_gfex_cache(path: Path, day: pd.Timestamp) -> tuple[dict[str, Any] | None, str | None]:
    if not path.exists():
        return None, None
    try:
        content = path.read_bytes()
        payload = json.loads(content.decode("utf-8"))
        verify_gfex_payload(payload, day)
        return payload, None
    except Exception as exc:  # cache may be partial/corrupt; refetch outside parse-only
        return None, f"{type(exc).__name__}: {exc}"


def _fetch_gfex_day(
    day: pd.Timestamp,
    session: requests.Session,
    *,
    timeout: float,
    retries: int,
) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
    expected = day.strftime("%Y%m%d")
    last_error: Exception | None = None
    for attempt in range(retries):
        started = time.monotonic()
        try:
            response = session.post(
                GFEX_URL,
                data={"gen_date": expected},
                headers=GFEX_HEADERS,
                timeout=timeout,
            )
            if response.status_code in (403, 412, 429):
                raise BlockedSourceError(
                    f"Explicit block HTTP {response.status_code} from {GFEX_URL} "
                    f"for gen_date={expected}"
                )
            if response.status_code != 200:
                raise RuntimeError(f"HTTP {response.status_code} for {expected}")
            payload = response.json()
            verify_gfex_payload(payload, day)
            meta = {
                "http_status": response.status_code,
                "fetched_at_utc": _utc_now(),
                "elapsed_seconds": round(time.monotonic() - started, 3),
                "content_type": response.headers.get("content-type", ""),
            }
            return response.content, payload, meta
        except BlockedSourceError:
            raise
        except Exception as exc:  # retry transient network / malformed response
            last_error = exc
            if attempt + 1 >= retries:
                break
            time.sleep(0.5 * (attempt + 1))
    if last_error is None:
        raise RuntimeError(f"GFEX fetch failed for {expected}")
    raise RuntimeError(f"GFEX fetch failed for {expected}: {type(last_error).__name__}: {last_error}")


def collect_gfex(
    dates: list[pd.Timestamp],
    *,
    cache_dir: Path,
    meta_dir: Path,
    fallback_cache_dir: Path | None = None,
    limit: int | None = None,
    parse_only: bool = False,
    refresh: bool = False,
    delay: float = 0.12,
    timeout: float = 20.0,
    retries: int = 3,
    progress: bool = True,
) -> dict[str, Any]:
    """Fetch/parse GFEX dates serially with resume and audit records."""
    target_dates = [pd.Timestamp(d).normalize() for d in dates]
    if limit is not None:
        target_dates = target_dates[: max(0, int(limit))]
    cache_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    rows: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    manifest: list[dict[str, Any]] = []
    presence: dict[tuple[pd.Timestamp, str], str] = {}
    cache_paths: dict[pd.Timestamp, str] = {}
    session = requests.Session()
    network_requests = 0

    for idx, day in enumerate(target_dates, start=1):
        date_str = day.strftime("%Y%m%d")
        path = cache_dir / f"{date_str}.json"
        meta_path = meta_dir / f"{date_str}.json"
        actual_path = path
        used_fallback = False
        if (
            parse_only
            and not refresh
            and not path.exists()
            and fallback_cache_dir is not None
        ):
            fallback_path = fallback_cache_dir / f"{date_str}.json"
            if fallback_path.exists():
                actual_path = fallback_path
                used_fallback = True
        payload: dict[str, Any] | None = None
        cache_hit = False
        fetch_status = "hit"
        http_status: int | None = None
        fetched_at = ""

        if actual_path.exists() and not refresh:
            payload, cached_err = _load_gfex_cache(actual_path, day)
            if payload is not None:
                existing_meta: dict[str, Any] = {}
                if meta_path.exists():
                    try:
                        existing_meta = json.loads(meta_path.read_text(encoding="utf-8"))
                    except Exception:
                        existing_meta = {}
                content_sha = _sha256(actual_path.read_bytes())
                meta_sha = existing_meta.get("sha256")
                meta_ok = (
                    meta_path.exists()
                    and existing_meta.get("http_status") is not None
                    and (not meta_sha or meta_sha == content_sha)
                )
                if not meta_ok and not parse_only:
                    # Timestamp/source evidence must be complete before a cache
                    # file is accepted; otherwise refetch in live mode.
                    cached_err = "cache sidecar meta missing/incomplete; refetching for timestamp evidence"
                    payload = None
                else:
                    cache_hit = True
                    if (
                        meta_path.exists()
                        and meta_sha
                        and meta_sha != content_sha
                    ) or (
                        used_fallback
                        and not (
                            meta_path.exists()
                            and meta_sha == content_sha
                            and existing_meta.get("fetched_at_utc")
                        )
                    ):
                        # The sidecar belongs to a different/absent primary file;
                        # do not attach its timestamp/status to the fallback file.
                        existing_meta = {}
                        meta_ok = False
                    http_status = existing_meta.get("http_status")
                    fetched_at = str(existing_meta.get("fetched_at_utc") or "")
                    if not fetched_at:
                        fetched_at = dt.datetime.fromtimestamp(
                            actual_path.stat().st_mtime, dt.timezone.utc
                        ).replace(microsecond=0).isoformat()
                        existing_meta = {
                            "trade_date": day.date().isoformat(),
                            "expected_gen_date": date_str,
                            "url": GFEX_URL,
                            "method": "POST",
                            "request_data": {"gen_date": date_str},
                            "http_status": None,
                            "cache_hit_inferred": True,
                            "fetched_at_utc": fetched_at,
                            "bytes": actual_path.stat().st_size,
                            "sha256": content_sha,
                            "cache_path": _rel(actual_path),
                        }
                    if not meta_path.exists():
                        _atomic_write_text(
                            meta_path, json.dumps(existing_meta, ensure_ascii=False, indent=2)
                        )
            else:
                fetch_status = "cached_invalid_refetched"
                if parse_only:
                    _issue(
                        issues,
                        trade_date=day,
                        exchange="GFEX",
                        symbol="*",
                        stage="gfex_cache",
                        code="invalid_cached_payload",
                        detail=cached_err or "invalid cached GFEX JSON",
                        evidence=_rel(actual_path),
                    )
                    continue
        elif parse_only:
            _issue(
                issues,
                trade_date=day,
                exchange="GFEX",
                symbol="*",
                stage="gfex_cache",
                code="cache_missing_parse_only",
                detail="cache file missing in --parse-only mode",
                evidence=_rel(path),
            )
            continue

        if payload is None:
            try:
                if network_requests:
                    time.sleep(delay)
                content, payload, extra = _fetch_gfex_day(
                    day, session, timeout=timeout, retries=retries
                )
                network_requests += 1
                _atomic_write_bytes(path, content)
                meta = _cache_meta(
                    day,
                    path,
                    cache_hit=False,
                    http_status=int(extra.get("http_status") or 200),
                    fetched_at_utc=str(extra.get("fetched_at_utc") or _utc_now()),
                    extra={
                        "elapsed_seconds": extra.get("elapsed_seconds"),
                        "content_type": extra.get("content_type", ""),
                    },
                )
                _atomic_write_text(meta_path, json.dumps(meta, ensure_ascii=False, indent=2))
                http_status = meta["http_status"]
                fetched_at = meta["fetched_at_utc"]
                fetch_status = "fetched"
            except BlockedSourceError:
                raise
            except Exception as exc:
                fetch_status = "fetch_error"
                _issue(
                    issues,
                    trade_date=day,
                    exchange="GFEX",
                    symbol="*",
                    stage="gfex_fetch",
                    code="fetch_error",
                    detail=f"{type(exc).__name__}: {exc}",
                    evidence=GFEX_URL,
                )
                manifest.append(
                    {
                        "trade_date": day.date().isoformat(),
                        "cache_hit": False,
                        "fetch_status": fetch_status,
                        "http_status": "",
                        "bytes": "",
                        "sha256": "",
                        "fetched_at_utc": "",
                        "cache_path": "",
                        "target_rows": 0,
                        "symbols": "",
                        "parse_errors": "",
                    }
                )
                continue

        used_path = actual_path if actual_path.exists() else path
        cache_evidence = _rel(used_path)
        day_rows, day_issues = parse_gfex_payload(day, payload, raw_cache=cache_evidence)
        presence.update({(day, sym): status for sym, status in gfex_variety_presence(payload["data"]).items()})
        issues.extend(day_issues)
        for row in day_rows:
            audit = row.pop("_audit", {})
            row["_audit"] = audit
        rows.extend(day_rows)
        cache_paths[day] = cache_evidence

        if used_path.exists():
            content = used_path.read_bytes()
            sha = _sha256(content)
            nbytes = len(content)
        else:
            sha = ""
            nbytes = 0
        manifest.append(
            {
                "trade_date": day.date().isoformat(),
                "cache_hit": cache_hit,
                "fetch_status": fetch_status,
                "http_status": http_status if http_status is not None else "",
                "bytes": nbytes,
                "sha256": sha,
                "fetched_at_utc": fetched_at,
                "cache_path": cache_evidence,
                "target_rows": len(day_rows),
                "symbols": ";".join(sorted(r["symbol"] for r in day_rows)),
                "parse_errors": ";".join(
                    sorted({i["code"] for i in day_issues if i.get("severity") == "error"})
                ),
            }
        )
        if progress and (idx % 50 == 0 or idx == len(target_dates)):
            print(
                f"GFEX {idx}/{len(target_dates)} dates; rows={len(rows)} "
                f"network_requests={network_requests} issues={len(issues)}",
                flush=True,
            )

    return {
        "rows": rows,
        "issues": issues,
        "manifest": manifest,
        "presence": presence,
        "cache_paths": cache_paths,
        "dates_processed": len(target_dates),
        "network_requests": network_requests,
    }


# ---------------------------------------------------------------------------
# Legacy SHFE / INE parsing (with Chinese names and validated subtotal support)
# ---------------------------------------------------------------------------


def parse_shfe_ine_file(
    path: Path,
    exchange: str,
    targets: dict[str, tuple[str, ...]],
    specs: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, str]]:
    """Parse one legacy SHFE/INE dailystock JSON file for selected target symbols.

    Returns (rows, issues, presence) where presence maps symbol -> status for the
    source-disclosure audit.
    """
    date_str = path.stem
    trade_date = pd.Timestamp(date_str).normalize()
    exchange_upper = exchange.upper()
    source = "shfe_official_dailystock" if exchange_upper == "SHFE" else "ine_official_dailystock"
    rows: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    presence: dict[str, str] = {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        for sym in targets:
            presence[sym] = "cache_unreadable"
        _issue(
            issues,
            trade_date=trade_date,
            exchange=exchange_upper,
            symbol="*",
            stage="legacy_parse",
            code="json_error",
            detail=f"{type(exc).__name__}: {exc}",
            evidence=_rel(path),
        )
        return rows, issues, presence

    cursor = payload.get("o_cursor") or []
    grouped: dict[str, list[dict[str, Any]]] = {sym: [] for sym in targets}
    for rec in cursor:
        if not isinstance(rec, dict):
            continue
        varname = str(rec.get("VARNAME") or "")
        cn_name = varname.split("$$")[0].strip()
        varid = str(rec.get("VARID") or "").strip()
        for sym, keywords in targets.items():
            matched = False
            if varid:
                mapped = normalize_symbol_code(varid, specs)
                if mapped.casefold() == sym.casefold():
                    matched = True
            if not matched and any(keyword in cn_name for keyword in keywords):
                matched = True
            if matched:
                grouped[sym].append(rec)
                break

    for sym, recs in grouped.items():
        if not recs:
            presence[sym] = "no_variety_rows"
            continue
        totals = [
            rec
            for rec in recs
            if str(rec.get("ROWSTATUS") or "").strip() == "2"
            and str(rec.get("WHABBRNAME") or "").strip().startswith("总计")
        ]
        subtotals = [
            rec
            for rec in recs
            if str(rec.get("ROWSTATUS") or "").strip() == "1"
            and str(rec.get("WHABBRNAME") or "").strip().startswith("合计")
        ]
        details = [rec for rec in recs if str(rec.get("ROWSTATUS") or "").strip() == "0"]

        basis: str
        selected: list[dict[str, Any]]
        if totals:
            basis = "grand_total_row"
            selected = totals
        elif subtotals:
            basis = "official_subtotal_only"
            selected = subtotals
        elif details:
            presence[sym] = "details_without_total_or_subtotal"
            continue
        else:
            presence[sym] = "no_quantity_rows"
            continue

        quantities = [_to_number(rec.get("WRTWGHTS")) for rec in selected]
        if any(value is None for value in quantities):
            presence[sym] = "null_selected_quantity"
            _issue(
                issues,
                trade_date=trade_date,
                exchange=exchange_upper,
                symbol=sym,
                stage="legacy_parse",
                code="null_quantity",
                detail=f"{basis} WRTWGHTS contains null/non-numeric",
                evidence=_rel(path),
            )
            continue
        qty = float(sum(value for value in quantities if value is not None))
        if qty < 0 or any(value < 0 for value in quantities if value is not None):
            presence[sym] = "negative_selected_quantity"
            _issue(
                issues,
                trade_date=trade_date,
                exchange=exchange_upper,
                symbol=sym,
                stage="legacy_parse",
                code="negative_quantity",
                detail=f"{basis} negative WRTWGHTS given {qty}",
                evidence=_rel(path),
            )
            continue

        detail_quantities = [_to_number(rec.get("WRTWGHTS")) for rec in details]
        if any(value is None for value in detail_quantities):
            presence[sym] = "invalid_detail_quantity"
            _issue(
                issues,
                trade_date=trade_date,
                exchange=exchange_upper,
                symbol=sym,
                stage="legacy_parse",
                code="invalid_detail_quantity",
                detail=f"{basis} detail WRTWGHTS contains null/non-numeric",
                evidence=_rel(path),
            )
            continue
        detail_sum = float(sum(value for value in detail_quantities if value is not None))
        if abs(detail_sum - qty) > 1e-6:
            presence[sym] = "selected_does_not_match_details"
            _issue(
                issues,
                trade_date=trade_date,
                exchange=exchange_upper,
                symbol=sym,
                stage="legacy_parse",
                code="detail_sum_mismatch",
                detail=f"{basis}={qty} detail_sum={detail_sum}",
                evidence=_rel(path),
            )
            continue
        if basis == "official_subtotal_only" and len(subtotals) != 1:
            presence[sym] = "ambiguous_multiple_subtotals"
            _issue(
                issues,
                trade_date=trade_date,
                exchange=exchange_upper,
                symbol=sym,
                stage="legacy_parse",
                code="multiple_subtotals_without_grand_total",
                detail=f"{len(subtotals)} 合计 rows and no 总计 row",
                evidence=_rel(path),
            )
            continue

        changes = [_to_number(rec.get("WRTCHANGE")) for rec in selected]
        if all(value is not None for value in changes):
            chg = float(sum(value for value in changes if value is not None))
            detail_changes = [_to_number(rec.get("WRTCHANGE")) for rec in details]
            if all(value is not None for value in detail_changes):
                detail_chg = float(sum(value for value in detail_changes if value is not None))
                if abs(detail_chg - chg) > 1e-6:
                    _issue(
                        issues,
                        trade_date=trade_date,
                        exchange=exchange_upper,
                        symbol=sym,
                        stage="legacy_parse",
                        code="detail_change_mismatch",
                        detail=f"{basis} WRTCHANGE={chg} detail_change_sum={detail_chg}",
                        severity="warning",
                        evidence=_rel(path),
                    )
        else:
            chg = float("nan")

        raw_symbol = str(selected[0].get("VARID") or "").strip()
        if not raw_symbol:
            raw_symbol = str(selected[0].get("VARNAME") or "").split("$$")[0].strip()
        scope = "baseline_gap_fill" if sym == "ag" else "addition_pre2024"
        presence[sym] = "present_valid"
        rows.append(
            {
                "trade_date": trade_date,
                "symbol": sym,
                "raw_symbol": raw_symbol,
                "warehouse_receipt": qty,
                "receipt_chg": chg,
                "available_at": trade_date + pd.Timedelta(hours=18),
                "source": source,
                "_audit": {
                    "scope": scope,
                    "raw_cache": _rel(path),
                    "raw_locator": (
                        f"o_cursor ROWSTATUS={'2' if basis == 'grand_total_row' else '1'}, "
                        f"WHABBRNAME starts {'总计' if basis == 'grand_total_row' else '合计'}, "
                        f"VARNAME contains target Chinese name; detail_rows={len(details)}"
                    ),
                    "total_basis": basis,
                    "validation_note": (
                        f"sum(detail WRTWGHTS)={detail_sum:g} == selected={qty:g}; "
                        f"subtotal_rows={len(subtotals)}"
                    ),
                },
            }
        )
    return rows, issues, presence


def collect_legacy_shfe_ine(
    cache_dir: Path,
    exchange: str,
    targets: dict[str, tuple[str, ...]],
    specs: dict[str, Any],
    *,
    through: pd.Timestamp,
) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    presence: dict[tuple[pd.Timestamp, str], str] = {}
    files = sorted(cache_dir.glob("*.json")) if cache_dir.exists() else []
    checked = 0
    for path in files:
        if not re.fullmatch(r"\d{8}", path.stem):
            continue
        day = pd.Timestamp(path.stem).normalize()
        if day < pd.Timestamp("2015-01-01") or day > through:
            continue
        checked += 1
        part_rows, part_issues, part_presence = parse_shfe_ine_file(path, exchange, targets, specs)
        rows.extend(part_rows)
        issues.extend(part_issues)
        for sym, status in part_presence.items():
            presence[(day, sym)] = status
    return {
        "rows": rows,
        "issues": issues,
        "presence": presence,
        "files_checked": checked,
    }


# ---------------------------------------------------------------------------
# Legacy CZCE parsing wrapper (uses existing validated variety-total parser)
# ---------------------------------------------------------------------------


def collect_legacy_czce(
    cache_dir: Path,
    specs: dict[str, Any],
    allowed_symbols: set[str],
    *,
    through: pd.Timestamp,
) -> dict[str, Any]:
    rows, quarantine = legacy.parse_czce_receipts(
        cache_dir, specs, allowed_symbols, through=through
    )
    issues: list[dict[str, Any]] = []
    kept: list[dict[str, Any]] = []
    for row in rows:
        day = pd.Timestamp(row["trade_date"]).normalize()
        sym = str(row["symbol"])
        qty = _to_number(row.get("warehouse_receipt"))
        if qty is None or qty < 0:
            _issue(
                issues,
                trade_date=day,
                exchange="CZCE",
                symbol=sym,
                stage="legacy_czce",
                code="invalid_quantity",
                detail=f"warehouse_receipt={row.get('warehouse_receipt')!r}",
                evidence=_rel(cache_dir / f"{day.strftime('%Y%m%d')}.txt"),
            )
            continue
        if sym not in allowed_symbols or day > through:
            continue
        meta = specs.get(sym)
        if meta is not None and meta.listing_date and day < pd.Timestamp(meta.listing_date):
            continue
        row = dict(row)
        row["warehouse_receipt"] = qty
        row["receipt_chg"] = _to_number(row.get("receipt_chg"))
        if row["receipt_chg"] is None:
            row["receipt_chg"] = float("nan")
        row["_audit"] = {
            "scope": "addition_pre2024",
            "raw_cache": _rel(cache_dir / f"{day.strftime('%Y%m%d')}.txt"),
            "raw_locator": "品种 block 总计 row (仓单数量 columns summed by exchange layout)",
            "total_basis": "published_total_row",
            "validation_note": "CZCE official 总计 row; quantities non-negative",
        }
        kept.append(row)
    for item in quarantine:
        _issue(
            issues,
            trade_date=str(item.get("trade_date") or ""),
            exchange="CZCE",
            symbol=str(item.get("raw") or ""),
            stage="legacy_czce",
            code=str(item.get("reason") or "quarantine"),
            detail=str(item.get("raw") or ""),
            evidence=_rel(cache_dir),
        )
    return {
        "rows": kept,
        "issues": issues,
        "files_checked": len(list(cache_dir.glob("*.txt"))) if cache_dir.exists() else 0,
    }


# ---------------------------------------------------------------------------
# Legacy GFEX verification (should add no rows; verifies existing 2023 coverage)
# ---------------------------------------------------------------------------


def audit_legacy_gfex(
    cache_dir: Path,
    *,
    through: pd.Timestamp,
) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    presence: dict[tuple[pd.Timestamp, str], str] = {}
    files = sorted(cache_dir.glob("*.json")) if cache_dir.exists() else []
    parsed_files = 0
    for path in files:
        if not re.fullmatch(r"\d{8}", path.stem):
            continue
        day = pd.Timestamp(path.stem).normalize()
        if day > through:
            continue
        parsed_files += 1
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            verify_gfex_payload(payload, day)
        except Exception as exc:
            _issue(
                issues,
                trade_date=day,
                exchange="GFEX",
                symbol="*",
                stage="legacy_gfex",
                code="invalid_payload",
                detail=f"{type(exc).__name__}: {exc}",
                evidence=_rel(path),
            )
            continue
        presence.update(
            {(day, sym): status for sym, status in gfex_variety_presence(payload["data"]).items()}
        )
        day_rows, day_issues = parse_gfex_payload(
            day, payload, raw_cache=_rel(path)
        )
        for issue in day_issues:
            issue = dict(issue)
            issue["stage"] = "legacy_gfex"
            issues.append(issue)
        for row in day_rows:
            audit = row.pop("_audit", {})
            audit["scope"] = "gfex_legacy_fill"
            audit["raw_cache"] = _rel(path)
            row["_audit"] = audit
            rows.append(row)
    return {
        "rows": rows,
        "issues": issues,
        "presence": presence,
        "files_checked": parsed_files,
    }


# ---------------------------------------------------------------------------
# Existing keys and output merging
# ---------------------------------------------------------------------------


def load_existing_receipt_keys(paths: list[Path]) -> set[tuple[pd.Timestamp, str]]:
    keys: set[tuple[pd.Timestamp, str]] = set()
    for path in paths:
        if not path.exists():
            continue
        df = pd.read_parquet(path, columns=["trade_date", "symbol"])
        for day, symbol in zip(pd.to_datetime(df["trade_date"]), df["symbol"]):
            keys.add((pd.Timestamp(day).normalize(), str(symbol)))
    return keys


def merge_rows(
    rows: list[dict[str, Any]],
    existing_keys: set[tuple[pd.Timestamp, str]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Filter to genuinely new keys; return (clean rows, audit rows, skipped duplicates)."""
    new_rows: list[dict[str, Any]] = []
    audit_rows: list[dict[str, Any]] = []
    seen: set[tuple[pd.Timestamp, str]] = set()
    skipped: list[dict[str, Any]] = []
    for row in sorted(rows, key=lambda r: (pd.Timestamp(r["trade_date"]), str(r["symbol"]))):
        day = pd.Timestamp(row["trade_date"]).normalize()
        sym = str(row["symbol"])
        key = (day, sym)
        if key in existing_keys or key in seen:
            skipped.append({"trade_date": day.date().isoformat(), "symbol": sym, "reason": "existing_or_duplicate"})
            continue
        seen.add(key)
        audit = dict(row.pop("_audit", {}))
        row["trade_date"] = day
        row["available_at"] = day + pd.Timedelta(hours=18)
        new_rows.append(row)
        exchange = str(audit.get("exchange") or "")
        if not exchange:
            exchange = _exchange_for_symbol(sym)
        unit, unit_note = _unit_for(exchange, sym)
        audit_rows.append(
            {
                "trade_date": day.date().isoformat(),
                "symbol": sym,
                "exchange": exchange,
                "source": row["source"],
                "warehouse_receipt": row["warehouse_receipt"],
                "receipt_chg": row["receipt_chg"],
                "available_at": row["available_at"].strftime("%Y-%m-%d %H:%M:%S"),
                "unit": unit,
                "unit_note": unit_note,
                "scope": audit.get("scope", ""),
                "raw_cache": audit.get("raw_cache", ""),
                "raw_locator": audit.get("raw_locator", ""),
                "total_basis": audit.get("total_basis", ""),
                "validation_note": audit.get("validation_note", ""),
            }
        )
    return new_rows, audit_rows, skipped


_SPECS_CACHE: dict[str, Any] | None = None


def _exchange_for_symbol(symbol: str) -> str:
    global _SPECS_CACHE
    if _SPECS_CACHE is None:
        _SPECS_CACHE = load_universe()
    spec = _SPECS_CACHE.get(symbol)
    return str(spec.exchange) if spec is not None else ""


def validate_output_df(
    df: pd.DataFrame,
    specs: dict[str, Any],
    existing_keys: set[tuple[pd.Timestamp, str]],
    through: pd.Timestamp,
) -> None:
    expected_columns = list(WAREHOUSE_RECEIPTS_SCHEMA)
    if list(df.columns) != expected_columns:
        raise ValueError(f"Unexpected columns: {list(df.columns)} != {expected_columns}")
    if df.empty:
        return
    if df.duplicated(["trade_date", "symbol"]).any():
        raise ValueError("Duplicate (trade_date, symbol) in extra receipts")
    if df["trade_date"].isna().any() or df["symbol"].isna().any():
        raise ValueError("Null key in extra receipts")
    if (df["warehouse_receipt"] < 0).any() or df["warehouse_receipt"].isna().any():
        raise ValueError("Negative or null warehouse_receipt")
    if (df["trade_date"] < pd.Timestamp("2015-01-05")).any():
        raise ValueError("Date before research period")
    if (df["trade_date"] > through).any():
        raise ValueError(f"Date after through {through.date()}")
    if ((df["available_at"] - df["trade_date"]) != pd.Timedelta(hours=18)).any():
        raise ValueError("available_at must equal trade_date + 18 hours")
    if df["source"].isna().any() or (df["source"].astype(str).str.len() == 0).any():
        raise ValueError("Missing source")
    unknown = set(df["symbol"]) - set(specs)
    if unknown:
        raise ValueError(f"Unknown symbols: {sorted(unknown)}")
    overlap = {
        (pd.Timestamp(d).normalize(), s)
        for d, s in zip(df["trade_date"], df["symbol"])
    } & existing_keys
    if overlap:
        raise ValueError(f"Overlap with existing canonical rows: {len(overlap)}")
    dce = {s for s in df["symbol"] if specs[s].exchange == "DCE"}
    if dce:
        raise ValueError(f"DCE symbols must be excluded: {sorted(dce)}")


OVERLAP_COMPARE_COLUMNS = ("warehouse_receipt", "available_at", "source")


def validate_published_receipt_overlaps(
    candidate_df: pd.DataFrame,
    canonical_df: pd.DataFrame,
) -> int:
    """Validate candidate rows that overlap canonical rolling receipts.

    ``receipt_chg`` is intentionally excluded because canonical rolling recomputes
    it across the longer history.  Returns the number of matched keys and raises
    ``ValueError`` on any unexplained conflicting overlap in warehouse receipt
    quantity, availability timestamp, or source.
    """
    required = ["trade_date", "symbol", *OVERLAP_COMPARE_COLUMNS]
    for label, frame in (
        ("candidate", candidate_df),
        ("canonical rolling", canonical_df),
    ):
        missing = [column for column in required if column not in frame.columns]
        if missing:
            raise ValueError(f"{label} missing overlap validation columns: {missing}")
    if candidate_df.empty or canonical_df.empty:
        return 0

    candidate = candidate_df[required].copy()
    canonical = canonical_df[required].copy()
    for frame in (candidate, canonical):
        frame["trade_date"] = pd.to_datetime(frame["trade_date"], errors="coerce").dt.normalize()
        frame["symbol"] = frame["symbol"].astype(str)
    overlap = candidate.merge(
        canonical,
        on=["trade_date", "symbol"],
        how="inner",
        suffixes=("_candidate", "_canonical"),
        validate="one_to_one",
        sort=False,
    )
    if overlap.empty:
        return 0

    left_qty = pd.to_numeric(overlap["warehouse_receipt_candidate"], errors="coerce")
    right_qty = pd.to_numeric(overlap["warehouse_receipt_canonical"], errors="coerce")
    qty_equal = left_qty.notna() & right_qty.notna() & (left_qty - right_qty).abs().le(1e-9)
    left_avail = pd.to_datetime(overlap["available_at_candidate"], errors="coerce")
    right_avail = pd.to_datetime(overlap["available_at_canonical"], errors="coerce")
    avail_equal = left_avail.notna() & right_avail.notna() & left_avail.eq(right_avail)
    left_source = overlap["source_candidate"].astype("string")
    right_source = overlap["source_canonical"].astype("string")
    source_equal = (
        left_source.notna() & right_source.notna() & left_source.eq(right_source)
    ).fillna(False).astype(bool)

    conflict = ~(qty_equal & avail_equal & source_equal)
    if conflict.any():
        bad_pos = next(i for i, flag in enumerate(conflict) if bool(flag))
        bad = overlap.iloc[bad_pos]
        differences: list[str] = []
        if not bool(qty_equal.iloc[bad_pos]):
            differences.append(
                f"warehouse_receipt candidate={bad['warehouse_receipt_candidate']!r} "
                f"canonical={bad['warehouse_receipt_canonical']!r}"
            )
        if not bool(avail_equal.iloc[bad_pos]):
            differences.append(
                f"available_at candidate={bad['available_at_candidate']!r} "
                f"canonical={bad['available_at_canonical']!r}"
            )
        if not bool(source_equal.iloc[bad_pos]):
            differences.append(
                f"source candidate={bad['source_candidate']!r} "
                f"canonical={bad['source_canonical']!r}"
            )
        raise ValueError(
            f"Conflicting overlap with canonical rolling receipts for "
            f"{int(conflict.sum())} matched key(s); e.g. "
            f"{pd.Timestamp(bad['trade_date']).date()} {bad['symbol']}: "
            + "; ".join(differences)
        )
    return int(len(overlap))


# ---------------------------------------------------------------------------
# Absent-disclosure audit
# ---------------------------------------------------------------------------


@lru_cache(maxsize=4096)
def _czce_file_blocks(path_str: str) -> dict[str, dict[str, bool]]:
    path = Path(path_str)
    if not path.exists():
        return {}
    text = _decode_text(path.read_bytes())
    blocks: dict[str, dict[str, bool]] = {}
    current_code: str | None = None
    current_lines: list[str] = []

    def flush() -> None:
        nonlocal current_code, current_lines
        if current_code is None:
            return
        block_text = "\n".join(current_lines)
        has_receipt = "仓单数量" in block_text
        has_forecast = "预报数量" in block_text
        blocks[current_code] = {
            "has_receipt_columns": has_receipt,
            "has_forecast_columns": has_forecast,
        }
        current_code = None
        current_lines = []

    for line in text.splitlines():
        if line.strip().startswith("品种"):
            flush()
            match = re.search(r"品种[:：].*?([A-Za-z]{2,3})", line)
            if match:
                raw = match.group(1).upper()
                current_code = "TA" if raw == "PTA" else raw
                current_lines = [line]
        elif current_code is not None:
            current_lines.append(line)
    flush()
    return blocks


def _czce_absence_classification(symbol: str, day: pd.Timestamp) -> tuple[str, str]:
    date_str = day.strftime("%Y%m%d")
    if day < pd.Timestamp("2024-01-01"):
        path = LEGACY_CACHE / "czce_receipts" / f"{date_str}.txt"
        source_desc = "data/raw/neon/cache/czce_receipts"
    else:
        path = ROLLING_CZCE_CACHE / f"{date_str}.txt"
        source_desc = "data/raw/rolling/cache/czce_receipts"
    if not path.exists():
        return "cache_missing", f"{source_desc}/{date_str}.txt not present"
    blocks = _czce_file_blocks(str(path))
    info = blocks.get(symbol)
    if info is None:
        return (
            "absent_disclosure_no_variety_section",
            f"{source_desc}/{date_str}.txt has no 品种 block for {symbol}",
        )
    if info["has_receipt_columns"]:
        return (
            "present_but_no_valid_total",
            f"{source_desc}/{date_str}.txt has 仓单数量 columns for {symbol} but no added row",
        )
    if info["has_forecast_columns"]:
        return (
            "absent_disclosure_forecast_only",
            f"{source_desc}/{date_str}.txt has only 预报数量 (forecast) block, no 仓单数量 section",
        )
    return (
        "absent_disclosure_no_receipt_columns",
        f"{source_desc}/{date_str}.txt block for {symbol} lacks 仓单数量",
    )


def _gfex_absence_classification(
    symbol: str,
    day: pd.Timestamp,
    presence: dict[tuple[pd.Timestamp, str], str],
) -> tuple[str, str]:
    status = presence.get((day, symbol))
    if status is None:
        return "cache_missing", f"no cached GFEX payload/presence for {day.date()} {symbol}"
    if status == "no_variety_rows":
        return (
            "absent_disclosure_no_variety_rows",
            f"GFEX payload has no varietyOrder={symbol} rows on {day.date()}",
        )
    if status == "no_subtotal":
        return (
            "absent_disclosure_no_subtotal",
            f"GFEX payload has {symbol} detail rows but no 小计 total on {day.date()}",
        )
    if status == "null_subtotal":
        return (
            "absent_disclosure_null_subtotal",
            f"GFEX payload has {symbol} 小计 row with null wbillQty on {day.date()}",
        )
    return (
        "present_but_no_valid_total",
        f"GFEX presence={status} for {symbol} on {day.date()} but no added row",
    )


def build_absent_disclosures(
    specs: dict[str, Any],
    combined_keys: set[tuple[pd.Timestamp, str]],
    calendar: list[pd.Timestamp],
    *,
    through: pd.Timestamp,
    shfe_ine_presence: dict[tuple[pd.Timestamp, str], str],
    gfex_presence: dict[tuple[pd.Timestamp, str], str],
    target_symbols: list[str],
    gfex_cache_paths: dict[pd.Timestamp, str] | None = None,
) -> list[dict[str, Any]]:
    """Classify missing target symbol-days as absent disclosures or real gaps."""
    calendar_index = {day: idx for idx, day in enumerate(calendar)}
    rows: list[dict[str, Any]] = []
    for symbol in sorted(target_symbols):
        spec = specs[symbol]
        start = max(pd.Timestamp(spec.listing_date), calendar[0])
        symbol_dates = [day for day in calendar if start <= day <= through]
        entries: list[tuple[pd.Timestamp, str, str]] = []
        for day in symbol_dates:
            if (day, symbol) in combined_keys:
                continue
            if spec.exchange == "CZCE":
                classification, detail = _czce_absence_classification(symbol, day)
                evidence = "CZCE date-stamped FutureDataWhsheet.txt cache"
            elif spec.exchange == "GFEX":
                classification, detail = _gfex_absence_classification(
                    symbol, day, gfex_presence
                )
                evidence = "GFEX wbill JSON cache (raw_wbill for 2022-2023; receipts_extra cache for 2024+)"
            else:
                status = shfe_ine_presence.get((day, symbol))
                if status is None:
                    classification, detail = (
                        "cache_missing",
                        f"no legacy {spec.exchange} dailystock presence for {day.date()}",
                    )
                elif status == "no_variety_rows":
                    classification = "absent_disclosure_no_variety_rows"
                    detail = (
                        f"{spec.exchange} legacy dailystock JSON has no VARNAME rows for {symbol} "
                        f"on {day.date()}"
                    )
                elif status == "details_without_total_or_subtotal":
                    classification = "absent_disclosure_no_total_or_subtotal"
                    detail = (
                        f"{spec.exchange} legacy dailystock JSON has detail rows for {symbol} "
                        f"but no 总计/合计 total on {day.date()}"
                    )
                elif status == "present_valid":
                    classification = "present_but_no_valid_total"
                    detail = (
                        f"{spec.exchange} legacy dailystock has valid official total for {symbol} "
                        f"on {day.date()} but no added row"
                    )
                else:
                    classification = "present_but_unparsed"
                    detail = f"{spec.exchange} legacy status={status} for {symbol} on {day.date()}"
                evidence = (
                    f"data/raw/neon/cache/{spec.exchange.lower()}_receipts/"
                    f"{day.strftime('%Y%m%d')}.json"
                )
            entries.append((day, classification, detail))
        if not entries:
            continue
        group_start_idx = 0
        for idx in range(1, len(entries) + 1):
            boundary = idx == len(entries)
            same = False
            if not boundary:
                prev_day, prev_class, prev_detail = entries[idx - 1]
                cur_day, cur_class, cur_detail = entries[idx]
                same = (
                    cur_class == prev_class
                    and calendar_index[cur_day] == calendar_index[prev_day] + 1
                )
            if boundary or not same:
                chunk = entries[group_start_idx:idx]
                start_day = chunk[0][0]
                end_day = chunk[-1][0]
                classification = chunk[0][1]
                evidence_path = evidence
                if spec.exchange == "CZCE":
                    cache_name = (
                        "data/raw/neon/cache/czce_receipts/"
                        if start_day < pd.Timestamp("2024-01-01")
                        else "data/raw/rolling/cache/czce_receipts/"
                    )
                    evidence_path = (
                        f"{cache_name}{start_day.strftime('%Y%m%d')}.txt"
                        + (
                            f" .. {end_day.strftime('%Y%m%d')}.txt"
                            if end_day != start_day
                            else ""
                        )
                    )
                elif spec.exchange == "GFEX":
                    if start_day < pd.Timestamp("2024-01-01"):
                        evidence_path = (
                            "data/raw/neon_gfex/raw_wbill/"
                            f"{start_day.strftime('%Y%m%d')}.json"
                        )
                    elif gfex_cache_paths and start_day in gfex_cache_paths:
                        evidence_path = gfex_cache_paths[start_day]
                    else:
                        evidence_path = (
                            "data/raw/rolling/receipts_extra/cache/gfex_receipts/"
                            f"{start_day.strftime('%Y%m%d')}.json"
                        )
                elif spec.exchange in ("SHFE", "INE"):
                    evidence_path = (
                        f"data/raw/neon/cache/{spec.exchange.lower()}_receipts/"
                        f"{start_day.strftime('%Y%m%d')}.json"
                    )
                rows.append(
                    {
                        "symbol": symbol,
                        "exchange": spec.exchange,
                        "start_date": start_day.date().isoformat(),
                        "end_date": end_day.date().isoformat(),
                        "trading_days": len(chunk),
                        "classification": classification,
                        "evidence": evidence_path,
                        "detail": chunk[0][2],
                    }
                )
                group_start_idx = idx
    rows.sort(key=lambda r: (r["start_date"], r["symbol"]))
    return rows


# ---------------------------------------------------------------------------
# Audit metadata
# ---------------------------------------------------------------------------


SOURCES_UNITS_FIELDS = [
    "exchange",
    "symbols",
    "report",
    "endpoint",
    "unit",
    "unit_evidence",
    "conversion",
    "publication_and_time_lock",
    "cache_evidence",
]


def sources_and_units_rows() -> list[dict[str, Any]]:
    return [
        {
            "exchange": "SHFE",
            "symbols": "pb;sn;ss (added rows); baseline existing rows not rewritten",
            "report": "SHFE daily warehouse receipt stock JSON (dailystock_YYYYMMDD.dat)",
            "endpoint": "https://www.shfe.com.cn/data/tradedata/future/dailydata/{YYYYMMDD}dailystock.dat",
            "unit": "吨",
            "unit_evidence": (
                "SHFE dailystock WRTWGHTS is the exchange's published warehouse receipt "
                "quantity in metric tonnes for lead/tin/stainless steel (pb/sn/ss, 吨); "
                "silver (ag) is documented in a separate SHFE row with unit 千克."
            ),
            "conversion": "none (raw WRTWGHTS retained)",
            "publication_and_time_lock": (
                "SHFE publishes after the close; project convention sets available_at = "
                "trade_date 18:00 Asia/Shanghai (same as scripts/build_rolling_alt.py)."
            ),
            "cache_evidence": "data/raw/neon/cache/shfe_receipts/YYYYMMDD.json",
        },
        {
            "exchange": "SHFE",
            "symbols": "ag (baseline gap fill; added rows)",
            "report": "SHFE daily warehouse receipt stock JSON (dailystock_YYYYMMDD.dat)",
            "endpoint": "https://www.shfe.com.cn/data/tradedata/future/dailydata/{YYYYMMDD}dailystock.dat",
            "unit": "千克",
            "unit_evidence": (
                "SHFE silver is published in kilograms (千克/kg), NOT tonnes: "
                "data/raw/rolling/cache/stock/20261225.html lists 白银 单位：千克. "
                "Historical legacy raw WRTWGHTS is continuous in the same unit: "
                "data/raw/neon/cache/shfe_receipts/20200521.json 合计=2010363 and "
                "20200522.json 总计=2007088 (change -3275 matches WRTCHANGE); raw "
                "numbers retained verbatim, no conversion."
            ),
            "conversion": "none (raw WRTWGHTS in 千克/kg retained)",
            "publication_and_time_lock": (
                "SHFE publishes after the close; project convention sets available_at = "
                "trade_date 18:00 Asia/Shanghai (same as scripts/build_rolling_alt.py)."
            ),
            "cache_evidence": "data/raw/neon/cache/shfe_receipts/YYYYMMDD.json",
        },
        {
            "exchange": "INE",
            "symbols": "nr",
            "report": "INE daily warehouse receipt stock JSON (dailystock_YYYYMMDD.dat)",
            "endpoint": "https://www.ine.cn/data/tradedata/future/dailydata/{YYYYMMDD}dailystock.dat",
            "unit": "吨",
            "unit_evidence": "INE dailystock WRTWGHTS raw published quantity (20号胶 in metric tonnes).",
            "conversion": "none (raw WRTWGHTS retained)",
            "publication_and_time_lock": (
                "INE publishes after the close; project convention available_at = "
                "trade_date 18:00 Asia/Shanghai."
            ),
            "cache_evidence": "data/raw/neon/cache/ine_receipts/YYYYMMDD.json",
        },
        {
            "exchange": "CZCE",
            "symbols": "CJ (pre-2024 additions); AP/PX/SH/PR/PL audited for absent disclosure",
            "report": "CZCE futures warehouse receipt daily report (FutureDataWhsheet.txt)",
            "endpoint": (
                "https://www.czce.com.cn/cn/DFSStaticFiles/Future/{YYYY}/{YYYYMMDD}/"
                "FutureDataWhsheet.txt"
            ),
            "unit": "张",
            "unit_evidence": (
                "CZCE report header: 单位：张 / 每张仓单=...吨; values are warehouse receipts "
                "(张), e.g. CJ 每张仓单=1手*5吨/手=5吨. No conversion to tonnes is applied."
            ),
            "conversion": "none (raw 仓单数量 in 张 retained)",
            "publication_and_time_lock": (
                "CZCE publishes its daily warehouse receipt report after the close; project "
                "convention available_at = trade_date 18:00 Asia/Shanghai."
            ),
            "cache_evidence": (
                "data/raw/neon/cache/czce_receipts/YYYYMMDD.txt (legacy); "
                "data/raw/rolling/cache/czce_receipts/YYYYMMDD.txt (2024+)"
            ),
        },
        {
            "exchange": "GFEX",
            "symbols": "si;lc;ps",
            "report": "GFEX warehouse receipt daily report JSON (interfacesWebTdWbillWeeklyQuotes/loadList)",
            "endpoint": GFEX_URL,
            "unit": "原始发布量",
            "unit_evidence": (
                "The official GFEX wbill JSON endpoint returns raw exchange-published "
                "quantities in fields wbillQty/lastWbillQty/diff; cached responses "
                "(data/raw/rolling/receipts_extra/cache/gfex_receipts/YYYYMMDD.json and "
                "data/raw/rolling/cache/gfex_receipts/YYYYMMDD.json) and cached official "
                "report-page evidence (data/raw/neon_gfex/probe_result.json) do not state "
                "an explicit unit label. Therefore only the raw exchange-published "
                "quantity is documented; no unit label is asserted and no conversion "
                "is applied."
            ),
            "conversion": "none (raw wbillQty retained; unit not asserted)",
            "publication_and_time_lock": (
                "GFEX report page states 仓单数据统计截止至交易日下午3点 (cut-off 15:00); "
                "project convention available_at = trade_date 18:00 Asia/Shanghai."
            ),
            "cache_evidence": (
                "data/raw/rolling/receipts_extra/cache/gfex_receipts/YYYYMMDD.json (primary); "
                "data/raw/rolling/cache/gfex_receipts/YYYYMMDD.json (Chrome cache fallback "
                "reused by --parse-only when primary is absent) "
                "(raw response; HTTPS certificate mismatch avoided without disabling TLS "
                "verification by using the official HTTP endpoint already used by legacy code)"
            ),
        },
    ]


AUDIT_ROW_FIELDS = [
    "trade_date",
    "symbol",
    "exchange",
    "source",
    "warehouse_receipt",
    "receipt_chg",
    "available_at",
    "unit",
    "unit_note",
    "scope",
    "raw_cache",
    "raw_locator",
    "total_basis",
    "validation_note",
]

ISSUE_FIELDS = [
    "trade_date",
    "exchange",
    "symbol",
    "stage",
    "code",
    "detail",
    "severity",
    "evidence",
]

ABSENCE_FIELDS = [
    "symbol",
    "exchange",
    "start_date",
    "end_date",
    "trading_days",
    "classification",
    "evidence",
    "detail",
]

GFEX_MANIFEST_FIELDS = [
    "trade_date",
    "cache_hit",
    "fetch_status",
    "http_status",
    "bytes",
    "sha256",
    "fetched_at_utc",
    "cache_path",
    "target_rows",
    "symbols",
    "parse_errors",
]


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------


def _load_calendars() -> tuple[list[pd.Timestamp], list[pd.Timestamp]]:
    rolling = pd.read_parquet(ROLLING_CALENDAR_FILE, columns=["trade_date"])
    rolling_dates = sorted(pd.to_datetime(rolling["trade_date"]).dt.normalize().unique())
    phase2_path = PHASE2_RECEIPTS
    if phase2_path.exists():
        phase2 = pd.read_parquet(phase2_path, columns=["trade_date"])
        phase2_dates = sorted(pd.to_datetime(phase2["trade_date"]).dt.normalize().unique())
    else:
        phase2_dates = []
    return [pd.Timestamp(d) for d in rolling_dates], [pd.Timestamp(d) for d in phase2_dates]


def _latest_through() -> pd.Timestamp:
    real_returns = pd.read_parquet(REAL_RETURNS, columns=["trade_date"])
    return pd.Timestamp(pd.to_datetime(real_returns["trade_date"]).max()).normalize()


def _read_csv_rows(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def candidate_is_fully_published(
    output_path: Path,
    existing_keys: set[tuple[pd.Timestamp, str]],
) -> bool:
    """Return True when every candidate key already exists in canonical tables."""
    if not output_path.exists():
        return False
    try:
        df = pd.read_parquet(output_path, columns=["trade_date", "symbol"])
    except Exception:
        return False
    if df.empty:
        return False
    keys = {
        (pd.Timestamp(day).normalize(), str(symbol))
        for day, symbol in zip(pd.to_datetime(df["trade_date"]), df["symbol"])
    }
    return bool(keys) and keys <= existing_keys


def _published_noop_result(
    through: pd.Timestamp,
    existing_keys: set[tuple[pd.Timestamp, str]],
) -> dict[str, Any]:
    df = pd.read_parquet(OUTPUT_PARQUET)
    summary: dict[str, Any] = {}
    summary_path = EXTRA_DIR / "audit_summary.json"
    if summary_path.exists():
        try:
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        except Exception:
            summary = {}
    return {
        "df": df,
        "audit_rows": _read_csv_rows(EXTRA_DIR / "audit_rows.csv"),
        "issues": _read_csv_rows(EXTRA_DIR / "issues.csv"),
        "absent_rows": _read_csv_rows(EXTRA_DIR / "absent_disclosures.csv"),
        "skipped": [],
        "existing_keys": len(existing_keys),
        "through": through,
        "gfex_manifest": _read_csv_rows(EXTRA_DIR / "gfex_fetch_manifest.csv"),
        "audit_meta": {},
        "target_symbols": [],
        "summary": summary,
        "published_noop": True,
    }


def run(
    *,
    limit: int | None = None,
    parse_only: bool = False,
    refresh: bool = False,
    delay: float = 0.12,
    include_legacy: bool = True,
    write_outputs: bool = True,
    progress: bool = True,
) -> dict[str, Any]:
    specs = load_universe()
    through = _latest_through()
    rolling_dates, phase2_dates = _load_calendars()
    rolling_2024_dates = [
        day for day in rolling_dates if pd.Timestamp("2024-01-01") <= day <= through
    ]
    through_2023 = min(pd.Timestamp("2023-12-31"), through)
    existing_keys = load_existing_receipt_keys([ROLLING_RECEIPTS, PHASE2_RECEIPTS])
    if candidate_is_fully_published(OUTPUT_PARQUET, existing_keys):
        # Candidate rows were already published into canonical rolling tables.
        # Preserve the original candidate parquet/report evidence untouched, but
        # never accept a no-op when candidate values conflict with canonical data.
        candidate_df = pd.read_parquet(OUTPUT_PARQUET)
        phase2_keys = load_existing_receipt_keys([PHASE2_RECEIPTS])
        validate_output_df(candidate_df, specs, phase2_keys, through)
        canonical_df = pd.read_parquet(ROLLING_RECEIPTS)
        validate_published_receipt_overlaps(candidate_df, canonical_df)
        return _published_noop_result(through, existing_keys)

    all_rows: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    audit_meta: dict[str, Any] = {
        "through": through.date().isoformat(),
        "scope": {
            "gfex_2024_targets": sorted(GFEX_TARGETS),
            "legacy_shfe_ine_targets": sorted(
                set(SHFE_LEGACY_TARGETS) | set(INE_LEGACY_TARGETS)
            ),
            "legacy_czce_targets": sorted(
                s for s, v in specs.items() if v.exchange == "CZCE" and not v.baseline_pool
            ),
            "dce_excluded": sorted(
                s for s, v in specs.items() if v.exchange == "DCE"
            ),
        },
    }

    gfex_result = collect_gfex(
        rolling_2024_dates,
        cache_dir=GFEX_CACHE_DIR,
        meta_dir=GFEX_META_DIR,
        fallback_cache_dir=CHROME_GFEX_CACHE_DIR,
        limit=limit,
        parse_only=parse_only,
        refresh=refresh,
        delay=delay,
        progress=progress,
    )
    all_rows.extend(gfex_result["rows"])
    issues.extend(gfex_result["issues"])
    audit_meta["gfex"] = {
        "dates_selected": len(rolling_2024_dates),
        "dates_processed": gfex_result["dates_processed"],
        "network_requests": gfex_result["network_requests"],
        "rows_parsed": len(gfex_result["rows"]),
        "fetch_manifest": gfex_result["manifest"],
    }

    legacy_summary: dict[str, Any] = {}
    if include_legacy:
        legacy_files_checked = 0
        legacy_rows_parsed = 0
        for exchange, targets in (
            ("SHFE", SHFE_LEGACY_TARGETS),
            ("INE", INE_LEGACY_TARGETS),
        ):
            result = collect_legacy_shfe_ine(
                LEGACY_CACHE / f"{exchange.lower()}_receipts",
                exchange,
                targets,
                specs,
                through=through_2023,
            )
            for row in result["rows"]:
                row["_audit"]["exchange"] = exchange
            all_rows.extend(result["rows"])
            issues.extend(result["issues"])
            legacy_files_checked += result["files_checked"]
            legacy_rows_parsed += len(result["rows"])
            legacy_summary[exchange.lower()] = {
                "files_checked": result["files_checked"],
                "rows_parsed": len(result["rows"]),
                "issues": len(result["issues"]),
            }
            audit_meta.setdefault("shfe_ine_presence", {}).update(result["presence"])

        czce_additions = {
            s
            for s, v in specs.items()
            if v.exchange == "CZCE" and not v.baseline_pool
        }
        czce_result = collect_legacy_czce(
            LEGACY_CACHE / "czce_receipts",
            specs,
            czce_additions,
            through=through_2023,
        )
        for row in czce_result["rows"]:
            row["_audit"]["exchange"] = "CZCE"
        # Only pre-2024 rows belong to the legacy backfill.
        czce_result_rows = [
            row
            for row in czce_result["rows"]
            if pd.Timestamp(row["trade_date"]) < pd.Timestamp("2024-01-01")
        ]
        all_rows.extend(czce_result_rows)
        issues.extend(czce_result["issues"])
        legacy_files_checked += czce_result["files_checked"]
        legacy_rows_parsed += len(czce_result_rows)
        legacy_summary["czce"] = {
            "files_checked": czce_result["files_checked"],
            "rows_parsed": len(czce_result_rows),
            "issues": len(czce_result["issues"]),
        }

        gfex_legacy = audit_legacy_gfex(LEGACY_GFEX_CACHE, through=through_2023)
        for row in gfex_legacy["rows"]:
            row["_audit"]["exchange"] = "GFEX"
        all_rows.extend(gfex_legacy["rows"])
        issues.extend(gfex_legacy["issues"])
        legacy_files_checked += gfex_legacy["files_checked"]
        legacy_rows_parsed += len(gfex_legacy["rows"])
        legacy_summary["gfex_legacy"] = {
            "files_checked": gfex_legacy["files_checked"],
            "rows_parsed": len(gfex_legacy["rows"]),
            "issues": len(gfex_legacy["issues"]),
        }
        audit_meta["gfex_legacy_presence"] = gfex_legacy["presence"]
        audit_meta["legacy"] = {
            "files_checked": legacy_files_checked,
            "rows_parsed": legacy_rows_parsed,
            "by_exchange": legacy_summary,
        }

    # Filter to genuinely additional rows and attach audit metadata.
    merged_rows, audit_rows, skipped = merge_rows(all_rows, existing_keys)
    new_keys = {(pd.Timestamp(r["trade_date"]).normalize(), str(r["symbol"])) for r in merged_rows}
    combined_keys = existing_keys | new_keys
    out_df = enforce_schema(pd.DataFrame(merged_rows), WAREHOUSE_RECEIPTS_SCHEMA)
    validate_output_df(out_df, specs, existing_keys, through)

    # Build absence audit for non-DCE additions and the known baseline AP gap.
    shfe_ine_presence = audit_meta.pop("shfe_ine_presence", {})
    gfex_presence = dict(gfex_result["presence"])
    if include_legacy:
        gfex_presence.update(audit_meta.pop("gfex_legacy_presence", {}))
    target_symbols = sorted(
        {
            s
            for s, v in specs.items()
            if v.exchange != "DCE" and not v.baseline_pool
        }
        | {"AP"}
        | set(GFEX_TARGETS)
    )
    calendar = sorted(set(rolling_dates) | set(phase2_dates))
    absent_rows = build_absent_disclosures(
        specs,
        combined_keys,
        calendar,
        through=through,
        shfe_ine_presence=shfe_ine_presence,
        gfex_presence=gfex_presence,
        target_symbols=target_symbols,
        gfex_cache_paths=gfex_result.get("cache_paths"),
    )

    result: dict[str, Any] = {
        "df": out_df,
        "audit_rows": audit_rows,
        "issues": issues,
        "absent_rows": absent_rows,
        "skipped": skipped,
        "existing_keys": len(existing_keys),
        "through": through,
        "gfex_manifest": gfex_result["manifest"],
        "audit_meta": audit_meta,
        "target_symbols": target_symbols,
    }
    if not write_outputs:
        return result

    existing_candidate_df: pd.DataFrame | None = None
    if OUTPUT_PARQUET.exists():
        try:
            existing_candidate_df = pd.read_parquet(OUTPUT_PARQUET)
        except Exception:
            existing_candidate_df = None
    parquet_unchanged = False
    if existing_candidate_df is not None:
        try:
            pd.testing.assert_frame_equal(
                existing_candidate_df.reset_index(drop=True),
                out_df.reset_index(drop=True),
                check_dtype=False,
            )
            parquet_unchanged = True
        except AssertionError:
            parquet_unchanged = False

    EXTRA_DIR.mkdir(parents=True, exist_ok=True)
    if not parquet_unchanged:
        write_parquet_atomic(out_df, OUTPUT_PARQUET, WAREHOUSE_RECEIPTS_SCHEMA)
    _write_csv_atomic(EXTRA_DIR / "audit_rows.csv", audit_rows, AUDIT_ROW_FIELDS)
    _write_csv_atomic(EXTRA_DIR / "issues.csv", issues, ISSUE_FIELDS)
    _write_csv_atomic(EXTRA_DIR / "absent_disclosures.csv", absent_rows, ABSENCE_FIELDS)
    _write_csv_atomic(EXTRA_DIR / "gfex_fetch_manifest.csv", gfex_result["manifest"], GFEX_MANIFEST_FIELDS)
    _write_csv_atomic(
        EXTRA_DIR / "sources_and_units.csv", sources_and_units_rows(), SOURCES_UNITS_FIELDS
    )

    parquet_bytes = OUTPUT_PARQUET.read_bytes()
    by_symbol = {
        str(k): int(v)
        for k, v in out_df.groupby("symbol").size().sort_index().items()
    } if not out_df.empty else {}
    by_source = {
        str(k): int(v)
        for k, v in out_df.groupby("source").size().sort_index().items()
    } if not out_df.empty else {}
    by_scope = {
        str(k): int(v)
        for k, v in pd.DataFrame(audit_rows).groupby("scope").size().items()
    } if audit_rows else {}
    skipped_by_symbol: dict[str, int] = {}
    for item in skipped:
        symbol = str(item["symbol"])
        skipped_by_symbol[symbol] = skipped_by_symbol.get(symbol, 0) + 1
    coverage_by_symbol: dict[str, Any] = {}
    if not out_df.empty:
        for sym, grp in out_df.groupby("symbol"):
            coverage_by_symbol[str(sym)] = {
                "rows": int(len(grp)),
                "min_date": str(grp["trade_date"].min().date()),
                "max_date": str(grp["trade_date"].max().date()),
                "zeros_official": int((grp["warehouse_receipt"] == 0).sum()),
                "receipt_chg_null": int(grp["receipt_chg"].isna().sum()),
                "source": str(grp["source"].iloc[0]),
            }
    meta_dates = 0
    meta_http_200 = 0
    if GFEX_META_DIR.exists():
        for meta_path in GFEX_META_DIR.glob("*.json"):
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if meta.get("fetched_at_utc"):
                meta_dates += 1
            if meta.get("http_status") == 200:
                meta_http_200 += 1
    summary = {
        "generated_at_utc": _utc_now(),
        "through": through.date().isoformat(),
        "output_parquet": _rel(OUTPUT_PARQUET),
        "output_sha256": _sha256(parquet_bytes),
        "output_bytes": len(parquet_bytes),
        "row_counts": {
            "total_added": int(len(out_df)),
            "by_symbol": by_symbol,
            "by_source": by_source,
            "by_scope": by_scope,
            "official_zeros": int((out_df["warehouse_receipt"] == 0).sum()) if not out_df.empty else 0,
        },
        "coverage_by_symbol": coverage_by_symbol,
        "excluded_existing_or_duplicate_rows": len(skipped),
        "excluded_existing_or_duplicate_by_symbol": dict(sorted(skipped_by_symbol.items())),
        "gfex_fetch": {
            "dates_selected": len(rolling_2024_dates),
            "dates_processed": gfex_result["dates_processed"],
            "network_requests_this_run": gfex_result["network_requests"],
            "fetched_dates": sum(1 for m in gfex_result["manifest"] if m["fetch_status"] == "fetched"),
            "cache_hit_dates": sum(1 for m in gfex_result["manifest"] if m["cache_hit"]),
            "fetch_error_dates": sum(1 for m in gfex_result["manifest"] if m["fetch_status"] == "fetch_error"),
            "dates_with_sidecar_fetch_metadata": meta_dates,
            "metadata_http_200_dates": meta_http_200,
            "sidecar_meta_dir": _rel(GFEX_META_DIR),
        },
        "legacy": audit_meta.get("legacy", {}),
        "scope": audit_meta["scope"],
        "target_symbols_absence_audit": target_symbols,
        "absent_disclosure_ranges": len(absent_rows),
        "issues_count": len(issues),
        "issues_by_severity": {
            str(k): int(v) for k, v in pd.DataFrame(issues).groupby("severity").size().items()
        } if issues else {},
        "sources_and_units_csv": "sources_and_units.csv",
        "audit_rows_csv": "audit_rows.csv",
        "absent_disclosures_csv": "absent_disclosures.csv",
        "issues_csv": "issues.csv",
        "gfex_fetch_manifest_csv": "gfex_fetch_manifest.csv",
        "notes": [
            "Do not modify Phase 2 data or canonical rolling tables; this script writes only receipts_extra.",
            "DCE receipts are excluded; another agent handles DCE.",
            "Only official reported values enter the parquet; zero is kept only when explicitly reported.",
            "Absent disclosures are classified in absent_disclosures.csv and are never forward-filled or zero-filled.",
            "GFEX official HTTP endpoint is used because HTTPS certificate hostname does not match; TLS verification is never disabled.",
            "SHFE ag 2015-01-05..2020-05-21 baseline gap was filled from official 合计 subtotal rows and marked scope=baseline_gap_fill; filter audit_rows.csv if only the 13 Phase 3 additions are wanted.",
            "SHFE silver (ag) raw WRTWGHTS is published in kilograms (千克/kg), not tonnes; audit_rows.csv/sources_and_units.csv record unit=千克 for ag in a separate unit row and retain raw values without conversion. pb/sn/ss remain tonnes.",
            "GFEX wbillQty is documented as raw exchange-published quantity; cached JSON/page evidence does not state a unit label, so no unsupported unit assertion is made and no conversion is applied.",
            "In --parse-only mode, GFEX cache falls back to data/raw/rolling/cache/gfex_receipts/YYYYMMDD.json only when the dedicated receipts_extra/cache/gfex_receipts/ file is absent; cache_path/raw_cache evidence records the file actually used.",
            "If all candidate rows are already published into canonical rolling tables, rerunning this script is a no-op and preserves existing receipts_extra evidence.",
            "Legacy GFEX raw_wbill 2022-2023 was re-audited (148 existing rows verified); no additional pre-2024 GFEX rows were available, and gaps are classified in absent_disclosures.csv.",
            "gfex_fetch_manifest.csv reflects the latest resumable run; original fetch timestamps, HTTP status and sha256 are preserved per date in cache/gfex_receipts_meta/.",
        ],
    }
    _atomic_write_text(
        EXTRA_DIR / "audit_summary.json", json.dumps(summary, ensure_ascii=False, indent=2)
    )
    result["summary"] = summary
    return result


def _print_summary(result: dict[str, Any]) -> None:
    summary = result.get("summary") or {}
    print("Supplement rolling receipts complete.")
    if result.get("published_noop"):
        print("no-op: candidate rows already present in canonical rolling; preserved existing outputs.")
    print(f"through={result['through'].date()} output={_rel(OUTPUT_PARQUET)}")
    print(f"added_rows={len(result['df'])} existing_keys_excluded={summary.get('excluded_existing_or_duplicate_rows')}")
    if not result["df"].empty:
        for sym, grp in result["df"].groupby("symbol"):
            print(
                f"  {sym:3s} {len(grp):4d} rows "
                f"{grp['trade_date'].min().date()}..{grp['trade_date'].max().date()} "
                f"source={grp['source'].iloc[0]} zeros={(grp['warehouse_receipt'] == 0).sum()}"
            )
    absent = result["absent_rows"]
    print(f"absent_disclosure_ranges={len(absent)} issues={len(result['issues'])}")
    for row in absent:
        print(
            f"  absent {row['symbol']:3s} {row['start_date']}..{row['end_date']} "
            f"days={row['trading_days']} {row['classification']}"
        )
    print(
        f"files: {_rel(EXTRA_DIR / 'warehouse_receipts.parquet')}, "
        f"{_rel(EXTRA_DIR / 'audit_summary.json')}, "
        f"{_rel(EXTRA_DIR / 'audit_rows.csv')}, "
        f"{_rel(EXTRA_DIR / 'absent_disclosures.csv')}, "
        f"{_rel(EXTRA_DIR / 'sources_and_units.csv')}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Supplement rolling warehouse receipts (GFEX 2024+ and legacy non-DCE additions)."
    )
    parser.add_argument("--limit", type=int, default=None, help="Process at most N GFEX dates.")
    parser.add_argument(
        "--parse-only",
        action="store_true",
        help="Use cached GFEX JSON/legacy caches only; never perform network requests.",
    )
    parser.add_argument("--refresh", action="store_true", help="Refetch GFEX JSON even if cached.")
    parser.add_argument("--delay", type=float, default=0.12, help="Delay between GFEX requests.")
    parser.add_argument(
        "--skip-legacy",
        action="store_true",
        help="Only process GFEX 2024+; skip legacy cache reparsing.",
    )
    args = parser.parse_args(argv)
    try:
        result = run(
            limit=args.limit,
            parse_only=args.parse_only,
            refresh=args.refresh,
            delay=args.delay,
            include_legacy=not args.skip_legacy,
        )
    except BlockedSourceError as exc:
        print(f"BLOCKED: {exc}", file=sys.stderr)
        return 2
    _print_summary(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
