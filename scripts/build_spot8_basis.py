"""Offline ingestion of lead-approved spot8 spot quotes into project basis.

Only symbols explicitly passed through ``--approve FOLDER:SYMBOL`` are read from
``data/raw/rolling/spot8/FOLDER/quotes.csv``.  The eight supported symbols are
``AP, CJ, PK, ao, b, lu, nr, sc``.  ``references.csv`` is never read.

Rows are accepted only when all of the following hold:

* ``symbol`` is explicitly approved for the folder;
* ``trade_date`` is an ISO date and ``published_at`` is an exact
  ``YYYY-MM-DD HH:MM:SS`` China timestamp on the same day and at or before
  ``18:00:00``;
* ``spot_price`` is finite and positive, and ``unit`` is already normalized by
  the collection worker to ``CNY/t`` (or ``CNY/bbl`` for ``sc``); no conversion
  or proxy is performed here;
* ``source``, ``url``, ``grade``, ``location``, ``tax`` and ``evidence`` are
  present, and ``evidence`` resolves to an existing file under
  ``data/raw/rolling/spot8``;
* ``(symbol, trade_date)`` is unique and the observation can be joined to the
  actual local dominant contract and ``close_raw`` in ``real_returns`` on a
  trading day at/after the contract listing date and inside the rolling target
  window.

Accepted rows are written as ``verified/project_basis.parquet`` with exactly the
existing ``SPOT_BASIS_SCHEMA``.  Its ``source`` starts with ``spot8_`` and
includes the symbol and original collection source.  Audit and row-level traces
are written next to the parquet under ``data/raw/rolling/spot8/verified/``.
This script is strictly offline and never writes canonical processed tables.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import re
import sys
import tempfile
from collections import Counter
from pathlib import Path, PurePosixPath
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    SPOT_BASIS_PK,
    SPOT_BASIS_SCHEMA,
    empty_dataframe,
    enforce_schema,
    write_parquet_atomic,
)

APPROVED_SYMBOLS = ("AP", "CJ", "PK", "ao", "b", "lu", "nr", "sc")
SYMBOL_UNITS = {
    "AP": "CNY/t",
    "CJ": "CNY/t",
    "PK": "CNY/t",
    "ao": "CNY/t",
    "b": "CNY/t",
    "lu": "CNY/t",
    "nr": "CNY/t",
    "sc": "CNY/bbl",
}
REQUIRED_QUOTE_COLUMNS = (
    "symbol",
    "trade_date",
    "spot_price",
    "unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "evidence",
)
DEFAULT_SPOT8_REL = Path("data") / "raw" / "rolling" / "spot8"
DEFAULT_REAL_RETURNS_REL = Path("data") / "processed" / "rolling" / "real_returns.parquet"
AVAILABILITY_LOCK = pd.Timedelta(hours=18)
TARGET_START = pd.Timestamp("2015-01-05")
PUBLISH_CUTOFF = dt.time(18, 0, 0)
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_EXCHANGES = frozenset({"SHFE", "DCE", "CZCE", "INE", "GFEX"})
_NULL_TEXTS = frozenset({"", "nan", "nat", "none", "null", "<na>"})
_REJECTED_TRACE_COLUMNS = [
    "row_number",
    "folder",
    *REQUIRED_QUOTE_COLUMNS,
    "reason",
    "detail",
]
_ACCEPTED_TRACE_COLUMNS = [
    "row_number",
    "folder",
    *REQUIRED_QUOTE_COLUMNS,
    "raw_symbol",
    "dom_contract",
    "dom_price",
    "dom_basis",
    "dom_basis_rate",
    "available_at",
    "final_source",
]


def _strip(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _is_null_text(value: Any) -> bool:
    return _strip(value).lower() in _NULL_TEXTS


def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _write_text_atomic(text: str, path: Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def _rel_path(path: Path, project_root: Path) -> str:
    try:
        return Path(path).resolve().relative_to(Path(project_root).resolve()).as_posix()
    except ValueError:
        return str(path)


def _validate_folder_name(folder: str) -> None:
    if (
        folder in {"", ".", ".."}
        or "/" in folder
        or "\\" in folder
        or Path(folder).is_absolute()
        or Path(folder).name != folder
    ):
        raise ValueError(f"invalid approved subfolder name {folder!r}")


def parse_approvals(raw_values: str | Sequence[str]) -> dict[str, str]:
    """Parse ``FOLDER:SYMBOL`` tokens into the unique ``symbol -> folder`` map."""
    if isinstance(raw_values, str):
        raw_values = [raw_values]
    mapping: dict[str, str] = {}
    for raw in raw_values:
        for token in str(raw).split(","):
            text = token.strip()
            if not text:
                raise ValueError("empty approval entry")
            if text.count(":") != 1:
                raise ValueError(f"approval entry must be FOLDER:SYMBOL, got {text!r}")
            folder_raw, symbol_raw = text.split(":", 1)
            folder = folder_raw.strip()
            symbol = symbol_raw.strip()
            _validate_folder_name(folder)
            if symbol not in APPROVED_SYMBOLS:
                raise ValueError(
                    f"symbol {symbol!r} is not approved-eligible; allowed: {list(APPROVED_SYMBOLS)}"
                )
            if symbol in mapping:
                raise ValueError(f"duplicate approval for symbol {symbol!r}")
            mapping[symbol] = folder
    if not mapping:
        raise ValueError("at least one FOLDER:SYMBOL approval is required")
    return mapping


def _normalize_approval_mapping(
    approvals: Mapping[str, str] | str | Sequence[str],
) -> dict[str, str]:
    if not isinstance(approvals, Mapping):
        return parse_approvals(approvals)
    mapping: dict[str, str] = {}
    for symbol_raw, folder_raw in approvals.items():
        symbol = _strip(symbol_raw)
        folder = _strip(folder_raw)
        _validate_folder_name(folder)
        if symbol not in APPROVED_SYMBOLS:
            raise ValueError(
                f"symbol {symbol!r} is not approved-eligible; allowed: {list(APPROVED_SYMBOLS)}"
            )
        if symbol in mapping:
            raise ValueError(f"duplicate approval for symbol {symbol!r}")
        mapping[symbol] = folder
    if not mapping:
        raise ValueError("at least one FOLDER:SYMBOL approval is required")
    return mapping


def _group_by_folder(approvals: Mapping[str, str]) -> dict[str, list[str]]:
    folders: dict[str, list[str]] = {}
    for symbol, folder in approvals.items():
        folders.setdefault(folder, []).append(symbol)
    return folders


def _read_quotes_csv(path: Path) -> pd.DataFrame:
    if not path.is_file():
        raise FileNotFoundError(f"Missing approved quotes file: {path}")
    try:
        frame = pd.read_csv(
            path,
            dtype=str,
            keep_default_na=False,
            encoding="utf-8-sig",
        )
    except pd.errors.EmptyDataError as exc:
        raise ValueError(f"{path}: empty CSV with no header") from exc
    frame.columns = [_strip(column) for column in frame.columns]
    missing = [column for column in REQUIRED_QUOTE_COLUMNS if column not in frame.columns]
    if missing:
        raise ValueError(f"{path}: missing required columns {missing}")
    return frame


def _validate_evidence(
    raw_evidence: Any,
    project_root: Path,
    spot8_root: Path,
) -> tuple[str | None, str | None, str]:
    if _is_null_text(raw_evidence):
        return None, "missing_evidence", "evidence is empty"
    text = _strip(raw_evidence).replace("\\", "/")
    if text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        return None, "invalid_evidence_path", "evidence must be project-relative"
    parts = PurePosixPath(text).parts
    if any(part == ".." for part in parts):
        return None, "invalid_evidence_path", "path traversal is not allowed"
    candidate = (project_root / Path(*parts)).resolve()
    root = spot8_root.resolve()
    try:
        relative = candidate.relative_to(root)
    except ValueError:
        return (
            None,
            "invalid_evidence_path",
            f"evidence is outside {DEFAULT_SPOT8_REL.as_posix()}",
        )
    if not relative.parts:
        return None, "invalid_evidence_path", "evidence must point to a cached file"
    if not candidate.is_file():
        return None, "missing_evidence", "evidence file does not exist"
    try:
        project_relative = candidate.relative_to(project_root.resolve())
    except ValueError:
        return None, "invalid_evidence_path", "evidence is outside the project"
    return project_relative.as_posix(), None, ""


def _quote_trace_base(
    record: Mapping[str, Any],
    *,
    row_number: int,
    folder: str,
) -> dict[str, Any]:
    return {
        "row_number": int(row_number),
        "folder": folder,
        **{column: _strip(record.get(column, "")) for column in REQUIRED_QUOTE_COLUMNS},
    }


def _validate_quote_row(
    record: Mapping[str, Any],
    *,
    row_number: int,
    folder: str,
    approved_for_folder: set[str],
    approvals: Mapping[str, str],
    project_root: Path,
    spot8_root: Path,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    trace = _quote_trace_base(record, row_number=row_number, folder=folder)

    def reject(reason: str, detail: str = "") -> tuple[None, dict[str, Any]]:
        return None, {**trace, "reason": reason, "detail": detail}

    symbol = trace["symbol"]
    if not symbol:
        return reject("missing_symbol")
    if symbol not in APPROVED_SYMBOLS:
        return reject("unapproved_symbol", f"{symbol} is not an approved-eligible symbol")
    if symbol not in approvals:
        return reject("unapproved_symbol", f"{symbol} was not explicitly approved")
    if symbol not in approved_for_folder:
        return reject(
            "symbol_not_approved_for_folder",
            f"{symbol} is approved under folder {approvals[symbol]!r}, not {folder!r}",
        )

    trade_date_text = trace["trade_date"]
    if not _DATE_RE.fullmatch(trade_date_text):
        return reject("invalid_trade_date", f"expected YYYY-MM-DD, got {trade_date_text!r}")
    try:
        trade_date = dt.date.fromisoformat(trade_date_text)
    except ValueError:
        return reject("invalid_trade_date", f"invalid date {trade_date_text!r}")

    published_text = trace["published_at"]
    if _is_null_text(published_text):
        return reject("missing_published_at", "published_at is required")
    if not _DATETIME_RE.fullmatch(published_text):
        return reject(
            "invalid_published_at",
            f"expected YYYY-MM-DD HH:MM:SS, got {published_text!r}",
        )
    try:
        published_at = dt.datetime.strptime(published_text, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return reject("invalid_published_at", f"invalid timestamp {published_text!r}")
    if published_at.date() != trade_date:
        return reject(
            "publish_date_not_same_day",
            f"published_at date {published_at.date().isoformat()} != trade_date {trade_date_text}",
        )
    if published_at.time() > PUBLISH_CUTOFF:
        return reject(
            "publish_after_1800",
            f"published_at {published_text} exceeds 18:00:00 China cutoff",
        )

    price_text = trace["spot_price"]
    if _is_null_text(price_text):
        return reject("invalid_spot_price", "spot_price is required")
    try:
        spot_price = float(price_text)
    except ValueError:
        return reject("invalid_spot_price", f"non-numeric spot_price {price_text!r}")
    if not math.isfinite(spot_price) or spot_price <= 0:
        return reject(
            "invalid_spot_price",
            f"spot_price must be finite and > 0, got {price_text!r}",
        )

    unit = trace["unit"]
    expected_unit = SYMBOL_UNITS[symbol]
    if unit != expected_unit:
        return reject("wrong_unit", f"expected {expected_unit!r}, got {unit!r}")

    for column, reason in (
        ("source", "missing_source"),
        ("url", "missing_url"),
        ("grade", "missing_grade"),
        ("location", "missing_location"),
        ("tax", "missing_tax"),
    ):
        if _is_null_text(trace[column]):
            return reject(reason, f"{column} is required")

    evidence_rel, evidence_reason, evidence_detail = _validate_evidence(
        record.get("evidence", ""),
        project_root,
        spot8_root,
    )
    if evidence_reason is not None:
        return reject(evidence_reason, evidence_detail)
    assert evidence_rel is not None

    return (
        {
            "symbol": symbol,
            "trade_date": trade_date,
            "trade_date_str": trade_date_text,
            "spot_price": spot_price,
            "unit": unit,
            "published_at": published_at,
            "published_at_str": published_text,
            "source": trace["source"],
            "url": trace["url"],
            "grade": trace["grade"],
            "location": trace["location"],
            "tax": trace["tax"],
            "evidence": evidence_rel,
            "folder": folder,
            "row_number": int(row_number),
            "trace_base": trace,
        },
        None,
    )


def _is_missing_value(value: Any) -> bool:
    if value is None or value is pd.NA:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _normalize_contract(value: Any, symbol: str, exchange: str) -> str | None:
    if _is_missing_value(value):
        return None
    text = str(value).strip()
    if not text:
        return None
    if "." in text:
        parts = text.split(".")
        if len(parts) == 2:
            prefix, text = parts[0].upper(), parts[1]
            if prefix not in _EXCHANGES or prefix != exchange:
                raise ValueError(f"contract {value!r} exchange prefix does not match {exchange}")
        elif len(parts) == 3:
            prefix, contract_symbol, delivery = parts
            if (
                prefix.upper() not in _EXCHANGES
                or prefix.upper() != exchange
                or contract_symbol != symbol
                or len(delivery) != 6
                or not delivery.isdigit()
            ):
                raise ValueError(f"invalid contract key {value!r} for {symbol}")
            year, month = int(delivery[:4]), int(delivery[4:])
            if not 1 <= month <= 12:
                raise ValueError(f"invalid contract month in {value!r}")
            code = (
                f"{year % 10}{month:02d}"
                if exchange == "CZCE"
                else f"{year % 100:02d}{month:02d}"
            )
            text = f"{symbol}{code}"
        else:
            raise ValueError(f"invalid contract format {value!r}")
    if not text.startswith(symbol):
        raise ValueError(f"contract {value!r} does not match symbol {symbol}")
    suffix = text[len(symbol) :]
    expected_len = 3 if exchange == "CZCE" else 4
    if len(suffix) != expected_len or not suffix.isdigit():
        raise ValueError(
            f"contract {value!r} must carry a {expected_len}-digit delivery code for {exchange}"
        )
    month = int(suffix[-2:])
    if not 1 <= month <= 12:
        raise ValueError(f"contract {value!r} has invalid delivery month")
    return f"{symbol}{suffix}"


def _load_real_returns(
    path: Path,
) -> tuple[
    set[pd.Timestamp],
    dict[tuple[str, pd.Timestamp], dict[str, Any]],
    dict[str, pd.Timestamp],
]:
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Missing market truth table: {path}")
    frame = pd.read_parquet(path, engine="pyarrow")
    required = ["trade_date", "symbol", "dominant_contract", "close_raw"]
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"{path}: missing required columns {missing}")
    columns = required + (["return_status"] if "return_status" in frame.columns else [])
    frame = frame[columns].copy()
    parsed_dates = pd.to_datetime(frame["trade_date"], errors="coerce")
    if isinstance(parsed_dates.dtype, pd.DatetimeTZDtype):
        parsed_dates = parsed_dates.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    if parsed_dates.isna().any():
        raise ValueError(f"{path}: invalid trade_date values")
    frame["trade_date"] = parsed_dates.astype("datetime64[ns]").dt.normalize()
    frame["symbol"] = frame["symbol"].astype("string").str.strip()
    if frame["symbol"].isna().any() or frame["symbol"].eq("").any():
        raise ValueError(f"{path}: empty symbol values")
    if frame.duplicated(["trade_date", "symbol"]).any():
        raise ValueError(f"{path}: duplicate (trade_date, symbol) keys")
    frame["dominant_contract"] = frame["dominant_contract"].astype("string")
    frame["close_raw"] = pd.to_numeric(frame["close_raw"], errors="coerce").astype("float64")
    if "return_status" not in frame.columns:
        frame["return_status"] = ""
    frame["return_status"] = frame["return_status"].astype("string").fillna("")

    calendar: set[pd.Timestamp] = set()
    lookup: dict[tuple[str, pd.Timestamp], dict[str, Any]] = {}
    first_dates: dict[str, pd.Timestamp] = {}
    for row in frame.itertuples(index=False):
        day = pd.Timestamp(row.trade_date).normalize()
        symbol = str(row.symbol)
        calendar.add(day)
        if symbol not in first_dates or day < first_dates[symbol]:
            first_dates[symbol] = day
        contract_raw = row.dominant_contract
        contract = None if _is_missing_value(contract_raw) else str(contract_raw).strip()
        if not contract:
            contract = None
        close = float(row.close_raw) if pd.notna(row.close_raw) else float("nan")
        lookup[(symbol, day)] = {
            "dominant_contract": contract,
            "close_raw": close,
            "return_status": str(row.return_status),
        }
    if not calendar:
        raise ValueError(f"{path}: no trading sessions")
    return calendar, lookup, first_dates


def _make_source(symbol: str, original_source: str) -> str:
    return f"spot8_{symbol}_{original_source.strip()}"


def _validate_output_frame(frame: pd.DataFrame) -> None:
    if frame.empty:
        return
    if frame.duplicated(subset=SPOT_BASIS_PK).any():
        raise ValueError("spot8 project basis has duplicate primary keys")
    if not frame["available_at"].eq(frame["trade_date"] + AVAILABILITY_LOCK).all():
        raise ValueError("spot8 project basis availability lock violated")
    if not frame["spot_price"].gt(0).all() or not np.isfinite(frame["spot_price"]).all():
        raise ValueError("invalid spot_price in spot8 project basis")
    if not frame["dom_price"].gt(0).all() or not np.isfinite(frame["dom_price"]).all():
        raise ValueError("invalid dom_price in spot8 project basis")
    if not np.allclose(frame["dom_price"] - frame["spot_price"], frame["dom_basis"]):
        raise ValueError("inconsistent dom_basis in spot8 project basis")
    if not np.allclose(frame["dom_price"] / frame["spot_price"] - 1.0, frame["dom_basis_rate"]):
        raise ValueError("inconsistent dom_basis_rate in spot8 project basis")
    if not frame["near_contract"].isna().all() or frame["near_price"].notna().any():
        raise ValueError("near leg must remain missing in spot8 project basis")


def _trace_dataframe(rows: list[dict[str, Any]], columns: list[str]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame.from_records(rows, columns=columns)


def _safe_json_value(value: Any) -> Any:
    if isinstance(value, (dt.datetime, dt.date, pd.Timestamp)):
        return str(value)
    if _is_missing_value(value):
        return None
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        number = float(value)
        return number if math.isfinite(number) else None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    return value


def build_spot8_basis(
    approvals: Mapping[str, str] | str | Sequence[str],
    *,
    project_root: Path = PROJECT_ROOT,
    raw_root: Path | None = None,
    real_returns_path: Path | None = None,
    verified_dir: Path | None = None,
    universe: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Ingest approved quotes and write verified spot8 basis artifacts offline."""
    project_root = Path(project_root).resolve()
    approvals_map = _normalize_approval_mapping(approvals)
    folders = _group_by_folder(approvals_map)
    raw_root = (
        Path(raw_root).resolve()
        if raw_root is not None
        else (project_root / DEFAULT_SPOT8_REL).resolve()
    )
    verified_dir = (
        Path(verified_dir).resolve()
        if verified_dir is not None
        else raw_root / "verified"
    )
    spot8_root = (project_root / DEFAULT_SPOT8_REL).resolve()
    truth_path = (
        Path(real_returns_path).resolve()
        if real_returns_path is not None
        else (project_root / DEFAULT_REAL_RETURNS_REL).resolve()
    )
    specs = universe if universe is not None else load_universe()
    for symbol in approvals_map:
        if symbol not in specs:
            raise ValueError(f"Unknown approved symbol {symbol!r} in universe")

    calendar, lookup, first_dates = _load_real_returns(truth_path)
    target_start = max(min(calendar), TARGET_START)
    target_end = max(calendar)

    candidates: list[dict[str, Any]] = []
    rejections: list[dict[str, Any]] = []
    input_total = 0
    input_by_symbol: Counter[str] = Counter()

    for folder, symbols in folders.items():
        approved_for_folder = set(symbols)
        quotes_path = raw_root / folder / "quotes.csv"
        quote_frame = _read_quotes_csv(quotes_path)
        for idx, record in quote_frame.iterrows():
            row_number = int(idx) + 2
            input_total += 1
            raw_symbol = _strip(record.get("symbol", ""))
            if raw_symbol in approvals_map:
                input_by_symbol[raw_symbol] += 1
            candidate, reject = _validate_quote_row(
                record,
                row_number=row_number,
                folder=folder,
                approved_for_folder=approved_for_folder,
                approvals=approvals_map,
                project_root=project_root,
                spot8_root=spot8_root,
            )
            if reject is not None:
                rejections.append(reject)
            elif candidate is not None:
                candidates.append(candidate)

    key_counts = Counter((item["symbol"], item["trade_date_str"]) for item in candidates)
    unique_candidates: list[dict[str, Any]] = []
    for candidate in candidates:
        key = (candidate["symbol"], candidate["trade_date_str"])
        if key_counts[key] > 1:
            rejections.append(
                {
                    **candidate["trace_base"],
                    "reason": "duplicate_symbol_trade_date",
                    "detail": f"{key_counts[key]} rows share symbol/trade_date",
                }
            )
        else:
            unique_candidates.append(candidate)

    accepted_rows: list[dict[str, Any]] = []
    accepted_traces: list[dict[str, Any]] = []
    declared: dict[str, dict[str, set[str]]] = {
        symbol: {"sources": set(), "grades": set(), "locations": set(), "taxes": set()}
        for symbol in approvals_map
    }

    for candidate in unique_candidates:
        symbol = candidate["symbol"]
        day = pd.Timestamp(candidate["trade_date"]).normalize()
        trace = candidate["trace_base"]
        spec = specs[symbol]

        listing_raw = getattr(spec, "listing_date", None)
        if listing_raw:
            listing_ts = pd.Timestamp(listing_raw).normalize()
            if pd.notna(listing_ts) and day < listing_ts:
                rejections.append(
                    {
                        **trace,
                        "reason": "before_listing_date",
                        "detail": (
                            f"trade_date {candidate['trade_date_str']} precedes contract "
                            f"listing {listing_ts.date().isoformat()}"
                        ),
                    }
                )
                continue
        if day < target_start or day > target_end:
            rejections.append(
                {
                    **trace,
                    "reason": "outside_target_window",
                    "detail": (
                        f"trade_date {candidate['trade_date_str']} outside "
                        f"{target_start.date().isoformat()}..{target_end.date().isoformat()}"
                    ),
                }
            )
            continue
        if day not in calendar:
            rejections.append(
                {
                    **trace,
                    "reason": "non_trading_day",
                    "detail": f"trade_date {candidate['trade_date_str']} is not a market session",
                }
            )
            continue
        local = lookup.get((symbol, day))
        if local is None:
            first = first_dates.get(symbol)
            suffix = (
                f"; first local contract row is {first.date().isoformat()}"
                if first is not None
                else ""
            )
            rejections.append(
                {
                    **trace,
                    "reason": "no_local_close",
                    "detail": (
                        f"no real_returns row for {symbol} on "
                        f"{candidate['trade_date_str']}{suffix}"
                    ),
                }
            )
            continue
        close_raw = float(local["close_raw"])
        if not math.isfinite(close_raw) or close_raw <= 0:
            rejections.append(
                {
                    **trace,
                    "reason": "invalid_local_close",
                    "detail": (
                        f"real_returns.close_raw is invalid for {symbol} on "
                        f"{candidate['trade_date_str']}"
                    ),
                }
            )
            continue
        exchange = str(getattr(spec, "exchange", ""))
        try:
            normalized_contract = _normalize_contract(
                local["dominant_contract"], symbol, exchange
            )
        except ValueError as exc:
            rejections.append(
                {
                    **trace,
                    "reason": "invalid_local_contract",
                    "detail": str(exc),
                }
            )
            continue
        if normalized_contract is None:
            rejections.append(
                {
                    **trace,
                    "reason": "invalid_local_contract",
                    "detail": "real_returns.dominant_contract is missing",
                }
            )
            continue

        spot_price = float(candidate["spot_price"])
        dom_contract = str(local["dominant_contract"]).strip()
        dom_basis = close_raw - spot_price
        dom_basis_rate = close_raw / spot_price - 1.0
        available_at = day + AVAILABILITY_LOCK
        raw_symbol = str(getattr(spec, "name", "") or symbol)
        final_source = _make_source(symbol, candidate["source"])

        accepted_rows.append(
            {
                "trade_date": day,
                "symbol": symbol,
                "raw_symbol": raw_symbol,
                "spot_price": spot_price,
                "near_contract": pd.NA,
                "near_price": float("nan"),
                "dom_contract": dom_contract,
                "dom_price": close_raw,
                "near_basis": float("nan"),
                "dom_basis": dom_basis,
                "near_basis_rate": float("nan"),
                "dom_basis_rate": dom_basis_rate,
                "available_at": available_at,
                "source": final_source,
            }
        )
        accepted_traces.append(
            {
                **trace,
                "raw_symbol": raw_symbol,
                "dom_contract": dom_contract,
                "dom_price": close_raw,
                "dom_basis": dom_basis,
                "dom_basis_rate": dom_basis_rate,
                "available_at": available_at.strftime("%Y-%m-%d %H:%M:%S"),
                "final_source": final_source,
            }
        )
        declared[symbol]["sources"].add(candidate["source"])
        declared[symbol]["grades"].add(candidate["grade"])
        declared[symbol]["locations"].add(candidate["location"])
        declared[symbol]["taxes"].add(candidate["tax"])

    if accepted_rows:
        out = enforce_schema(pd.DataFrame.from_records(accepted_rows), SPOT_BASIS_SCHEMA)
        out = out.sort_values(by=SPOT_BASIS_PK, kind="mergesort").reset_index(drop=True)
    else:
        out = empty_dataframe(SPOT_BASIS_SCHEMA)
    _validate_output_frame(out)

    accepted_traces.sort(
        key=lambda row: (
            row["trade_date"],
            row["symbol"],
            row["folder"],
            int(row["row_number"]),
        )
    )
    rejections.sort(key=lambda row: (row["folder"], int(row["row_number"])))

    parquet_path = verified_dir / "project_basis.parquet"
    accepted_path = verified_dir / "accepted_rows.csv"
    rejected_path = verified_dir / "rejected_rows.csv"
    audit_path = verified_dir / "audit.json"

    write_parquet_atomic(out, parquet_path, schema=SPOT_BASIS_SCHEMA)
    accepted_frame = _trace_dataframe(accepted_traces, _ACCEPTED_TRACE_COLUMNS)
    rejected_frame = _trace_dataframe(rejections, _REJECTED_TRACE_COLUMNS)
    _write_text_atomic(accepted_frame.to_csv(index=False, lineterminator="\n"), accepted_path)
    _write_text_atomic(rejected_frame.to_csv(index=False, lineterminator="\n"), rejected_path)

    reason_counts = dict(sorted(Counter(row["reason"] for row in rejections).items()))
    per_symbol: dict[str, Any] = {}
    for symbol, folder in approvals_map.items():
        sym_accepted = [row for row in accepted_traces if row["symbol"] == symbol]
        sym_rejected = [row for row in rejections if row["symbol"] == symbol]
        sym_dates = sorted(row["trade_date"] for row in sym_accepted)
        per_symbol[symbol] = {
            "folder": folder,
            "unit": SYMBOL_UNITS[symbol],
            "input_rows": int(input_by_symbol.get(symbol, 0)),
            "accepted_rows": len(sym_accepted),
            "rejected_rows": len(sym_rejected),
            "rejected_by_reason": dict(
                sorted(Counter(row["reason"] for row in sym_rejected).items())
            ),
            "min_trade_date": sym_dates[0] if sym_dates else None,
            "max_trade_date": sym_dates[-1] if sym_dates else None,
            "declared": {
                key: sorted(values) for key, values in declared[symbol].items()
            },
        }

    audit = {
        "generated_at_utc": _utc_now(),
        "verified_ok": True,
        "approvals": {symbol: approvals_map[symbol] for symbol in sorted(approvals_map)},
        "approved_folders": {
            folder: sorted(symbols) for folder, symbols in sorted(folders.items())
        },
        "input_rows": int(input_total),
        "rows": int(len(out)),
        "rows_accepted": len(accepted_traces),
        "rows_rejected": len(rejections),
        "unique_symbols": int(out["symbol"].nunique()) if not out.empty else 0,
        "min_trade_date": (
            out["trade_date"].min().strftime("%Y-%m-%d") if not out.empty else None
        ),
        "max_trade_date": (
            out["trade_date"].max().strftime("%Y-%m-%d") if not out.empty else None
        ),
        "target_window": [
            target_start.strftime("%Y-%m-%d"),
            target_end.strftime("%Y-%m-%d"),
        ],
        "rejected_by_reason": reason_counts,
        "per_symbol": per_symbol,
        "paths": {
            "project_basis": _rel_path(parquet_path, project_root),
            "accepted_trace": _rel_path(accepted_path, project_root),
            "rejected_trace": _rel_path(rejected_path, project_root),
            "audit": _rel_path(audit_path, project_root),
        },
        "rejected_samples": [
            {key: _safe_json_value(value) for key, value in row.items()}
            for row in rejections[:50]
        ],
    }
    audit_text = json.dumps(
        audit,
        ensure_ascii=False,
        indent=2,
        allow_nan=False,
    )
    _write_text_atomic(audit_text + "\n", audit_path)

    return {
        "verified_ok": True,
        "rows": int(len(out)),
        "rows_accepted": len(accepted_traces),
        "rows_rejected": len(rejections),
        "unique_symbols": audit["unique_symbols"],
        "min_trade_date": audit["min_trade_date"],
        "max_trade_date": audit["max_trade_date"],
        "rejected_by_reason": reason_counts,
        "project_basis": str(parquet_path),
        "accepted_trace": str(accepted_path),
        "rejected_trace": str(rejected_path),
        "audit": str(audit_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Offline build of verified spot8 project basis from explicitly approved "
            "FOLDER:SYMBOL quote files."
        )
    )
    parser.add_argument(
        "--approve",
        action="append",
        required=True,
        help=(
            "Comma-separated FOLDER:SYMBOL approvals, e.g. "
            "agri:AP,agri:CJ,metals:ao,bonded:nr,unified:PK (repeatable)."
        ),
    )
    parser.add_argument(
        "--project-root",
        type=Path,
        default=PROJECT_ROOT,
        help="Project root containing data/raw/rolling/spot8 and processed real_returns.",
    )
    parser.add_argument(
        "--raw-root",
        type=Path,
        default=None,
        help="Override spot8 raw root (default: <project-root>/data/raw/rolling/spot8).",
    )
    parser.add_argument(
        "--real-returns",
        type=Path,
        default=None,
        help="Override local real_returns.parquet path.",
    )
    parser.add_argument(
        "--verified-dir",
        type=Path,
        default=None,
        help="Override verified output directory (default: <raw-root>/verified).",
    )
    args = parser.parse_args(argv)
    try:
        summary = build_spot8_basis(
            args.approve,
            project_root=args.project_root,
            raw_root=args.raw_root,
            real_returns_path=args.real_returns,
            verified_dir=args.verified_dir,
        )
    except Exception as exc:  # noqa: BLE001 - report validation/configuration failures concisely
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
