"""Offline spot8 continuity diagnostics and incremental quote integration.

Two strictly offline subcommands:

``audit``
    Compare rolling project basis coverage against each symbol's real_returns
    trading calendar (valid positive ``close_raw`` and non-empty
    ``dominant_contract``) for the eight spot8 symbols.  Writes summary.csv,
    gaps.csv (longest missing run first) and audit.json to ``--out-dir``.

``combine``
    Merge previously approved historical rows from
    ``spot8/verified/accepted_rows.csv`` (first, and they win on conflicts)
    with explicitly approved additional ``FOLDER:SYMBOL`` quote files into
    ``spot8/combined/quotes.csv`` for
    ``build_spot8_basis.py --approve combined:AP,combined:CJ,...``.
    Deduplicates strictly on ``(symbol, trade_date)``, logs conflicts with both
    URLs, folder provenance and rejected/unparseable rows, and never reads
    references.csv.  ``lu`` and ``sc`` are not allowed in combined output.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import math
import os
import re
import sys
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any, Mapping, Sequence

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SPOT8_REL = Path("data") / "raw" / "rolling" / "spot8"
DEFAULT_ACCEPTED_REL = SPOT8_REL / "verified" / "accepted_rows.csv"
DEFAULT_REAL_RETURNS_REL = Path("data") / "processed" / "rolling" / "real_returns.parquet"
DEFAULT_BASIS_REL = Path("data") / "processed" / "rolling" / "alt" / "project_basis.parquet"
DEFAULT_OUT_DIR_REL = Path("reports") / "spot8_continuity"
DEFAULT_COMBINED_DIR_REL = SPOT8_REL / "combined"

ALL_SYMBOLS = ("AP", "CJ", "PK", "ao", "b", "nr", "lu", "sc")
COMBINE_SYMBOLS = ("AP", "CJ", "PK", "ao", "b", "nr")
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
QUOTE_COLUMNS = (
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
SUMMARY_COLUMNS = (
    "symbol",
    "expected",
    "observed",
    "missing",
    "coverage_pct",
    "first_seen",
    "last_seen",
    "longest_missing_run",
    "longest_covered",
    "trailing_missing",
)
GAP_COLUMNS = (
    "symbol",
    "start_date",
    "end_date",
    "missing_sessions",
    "expected_sessions",
    "coverage_pct",
)
CONFLICT_COLUMNS = (
    "symbol",
    "trade_date",
    "classification",
    "differing_fields",
    "kept_kind",
    "kept_folder",
    "kept_url",
    "kept_spot_price",
    "kept_source",
    "kept_published_at",
    "kept_evidence",
    "dropped_kind",
    "dropped_folder",
    "dropped_row_number",
    "dropped_url",
    "dropped_spot_price",
    "dropped_source",
    "dropped_published_at",
    "dropped_evidence",
)
PROVENANCE_COLUMNS = (
    "source_kind",
    "folder",
    "path",
    "symbols",
    "rows_read",
    "rows_valid",
    "rows_rejected",
    "rows_kept",
    "rows_duplicate",
    "rows_conflict",
    "min_trade_date",
    "max_trade_date",
)
REJECTED_COLUMNS = (
    "source_kind",
    "folder",
    "source_path",
    "row_number",
    "symbol",
    "trade_date",
    "spot_price",
    "url",
    "evidence",
    "reason",
    "detail",
)
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_PUBLISH_CUTOFF = dt.time(18, 0, 0)
_NULL_TEXTS = frozenset({"", "nan", "nat", "none", "null", "<na>"})
_FORBIDDEN_FOLDERS = frozenset({"references", "combined", "verified"})
_SUBSTANTIVE_FIELDS = (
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


def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _strip(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _is_null_text(value: Any) -> bool:
    return _strip(value).lower() in _NULL_TEXTS


def _write_text_atomic(text: str, path: Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            handle.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def _resolve(path: Path | str, project_root: Path) -> Path:
    candidate = Path(path)
    if not candidate.is_absolute():
        candidate = project_root / candidate
    return candidate.resolve()


def _rel(path: Path, project_root: Path) -> str:
    try:
        return Path(path).resolve().relative_to(project_root.resolve()).as_posix()
    except ValueError:
        return str(path)


def _parse_iso_date(text: str, label: str) -> dt.date:
    if not _DATE_RE.fullmatch(text):
        raise ValueError(f"{label} must be YYYY-MM-DD, got {text!r}")
    try:
        return dt.date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"invalid {label} {text!r}") from exc


def _format_date(value: Any) -> str:
    return pd.Timestamp(value).strftime("%Y-%m-%d")


# ---------------------------------------------------------------------------
# audit
# ---------------------------------------------------------------------------


def load_symbol_calendar(real_returns_path: Path) -> dict[str, list[pd.Timestamp]]:
    """Return per-symbol valid trading sessions from real_returns."""
    path = Path(real_returns_path)
    if not path.is_file():
        raise FileNotFoundError(f"Missing market truth table: {path}")
    frame = pd.read_parquet(path, engine="pyarrow")
    required = ["trade_date", "symbol", "dominant_contract", "close_raw"]
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"{path}: missing required columns {missing}")
    frame = frame[required].copy()
    dates = pd.to_datetime(frame["trade_date"], errors="coerce")
    if isinstance(dates.dtype, pd.DatetimeTZDtype):
        dates = dates.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    if dates.isna().any():
        raise ValueError(f"{path}: invalid trade_date values")
    frame["trade_date"] = dates.astype("datetime64[ns]").dt.normalize()
    frame["symbol"] = frame["symbol"].astype("string").str.strip()
    if frame["symbol"].isna().any() or frame["symbol"].eq("").any():
        raise ValueError(f"{path}: empty symbol values")
    frame["dominant_contract"] = frame["dominant_contract"].astype("string").fillna("").str.strip()
    frame["close_raw"] = pd.to_numeric(frame["close_raw"], errors="coerce").astype("float64")
    valid = (
        frame["close_raw"].map(lambda value: math.isfinite(value) and value > 0)
        & frame["dominant_contract"].ne("")
    )
    frame = frame.loc[valid]
    calendar: dict[str, list[pd.Timestamp]] = {}
    for symbol, group in frame.groupby("symbol", sort=False):
        calendar[str(symbol)] = sorted(pd.Timestamp(day).normalize() for day in group["trade_date"])
    for symbol in ALL_SYMBOLS:
        calendar.setdefault(symbol, [])
    return calendar


def load_basis_observations(basis_path: Path) -> dict[str, set[pd.Timestamp]]:
    """Return observed (symbol, date) pairs considered usable in a basis table."""
    path = Path(basis_path)
    if not path.is_file():
        raise FileNotFoundError(f"Missing basis table: {path}")
    if path.suffix.lower() == ".csv":
        frame = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    else:
        frame = pd.read_parquet(path, engine="pyarrow")
    missing = [column for column in ("trade_date", "symbol") if column not in frame.columns]
    if missing:
        raise ValueError(f"{path}: missing required columns {missing}")
    observed: dict[str, set[pd.Timestamp]] = {symbol: set() for symbol in ALL_SYMBOLS}
    if frame.empty:
        return observed
    dates = pd.to_datetime(frame["trade_date"], errors="coerce")
    if isinstance(dates.dtype, pd.DatetimeTZDtype):
        dates = dates.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    symbols = frame["symbol"].astype("string").str.strip()
    usable = dates.notna() & symbols.notna() & symbols.ne("")
    if "dom_basis_rate" in frame.columns:
        rates = pd.to_numeric(frame["dom_basis_rate"], errors="coerce")
        usable &= rates.map(lambda value: pd.notna(value) and math.isfinite(float(value)))
    if "spot_price" in frame.columns:
        prices = pd.to_numeric(frame["spot_price"], errors="coerce")
        usable &= prices.map(lambda value: pd.notna(value) and float(value) > 0)
    for day, symbol, keep in zip(dates, symbols, usable, strict=True):
        if not keep:
            continue
        symbol_text = str(symbol)
        if symbol_text in observed:
            observed[symbol_text].add(pd.Timestamp(day).normalize())
    return observed


def audit_continuity(
    *,
    start: str,
    end: str | None = None,
    out_dir: Path | None = None,
    basis_path: Path | None = None,
    real_returns_path: Path | None = None,
    project_root: Path = PROJECT_ROOT,
) -> dict[str, Any]:
    """Compute per-symbol spot8 continuity and write summary/gaps reports."""
    project_root = Path(project_root).resolve()
    start_date = _parse_iso_date(start, "--start")
    calendar = load_symbol_calendar(
        Path(real_returns_path)
        if real_returns_path is not None
        else project_root / DEFAULT_REAL_RETURNS_REL
    )
    all_days = sorted({day for days in calendar.values() for day in days})
    if end is not None:
        end_date = _parse_iso_date(end, "--end")
    elif all_days:
        end_date = all_days[-1].date()
    else:
        end_date = start_date
    if end_date < start_date:
        raise ValueError(f"--end {end_date.isoformat()} precedes --start {start_date.isoformat()}")
    start_ts = pd.Timestamp(start_date)
    end_ts = pd.Timestamp(end_date)
    observed = load_basis_observations(
        Path(basis_path) if basis_path is not None else project_root / DEFAULT_BASIS_REL
    )

    summary_rows: list[dict[str, Any]] = []
    gap_rows: list[dict[str, Any]] = []
    for symbol in ALL_SYMBOLS:
        expected = [day for day in calendar[symbol] if start_ts <= day <= end_ts]
        expected_count = len(expected)
        flags = [day in observed[symbol] for day in expected]
        seen_days = [day for day, flag in zip(expected, flags, strict=True) if flag]
        observed_count = len(seen_days)
        missing_count = expected_count - observed_count
        coverage_pct = round(observed_count / expected_count * 100.0, 4) if expected_count else 0.0
        longest_missing = 0
        longest_covered = 0
        current_missing = 0
        current_covered = 0
        gap_start_index: int | None = None
        for index, flag in enumerate(flags):
            if flag:
                current_covered += 1
                if current_covered > longest_covered:
                    longest_covered = current_covered
                if current_missing and gap_start_index is not None:
                    gap_rows.append(
                        {
                            "symbol": symbol,
                            "start_date": expected[gap_start_index].strftime("%Y-%m-%d"),
                            "end_date": expected[index - 1].strftime("%Y-%m-%d"),
                            "missing_sessions": current_missing,
                            "expected_sessions": expected_count,
                            "coverage_pct": coverage_pct,
                        }
                    )
                    current_missing = 0
                    gap_start_index = None
            else:
                if current_missing == 0:
                    gap_start_index = index
                current_missing += 1
                current_covered = 0
                if current_missing > longest_missing:
                    longest_missing = current_missing
        if current_missing and gap_start_index is not None:
            gap_rows.append(
                {
                    "symbol": symbol,
                    "start_date": expected[gap_start_index].strftime("%Y-%m-%d"),
                    "end_date": expected[-1].strftime("%Y-%m-%d"),
                    "missing_sessions": current_missing,
                    "expected_sessions": expected_count,
                    "coverage_pct": coverage_pct,
                }
            )
        trailing_missing = 0
        for flag in reversed(flags):
            if flag:
                break
            trailing_missing += 1
        summary_rows.append(
            {
                "symbol": symbol,
                "expected": expected_count,
                "observed": observed_count,
                "missing": missing_count,
                "coverage_pct": coverage_pct,
                "first_seen": seen_days[0].strftime("%Y-%m-%d") if seen_days else "",
                "last_seen": seen_days[-1].strftime("%Y-%m-%d") if seen_days else "",
                "longest_missing_run": longest_missing,
                "longest_covered": longest_covered,
                "trailing_missing": trailing_missing,
            }
        )

    gap_rows.sort(key=lambda row: (-int(row["missing_sessions"]), row["symbol"], row["start_date"]))
    out_dir_path = _resolve(
        out_dir if out_dir is not None else DEFAULT_OUT_DIR_REL, project_root
    )
    summary_frame = pd.DataFrame.from_records(summary_rows, columns=list(SUMMARY_COLUMNS))
    gap_frame = pd.DataFrame.from_records(gap_rows, columns=list(GAP_COLUMNS))
    summary_path = out_dir_path / "summary.csv"
    gaps_path = out_dir_path / "gaps.csv"
    audit_path = out_dir_path / "audit.json"
    _write_text_atomic(summary_frame.to_csv(index=False, lineterminator="\n"), summary_path)
    _write_text_atomic(gap_frame.to_csv(index=False, lineterminator="\n"), gaps_path)
    payload = {
        "generated_at_utc": _utc_now(),
        "start": start_date.isoformat(),
        "end": end_date.isoformat(),
        "basis": _rel(Path(basis_path) if basis_path is not None else project_root / DEFAULT_BASIS_REL, project_root),
        "symbols": sorted(ALL_SYMBOLS),
        "summary": summary_rows,
        "gap_rows": len(gap_rows),
        "files": {
            "summary": _rel(summary_path, project_root),
            "gaps": _rel(gaps_path, project_root),
        },
    }
    _write_text_atomic(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        audit_path,
    )
    return {
        "rows": len(summary_rows),
        "gap_rows": len(gap_rows),
        "out_dir": str(out_dir_path),
        "files": [str(summary_path), str(gaps_path), str(audit_path)],
        "summary": summary_rows,
        "gaps": gap_rows,
    }


# ---------------------------------------------------------------------------
# combine
# ---------------------------------------------------------------------------


def _validate_folder_name(folder: str) -> None:
    if (
        folder in {"", ".", ".."}
        or "/" in folder
        or "\\" in folder
        or Path(folder).is_absolute()
        or Path(folder).name != folder
    ):
        raise ValueError(f"invalid source folder name {folder!r}")
    if folder.lower() in _FORBIDDEN_FOLDERS or folder.lower().endswith(".csv"):
        raise ValueError(f"source folder {folder!r} is not an allowed raw quote folder")


def parse_add_sources(raw_values: str | Sequence[str]) -> dict[str, str]:
    """Parse ``FOLDER:SYMBOL`` tokens into a unique ``symbol -> folder`` map."""
    if isinstance(raw_values, str):
        raw_values = [raw_values]
    mapping: dict[str, str] = {}
    for raw in raw_values:
        for token in str(raw).split(","):
            text = token.strip()
            if not text:
                raise ValueError("empty --add entry")
            if text.count(":") != 1:
                raise ValueError(f"--add entry must be FOLDER:SYMBOL, got {text!r}")
            folder_raw, symbol_raw = text.split(":", 1)
            folder = folder_raw.strip()
            symbol = symbol_raw.strip()
            _validate_folder_name(folder)
            if symbol not in COMBINE_SYMBOLS:
                if symbol in ALL_SYMBOLS:
                    raise ValueError(
                        f"symbol {symbol!r} is not allowed in combined output; "
                        f"allowed: {list(COMBINE_SYMBOLS)}"
                    )
                raise ValueError(
                    f"symbol {symbol!r} is not approved-eligible; allowed: {list(COMBINE_SYMBOLS)}"
                )
            if symbol in mapping:
                raise ValueError(f"duplicate approval for symbol {symbol!r}")
            mapping[symbol] = folder
    if not mapping:
        raise ValueError("at least one FOLDER:SYMBOL --add approval is required")
    return mapping


def _read_quote_rows(path: Path) -> list[tuple[int, dict[str, str], bool]]:
    """Read quote rows without crashing on malformed data rows."""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Missing quote file: {path}")
    rows: list[tuple[int, dict[str, str], bool]] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"{path}: empty CSV with no header")
        fieldnames = [_strip(name) for name in reader.fieldnames]
        reader.fieldnames = fieldnames
        missing = [column for column in QUOTE_COLUMNS if column not in fieldnames]
        if missing:
            raise ValueError(f"{path}: missing required columns {missing}")
        for row_number, record in enumerate(reader, start=2):
            malformed = (
                None in record
                or any(column not in record or record[column] is None for column in QUOTE_COLUMNS)
            )
            rows.append((row_number, {key: _strip(value) for key, value in record.items() if key}, malformed))
    return rows


def _validate_evidence(
    raw_evidence: Any,
    *,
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
    if any(part.lower() == "references" for part in parts) or PurePosixPath(text).name.lower() == "references.csv":
        return None, "references_not_allowed", "references files are not accepted as evidence"
    candidate = (project_root / Path(*parts)).resolve()
    root = spot8_root.resolve()
    try:
        relative = candidate.relative_to(root)
    except ValueError:
        return None, "invalid_evidence_path", f"evidence is outside {SPOT8_REL.as_posix()}"
    if not relative.parts:
        return None, "invalid_evidence_path", "evidence must point to a cached file"
    if not candidate.is_file():
        return None, "missing_evidence", "evidence file does not exist"
    try:
        project_relative = candidate.relative_to(project_root.resolve())
    except ValueError:
        return None, "invalid_evidence_path", "evidence is outside the project"
    return project_relative.as_posix(), None, ""


def _validate_quote_row(
    record: Mapping[str, Any],
    *,
    row_number: int,
    source_kind: str,
    folder: str,
    source_path: str,
    malformed: bool,
    approvals: Mapping[str, str],
    project_root: Path,
    spot8_root: Path,
) -> tuple[dict[str, str] | None, dict[str, Any] | None, str]:
    base = {column: _strip(record.get(column, "")) for column in QUOTE_COLUMNS}
    reject_base = {
        "source_kind": source_kind,
        "folder": folder,
        "source_path": source_path,
        "row_number": int(row_number),
        "symbol": base["symbol"],
        "trade_date": base["trade_date"],
        "spot_price": base["spot_price"],
        "url": base["url"],
        "evidence": base["evidence"],
    }

    def reject(reason: str, detail: str = "") -> tuple[None, dict[str, Any], str]:
        return None, {**reject_base, "reason": reason, "detail": detail}, reason

    if malformed:
        return reject("malformed_row", "row cannot be parsed into the required quote schema")

    symbol = base["symbol"]
    if not symbol:
        return reject("missing_symbol", "symbol is required")
    if symbol not in ALL_SYMBOLS:
        return reject("unapproved_symbol", f"{symbol} is not an approved-eligible symbol")
    if symbol not in COMBINE_SYMBOLS:
        return reject("symbol_not_allowed", f"{symbol} is not allowed in combined output")
    if source_kind == "new":
        if symbol not in approvals:
            return reject("unapproved_symbol", f"{symbol} was not explicitly approved")
        if approvals[symbol] != folder:
            return reject(
                "symbol_not_approved_for_folder",
                f"{symbol} is approved under folder {approvals[symbol]!r}, not {folder!r}",
            )

    trade_date_text = base["trade_date"]
    if not _DATE_RE.fullmatch(trade_date_text):
        return reject("invalid_trade_date", f"expected YYYY-MM-DD, got {trade_date_text!r}")
    try:
        trade_date = dt.date.fromisoformat(trade_date_text)
    except ValueError:
        return reject("invalid_trade_date", f"invalid date {trade_date_text!r}")

    price_text = base["spot_price"]
    try:
        spot_price = float(price_text)
    except ValueError:
        return reject("invalid_spot_price", f"non-numeric spot_price {price_text!r}")
    if not math.isfinite(spot_price) or spot_price <= 0:
        return reject("invalid_spot_price", f"spot_price must be finite and > 0, got {price_text!r}")

    expected_unit = SYMBOL_UNITS[symbol]
    if base["unit"] != expected_unit:
        return reject("wrong_unit", f"expected {expected_unit!r}, got {base['unit']!r}")

    published_text = base["published_at"]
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
    if published_at.time() > _PUBLISH_CUTOFF:
        return reject("publish_after_1800", f"published_at {published_text} exceeds 18:00:00 China cutoff")

    for column, reason in (
        ("source", "missing_source"),
        ("url", "missing_url"),
        ("grade", "missing_grade"),
        ("location", "missing_location"),
        ("tax", "missing_tax"),
    ):
        if _is_null_text(base[column]):
            return reject(reason, f"{column} is required")

    evidence_rel, evidence_reason, evidence_detail = _validate_evidence(
        base["evidence"], project_root=project_root, spot8_root=spot8_root
    )
    if evidence_reason is not None:
        return reject(evidence_reason, evidence_detail)
    assert evidence_rel is not None
    base["evidence"] = evidence_rel
    return base, None, ""


def _price_equal(left: str, right: str) -> bool:
    try:
        return math.isclose(float(left), float(right), rel_tol=1e-12, abs_tol=1e-9)
    except ValueError:
        return left == right


def _compare_rows(kept: Mapping[str, str], dropped: Mapping[str, str]) -> list[str]:
    differing: list[str] = []
    for field in _SUBSTANTIVE_FIELDS:
        if field == "spot_price":
            if not _price_equal(kept[field], dropped[field]):
                differing.append(field)
        elif kept[field] != dropped[field]:
            differing.append(field)
    return differing


def _new_provenance(
    *,
    source_kind: str,
    folder: str,
    path: str,
    symbols: Sequence[str],
) -> dict[str, Any]:
    return {
        "source_kind": source_kind,
        "folder": folder,
        "path": path,
        "symbols": set(symbols),
        "rows_read": 0,
        "rows_valid": 0,
        "rows_rejected": 0,
        "rows_kept": 0,
        "rows_duplicate": 0,
        "rows_conflict": 0,
        "min_trade_date": "",
        "max_trade_date": "",
    }


def _record_date(entry: dict[str, Any], trade_date: str) -> None:
    if not entry["min_trade_date"] or trade_date < entry["min_trade_date"]:
        entry["min_trade_date"] = trade_date
    if not entry["max_trade_date"] or trade_date > entry["max_trade_date"]:
        entry["max_trade_date"] = trade_date


def combine_quotes(
    *,
    add: str | Sequence[str],
    project_root: Path = PROJECT_ROOT,
    accepted_path: Path | None = None,
    out_dir: Path | None = None,
) -> dict[str, Any]:
    """Merge approved historical and additional quotes into combined/quotes.csv."""
    project_root = Path(project_root).resolve()
    approvals = parse_add_sources(add)
    spot8_root = (project_root / SPOT8_REL).resolve()
    accepted = (
        Path(accepted_path).resolve()
        if accepted_path is not None
        else (project_root / DEFAULT_ACCEPTED_REL).resolve()
    )
    combined_dir = (
        Path(out_dir).resolve()
        if out_dir is not None
        else (project_root / DEFAULT_COMBINED_DIR_REL).resolve()
    )

    approved_by_folder: dict[str, set[str]] = {}
    for symbol, folder in approvals.items():
        approved_by_folder.setdefault(folder, set()).add(symbol)

    provenance: dict[tuple[str, str], dict[str, Any]] = {}
    chosen: dict[tuple[str, str], dict[str, str]] = {}
    chosen_meta: dict[tuple[str, str], dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    rejections: list[dict[str, Any]] = []

    def provenance_entry(
        source_kind: str, folder: str, path: str, symbols: Sequence[str]
    ) -> dict[str, Any]:
        key = (source_kind, folder)
        if key not in provenance:
            provenance[key] = _new_provenance(
                source_kind=source_kind, folder=folder, path=path, symbols=symbols
            )
        return provenance[key]

    def process_rows(
        rows: list[tuple[int, dict[str, str], bool]],
        *,
        source_kind: str,
        folder: str,
        source_path: str,
        row_label_folder: bool,
    ) -> None:
        for row_number, record, malformed in rows:
            effective_folder = folder
            if row_label_folder:
                labelled = _strip(record.get("folder", ""))
                if labelled and labelled not in {".", ".."} and "/" not in labelled and "\\" not in labelled:
                    effective_folder = labelled
            entry = (
                provenance_entry(source_kind, effective_folder, source_path, [])
                if row_label_folder
                else provenance_entry(
                    source_kind,
                    effective_folder,
                    source_path,
                    sorted(approved_by_folder.get(folder, set())),
                )
            )
            entry["rows_read"] += 1
            quote_row, rejection, reason = _validate_quote_row(
                record,
                row_number=row_number,
                source_kind=source_kind,
                folder=folder,
                source_path=source_path,
                malformed=malformed,
                approvals=approvals,
                project_root=project_root,
                spot8_root=spot8_root,
            )
            if rejection is not None:
                entry["rows_rejected"] += 1
                rejections.append(rejection)
                continue
            assert quote_row is not None
            entry["rows_valid"] += 1
            entry["symbols"].add(quote_row["symbol"])
            _record_date(entry, quote_row["trade_date"])
            key = (quote_row["symbol"], quote_row["trade_date"])
            if key not in chosen:
                chosen[key] = quote_row
                chosen_meta[key] = {
                    "source_kind": source_kind,
                    "folder": effective_folder,
                    "row_number": int(row_number),
                }
                entry["rows_kept"] += 1
                continue
            kept = chosen[key]
            kept_meta = chosen_meta[key]
            differing = _compare_rows(kept, quote_row)
            classification = "conflict" if differing else "exact_duplicate"
            entry["rows_duplicate"] += 1
            if differing:
                entry["rows_conflict"] += 1
            conflicts.append(
                {
                    "symbol": key[0],
                    "trade_date": key[1],
                    "classification": classification,
                    "differing_fields": ";".join(differing),
                    "kept_kind": kept_meta["source_kind"],
                    "kept_folder": kept_meta["folder"],
                    "kept_url": kept["url"],
                    "kept_spot_price": kept["spot_price"],
                    "kept_source": kept["source"],
                    "kept_published_at": kept["published_at"],
                    "kept_evidence": kept["evidence"],
                    "dropped_kind": source_kind,
                    "dropped_folder": effective_folder,
                    "dropped_row_number": int(row_number),
                    "dropped_url": quote_row["url"],
                    "dropped_spot_price": quote_row["spot_price"],
                    "dropped_source": quote_row["source"],
                    "dropped_published_at": quote_row["published_at"],
                    "dropped_evidence": quote_row["evidence"],
                }
            )

    # Historical approved rows FIRST; they win any symbol/day conflict.
    accepted_rows = _read_quote_rows(accepted)
    process_rows(
        accepted_rows,
        source_kind="accepted_history",
        folder="accepted_history",
        source_path=_rel(accepted, project_root),
        row_label_folder=True,
    )

    # Explicitly named additional sources only, in --add order.
    for folder, symbols in approved_by_folder.items():
        quotes_path = (spot8_root / folder / "quotes.csv").resolve()
        try:
            quotes_path.relative_to(spot8_root)
        except ValueError as exc:
            raise ValueError(f"quote path escapes spot8 root: {quotes_path}") from exc
        rows = _read_quote_rows(quotes_path)
        process_rows(
            rows,
            source_kind="new",
            folder=folder,
            source_path=_rel(quotes_path, project_root),
            row_label_folder=False,
        )

    quotes_path_out = combined_dir / "quotes.csv"
    conflicts_path = combined_dir / "conflicts.csv"
    provenance_path = combined_dir / "provenance.csv"
    rejected_path = combined_dir / "rejected.csv"
    audit_path = combined_dir / "audit.json"

    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(QUOTE_COLUMNS), lineterminator="\n")
    writer.writeheader()
    for row in chosen.values():
        writer.writerow({column: row[column] for column in QUOTE_COLUMNS})
    _write_text_atomic(buffer.getvalue(), quotes_path_out)

    def df(rows: list[dict[str, Any]], columns: Sequence[str]) -> pd.DataFrame:
        return pd.DataFrame.from_records(rows, columns=list(columns))

    provenance_rows = []
    for entry in provenance.values():
        provenance_rows.append(
            {
                **entry,
                "symbols": ";".join(sorted(entry["symbols"])),
            }
        )
    _write_text_atomic(
        df(provenance_rows, PROVENANCE_COLUMNS).to_csv(index=False, lineterminator="\n"),
        provenance_path,
    )
    _write_text_atomic(
        df(conflicts, CONFLICT_COLUMNS).to_csv(index=False, lineterminator="\n"), conflicts_path
    )
    _write_text_atomic(
        df(rejections, REJECTED_COLUMNS).to_csv(index=False, lineterminator="\n"), rejected_path
    )
    payload = {
        "generated_at_utc": _utc_now(),
        "approvals": {symbol: approvals[symbol] for symbol in sorted(approvals)},
        "historical_source": _rel(accepted, project_root),
        "quotes": len(chosen),
        "rows_read": sum(entry["rows_read"] for entry in provenance.values()),
        "rows_rejected": len(rejections),
        "rows_duplicate": len(conflicts),
        "rows_conflict": sum(1 for row in conflicts if row["classification"] == "conflict"),
        "symbols": sorted({key[0] for key in chosen}),
        "files": {
            "quotes": _rel(quotes_path_out, project_root),
            "conflicts": _rel(conflicts_path, project_root),
            "provenance": _rel(provenance_path, project_root),
            "rejected": _rel(rejected_path, project_root),
        },
    }
    _write_text_atomic(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        audit_path,
    )
    return {
        **payload,
        "quotes_path": str(quotes_path_out),
        "conflicts_path": str(conflicts_path),
        "provenance_path": str(provenance_path),
        "rejected_path": str(rejected_path),
        "audit_path": str(audit_path),
        "conflict_rows": conflicts,
        "rejected_rows": rejections,
        "provenance_rows": provenance_rows,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Offline spot8 continuity diagnostics and incremental quote integration."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    audit_parser = subparsers.add_parser("audit", help="Audit per-symbol spot8 continuity.")
    audit_parser.add_argument("--start", required=True, help="Window start date YYYY-MM-DD.")
    audit_parser.add_argument("--end", default=None, help="Window end date YYYY-MM-DD (optional).")
    audit_parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help=f"Output directory (default: {DEFAULT_OUT_DIR_REL.as_posix()}).",
    )
    audit_parser.add_argument(
        "--basis",
        type=Path,
        default=None,
        help=f"Basis parquet/csv path (default: {DEFAULT_BASIS_REL.as_posix()}).",
    )
    audit_parser.add_argument(
        "--real-returns",
        type=Path,
        default=None,
        help=f"real_returns parquet path (default: {DEFAULT_REAL_RETURNS_REL.as_posix()}).",
    )
    audit_parser.add_argument(
        "--project-root", type=Path, default=PROJECT_ROOT, help="Project root directory."
    )

    combine_parser = subparsers.add_parser(
        "combine", help="Combine historical accepted rows with approved folder quotes."
    )
    combine_parser.add_argument(
        "--add",
        action="append",
        required=True,
        help="Comma-separated FOLDER:SYMBOL approvals, e.g. agri:AP,daily:CJ (repeatable).",
    )
    combine_parser.add_argument(
        "--accepted",
        type=Path,
        default=None,
        help=f"Historical trace path (default: {DEFAULT_ACCEPTED_REL.as_posix()}).",
    )
    combine_parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help=f"Output directory (default: {DEFAULT_COMBINED_DIR_REL.as_posix()}).",
    )
    combine_parser.add_argument(
        "--project-root", type=Path, default=PROJECT_ROOT, help="Project root directory."
    )

    args = parser.parse_args(argv)
    project_root = args.project_root.resolve()
    try:
        if args.command == "audit":
            summary = audit_continuity(
                start=args.start,
                end=args.end,
                out_dir=args.out_dir,
                basis_path=args.basis,
                real_returns_path=args.real_returns,
                project_root=project_root,
            )
            print(
                json.dumps(
                    {
                        "rows": summary["rows"],
                        "gap_rows": summary["gap_rows"],
                        "out_dir": summary["out_dir"],
                        "files": summary["files"],
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0
        summary = combine_quotes(
            add=args.add,
            project_root=project_root,
            accepted_path=args.accepted,
            out_dir=args.out_dir,
        )
        print(
            json.dumps(
                {
                    "quotes": summary["quotes"],
                    "rows_read": summary["rows_read"],
                    "rows_rejected": summary["rows_rejected"],
                    "rows_duplicate": summary["rows_duplicate"],
                    "rows_conflict": summary["rows_conflict"],
                    "symbols": summary["symbols"],
                    "quotes_path": summary["quotes_path"],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except Exception as exc:  # noqa: BLE001 - report configuration/validation failures concisely
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
