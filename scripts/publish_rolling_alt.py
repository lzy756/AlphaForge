"""Validate and publish Phase 3 alternative-data candidates into the rolling lake.

The canonical rolling tables are never replaced wholesale: existing
observations are preserved, overlapping observations must agree, and every
published Parquet file is replaced atomically.  Missing candidates are skipped
explicitly.  A coverage audit is written only after an actual publication.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import (  # noqa: E402
    PROCESSED_DATA_DIR,
    RAW_DATA_DIR,
    REPORTS_DIR,
    load_universe,
)
from alphaforge.data.schemas import (  # noqa: E402
    SPOT_BASIS_SCHEMA,
    WAREHOUSE_RECEIPTS_SCHEMA,
    enforce_schema,
    write_parquet_atomic,
)

DEFAULT_ROOT = PROCESSED_DATA_DIR / "rolling"
DEFAULT_RAW_ROOT = RAW_DATA_DIR / "rolling"
DEFAULT_REPORTS_DIR = REPORTS_DIR
KEY = ["trade_date", "symbol"]
EIGHTEEN_HOURS = pd.Timedelta(hours=18)
TARGET_START = pd.Timestamp("2015-01-05")
VALID_RETURN_STATUSES = frozenset({"ok", "roll_ok"})
COVERAGE_JSON_NAME = "rolling_alt_coverage.json"
GAP_CSV_NAME = "rolling_alt_coverage_gaps.csv"
BASIS_TABLES = ("spot_basis", "project_basis")
RECEIPT_SOURCES = (
    ("dce_official", "dce_official"),
    ("receipts_extra", "receipts_extra"),
)
_EXCHANGES = frozenset({"SHFE", "DCE", "CZCE", "INE", "GFEX"})
_BASIS_NUMERIC_FIELDS = (
    "spot_price",
    "near_price",
    "dom_price",
    "near_basis",
    "dom_basis",
    "near_basis_rate",
    "dom_basis_rate",
)
_COVERAGE_VALUE_COLUMNS = {
    "spot_basis": ("dom_basis_rate", False),
    "project_basis": ("dom_basis_rate", False),
    "warehouse_receipts": ("warehouse_receipt", True),
}
SPOT8_SOURCE_PREFIX = "spot8_"
THS_SPOTMAP_SOURCE_PREFIX = "ths_spotmap_"
_SUPERSEDE_ELIGIBLE_SYMBOLS = frozenset({"AP", "CJ", "PK", "ao", "b", "nr", "lu", "sc"})


def _to_naive_series(values: pd.Series, label: str) -> pd.Series:
    try:
        parsed = pd.to_datetime(values, errors="coerce")
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{label}: invalid timestamps") from exc
    if isinstance(parsed.dtype, pd.DatetimeTZDtype):
        parsed = parsed.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    if parsed.isna().any():
        raise ValueError(f"{label}: missing or invalid timestamp")
    return parsed.astype("datetime64[ns]")


def _to_midnight(values: pd.Series, label: str) -> pd.Series:
    return _to_naive_series(values, label).dt.normalize()


def _is_missing(value: Any) -> bool:
    if value is None or value is pd.NA:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _read_candidate(path: Path, schema: Mapping[str, str], label: str) -> pd.DataFrame:
    raw = pd.read_parquet(path, engine="pyarrow")
    missing = [column for column in schema if column not in raw.columns]
    if missing:
        raise ValueError(f"{label}: missing required schema columns {missing}")
    frame = enforce_schema(raw, schema)
    frame["trade_date"] = _to_midnight(frame["trade_date"], f"{label}.trade_date")
    frame["symbol"] = frame["symbol"].astype("string")
    if frame["symbol"].isna().any() or frame["symbol"].astype("string").str.strip().eq("").any():
        raise ValueError(f"{label}: missing symbol")
    if frame.duplicated(KEY).any():
        first = frame.loc[frame.duplicated(KEY, keep=False), KEY].iloc[0]
        raise ValueError(f"{label}: duplicate keys, e.g. {first.trade_date.date()} {first.symbol}")
    return frame


def _read_existing(path: Path, schema: Mapping[str, str], label: str) -> pd.DataFrame | None:
    if not path.is_file():
        return None
    return _read_candidate(path, schema, label)


def _load_market_truth(root: Path) -> pd.DataFrame:
    path = root / "real_returns.parquet"
    if not path.is_file():
        raise FileNotFoundError(f"Missing market truth table: {path}")
    frame = pd.read_parquet(path, engine="pyarrow")
    required = [
        "trade_date",
        "symbol",
        "dominant_contract",
        "close_raw",
        "return_status",
    ]
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"{path}: missing required columns {missing}")
    frame = frame[required].copy()
    frame["trade_date"] = _to_midnight(frame["trade_date"], "real_returns.trade_date")
    frame["symbol"] = frame["symbol"].astype("string")
    if frame[KEY].isna().any().any() or frame.duplicated(KEY).any():
        raise ValueError("real_returns: invalid or duplicate trade_date/symbol keys")
    frame["close_raw"] = pd.to_numeric(frame["close_raw"], errors="coerce").astype("float64")
    frame["dominant_contract"] = frame["dominant_contract"].astype("string")
    frame["return_status"] = frame["return_status"].astype("string")
    return frame


def _normalize_contract(value: Any, symbol: str, exchange: str) -> str | None:
    if _is_missing(value):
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
                f"{year % 10}{month:02d}" if exchange == "CZCE" else f"{year % 100:02d}{month:02d}"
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


def _normalize_contract_series(
    frame: pd.DataFrame, column: str, specs: Mapping[str, Any]
) -> pd.Series:
    values: list[str | None] = []
    for symbol, value in zip(frame["symbol"].astype(str), frame[column]):
        if symbol not in specs:
            raise ValueError(f"Unknown symbol {symbol!r} in {column}")
        values.append(_normalize_contract(value, symbol, specs[symbol].exchange))
    return pd.Series(values, index=frame.index, dtype="object")


def _validate_common(
    frame: pd.DataFrame,
    label: str,
    truth: pd.DataFrame,
    specs: Mapping[str, Any],
    research_symbols: set[str],
) -> None:
    if frame[KEY].isna().any().any():
        raise ValueError(f"{label}: null trade_date/symbol")
    for column in ("raw_symbol", "source"):
        if column not in frame.columns:
            raise ValueError(f"{label}: missing {column}")
        text = frame[column].astype("string").str.strip()
        if text.isna().any() or text.eq("").any():
            raise ValueError(f"{label}: empty {column}")

    available = _to_naive_series(frame["available_at"], f"{label}.available_at")
    if (available < frame["trade_date"]).any():
        raise ValueError(f"{label}: available_at precedes trade_date")
    lock = frame["trade_date"] + EIGHTEEN_HOURS
    if (available < lock).any():
        raise ValueError(f"{label}: available_at precedes trade_date + 18:00:00 availability lock")
    if (available > lock).any():
        raise ValueError(f"{label}: available_at exceeds trade_date + 18:00:00")

    unknown = sorted(set(frame["symbol"].astype(str)) - research_symbols)
    if unknown:
        raise ValueError(f"{label}: non-research or unknown symbols {unknown[:5]}")
    listing = frame["symbol"].map(
        {
            symbol: (
                pd.Timestamp(spec.listing_date) if getattr(spec, "listing_date", None) else pd.NaT
            )
            for symbol, spec in specs.items()
        }
    )
    listing = pd.to_datetime(listing, errors="coerce")
    if (listing.notna() & (frame["trade_date"] < listing)).any():
        first = frame.loc[listing.notna() & (frame["trade_date"] < listing)].iloc[0]
        raise ValueError(
            f"{label}: observation precedes listing for {first.symbol} on {first.trade_date.date()}"
        )

    calendar = pd.DatetimeIndex(truth["trade_date"].unique()).sort_values()
    start = max(calendar[0], TARGET_START)
    end = calendar[-1]
    if frame["trade_date"].lt(start).any() or frame["trade_date"].gt(end).any():
        raise ValueError(f"{label}: observation outside target range {start.date()}..{end.date()}")
    if not frame["trade_date"].isin(calendar).all():
        first = frame.loc[~frame["trade_date"].isin(calendar)].iloc[0]
        raise ValueError(f"{label}: trade_date {first.trade_date.date()} is not a market session")


def _validate_basis_legs(
    frame: pd.DataFrame,
    label: str,
    specs: Mapping[str, Any],
) -> tuple[pd.Series, pd.Series]:
    normalized: dict[str, pd.Series] = {}
    for leg in ("near", "dom"):
        contract_col = f"{leg}_contract"
        price_col = f"{leg}_price"
        basis_col = f"{leg}_basis"
        rate_col = f"{leg}_basis_rate"
        raw_contract = frame[contract_col]
        missing_contract = raw_contract.isna() | raw_contract.astype("string").str.strip().eq(
            ""
        ).fillna(True)
        try:
            contract_norm = _normalize_contract_series(frame, contract_col, specs)
        except ValueError as exc:
            raise ValueError(f"{label}: {exc}") from exc
        present = ~missing_contract
        if present.any():
            missing_fields = frame.loc[present, [price_col, basis_col, rate_col]].isna().any(axis=1)
            if missing_fields.any():
                bad = frame.loc[present].loc[missing_fields].iloc[0]
                raise ValueError(
                    f"{label}: partial {leg} leg for {bad.trade_date.date()} {bad.symbol}"
                )
        if (~present).any():
            extra = frame.loc[~present, [price_col, basis_col, rate_col]].notna().any(axis=1)
            if extra.any():
                bad = frame.loc[~present].loc[extra].iloc[0]
                raise ValueError(
                    f"{label}: {leg} prices/ratios without contract for "
                    f"{bad.trade_date.date()} {bad.symbol}"
                )
        if present.any():
            sub = frame.loc[present]
            price = pd.to_numeric(sub[price_col], errors="coerce").to_numpy(dtype="float64")
            basis = pd.to_numeric(sub[basis_col], errors="coerce").to_numpy(dtype="float64")
            rate = pd.to_numeric(sub[rate_col], errors="coerce").to_numpy(dtype="float64")
            spot = pd.to_numeric(sub["spot_price"], errors="coerce").to_numpy(dtype="float64")
            if (
                not np.isfinite(price).all()
                or not np.isfinite(basis).all()
                or not np.isfinite(rate).all()
                or (price <= 0).any()
            ):
                bad = (
                    sub.iloc[int(np.flatnonzero(~np.isfinite(price))[0])]
                    if not np.isfinite(price).all()
                    else sub.iloc[0]
                )
                raise ValueError(
                    f"{label}: non-finite or non-positive {leg} values for "
                    f"{bad.trade_date.date()} {bad.symbol}"
                )
            expected_basis = price - spot
            expected_rate = price / spot - 1.0
            if not np.allclose(basis, expected_basis, rtol=1e-7, atol=1e-6):
                bad_pos = int(
                    np.flatnonzero(~np.isclose(basis, expected_basis, rtol=1e-7, atol=1e-6))[0]
                )
                bad = sub.iloc[bad_pos]
                raise ValueError(
                    f"{label}: inconsistent signed {leg} basis for "
                    f"{bad.trade_date.date()} {bad.symbol}"
                )
            if not np.allclose(rate, expected_rate, rtol=1e-7, atol=1e-9):
                bad_pos = int(
                    np.flatnonzero(~np.isclose(rate, expected_rate, rtol=1e-7, atol=1e-9))[0]
                )
                bad = sub.iloc[bad_pos]
                raise ValueError(
                    f"{label}: inconsistent signed {leg} basis rate for "
                    f"{bad.trade_date.date()} {bad.symbol}"
                )
        normalized[leg] = contract_norm
    return normalized["near"], normalized["dom"]


def _validate_basis_frame(
    frame: pd.DataFrame,
    table: str,
    label: str,
    truth: pd.DataFrame,
    specs: Mapping[str, Any],
    research_symbols: set[str],
) -> None:
    _validate_common(frame, label, truth, specs, research_symbols)
    spot = pd.to_numeric(frame["spot_price"], errors="coerce").to_numpy(dtype="float64")
    if not np.isfinite(spot).all() or (spot <= 0).any():
        bad_pos = int(np.flatnonzero(~np.isfinite(spot) | (spot <= 0))[0])
        bad = frame.iloc[bad_pos]
        raise ValueError(f"{label}: invalid spot_price for {bad.trade_date.date()} {bad.symbol}")
    near_norm, dom_norm = _validate_basis_legs(frame, label, specs)
    if table != "project_basis":
        return
    missing_dom = dom_norm.isna()
    if missing_dom.any():
        bad = frame.loc[missing_dom].iloc[0]
        raise ValueError(
            f"{label}: project basis requires a dominant contract for "
            f"{bad.trade_date.date()} {bad.symbol}"
        )

    market = frame[KEY].merge(
        truth[KEY + ["dominant_contract", "close_raw", "return_status"]],
        on=KEY,
        how="left",
        validate="many_to_one",
        sort=False,
        indicator=True,
    )
    if len(market) != len(frame):
        raise ValueError(f"{label}: internal market alignment failure")
    if market["_merge"].eq("left_only").any():
        bad_pos = int(np.flatnonzero(market["_merge"].eq("left_only").to_numpy())[0])
        bad = frame.iloc[bad_pos]
        raise ValueError(
            f"{label}: no real_returns availability for {bad.trade_date.date()} {bad.symbol}"
        )
    close_raw = pd.to_numeric(market["close_raw"], errors="coerce").to_numpy(dtype="float64")
    invalid = ~np.isfinite(close_raw) | (close_raw <= 0)
    if invalid.any():
        bad = frame.iloc[int(np.flatnonzero(invalid)[0])]
        raise ValueError(
            f"{label}: no valid real_returns.close_raw for {bad.trade_date.date()} {bad.symbol}"
        )
    price = pd.to_numeric(frame["dom_price"], errors="coerce").to_numpy(dtype="float64")
    if not np.allclose(price, close_raw, rtol=1e-8, atol=1e-6):
        bad_pos = int(np.flatnonzero(~np.isclose(price, close_raw, rtol=1e-8, atol=1e-6))[0])
        bad = frame.iloc[bad_pos]
        raise ValueError(
            f"{label}: dom_price differs from real_returns.close_raw for "
            f"{bad.trade_date.date()} {bad.symbol}"
        )
    try:
        ret_norm = _normalize_contract_series(market, "dominant_contract", specs)
    except ValueError as exc:
        raise ValueError(f"{label}: invalid real_returns dominant contract: {exc}") from exc
    mismatch = pd.Series(
        [left is None or right is None or left != right for left, right in zip(dom_norm, ret_norm)],
        index=frame.index,
    )
    if mismatch.any():
        bad = frame.loc[mismatch].iloc[0]
        raise ValueError(
            f"{label}: dom_contract does not match real_returns dominant_contract "
            f"for {bad.trade_date.date()} {bad.symbol}"
        )


def _validate_spot_price_consistency(
    spot: pd.DataFrame,
    project: pd.DataFrame,
) -> None:
    overlap = spot[KEY + ["spot_price"]].merge(
        project[KEY + ["spot_price"]],
        on=KEY,
        how="inner",
        suffixes=("_spot", "_project"),
        validate="one_to_one",
        sort=False,
    )
    if overlap.empty:
        return
    spot_values = pd.to_numeric(overlap["spot_price_spot"], errors="coerce").to_numpy(
        dtype="float64"
    )
    project_values = pd.to_numeric(overlap["spot_price_project"], errors="coerce").to_numpy(
        dtype="float64"
    )
    agrees = (
        np.isfinite(spot_values)
        & np.isfinite(project_values)
        & np.isclose(spot_values, project_values, rtol=1e-9, atol=1e-9)
    )
    if agrees.all():
        return
    bad = overlap.loc[~agrees].iloc[0]
    raise ValueError(
        f"project_basis: spot_price mismatch with ordinary spot_basis for "
        f"{bad.trade_date.date()} {bad.symbol}: "
        f"{bad['spot_price_spot']!r} != {bad['spot_price_project']!r}"
    )


def _validate_receipts_frame(
    frame: pd.DataFrame,
    label: str,
    truth: pd.DataFrame,
    specs: Mapping[str, Any],
    research_symbols: set[str],
) -> None:
    _validate_common(frame, label, truth, specs, research_symbols)
    receipt = pd.to_numeric(frame["warehouse_receipt"], errors="coerce").to_numpy(dtype="float64")
    if not np.isfinite(receipt).all() or (receipt < 0).any():
        bad_pos = int(np.flatnonzero(~np.isfinite(receipt) | (receipt < 0))[0])
        bad = frame.iloc[bad_pos]
        raise ValueError(
            f"{label}: invalid warehouse_receipt for {bad.trade_date.date()} {bad.symbol}"
        )


def _basis_conflict_mask(
    existing: pd.DataFrame,
    incoming: pd.DataFrame,
    specs: Mapping[str, Any],
) -> pd.Series:
    overlap = existing.merge(
        incoming,
        on=KEY,
        how="inner",
        suffixes=("_old", "_new"),
        validate="one_to_one",
        sort=False,
    )
    conflict = pd.Series(False, index=overlap.index)
    if overlap.empty:
        return conflict
    for column in _BASIS_NUMERIC_FIELDS:
        left = pd.to_numeric(overlap[f"{column}_old"], errors="coerce").to_numpy(dtype="float64")
        right = pd.to_numeric(overlap[f"{column}_new"], errors="coerce").to_numpy(dtype="float64")
        equal = (np.isnan(left) & np.isnan(right)) | np.isclose(
            left, right, rtol=1e-8, atol=1e-10, equal_nan=True
        )
        conflict |= ~equal
    for leg in ("near", "dom"):
        column = f"{leg}_contract"
        left_raw = overlap[f"{column}_old"]
        right_raw = overlap[f"{column}_new"]
        left = left_raw.astype("string").fillna("").str.strip()
        right = right_raw.astype("string").fillna("").str.strip()
        differ = left.ne(right)
        if differ.any():
            for pos in np.flatnonzero(differ.to_numpy()):
                row = overlap.iloc[int(pos)]
                symbol = str(row["symbol"])
                exchange = specs[symbol].exchange
                left_norm = _normalize_contract(row[f"{column}_old"], symbol, exchange)
                right_norm = _normalize_contract(row[f"{column}_new"], symbol, exchange)
                if left_norm != right_norm:
                    conflict.iloc[int(pos)] = True
    return conflict


def _merge_basis_table(
    existing: pd.DataFrame | None,
    incoming: pd.DataFrame,
    label: str,
    specs: Mapping[str, Any],
) -> pd.DataFrame:
    if existing is None or existing.empty:
        merged = incoming.sort_values(KEY, kind="mergesort").reset_index(drop=True)
        return enforce_schema(merged, SPOT_BASIS_SCHEMA)
    conflict = _basis_conflict_mask(existing, incoming, specs)
    if conflict.any():
        bad = (
            existing.merge(
                incoming,
                on=KEY,
                how="inner",
                suffixes=("_old", "_new"),
                validate="one_to_one",
                sort=False,
            )
            .loc[conflict]
            .iloc[0]
        )
        raise ValueError(
            f"{label}: conflicting overlapping observation for {bad.trade_date.date()} {bad.symbol}"
        )
    incoming_new = incoming.merge(
        existing[KEY], on=KEY, how="left", indicator=True, validate="one_to_one"
    )
    incoming_new = incoming_new.loc[incoming_new["_merge"].eq("left_only")].drop(columns="_merge")
    merged = pd.concat([existing, incoming_new], ignore_index=True)
    if (
        not existing[KEY]
        .merge(merged[KEY], on=KEY, how="left", indicator=True)
        .eval("_merge == 'both'")
        .all()
    ):
        raise ValueError(f"{label}: existing observations were lost during merge")
    merged = merged.sort_values(KEY, kind="mergesort").reset_index(drop=True)
    return enforce_schema(merged, SPOT_BASIS_SCHEMA)


def _merge_project_basis_inputs(
    primary: pd.DataFrame,
    extra: pd.DataFrame,
    specs: Mapping[str, Any],
) -> pd.DataFrame:
    """Keep every primary row and append only extra keys absent from it."""
    conflict = _basis_conflict_mask(primary, extra, specs)
    if conflict.any():
        bad = (
            primary.merge(
                extra,
                on=KEY,
                how="inner",
                suffixes=("_primary", "_extra"),
                validate="one_to_one",
                sort=False,
            )
            .loc[conflict]
            .iloc[0]
        )
        raise ValueError(
            f"project_basis: conflicting extra observation for {bad.trade_date.date()} {bad.symbol}"
        )
    extra_new = extra.merge(primary[KEY], on=KEY, how="left", indicator=True, validate="one_to_one")
    extra_new = extra_new.loc[extra_new["_merge"].eq("left_only")].drop(columns="_merge")
    merged = pd.concat([primary, extra_new], ignore_index=True)
    if (
        not primary[KEY]
        .merge(merged[KEY], on=KEY, how="left", indicator=True)
        .eval("_merge == 'both'")
        .all()
    ):
        raise ValueError("project_basis: primary observations were lost during extra merge")
    merged = merged.sort_values(KEY, kind="mergesort").reset_index(drop=True)
    return enforce_schema(merged, SPOT_BASIS_SCHEMA)


def _source_starts_with(frame: pd.DataFrame, prefix: str) -> pd.Series:
    sources = frame["source"].astype("string").str.strip().fillna("")
    return sources.str.startswith(prefix).fillna(False).astype(bool)


def _resolve_supersede_symbols(
    explicit: Sequence[str] | None,
    audit_path: Path,
) -> list[str]:
    if explicit is not None:
        raw: list[Any] = list(explicit)
    elif audit_path.is_file():
        try:
            audit = json.loads(audit_path.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"{audit_path}: invalid approved audit JSON: {exc}") from exc
        if not isinstance(audit, dict):
            raise ValueError(f"{audit_path}: expected a JSON object")
        value = audit.get("supersede_spot8_symbols")
        if value is None:
            return []
        if not isinstance(value, list):
            raise ValueError(f"{audit_path}: supersede_spot8_symbols must be a list")
        raw = value
    else:
        return []
    symbols: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"invalid supersede_spot8_symbols entry {item!r}")
        symbol = item.strip()
        if symbol not in symbols:
            symbols.append(symbol)
    return symbols


def _validate_supersede_symbols(
    symbols: Sequence[str],
    ths_spotmap: pd.DataFrame | None,
    *,
    spot_symbols: set[str],
    project_symbols: set[str],
    extra_symbols: set[str],
) -> None:
    if not symbols:
        return
    ineligible = [symbol for symbol in symbols if symbol not in _SUPERSEDE_ELIGIBLE_SYMBOLS]
    if ineligible:
        raise ValueError(
            "project_basis.ths_spotmap: supersede_spot8_symbols contains ineligible "
            f"symbols {ineligible}; allowed {sorted(_SUPERSEDE_ELIGIBLE_SYMBOLS)}"
        )
    if ths_spotmap is None or ths_spotmap.empty:
        raise ValueError(
            "project_basis.ths_spotmap: supersede_spot8_symbols requires a non-empty "
            "approved_project_basis candidate"
        )
    ths_symbols = set(ths_spotmap["symbol"].astype(str))
    missing = [symbol for symbol in symbols if symbol not in ths_symbols]
    if missing:
        raise ValueError(
            "project_basis.ths_spotmap: supersede_spot8_symbols missing from ths_spotmap "
            f"frame: {missing}"
        )
    for label, present in (
        ("spot_basis (existing or planned)", spot_symbols),
        ("basis_built/project_basis", project_symbols),
        ("extra_spot/project_basis", extra_symbols),
    ):
        conflicts = [symbol for symbol in symbols if symbol in present]
        if conflicts:
            raise ValueError(
                "project_basis.ths_spotmap: supersede_spot8_symbols already present in "
                f"{label}: {conflicts}"
            )


def _validate_ths_spotmap_provenance(
    ths_spotmap: pd.DataFrame,
    parquet_path: Path,
    audit_path: Path,
) -> None:
    bad_source = ~_source_starts_with(ths_spotmap, THS_SPOTMAP_SOURCE_PREFIX)
    if bad_source.any():
        bad = ths_spotmap.loc[bad_source].iloc[0]
        raise ValueError(
            "project_basis.ths_spotmap: source must start with "
            f"{THS_SPOTMAP_SOURCE_PREFIX!r}; found {bad.source!r} "
            f"for {bad.trade_date.date()} {bad.symbol}"
        )
    if not audit_path.is_file():
        return
    try:
        audit = json.loads(audit_path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"{audit_path}: invalid approved audit JSON: {exc}") from exc
    if not isinstance(audit, dict):
        raise ValueError(f"{audit_path}: expected a JSON object")
    if "verified_ok" in audit and audit["verified_ok"] is not True:
        raise ValueError(f"{audit_path}: verified_ok must be true")
    if "rows" in audit and int(audit["rows"]) != int(len(ths_spotmap)):
        raise ValueError(
            f"{audit_path}: audit rows ({audit['rows']}) does not match "
            f"{parquet_path.name} ({len(ths_spotmap)})"
        )
    expected_sha = audit.get("parquet_sha256")
    if expected_sha is not None:
        actual_sha = hashlib.sha256(parquet_path.read_bytes()).hexdigest()
        if str(expected_sha) != actual_sha:
            raise ValueError(
                f"{audit_path}: parquet_sha256 mismatch for {parquet_path.name}"
            )


def _drop_incoming_superseded_spot8_rows(
    frame: pd.DataFrame | None,
    supersede: set[str],
    ths_keys: set[tuple[pd.Timestamp, str]],
) -> tuple[pd.DataFrame | None, int]:
    if frame is None or frame.empty or not supersede:
        return frame, 0
    is_symbol = frame["symbol"].astype(str).isin(supersede)
    if not is_symbol.any():
        return frame, 0
    is_spot8 = _source_starts_with(frame, SPOT8_SOURCE_PREFIX)
    drop = is_symbol & is_spot8
    dropped = int(drop.sum())
    if not dropped:
        return frame, 0
    dropped_rows = frame.loc[drop]
    uncovered = sorted(
        (pd.Timestamp(row.trade_date), str(row.symbol))
        for row in dropped_rows[["trade_date", "symbol"]].itertuples(index=False)
        if (pd.Timestamp(row.trade_date), str(row.symbol)) not in ths_keys
    )
    if uncovered:
        sample = ", ".join(f"{day.strftime('%Y-%m-%d')} {sym}" for day, sym in uncovered[:5])
        raise ValueError(
            "project_basis.ths_spotmap: supersede would drop incoming spot8 dates "
            f"without replacement ({len(uncovered)} uncovered, e.g. {sample})"
        )
    remaining = frame.loc[~drop].reset_index(drop=True)
    if remaining.empty:
        return None, dropped
    return remaining, dropped


def _drop_existing_superseded_spot8_rows(
    existing: pd.DataFrame | None,
    supersede: set[str],
    ths_keys: set[tuple[pd.Timestamp, str]],
) -> tuple[pd.DataFrame | None, int]:
    if existing is None or existing.empty or not supersede:
        return existing, 0
    is_symbol = existing["symbol"].astype(str).isin(supersede)
    if not is_symbol.any():
        return existing, 0
    is_spot8 = _source_starts_with(existing, SPOT8_SOURCE_PREFIX)
    is_ths_spotmap = _source_starts_with(existing, THS_SPOTMAP_SOURCE_PREFIX)
    offending = existing.loc[is_symbol & ~is_spot8 & ~is_ths_spotmap]
    if not offending.empty:
        bad = offending.iloc[0]
        raise ValueError(
            "project_basis: refusing to supersede non-spot8 primary data for "
            f"{bad.trade_date.date()} {bad.symbol} from source {bad.source!r}"
        )
    drop = is_symbol & is_spot8
    dropped = int(drop.sum())
    if not dropped:
        return existing, 0
    dropped_rows = existing.loc[drop]
    uncovered = sorted(
        (pd.Timestamp(row.trade_date), str(row.symbol))
        for row in dropped_rows[["trade_date", "symbol"]].itertuples(index=False)
        if (pd.Timestamp(row.trade_date), str(row.symbol)) not in ths_keys
    )
    if uncovered:
        sample = ", ".join(f"{day.strftime('%Y-%m-%d')} {sym}" for day, sym in uncovered[:5])
        raise ValueError(
            "project_basis.ths_spotmap: supersede would drop existing spot8 dates "
            f"without replacement ({len(uncovered)} uncovered, e.g. {sample})"
        )
    remaining = existing.loc[~drop].reset_index(drop=True)
    if remaining.empty:
        return None, dropped
    return remaining, dropped


def _merge_receipts_tables(
    existing: pd.DataFrame | None,
    candidates: list[tuple[str, pd.DataFrame]],
) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    if existing is not None and not existing.empty:
        frames.append(existing)
    frames.extend(frame for _, frame in candidates if not frame.empty)
    if not frames:
        return enforce_schema(
            pd.DataFrame(columns=list(WAREHOUSE_RECEIPTS_SCHEMA)), WAREHOUSE_RECEIPTS_SCHEMA
        )
    combined = pd.concat(frames, ignore_index=True)
    duplicated = combined.loc[combined.duplicated(KEY, keep=False)].copy()
    if not duplicated.empty:
        stats = duplicated.groupby(KEY, sort=False)["warehouse_receipt"].agg(["min", "max"])
        bad = stats.loc[(stats["max"] - stats["min"]).abs().gt(1e-9)]
        if not bad.empty:
            index = bad.index[0]
            values = duplicated.loc[
                duplicated["trade_date"].eq(index[0]) & duplicated["symbol"].eq(index[1]),
                "warehouse_receipt",
            ].tolist()
            raise ValueError(
                f"warehouse_receipts: conflicting overlapping value for "
                f"{index[0].date()} {index[1]}: {sorted(set(values))}"
            )
    merged = combined.drop_duplicates(subset=KEY, keep="first").reset_index(drop=True)
    if existing is not None and not existing.empty:
        preserved = existing[KEY].merge(merged[KEY], on=KEY, how="left", indicator=True)
        if not preserved.eval("_merge == 'both'").all():
            raise ValueError("warehouse_receipts: existing observations were lost during merge")
    if not merged.empty:
        merged = merged.sort_values(["symbol", "trade_date"], kind="mergesort")
        merged["receipt_chg"] = merged.groupby("symbol")["warehouse_receipt"].diff()
        merged = merged.sort_values(KEY, kind="mergesort").reset_index(drop=True)
    return enforce_schema(merged, WAREHOUSE_RECEIPTS_SCHEMA)


def _write_text_atomic(text: str, path: Path) -> None:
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


def _missing_segments(
    expected_dates: list[pd.Timestamp], observed_dates: set[pd.Timestamp]
) -> list[dict[str, Any]]:
    segments: list[dict[str, Any]] = []
    current_start: pd.Timestamp | None = None
    current_end: pd.Timestamp | None = None
    current_count = 0
    previous_missing_pos: int | None = None
    for pos, date in enumerate(expected_dates):
        if date not in observed_dates:
            if (
                current_start is None
                or previous_missing_pos is None
                or pos != previous_missing_pos + 1
            ):
                if current_start is not None:
                    segments.append(
                        {
                            "start_date": current_start.strftime("%Y-%m-%d"),
                            "end_date": current_end.strftime("%Y-%m-%d"),
                            "missing_sessions": current_count,
                        }
                    )
                current_start = date
                current_end = date
                current_count = 1
            else:
                current_end = date
                current_count += 1
            previous_missing_pos = pos
        else:
            if current_start is not None:
                segments.append(
                    {
                        "start_date": current_start.strftime("%Y-%m-%d"),
                        "end_date": current_end.strftime("%Y-%m-%d"),
                        "missing_sessions": current_count,
                    }
                )
                current_start = None
                current_end = None
                current_count = 0
            previous_missing_pos = None
    if current_start is not None:
        segments.append(
            {
                "start_date": current_start.strftime("%Y-%m-%d"),
                "end_date": current_end.strftime("%Y-%m-%d"),
                "missing_sessions": current_count,
            }
        )
    return segments


def _pct(numerator: int, denominator: int) -> float | None:
    if denominator <= 0:
        return None
    return round(100.0 * numerator / denominator, 6)


def _research_symbols(specs: Mapping[str, Any]) -> list[str]:
    return sorted(
        symbol for symbol, spec in specs.items() if bool(getattr(spec, "research_pool", True))
    )


def _usable_value_mask(frame: pd.DataFrame, name: str) -> pd.Series:
    """Return rows whose required coverage value is usable (evidence rows stay intact)."""
    column, nonnegative = _COVERAGE_VALUE_COLUMNS[name]
    if column not in frame.columns:
        return pd.Series(False, index=frame.index, dtype=bool)
    values = pd.to_numeric(frame[column], errors="coerce").astype("float64").to_numpy()
    usable = np.isfinite(values)
    if nonnegative:
        usable &= values >= 0.0
    return pd.Series(usable, index=frame.index, dtype=bool)


def compute_coverage(
    root: Path,
    truth: pd.DataFrame | None = None,
) -> tuple[dict[str, Any], pd.DataFrame]:
    """Build truthful coverage metrics and a compact missing-segment CSV frame.

    Raw evidence rows and their date/row/symbol counts are retained.  Coverage
    counts and gap segments require a finite dom_basis_rate for basis tables or
    a finite nonnegative warehouse_receipt for receipts (zero is usable).
    """
    root = Path(root)
    specs = load_universe()
    market = truth if truth is not None else _load_market_truth(root)
    calendar = pd.DatetimeIndex(market["trade_date"].unique()).sort_values()
    research = _research_symbols(specs)
    research_set = set(research)
    listed = market.loc[market["symbol"].isin(research_set)].copy()
    valid = listed.loc[listed["return_status"].isin(VALID_RETURN_STATUSES)].copy()
    listed_keys = set(zip(listed["trade_date"], listed["symbol"].astype(str)))
    valid_keys = set(zip(valid["trade_date"], valid["symbol"].astype(str)))
    valid_by_symbol: dict[str, list[pd.Timestamp]] = {symbol: [] for symbol in research}
    for date, symbol in sorted(zip(valid["trade_date"], valid["symbol"].astype(str))):
        valid_by_symbol.setdefault(symbol, []).append(date)

    target = {
        "start_date": max(calendar[0], TARGET_START).strftime("%Y-%m-%d"),
        "end_date": calendar[-1].strftime("%Y-%m-%d"),
        "calendar_sessions": int(len(calendar)),
        "research_symbols": len(research),
        "research_symbol_codes": research,
        "listed_return_pairs": len(listed_keys),
        "valid_return_definition": "return_status in ['ok', 'roll_ok']",
        "valid_return_pairs": len(valid_keys),
        "valid_return_sessions": int(valid["trade_date"].nunique()),
        "valid_return_symbols": int(valid["symbol"].nunique()),
        "valid_return_symbols_missing": sorted(
            research_set - set(valid["symbol"].astype(str).unique())
        ),
        "full_grid_pairs": int(len(research) * len(calendar)),
    }

    series_reports: dict[str, Any] = {}
    gap_rows: list[dict[str, Any]] = []
    for name in (*BASIS_TABLES, "warehouse_receipts"):
        path = root / "alt" / f"{name}.parquet"
        present = path.is_file()
        if present:
            frame = pd.read_parquet(path, engine="pyarrow")
            missing_cols = [
                column
                for column in ("trade_date", "symbol", "source")
                if column not in frame.columns
            ]
            if missing_cols:
                raise ValueError(f"{path}: missing coverage columns {missing_cols}")
            frame["trade_date"] = _to_midnight(frame["trade_date"], f"{path.name}.trade_date")
            frame["symbol"] = frame["symbol"].astype("string")
            if frame.duplicated(KEY).any():
                raise ValueError(f"{path}: duplicate keys in coverage input")
            frame["source"] = frame["source"].astype("string")
        else:
            frame = pd.DataFrame(
                {
                    "trade_date": pd.Series(dtype="datetime64[ns]"),
                    "symbol": pd.Series(dtype="string"),
                    "source": pd.Series(dtype="string"),
                }
            )
        observed_keys = set(zip(frame["trade_date"], frame["symbol"].astype(str)))
        usable_mask = _usable_value_mask(frame, name)
        usable_frame = frame.loc[usable_mask]
        usable_keys = set(zip(usable_frame["trade_date"], usable_frame["symbol"].astype(str)))
        covered_valid = valid_keys & usable_keys
        missing_valid = valid_keys - usable_keys
        observed_listed = listed_keys & observed_keys

        sources = sorted(set(frame["source"].dropna().astype(str)))
        by_source: dict[str, Any] = {}
        if present and not frame.empty:
            for source, group in frame.groupby("source", sort=True, dropna=False):
                source_key = str(source) if not _is_missing(source) else "<missing>"
                group_usable_mask = _usable_value_mask(group, name)
                usable_group = group.loc[group_usable_mask]
                source_keys = set(
                    zip(usable_group["trade_date"], usable_group["symbol"].astype(str))
                )
                matched = valid_keys & source_keys
                by_source[source_key] = {
                    "rows": int(len(group)),
                    "usable_rows": int(len(usable_group)),
                    "missing_value_rows": int(len(group) - len(usable_group)),
                    "dates": int(group["trade_date"].nunique()),
                    "symbols": int(group["symbol"].nunique()),
                    "first_date": group["trade_date"].min().strftime("%Y-%m-%d"),
                    "last_date": group["trade_date"].max().strftime("%Y-%m-%d"),
                    "valid_pairs_covered": len(matched),
                    "coverage_pct_of_valid_returns": _pct(len(matched), len(valid_keys)),
                    "share_of_series_coverage_pct": _pct(len(matched), len(covered_valid)),
                }

        by_symbol: dict[str, Any] = {}
        all_segments: list[dict[str, Any]] = []
        for symbol in research:
            expected_dates = valid_by_symbol.get(symbol, [])
            symbol_mask = frame["symbol"].eq(symbol)
            symbol_frame = frame.loc[symbol_mask]
            usable_symbol_frame = frame.loc[symbol_mask & usable_mask]
            observed_dates = set(usable_symbol_frame["trade_date"].tolist())
            missing_dates = [date for date in expected_dates if date not in observed_dates]
            covered_count = len(expected_dates) - len(missing_dates)
            missing_segments = _missing_segments(expected_dates, observed_dates)
            symbol_sources = sorted(set(symbol_frame["source"].dropna().astype(str)))
            entry = {
                "rows": int(len(symbol_frame)),
                "usable_rows": int(len(usable_symbol_frame)),
                "missing_value_rows": int(len(symbol_frame) - len(usable_symbol_frame)),
                "first_date": (
                    symbol_frame["trade_date"].min().strftime("%Y-%m-%d")
                    if not symbol_frame.empty
                    else None
                ),
                "last_date": (
                    symbol_frame["trade_date"].max().strftime("%Y-%m-%d")
                    if not symbol_frame.empty
                    else None
                ),
                "sources": symbol_sources,
                "valid_pairs_expected": len(expected_dates),
                "valid_pairs_covered": covered_count,
                "valid_pairs_missing": len(missing_dates),
                "coverage_pct": _pct(covered_count, len(expected_dates)),
                "missing_dates": [date.strftime("%Y-%m-%d") for date in missing_dates],
                "missing_segments_count": len(missing_segments),
            }
            by_symbol[symbol] = entry
            for segment in missing_segments:
                segment_row = {"symbol": symbol, **segment}
                all_segments.append(segment_row)
                gap_rows.append(
                    {
                        "series": name,
                        "symbol": symbol,
                        "start_date": segment["start_date"],
                        "end_date": segment["end_date"],
                        "missing_sessions": segment["missing_sessions"],
                        "expected_sessions": entry["valid_pairs_expected"],
                        "coverage_pct": entry["coverage_pct"],
                        "sources_observed": ";".join(symbol_sources),
                    }
                )

        series_reports[name] = {
            "present": bool(present),
            "rows": int(len(frame)),
            "usable_rows": int(usable_frame.shape[0]),
            "missing_value_rows": int(len(frame) - usable_frame.shape[0]),
            "dates": int(frame["trade_date"].nunique()) if not frame.empty else 0,
            "symbols": int(frame["symbol"].nunique()) if not frame.empty else 0,
            "sources": sources,
            "listed_pairs_expected": len(listed_keys),
            "listed_pairs_covered": len(observed_listed),
            "valid_pairs_expected": len(valid_keys),
            "valid_pairs_covered": len(covered_valid),
            "valid_pairs_missing": len(missing_valid),
            "coverage_pct": _pct(len(covered_valid), len(valid_keys)),
            "missing_dates": [
                date.strftime("%Y-%m-%d") for date in sorted({date for date, _ in missing_valid})
            ],
            "missing_dates_count": int(len({date for date, _ in missing_valid})),
            "missing_segments_count": len(all_segments),
            "missing_segments": all_segments,
            "by_source": by_source,
            "by_symbol": by_symbol,
        }

    report = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "root": str(root),
        "gap_csv": GAP_CSV_NAME,
        "target": target,
        "series": series_reports,
    }
    gap_columns = [
        "series",
        "symbol",
        "start_date",
        "end_date",
        "missing_sessions",
        "expected_sessions",
        "coverage_pct",
        "sources_observed",
    ]
    gaps = pd.DataFrame(gap_rows, columns=gap_columns)
    return report, gaps


def write_coverage_reports(
    root: Path,
    reports_dir: Path,
    truth: pd.DataFrame | None = None,
) -> tuple[Path, Path]:
    report, gaps = compute_coverage(root, truth=truth)
    reports_dir = Path(reports_dir)
    json_path = reports_dir / COVERAGE_JSON_NAME
    csv_path = reports_dir / GAP_CSV_NAME
    report["gap_csv"] = str(csv_path)
    _write_text_atomic(
        json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        json_path,
    )
    _write_text_atomic(gaps.to_csv(index=False, lineterminator="\n"), csv_path)
    return json_path, csv_path


def publish(
    root: str | Path = DEFAULT_ROOT,
    raw_root: str | Path = DEFAULT_RAW_ROOT,
    reports_dir: str | Path = DEFAULT_REPORTS_DIR,
    *,
    basis: bool = True,
    receipts: bool = True,
    dry_run: bool = False,
    supersede_spot8_symbols: Sequence[str] | None = None,
    log: Any = print,
) -> dict[str, Any]:
    """Validate and atomically publish selected alternative-data candidates."""
    root = Path(root)
    raw_root = Path(raw_root)
    reports_dir = Path(reports_dir)
    specs = load_universe()
    truth = _load_market_truth(root)
    research_symbols = set(_research_symbols(specs))

    planned: list[tuple[Path, pd.DataFrame, Mapping[str, str], str]] = []
    skipped: list[str] = []
    superseded_record: dict[str, Any] | None = None

    if basis:
        spot_candidate_path = raw_root / "basis_built" / "spot_basis.parquet"
        if not spot_candidate_path.is_file():
            message = f"SKIP spot_basis: missing candidate {spot_candidate_path}"
            skipped.append(message)
            log(message)
        else:
            incoming = _read_candidate(spot_candidate_path, SPOT_BASIS_SCHEMA, "spot_basis")
            if incoming.empty:
                message = f"SKIP spot_basis: empty candidate {spot_candidate_path}"
                skipped.append(message)
                log(message)
            else:
                _validate_basis_frame(
                    incoming,
                    "spot_basis",
                    "spot_basis",
                    truth,
                    specs,
                    research_symbols,
                )
                output_path = root / "alt" / "spot_basis.parquet"
                existing = _read_existing(output_path, SPOT_BASIS_SCHEMA, "spot_basis.existing")
                if existing is not None and not existing.empty:
                    _validate_basis_frame(
                        existing,
                        "spot_basis",
                        "spot_basis.existing",
                        truth,
                        specs,
                        research_symbols,
                    )
                merged = _merge_basis_table(existing, incoming, "spot_basis", specs)
                planned.append((output_path, merged, SPOT_BASIS_SCHEMA, "spot_basis"))

        project_candidate_path = raw_root / "basis_built" / "project_basis.parquet"
        extra_candidate_path = raw_root / "extra_spot" / "project_basis.parquet"
        spot8_candidate_path = raw_root / "spot8" / "verified" / "project_basis.parquet"
        ths_spotmap_candidate_path = (
            raw_root / "spot8" / "ths_spotmap" / "approved_project_basis.parquet"
        )
        project_inputs: dict[str, pd.DataFrame] = {}
        if project_candidate_path.is_file():
            incoming = _read_candidate(project_candidate_path, SPOT_BASIS_SCHEMA, "project_basis")
            if incoming.empty:
                message = f"SKIP project_basis: empty candidate {project_candidate_path}"
                skipped.append(message)
                log(message)
            else:
                _validate_basis_frame(
                    incoming,
                    "project_basis",
                    "project_basis",
                    truth,
                    specs,
                    research_symbols,
                )
                project_inputs["project_basis"] = incoming
        if extra_candidate_path.is_file():
            extra = _read_candidate(extra_candidate_path, SPOT_BASIS_SCHEMA, "project_basis.extra")
            if extra.empty:
                message = f"SKIP project_basis.extra: empty candidate {extra_candidate_path}"
                skipped.append(message)
                log(message)
            else:
                _validate_basis_frame(
                    extra,
                    "project_basis",
                    "project_basis.extra",
                    truth,
                    specs,
                    research_symbols,
                )
                project_inputs["project_basis.extra"] = extra
        if spot8_candidate_path.is_file():
            spot8 = _read_candidate(
                spot8_candidate_path, SPOT_BASIS_SCHEMA, "project_basis.spot8"
            )
            if spot8.empty:
                message = (
                    f"SKIP project_basis.spot8: empty candidate {spot8_candidate_path}"
                )
                skipped.append(message)
                log(message)
            else:
                _validate_basis_frame(
                    spot8,
                    "project_basis",
                    "project_basis.spot8",
                    truth,
                    specs,
                    research_symbols,
                )
                project_inputs["project_basis.spot8"] = spot8
        audit_path = raw_root / "spot8" / "ths_spotmap" / "approved_audit.json"
        if ths_spotmap_candidate_path.is_file():
            ths_spotmap = _read_candidate(
                ths_spotmap_candidate_path,
                SPOT_BASIS_SCHEMA,
                "project_basis.ths_spotmap",
            )
            if ths_spotmap.empty:
                message = (
                    f"SKIP project_basis.ths_spotmap: empty candidate "
                    f"{ths_spotmap_candidate_path}"
                )
                skipped.append(message)
                log(message)
            else:
                _validate_basis_frame(
                    ths_spotmap,
                    "project_basis",
                    "project_basis.ths_spotmap",
                    truth,
                    specs,
                    research_symbols,
                )
                _validate_ths_spotmap_provenance(
                    ths_spotmap, ths_spotmap_candidate_path, audit_path
                )
                project_inputs["project_basis.ths_spotmap"] = ths_spotmap

        supersede_symbols = _resolve_supersede_symbols(supersede_spot8_symbols, audit_path)
        if supersede_symbols:
            spot_symbols: set[str] = set()
            for _, frame, _, label in planned:
                if label == "spot_basis":
                    spot_symbols.update(frame["symbol"].astype(str))
            existing_spot_path = root / "alt" / "spot_basis.parquet"
            if existing_spot_path.is_file():
                existing_spot = _read_existing(
                    existing_spot_path, SPOT_BASIS_SCHEMA, "spot_basis.existing"
                )
                if existing_spot is not None:
                    spot_symbols.update(existing_spot["symbol"].astype(str))
            project_symbols = (
                set(project_inputs["project_basis"]["symbol"].astype(str))
                if "project_basis" in project_inputs
                else set()
            )
            extra_symbols = (
                set(project_inputs["project_basis.extra"]["symbol"].astype(str))
                if "project_basis.extra" in project_inputs
                else set()
            )
            _validate_supersede_symbols(
                supersede_symbols,
                project_inputs.get("project_basis.ths_spotmap"),
                spot_symbols=spot_symbols,
                project_symbols=project_symbols,
                extra_symbols=extra_symbols,
            )
        if not project_inputs:
            if (
                not project_candidate_path.is_file()
                and not extra_candidate_path.is_file()
                and not spot8_candidate_path.is_file()
                and not ths_spotmap_candidate_path.is_file()
            ):
                message = f"SKIP project_basis: missing candidate {project_candidate_path}"
                skipped.append(message)
                log(message)
        else:
            primary = project_inputs.get("project_basis")
            extra = project_inputs.get("project_basis.extra")
            spot8 = project_inputs.get("project_basis.spot8")
            ths_spotmap = project_inputs.get("project_basis.ths_spotmap")
            supersede_set = set(supersede_symbols)
            ths_keys: set[tuple[pd.Timestamp, str]] = (
                {
                    (pd.Timestamp(row.trade_date), str(row.symbol))
                    for row in ths_spotmap[["trade_date", "symbol"]].itertuples(index=False)
                }
                if ths_spotmap is not None and not ths_spotmap.empty
                else set()
            )
            dropped_incoming_spot8_rows = 0
            if spot8 is not None and supersede_set:
                spot8, dropped_incoming_spot8_rows = _drop_incoming_superseded_spot8_rows(
                    spot8, supersede_set, ths_keys
                )
            if primary is not None and extra is not None:
                incoming = _merge_project_basis_inputs(primary, extra, specs)
            elif primary is not None:
                incoming = primary
            else:
                incoming = extra
            if spot8 is not None:
                if incoming is not None:
                    incoming = _merge_project_basis_inputs(incoming, spot8, specs)
                else:
                    incoming = spot8
            if ths_spotmap is not None:
                if incoming is not None:
                    incoming = _merge_project_basis_inputs(incoming, ths_spotmap, specs)
                else:
                    incoming = ths_spotmap
            assert incoming is not None
            output_path = root / "alt" / "project_basis.parquet"
            existing = _read_existing(output_path, SPOT_BASIS_SCHEMA, "project_basis.existing")
            if existing is not None and not existing.empty:
                _validate_basis_frame(
                    existing,
                    "project_basis",
                    "project_basis.existing",
                    truth,
                    specs,
                    research_symbols,
                )
            dropped_existing_spot8_rows = 0
            if existing is not None and not existing.empty and supersede_set:
                existing, dropped_existing_spot8_rows = _drop_existing_superseded_spot8_rows(
                    existing, supersede_set, ths_keys
                )
            merged = _merge_basis_table(existing, incoming, "project_basis", specs)
            planned.append((output_path, merged, SPOT_BASIS_SCHEMA, "project_basis"))
            if supersede_symbols:
                superseded_record = {
                    "symbols": sorted(supersede_symbols),
                    "dropped_existing_spot8_rows": int(dropped_existing_spot8_rows),
                    "dropped_incoming_spot8_rows": int(dropped_incoming_spot8_rows),
                }

    if receipts:
        existing_receipts_path = root / "alt" / "warehouse_receipts.parquet"
        existing_receipts = _read_existing(
            existing_receipts_path, WAREHOUSE_RECEIPTS_SCHEMA, "warehouse_receipts.existing"
        )
        candidate_frames: list[tuple[str, pd.DataFrame]] = []
        for label, folder in RECEIPT_SOURCES:
            candidate_path = raw_root / folder / "warehouse_receipts.parquet"
            if not candidate_path.is_file():
                message = f"SKIP {label}: missing candidate {candidate_path}"
                skipped.append(message)
                log(message)
                continue
            incoming = _read_candidate(candidate_path, WAREHOUSE_RECEIPTS_SCHEMA, label)
            if incoming.empty:
                message = f"SKIP {label}: empty candidate {candidate_path}"
                skipped.append(message)
                log(message)
                continue
            _validate_receipts_frame(incoming, label, truth, specs, research_symbols)
            candidate_frames.append((label, incoming))
        if candidate_frames:
            if existing_receipts is not None and not existing_receipts.empty:
                _validate_receipts_frame(
                    existing_receipts,
                    "warehouse_receipts.existing",
                    truth,
                    specs,
                    research_symbols,
                )
            merged_receipts = _merge_receipts_tables(existing_receipts, candidate_frames)
            planned.append(
                (
                    existing_receipts_path,
                    merged_receipts,
                    WAREHOUSE_RECEIPTS_SCHEMA,
                    "warehouse_receipts",
                )
            )

    planned_basis = {label: frame for _, frame, _, label in planned if label in BASIS_TABLES}
    if planned_basis:
        spot_final = planned_basis.get("spot_basis")
        if spot_final is None:
            spot_final = _read_existing(
                root / "alt" / "spot_basis.parquet",
                SPOT_BASIS_SCHEMA,
                "spot_basis.existing",
            )
        project_final = planned_basis.get("project_basis")
        if project_final is None:
            project_final = _read_existing(
                root / "alt" / "project_basis.parquet",
                SPOT_BASIS_SCHEMA,
                "project_basis.existing",
            )
        if (
            spot_final is not None
            and not spot_final.empty
            and project_final is not None
            and not project_final.empty
        ):
            _validate_spot_price_consistency(spot_final, project_final)

    summary: dict[str, Any] = {
        "dry_run": bool(dry_run),
        "planned": [
            {"table": label, "rows": int(len(frame)), "path": str(path)}
            for path, frame, _, label in planned
        ],
        "skipped": skipped,
        "published": False,
    }
    if superseded_record is not None:
        summary["superseded_spot8"] = superseded_record
    if not planned:
        log("NOTHING TO PUBLISH: no present candidate files")
        return summary
    if dry_run:
        for _, frame, _, label in planned:
            log(f"DRY RUN valid {label}: {len(frame)} rows")
        log("DRY RUN: no rolling or report files written")
        return summary

    for path, frame, schema, label in planned:
        write_parquet_atomic(frame, path, schema=schema)
        log(f"PUBLISHED {label}: {len(frame)} rows -> {path}")
    json_path, csv_path = write_coverage_reports(root, reports_dir, truth=truth)
    log(f"COVERAGE {json_path} {csv_path}")
    summary.update(
        {
            "published": True,
            "coverage_json": str(json_path),
            "gap_csv": str(csv_path),
        }
    )
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate and atomically publish rolling alternative-data candidates."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate candidates and show planned writes without modifying files.",
    )
    parser.add_argument(
        "--basis",
        action="store_true",
        help="Publish B spot/project basis candidates only (default: basis and receipts).",
    )
    parser.add_argument(
        "--receipts",
        action="store_true",
        help="Publish C/D warehouse-receipt candidates only (default: basis and receipts).",
    )
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    parser.add_argument("--raw-root", type=Path, default=DEFAULT_RAW_ROOT)
    parser.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    parser.add_argument(
        "--supersede-spot8-symbols",
        default=None,
        help=(
            "Comma-separated symbols whose spot8 project-basis rows are superseded by "
            "the approved ths_spotmap candidate (default: read approved_audit.json)."
        ),
    )
    args = parser.parse_args(argv)
    selected = args.basis or args.receipts
    do_basis = args.basis or not selected
    do_receipts = args.receipts or not selected
    supersede_symbols = (
        None
        if args.supersede_spot8_symbols is None
        else [
            part.strip()
            for part in args.supersede_spot8_symbols.split(",")
            if part.strip()
        ]
    )
    try:
        summary = publish(
            args.root,
            args.raw_root,
            args.reports_dir,
            basis=do_basis,
            receipts=do_receipts,
            dry_run=args.dry_run,
            supersede_spot8_symbols=supersede_symbols,
        )
    except Exception as exc:  # noqa: BLE001 - report validation failures concisely
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
