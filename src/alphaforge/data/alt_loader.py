"""Alternative-data foundation for China commodity futures.

This module owns two public pieces of the Phase 1 alternative-data layer:

1. ``compute_term_structure_from_chain`` -- a fully offline, deterministic
   carry/roll-yield calculation from the local all-contract daily chain and
   the dominant-contract map.
2. ``AltDataLoader`` -- synchronization of AkShare-sourced warehouse
   receipts, top-20 broker positions and spot basis data, plus orchestration
   of all four alternative-data tables.

All persisted tables are written through :func:`alphaforge.data.schemas.upsert_parquet`
so repeated/incremental runs are idempotent by ``(trade_date, symbol)``.
AkShare is imported lazily and can be injected as ``ak_module`` for completely
offline unit tests.
"""
from __future__ import annotations

import logging
import re
import time
import warnings
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from alphaforge.config import PROCESSED_DATA_DIR, RAW_DATA_DIR, load_universe
from alphaforge.data.schemas import (
    BROKER_POSITIONS_PK,
    BROKER_POSITIONS_SCHEMA,
    CONTRACT_META_SCHEMA,
    DOMINANT_MAP_SCHEMA,
    RAW_DAILY_SCHEMA,
    SPOT_BASIS_PK,
    SPOT_BASIS_SCHEMA,
    TERM_STRUCTURE_PK,
    TERM_STRUCTURE_SCHEMA,
    WAREHOUSE_RECEIPTS_PK,
    WAREHOUSE_RECEIPTS_SCHEMA,
    delivery_month_start,
    empty_dataframe,
    enforce_schema,
    make_contract_key,
    normalize_symbol_code,
    parse_contract_delivery,
    read_parquet_or_empty,
    upsert_parquet,
)

logger = logging.getLogger(__name__)

TERM_STRUCTURE_SOURCE = "tq_chain"
WAREHOUSE_RECEIPTS_SOURCE = "akshare_futures_receipt"
BROKER_POSITIONS_SOURCE = "akshare_futures_rank_sum_daily"
SPOT_BASIS_SOURCE = "akshare_futures_spot_price_daily"
AK_TERM_SUPPLEMENT_SOURCE = "akshare_futures_roll_yield_bar"

_EPOCH = pd.Timestamp("1970-01-01")
_DATE8_RE = re.compile(r"^\d{8}$")
_BROKER_METRICS = (
    "long_oi_top20",
    "short_oi_top20",
    "long_oi_chg_top20",
    "short_oi_chg_top20",
    "vol_top20",
)

__all__ = [
    "AltDataLoader",
    "compute_term_structure_from_chain",
]


# =============================================================================
# Generic normalization helpers
# =============================================================================

def _parse_scalar_date(value: Any, *, field_name: str = "date") -> pd.Timestamp | None:
    """Parse a scalar date-like value into a naive midnight Timestamp."""
    if value is None or value is pd.NaT:
        return None
    try:
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            if _DATE8_RE.fullmatch(text):
                ts = pd.to_datetime(text, format="%Y%m%d", errors="raise")
            else:
                ts = pd.to_datetime(text, errors="raise")
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            numeric = float(value)
            if numeric.is_integer() and 19000101 <= int(numeric) <= 29991231:
                ts = pd.to_datetime(str(int(numeric)), format="%Y%m%d", errors="raise")
            else:
                ts = pd.to_datetime(value, errors="raise")
        else:
            ts = pd.to_datetime(value, errors="raise")
    except Exception as exc:  # pragma: no cover - defensive conversion
        raise ValueError(f"Invalid {field_name}: {value!r}") from exc

    ts = pd.Timestamp(ts)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Shanghai").tz_localize(None)
    return ts.normalize()


def _parse_date_series(values: Any) -> pd.Series:
    """Parse mixed dates as Shanghai-local calendar days."""
    series = values if isinstance(values, pd.Series) else pd.Series(values)
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        dt = series
        if isinstance(dt.dtype, pd.DatetimeTZDtype):
            dt = dt.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    else:
        text = series.astype("string").str.strip().str.replace(
            r"^(\d{8})\.0+$", r"\1", regex=True
        )
        aware = text.str.contains(
            r"[T ].*(?:Z|UTC|GMT|[+-]\d{2}:?\d{2})$", case=False, na=False
        )
        dt = pd.to_datetime(text.where(~aware), format="mixed", errors="coerce")
        if aware.any():
            utc = pd.to_datetime(text[aware], format="mixed", errors="coerce", utc=True)
            dt.loc[aware] = utc.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    return dt.astype("datetime64[ns]").dt.normalize()


def _to_numeric_series(values: Any, index: pd.Index | None = None) -> pd.Series:
    """Coerce an AkShare/Parquet column to float64, tolerating commas/dashes."""
    if isinstance(values, pd.Series):
        series = values
    else:
        series = pd.Series(values, index=index)
    if series.empty:
        return pd.Series([], index=series.index, dtype="float64")
    if pd.api.types.is_numeric_dtype(series.dtype) and not pd.api.types.is_bool_dtype(
        series.dtype
    ):
        return pd.to_numeric(series, errors="coerce").astype("float64")
    text = series.astype("string").str.strip()
    text = text.str.replace(",", "", regex=False)
    text = text.mask(
        text.isin(["", "-", "--", "None", "null", "nan", "NaN", "N/A"])
    )
    return pd.to_numeric(text.astype("object"), errors="coerce").astype("float64")


def _as_string_series(values: Any, index: pd.Index | None = None) -> pd.Series:
    if isinstance(values, pd.Series):
        series = values
    else:
        series = pd.Series(values, index=index)
    return series.astype("string").str.strip()


def _find_col(df: pd.DataFrame, candidates: Iterable[str]) -> str | None:
    columns = list(df.columns)
    for candidate in candidates:
        if candidate in columns:
            return candidate
    lookup = {str(col).strip().casefold(): col for col in columns}
    for candidate in candidates:
        found = lookup.get(str(candidate).strip().casefold())
        if found is not None:
            return found
    return None


def _stack_series(
    candidates: list[str],
    df: pd.DataFrame,
    *,
    default: Any = pd.NA,
    numeric: bool = False,
) -> tuple[pd.Series, bool]:
    col = _find_col(df, candidates)
    if col is None:
        if numeric:
            return (
                pd.Series(float("nan"), index=df.index, dtype="float64"),
                False,
            )
        return (
            pd.Series([default] * len(df.index), index=df.index, dtype="string"),
            False,
        )
    return df[col], True


def _coalesce_column(
    df: pd.DataFrame,
    candidates: Iterable[str],
    *,
    numeric: bool = False,
    default: Any = pd.NA,
) -> pd.Series:
    """Return the first non-missing value across all matching alias columns."""
    matched: list[str] = []
    for candidate in candidates:
        col = _find_col(df, [candidate])
        if col is not None and col not in matched:
            matched.append(col)
    if not matched:
        if numeric:
            return pd.Series(float("nan"), index=df.index, dtype="float64")
        return pd.Series(
            [default] * len(df.index), index=df.index, dtype="string"
        )

    def convert(col: str) -> pd.Series:
        if numeric:
            return _to_numeric_series(df[col])
        return _as_string_series(df[col])

    result = convert(matched[0])
    for col in matched[1:]:
        result = result.combine_first(convert(col))
    if numeric:
        return pd.to_numeric(result, errors="coerce").astype("float64")
    return _as_string_series(result)


def _iter_date_chunks(
    start: pd.Timestamp,
    end: pd.Timestamp,
    chunk_days: int,
) -> Iterable[tuple[pd.Timestamp, pd.Timestamp]]:
    current = start
    step = pd.Timedelta(days=chunk_days - 1)
    one_day = pd.Timedelta(days=1)
    while current <= end:
        chunk_end = min(current + step, end)
        yield current, chunk_end
        current = chunk_end + one_day


def _month_start_series(year: Any, month: Any) -> pd.Series:
    y = pd.to_numeric(pd.Series(year), errors="coerce")
    m = pd.to_numeric(pd.Series(month), errors="coerce")
    if isinstance(year, pd.Series):
        y.index = year.index
    if isinstance(month, pd.Series):
        m.index = month.index
    y, m = y.align(m)
    out = pd.Series(pd.NaT, index=y.index, dtype="datetime64[ns]")
    valid = (y.notna() & m.notna()).fillna(False)
    if bool(valid.any()):
        yv = y[valid].astype("int64")
        mv = m[valid].astype("int64")
        text = (
            yv.astype(str).str.zfill(4)
            + "-"
            + mv.astype(str).str.zfill(2)
            + "-01"
        )
        out.loc[valid] = pd.to_datetime(text, format="%Y-%m-%d", errors="coerce")
    return out


def _build_meta_lookups(
    contract_meta: pd.DataFrame | None,
) -> tuple[dict[str, tuple[int, int]], dict[str, str], dict[str, tuple[int, int]]]:
    """Build delivery lookups from optional contract metadata."""
    key_map: dict[str, tuple[int, int]] = {}
    inst_to_key: dict[str, str] = {}
    inst_map: dict[str, tuple[int, int]] = {}
    if contract_meta is None or not isinstance(contract_meta, pd.DataFrame):
        return key_map, inst_to_key, inst_map
    if contract_meta.empty:
        return key_map, inst_to_key, inst_map

    for _, row in contract_meta.iterrows():
        key = row.get("contract_key")
        key_text = "" if pd.isna(key) else str(key).strip()
        instrument = row.get("instrument_id")
        inst_text = "" if pd.isna(instrument) else str(instrument).strip()

        year = pd.to_numeric(pd.Series([row.get("delivery_year")]), errors="coerce").iloc[0]
        month = pd.to_numeric(pd.Series([row.get("delivery_month")]), errors="coerce").iloc[0]
        if pd.isna(year) or pd.isna(month):
            dms = row.get("delivery_month_start")
            if dms is not None and not pd.isna(dms):
                try:
                    ts = _parse_scalar_date(dms)
                except ValueError:
                    ts = None
                if ts is not None:
                    year, month = ts.year, ts.month
        if pd.isna(year) or pd.isna(month):
            parsed = None
            if key_text:
                match = re.search(r"\.(\d{4})(\d{2})$", key_text)
                if match:
                    parsed = (int(match.group(1)), int(match.group(2)))
            if parsed is not None:
                year, month = parsed
        if pd.isna(year) or pd.isna(month):
            continue
        y = int(year)
        m = int(month)
        if not (1900 <= y <= 2999 and 1 <= m <= 12):
            continue
        if key_text:
            key_map[key_text] = (y, m)
        if inst_text:
            inst_map[inst_text] = (y, m)
            if key_text:
                inst_to_key[inst_text] = key_text
    return key_map, inst_to_key, inst_map


def _resolve_delivery_series(
    df: pd.DataFrame,
    contract_meta: pd.DataFrame | None,
    *,
    key_col: str = "contract_key",
    instrument_col: str | None = "instrument_id",
) -> tuple[pd.Series, pd.Series]:
    """Resolve ``(delivery_year, delivery_month)`` for each row of ``df``."""
    key_map, _, inst_map = _build_meta_lookups(contract_meta)

    if "delivery_year" in df.columns:
        year = pd.to_numeric(df["delivery_year"], errors="coerce").astype("float64")
    else:
        year = pd.Series(float("nan"), index=df.index, dtype="float64")
    if "delivery_month" in df.columns:
        month = pd.to_numeric(df["delivery_month"], errors="coerce").astype("float64")
    else:
        month = pd.Series(float("nan"), index=df.index, dtype="float64")

    valid = (
        year.between(1900, 2999) & month.between(1, 12)
    ).fillna(False)
    year = year.where(valid)
    month = month.where(valid)

    if key_col in df.columns:
        keys = _as_string_series(df[key_col])
        if key_map:
            y_lookup = {k: v[0] for k, v in key_map.items()}
            m_lookup = {k: v[1] for k, v in key_map.items()}
            meta_y = pd.to_numeric(keys.map(y_lookup), errors="coerce")
            meta_m = pd.to_numeric(keys.map(m_lookup), errors="coerce")
            year = year.fillna(meta_y)
            month = month.fillna(meta_m)

    if instrument_col is not None and instrument_col in df.columns and inst_map:
        instruments = _as_string_series(df[instrument_col])
        y_lookup = {k: v[0] for k, v in inst_map.items()}
        m_lookup = {k: v[1] for k, v in inst_map.items()}
        meta_y = pd.to_numeric(instruments.map(y_lookup), errors="coerce")
        meta_m = pd.to_numeric(instruments.map(m_lookup), errors="coerce")
        year = year.fillna(meta_y)
        month = month.fillna(meta_m)

    if key_col in df.columns:
        keys = _as_string_series(df[key_col])
        extracted = keys.str.extract(r"\.(\d{4})(\d{2})$")
        if extracted.shape[1] >= 2:
            parsed_y = pd.to_numeric(extracted[0], errors="coerce")
            parsed_m = pd.to_numeric(extracted[1], errors="coerce")
            year = year.fillna(parsed_y)
            month = month.fillna(parsed_m)
        # Also tolerate bare contract ids without exchange prefix.
        missing = year.isna() | month.isna()
        if bool(missing.any()):
            extracted2 = keys.str.extract(r"^[A-Za-z]*(\d{4})(\d{2})$")
            if extracted2.shape[1] >= 2:
                year = year.fillna(pd.to_numeric(extracted2[0], errors="coerce"))
                month = month.fillna(pd.to_numeric(extracted2[1], errors="coerce"))

    if "delivery_month_start" in df.columns:
        dms = _parse_date_series(df["delivery_month_start"])
        year = year.fillna(dms.dt.year.astype("float64"))
        month = month.fillna(dms.dt.month.astype("float64"))

    valid = (
        year.between(1900, 2999) & month.between(1, 12)
    ).fillna(False)
    year = year.where(valid).astype("float64")
    month = month.where(valid).astype("float64")
    return year, month


# =============================================================================
# 1. Offline term structure from the local all-contract chain
# =============================================================================

def _prepare_chain(
    raw_daily: pd.DataFrame,
    contract_meta: pd.DataFrame | None = None,
) -> pd.DataFrame:
    chain = raw_daily.copy()
    if "trade_date" not in chain.columns:
        chain["trade_date"] = pd.NaT
    chain["trade_date"] = _parse_date_series(chain["trade_date"])

    if "contract_key" not in chain.columns:
        chain["contract_key"] = pd.Series(
            [pd.NA] * len(chain.index), index=chain.index, dtype="string"
        )
    chain["contract_key"] = _as_string_series(chain["contract_key"])

    if "symbol" not in chain.columns:
        chain["symbol"] = pd.Series(
            [pd.NA] * len(chain.index), index=chain.index, dtype="string"
        )
    chain["symbol"] = _as_string_series(chain["symbol"])

    if "instrument_id" not in chain.columns:
        chain["instrument_id"] = chain["contract_key"]
    chain["instrument_id"] = _as_string_series(chain["instrument_id"])

    # Fill missing symbols / contract keys using the contract metadata.
    _, inst_to_key, _ = _build_meta_lookups(contract_meta)
    if inst_to_key:
        missing_key = chain["contract_key"].isna() | (chain["contract_key"] == "")
        if bool(missing_key.any()):
            chain.loc[missing_key, "contract_key"] = chain.loc[
                missing_key, "instrument_id"
            ].map(inst_to_key)

    key_parts = chain["contract_key"].str.split(".", n=2, expand=True)
    if key_parts.shape[1] >= 2:
        chain["symbol"] = chain["symbol"].fillna(key_parts[1])

    year, month = _resolve_delivery_series(chain, contract_meta)
    chain["delivery_year"] = year
    chain["delivery_month"] = month

    for col in ("close", "volume", "open_interest"):
        if col in chain.columns:
            chain[col] = _to_numeric_series(chain[col])
        else:
            chain[col] = pd.Series(float("nan"), index=chain.index, dtype="float64")

    valid_key = (
        chain["contract_key"].notna() & (chain["contract_key"] != "")
    ).fillna(False)
    chain = chain[
        chain["trade_date"].notna() & chain["symbol"].notna() & valid_key
    ].copy()
    if chain.empty:
        return chain
    chain = chain.drop_duplicates(
        subset=["trade_date", "symbol", "contract_key"], keep="last"
    ).reset_index(drop=True)
    return chain


def _prepare_dominant(
    dominant_map: pd.DataFrame,
    contract_meta: pd.DataFrame | None = None,
) -> pd.DataFrame:
    dom = dominant_map.copy()
    if "trade_date" not in dom.columns:
        dom["trade_date"] = pd.NaT
    dom["trade_date"] = _parse_date_series(dom["trade_date"])

    if "symbol" not in dom.columns:
        dom["symbol"] = pd.Series(
            [pd.NA] * len(dom.index), index=dom.index, dtype="string"
        )
    dom["symbol"] = _as_string_series(dom["symbol"])

    if "dominant_contract_key" not in dom.columns:
        dom["dominant_contract_key"] = pd.Series(
            [pd.NA] * len(dom.index), index=dom.index, dtype="string"
        )
    dom["dominant_contract_key"] = _as_string_series(
        dom["dominant_contract_key"]
    )
    if "dominant_contract" not in dom.columns:
        dom["dominant_contract"] = pd.Series(
            [pd.NA] * len(dom.index), index=dom.index, dtype="string"
        )
    dom["dominant_contract"] = _as_string_series(dom["dominant_contract"])

    _, inst_to_key, _ = _build_meta_lookups(contract_meta)
    if inst_to_key:
        missing_key = (
            dom["dominant_contract_key"].isna()
            | (dom["dominant_contract_key"] == "")
        ).fillna(False)
        if bool(missing_key.any()):
            dom.loc[missing_key, "dominant_contract_key"] = dom.loc[
                missing_key, "dominant_contract"
            ].map(inst_to_key)

    dom["dominant_contract"] = dom["dominant_contract"].fillna(
        dom["dominant_contract_key"]
    )

    key_parts = dom["dominant_contract_key"].str.split(".", n=2, expand=True)
    if key_parts.shape[1] >= 2:
        dom["symbol"] = dom["symbol"].fillna(key_parts[1])

    year, month = _resolve_delivery_series(
        dom,
        contract_meta,
        key_col="dominant_contract_key",
        instrument_col=None,
    )
    dom["dom_delivery_year"] = year
    dom["dom_delivery_month"] = month

    valid_key = (
        dom["dominant_contract_key"].notna()
        & (dom["dominant_contract_key"] != "")
    ).fillna(False)
    dom = dom[
        dom["trade_date"].notna() & dom["symbol"].notna() & valid_key
    ].copy()
    if dom.empty:
        return dom
    dom = dom.drop_duplicates(
        subset=["trade_date", "symbol"], keep="last"
    ).reset_index(drop=True)
    return dom


def compute_term_structure_from_chain(
    raw_daily: pd.DataFrame,
    dominant_map: pd.DataFrame,
    contract_meta: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Compute annualized roll yield from the local all-contract daily chain.

    For every ``(trade_date, symbol)`` in ``dominant_map``:

    * ``near_contract`` is the dominant contract of that day.
    * ``far_contract`` is the eligible contract whose delivery year-month is
      strictly greater than the near contract, with ``close > 0``, maximum
      ``open_interest``; ties break by maximum ``volume`` and then the
      nearest delivery month.
    * ``days_between`` is the number of calendar days between the two
      delivery-month starts and
      ``roll_yield = (ln(near_close) - ln(far_close)) / (days_between / 365)``.

    ``available_at`` is ``trade_date + 15:30:00`` and ``source`` is
    ``"tq_chain"``. The returned frame conforms to
    :data:`alphaforge.data.schemas.TERM_STRUCTURE_SCHEMA`.
    """
    if (
        raw_daily is None
        or not isinstance(raw_daily, pd.DataFrame)
        or raw_daily.empty
    ):
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)
    if (
        dominant_map is None
        or not isinstance(dominant_map, pd.DataFrame)
        or dominant_map.empty
    ):
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    chain = _prepare_chain(raw_daily, contract_meta)
    dom = _prepare_dominant(dominant_map, contract_meta)
    if chain.empty or dom.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    near_chain = chain[
        [
            "trade_date",
            "symbol",
            "contract_key",
            "instrument_id",
            "close",
            "delivery_year",
            "delivery_month",
        ]
    ].rename(
        columns={
            "contract_key": "near_key_chain",
            "instrument_id": "near_instrument_id",
            "close": "near_close",
            "delivery_year": "near_year_raw",
            "delivery_month": "near_month_raw",
        }
    )
    near = dom.merge(
        near_chain,
        left_on=["trade_date", "symbol", "dominant_contract_key"],
        right_on=["trade_date", "symbol", "near_key_chain"],
        how="inner",
    )
    if near.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    near["near_year"] = near["near_year_raw"].fillna(near["dom_delivery_year"])
    near["near_month"] = near["near_month_raw"].fillna(
        near["dom_delivery_month"]
    )
    near["near_close"] = _to_numeric_series(near["near_close"])
    near_valid = (
        near["trade_date"].notna()
        & near["near_close"].notna()
        & (near["near_close"] > 0)
        & near["near_year"].notna()
        & near["near_month"].notna()
    ).fillna(False)
    near = near[near_valid].copy()
    near = near.drop_duplicates(
        subset=["trade_date", "symbol"], keep="last"
    ).reset_index(drop=True)
    if near.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    candidates = chain.merge(
        near[
            [
                "trade_date",
                "symbol",
                "dominant_contract_key",
                "near_year",
                "near_month",
            ]
        ],
        on=["trade_date", "symbol"],
        how="inner",
    )
    candidates = candidates[
        candidates["contract_key"] != candidates["dominant_contract_key"]
    ].copy()
    candidates = candidates[
        (
            (candidates["delivery_year"] > candidates["near_year"])
            | (
                (candidates["delivery_year"] == candidates["near_year"])
                & (candidates["delivery_month"] > candidates["near_month"])
            )
        )
        & candidates["close"].notna()
        & (candidates["close"] > 0)
        & candidates["delivery_year"].notna()
        & candidates["delivery_month"].notna()
    ].copy()
    if candidates.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    candidates["_oi_sort"] = candidates["open_interest"].fillna(
        -float("inf")
    )
    candidates["_vol_sort"] = candidates["volume"].fillna(-float("inf"))
    candidates = candidates.sort_values(
        by=[
            "trade_date",
            "symbol",
            "_oi_sort",
            "_vol_sort",
            "delivery_year",
            "delivery_month",
            "contract_key",
        ],
        ascending=[True, True, False, False, True, True, True],
        kind="mergesort",
    )
    far = candidates.drop_duplicates(subset=["trade_date", "symbol"], keep="first")
    far_cols = far[
        [
            "trade_date",
            "symbol",
            "contract_key",
            "instrument_id",
            "close",
            "delivery_year",
            "delivery_month",
        ]
    ].rename(
        columns={
            "contract_key": "far_contract_key",
            "instrument_id": "far_instrument_id",
            "close": "far_close",
            "delivery_year": "far_year",
            "delivery_month": "far_month",
        }
    )

    result = near.merge(far_cols, on=["trade_date", "symbol"], how="inner")
    if result.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    result["near_contract_key"] = result["dominant_contract_key"]
    result["near_contract"] = (
        result["near_instrument_id"]
        .fillna(result["dominant_contract"])
        .fillna(result["near_contract_key"])
    )
    result["far_contract"] = result["far_instrument_id"].fillna(
        result["far_contract_key"]
    )

    near_start = _month_start_series(result["near_year"], result["near_month"])
    far_start = _month_start_series(result["far_year"], result["far_month"])
    result["days_between"] = (far_start - near_start).dt.days
    result = result[
        result["days_between"].notna() & (result["days_between"] > 0)
    ].copy()
    if result.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    near_close = result["near_close"].astype("float64")
    far_close = result["far_close"].astype("float64")
    result["roll_yield"] = (
        np.log(near_close) - np.log(far_close)
    ) / (result["days_between"].astype("float64") / 365.0)
    result["trade_date"] = result["trade_date"].dt.normalize()
    result["available_at"] = result["trade_date"] + pd.Timedelta(
        hours=15, minutes=30
    )
    result["source"] = TERM_STRUCTURE_SOURCE

    out = enforce_schema(result, TERM_STRUCTURE_SCHEMA)
    out = out.drop_duplicates(
        subset=TERM_STRUCTURE_PK, keep="last"
    ).reset_index(drop=True)
    out = out.sort_values(
        by=TERM_STRUCTURE_PK, kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    return out


# =============================================================================
# 2. AkShare loaders
# =============================================================================

def _normalize_warehouse_receipts(
    raw_df: pd.DataFrame,
    universe: Any,
    source: str = WAREHOUSE_RECEIPTS_SOURCE,
) -> pd.DataFrame:
    if raw_df is None or not isinstance(raw_df, pd.DataFrame) or raw_df.empty:
        return empty_dataframe(WAREHOUSE_RECEIPTS_SCHEMA)
    df = raw_df.copy()
    symbol_col = _find_col(df, ["var", "symbol", "品种", "品种代码"])
    date_col = _find_col(df, ["date", "trade_date", "日期", "交易日期"])
    if symbol_col is None or date_col is None:
        raise ValueError(
            "futures_receipt frame missing required symbol/date columns: "
            f"{list(raw_df.columns)}"
        )
    receipt_col = _find_col(
        df, ["receipt", "warehouse_receipt", "注册仓单", "仓单数量", "仓单"]
    )
    chg_col = _find_col(
        df, ["receipt_chg", "chg", "warehouse_receipt_chg", "日变化", "仓单变化"]
    )

    raw_symbols = _as_string_series(df[symbol_col])
    out = pd.DataFrame(index=df.index)
    out["trade_date"] = _parse_date_series(df[date_col])
    out["raw_symbol"] = raw_symbols
    if receipt_col is not None:
        out["warehouse_receipt"] = _to_numeric_series(df[receipt_col])
    else:
        out["warehouse_receipt"] = pd.Series(
            float("nan"), index=df.index, dtype="float64"
        )
    if chg_col is not None:
        out["receipt_chg"] = _to_numeric_series(df[chg_col])
    else:
        out["receipt_chg"] = pd.Series(
            float("nan"), index=df.index, dtype="float64"
        )
    out["symbol"] = pd.Series(
        [
            normalize_symbol_code("" if pd.isna(value) else str(value), universe)
            for value in raw_symbols
        ],
        index=df.index,
        dtype="string",
    )

    valid = (
        out["trade_date"].notna()
        & out["raw_symbol"].notna()
        & (out["raw_symbol"] != "")
        & out["symbol"].notna()
        & (out["symbol"] != "")
    ).fillna(False)
    out = out[valid].copy()
    if out.empty:
        return empty_dataframe(WAREHOUSE_RECEIPTS_SCHEMA)
    out["available_at"] = out["trade_date"] + pd.Timedelta(hours=18)
    out["source"] = source
    out = enforce_schema(out, WAREHOUSE_RECEIPTS_SCHEMA)
    out = out.drop_duplicates(
        subset=WAREHOUSE_RECEIPTS_PK, keep="last"
    ).reset_index(drop=True)
    out = out.sort_values(
        by=WAREHOUSE_RECEIPTS_PK, kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    return out


def _normalize_broker_positions(
    raw_df: pd.DataFrame,
    universe: Any,
    source: str = BROKER_POSITIONS_SOURCE,
) -> pd.DataFrame:
    if raw_df is None or not isinstance(raw_df, pd.DataFrame) or raw_df.empty:
        return empty_dataframe(BROKER_POSITIONS_SCHEMA)
    df = raw_df.copy()
    symbol_col = _find_col(df, ["symbol", "contract", "标的合约", "合约"])
    variety_col = _find_col(df, ["variety", "var", "品种", "品种代码"])
    date_col = _find_col(df, ["date", "trade_date", "日期", "交易日期"])
    if date_col is None or (symbol_col is None and variety_col is None):
        raise ValueError(
            "futures_rank_sum_daily frame missing required symbol/date columns: "
            f"{list(raw_df.columns)}"
        )

    if symbol_col is not None:
        row_symbols = _as_string_series(df[symbol_col])
    else:
        row_symbols = _as_string_series(df[variety_col])
    derived_variety = row_symbols.str.extract(r"^([A-Za-z]+)", expand=False)
    derived_variety = derived_variety.fillna(row_symbols)

    if variety_col is not None:
        raw_symbols = _as_string_series(df[variety_col])
        raw_symbols = raw_symbols.mask(
            raw_symbols.isna() | (raw_symbols == ""), derived_variety
        )
    else:
        raw_symbols = derived_variety

    out = pd.DataFrame(index=df.index)
    out["trade_date"] = _parse_date_series(df[date_col])
    out["raw_symbol"] = raw_symbols
    out["symbol"] = pd.Series(
        [
            normalize_symbol_code("" if pd.isna(value) else str(value), universe)
            for value in raw_symbols
        ],
        index=df.index,
        dtype="string",
    )
    out["_row_symbol"] = row_symbols
    out["_is_summary"] = (
        row_symbols.str.casefold() == raw_symbols.str.casefold()
    ).fillna(False)

    metric_aliases = {
        "long_oi_top20": [
            "long_open_interest_top20",
            "long_oi_top20",
            "long_open_interest_top20",
        ],
        "short_oi_top20": [
            "short_open_interest_top20",
            "short_oi_top20",
        ],
        "long_oi_chg_top20": [
            "long_open_interest_chg_top20",
            "long_oi_chg_top20",
        ],
        "short_oi_chg_top20": [
            "short_open_interest_chg_top20",
            "short_oi_chg_top20",
        ],
        "vol_top20": ["vol_top20", "volume_top20"],
    }
    for metric, aliases in metric_aliases.items():
        out[metric] = _coalesce_column(df, aliases, numeric=True)

    valid = (
        out["trade_date"].notna()
        & out["raw_symbol"].notna()
        & (out["raw_symbol"] != "")
        & out["symbol"].notna()
        & (out["symbol"] != "")
    ).fillna(False)
    out = out[valid].copy()
    if out.empty:
        return empty_dataframe(BROKER_POSITIONS_SCHEMA)

    records: list[dict[str, Any]] = []
    for (trade_date, symbol), group in out.groupby(
        ["trade_date", "symbol"], sort=False, dropna=False
    ):
        raw_values = [
            str(value)
            for value in group["raw_symbol"].tolist()
            if pd.notna(value) and str(value) != ""
        ]
        raw_symbol = raw_values[0] if raw_values else str(symbol)
        summary_rows = group[group["_is_summary"]]
        if not summary_rows.empty:
            chosen = summary_rows.iloc[-1]
            aggregation_scope = "variety_total"
            values = {metric: chosen[metric] for metric in _BROKER_METRICS}
        else:
            aggregation_scope = "contract_sum"
            values = {}
            for metric in _BROKER_METRICS:
                metric_values = group[metric].dropna()
                values[metric] = (
                    float(metric_values.sum())
                    if not metric_values.empty
                    else float("nan")
                )

        long_oi = float(values["long_oi_top20"]) if pd.notna(
            values["long_oi_top20"]
        ) else float("nan")
        short_oi = float(values["short_oi_top20"]) if pd.notna(
            values["short_oi_top20"]
        ) else float("nan")
        long_chg = float(values["long_oi_chg_top20"]) if pd.notna(
            values["long_oi_chg_top20"]
        ) else float("nan")
        short_chg = float(values["short_oi_chg_top20"]) if pd.notna(
            values["short_oi_chg_top20"]
        ) else float("nan")
        records.append(
            {
                "trade_date": trade_date,
                "symbol": symbol,
                "raw_symbol": raw_symbol,
                "aggregation_scope": aggregation_scope,
                "long_oi_top20": long_oi,
                "short_oi_top20": short_oi,
                "long_oi_chg_top20": long_chg,
                "short_oi_chg_top20": short_chg,
                "broker_net_long": long_oi - short_oi,
                "broker_net_long_chg": long_chg - short_chg,
                "vol_top20": float(values["vol_top20"])
                if pd.notna(values["vol_top20"])
                else float("nan"),
            }
        )

    if not records:
        return empty_dataframe(BROKER_POSITIONS_SCHEMA)
    out = pd.DataFrame.from_records(records)
    out["available_at"] = out["trade_date"] + pd.Timedelta(hours=18)
    out["source"] = source
    out = enforce_schema(out, BROKER_POSITIONS_SCHEMA)
    out = out.drop_duplicates(
        subset=BROKER_POSITIONS_PK, keep="last"
    ).reset_index(drop=True)
    out = out.sort_values(
        by=BROKER_POSITIONS_PK, kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    return out


def _normalize_spot_basis(
    raw_df: pd.DataFrame,
    universe: Any,
    source: str = SPOT_BASIS_SOURCE,
) -> pd.DataFrame:
    if raw_df is None or not isinstance(raw_df, pd.DataFrame) or raw_df.empty:
        return empty_dataframe(SPOT_BASIS_SCHEMA)
    df = raw_df.copy()
    symbol_col = _find_col(df, ["symbol", "var", "品种", "品种代码"])
    date_col = _find_col(df, ["date", "trade_date", "日期", "交易日期"])
    if symbol_col is None or date_col is None:
        raise ValueError(
            "futures_spot_price_daily frame missing required symbol/date columns: "
            f"{list(raw_df.columns)}"
        )

    raw_symbols = _as_string_series(df[symbol_col])
    out = pd.DataFrame(index=df.index)
    out["trade_date"] = _parse_date_series(df[date_col])
    out["raw_symbol"] = raw_symbols
    out["symbol"] = pd.Series(
        [
            normalize_symbol_code("" if pd.isna(value) else str(value), universe)
            for value in raw_symbols
        ],
        index=df.index,
        dtype="string",
    )

    def numeric_column(aliases: list[str]) -> pd.Series:
        return _coalesce_column(df, aliases, numeric=True)

    def string_column(aliases: list[str]) -> pd.Series:
        return _coalesce_column(df, aliases, numeric=False)

    out["spot_price"] = numeric_column(
        ["spot_price", "sp", "现货价格", "现货价"]
    )
    out["near_contract"] = string_column(
        ["near_contract", "near_symbol", "临近交割合约", "近月合约"]
    )
    out["near_price"] = numeric_column(
        [
            "near_price",
            "near_contract_price",
            "near_price_value",
            "临近交割合约价格",
        ]
    )
    out["dom_contract"] = string_column(
        [
            "dom_contract",
            "dominant_contract",
            "dom_symbol",
            "主力合约",
        ]
    )
    out["dom_price"] = numeric_column(
        [
            "dom_price",
            "dominant_contract_price",
            "dom_price_value",
            "主力合约价格",
        ]
    )
    out["near_basis"] = numeric_column(["near_basis", "近月基差"])
    out["dom_basis"] = numeric_column(["dom_basis", "主力基差"])
    out["near_basis_rate"] = numeric_column(["near_basis_rate", "近月基差率"])
    out["dom_basis_rate"] = numeric_column(["dom_basis_rate", "主力基差率"])

    numeric_cols = [name for name, dtype in SPOT_BASIS_SCHEMA.items() if dtype == "float64"]
    price_cols = ["spot_price", "near_price", "dom_price"]
    out[price_cols] = out[price_cols].replace([float("inf"), float("-inf")], float("nan"))
    spot = out["spot_price"]
    spot_safe = spot.where(spot != 0)
    out["near_basis"] = out["near_basis"].fillna(
        out["near_price"] - spot
    )
    out["dom_basis"] = out["dom_basis"].fillna(
        out["dom_price"] - spot
    )
    out["near_basis_rate"] = out["near_basis_rate"].fillna(
        out["near_price"] / spot_safe - 1.0
    )
    out["dom_basis_rate"] = out["dom_basis_rate"].fillna(
        out["dom_price"] / spot_safe - 1.0
    )

    valid = (
        out["trade_date"].notna()
        & out["raw_symbol"].notna()
        & (out["raw_symbol"] != "")
        & out["symbol"].notna()
        & (out["symbol"] != "")
    ).fillna(False)
    out = out[valid].copy()
    if out.empty:
        return empty_dataframe(SPOT_BASIS_SCHEMA)
    out["available_at"] = out["trade_date"] + pd.Timedelta(hours=18)
    out["source"] = source
    out[numeric_cols] = out[numeric_cols].replace([float("inf"), float("-inf")], float("nan"))
    out = enforce_schema(out, SPOT_BASIS_SCHEMA)
    out = out.drop_duplicates(subset=SPOT_BASIS_PK, keep="last").reset_index(
        drop=True
    )
    out = out.sort_values(
        by=SPOT_BASIS_PK, kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    return out


def _universe_exchange(universe: Any, symbol: str) -> str | None:
    source: Any = universe
    if isinstance(source, Mapping) and "symbols" in source and isinstance(
        source["symbols"], Mapping
    ):
        source = source["symbols"]
    if isinstance(source, Mapping):
        for key, value in source.items():
            if str(key).strip().casefold() == symbol.casefold():
                exchange = getattr(value, "exchange", None)
                if exchange:
                    return str(exchange).strip().upper()
                if isinstance(value, Mapping) and value.get("exchange"):
                    return str(value["exchange"]).strip().upper()
    return None


def _resolve_contract_descriptor(
    contract_code: Any,
    symbol: str,
    trade_date: pd.Timestamp,
    universe: Any,
    contract_meta: pd.DataFrame | None,
) -> tuple[str, tuple[int, int] | None]:
    """Resolve an AkShare contract string to ``(contract_key, (year, month))``."""
    if contract_code is None or pd.isna(contract_code):
        return "", None
    text = str(contract_code).strip()
    if not text:
        return "", None
    key_map, inst_to_key, inst_map = _build_meta_lookups(contract_meta)
    if text in key_map:
        return text, key_map[text]
    if text in inst_to_key:
        return inst_to_key[text], inst_map.get(text)
    if text in inst_map:
        return text, inst_map[text]

    exchange = _universe_exchange(universe, symbol)
    instrument = text
    if "." in text:
        prefix, _, rest = text.partition(".")
        if prefix.upper() in {"SHFE", "DCE", "CZCE", "INE", "GFEX"}:
            exchange = prefix.upper()
            instrument = f"{exchange}.{rest}"
    elif exchange:
        instrument = f"{exchange}.{text}"

    delivery: tuple[int, int] | None = None
    if exchange:
        try:
            delivery = parse_contract_delivery(
                instrument,
                exchange,
                min_trade_date=trade_date - pd.Timedelta(days=500),
                max_trade_date=trade_date,
            )
        except Exception:
            delivery = None
    if delivery is None:
        match = re.search(r"(\d{4})(\d{2})$", re.sub(r"\D", "", text))
        if match:
            year = 2000 + int(match.group(1))
            month = int(match.group(2))
            if 1 <= month <= 12:
                delivery = (year, month)
    if delivery is None:
        return text, None
    year, month = delivery
    if exchange:
        key = make_contract_key(exchange, symbol, year, month)
    else:
        key = f"{symbol}.{year:04d}{month:02d}"
    return key, (year, month)


def _normalize_ak_term_supplement(
    raw_df: pd.DataFrame,
    symbol: str,
    universe: Any,
    contract_meta: pd.DataFrame | None,
    source: str = AK_TERM_SUPPLEMENT_SOURCE,
) -> pd.DataFrame:
    """Best-effort normalization of AkShare roll-yield supplement frames."""
    if raw_df is None or not isinstance(raw_df, pd.DataFrame) or raw_df.empty:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)
    df = raw_df.copy().reset_index()

    if {"near_contract_key", "far_contract_key", "days_between", "roll_yield"}.issubset(
        df.columns
    ):
        out = df.copy()
        if "trade_date" not in out.columns:
            date_col = _find_col(
                out, ["date", "Date", "index", "level_0", "日期"]
            )
            if date_col is None:
                return empty_dataframe(TERM_STRUCTURE_SCHEMA)
            out["trade_date"] = _parse_date_series(out[date_col])
        else:
            out["trade_date"] = _parse_date_series(out["trade_date"])
        if "symbol" not in out.columns:
            out["symbol"] = symbol
        else:
            out["symbol"] = out["symbol"].fillna(symbol)
        if "available_at" not in out.columns:
            out["available_at"] = out["trade_date"] + pd.Timedelta(
                hours=15, minutes=30
            )
        if "source" not in out.columns:
            out["source"] = source
        return enforce_schema(out, TERM_STRUCTURE_SCHEMA)

    date_col = _find_col(df, ["date", "Date", "index", "level_0", "日期"])
    if date_col is not None:
        trade_dates = _parse_date_series(df[date_col])
    else:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    roll_col = _find_col(df, ["roll_yield", "roll_yield_rate", "展期收益率"])
    near_col = _find_col(df, ["near_by", "near_contract", "near_symbol"])
    far_col = _find_col(df, ["deferred", "far_contract", "far_symbol"])
    if roll_col is None or near_col is None or far_col is None:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)

    records: list[dict[str, Any]] = []
    for idx in df.index:
        trade_date = trade_dates.loc[idx]
        if pd.isna(trade_date):
            continue
        near_code = df.at[idx, near_col]
        far_code = df.at[idx, far_col]
        near_key, near_delivery = _resolve_contract_descriptor(
            near_code, symbol, trade_date, universe, contract_meta
        )
        far_key, far_delivery = _resolve_contract_descriptor(
            far_code, symbol, trade_date, universe, contract_meta
        )
        if near_delivery is None or far_delivery is None:
            continue
        near_start = delivery_month_start(*near_delivery)
        far_start = delivery_month_start(*far_delivery)
        days_between = int((far_start - near_start).days)
        if days_between <= 0:
            continue
        roll_yield = pd.to_numeric(
            pd.Series([df.at[idx, roll_col]]), errors="coerce"
        ).iloc[0]
        if pd.isna(roll_yield):
            continue
        near_close = (
            pd.to_numeric(
                pd.Series([df.at[idx, "near_close"]])
                if "near_close" in df.columns
                else pd.Series([float("nan")]),
                errors="coerce",
            ).iloc[0]
        )
        far_close = (
            pd.to_numeric(
                pd.Series([df.at[idx, "far_close"]])
                if "far_close" in df.columns
                else pd.Series([float("nan")]),
                errors="coerce",
            ).iloc[0]
        )
        records.append(
            {
                "trade_date": trade_date,
                "symbol": symbol,
                "near_contract_key": near_key,
                "near_contract": str(near_code),
                "far_contract_key": far_key,
                "far_contract": str(far_code),
                "near_close": near_close,
                "far_close": far_close,
                "days_between": days_between,
                "roll_yield": float(roll_yield),
                "available_at": trade_date + pd.Timedelta(hours=15, minutes=30),
                "source": source,
            }
        )
    if not records:
        return empty_dataframe(TERM_STRUCTURE_SCHEMA)
    out = pd.DataFrame.from_records(records)
    return enforce_schema(out, TERM_STRUCTURE_SCHEMA)


class AltDataLoader:
    """Alternative-data synchronizer with offline-injectable AkShare client."""

    def __init__(
        self,
        processed_dir: str | Path = PROCESSED_DATA_DIR,
        universe: Any = None,
        ak_module: Any = None,
        max_retries: int = 3,
        retry_delay: float = 1.0,
    ) -> None:
        self.processed_dir = Path(processed_dir)
        self.alt_dir = self.processed_dir / "alt"
        self.universe = universe if universe is not None else load_universe()
        self._ak_module = ak_module
        self.max_retries = max(1, int(max_retries))
        self.retry_delay = max(0.0, float(retry_delay))
        self.errors: list[dict[str, Any]] = []

    @property
    def ak_module(self) -> Any:
        if self._ak_module is None:
            import importlib

            self._ak_module = importlib.import_module("akshare")
        return self._ak_module

    @ak_module.setter
    def ak_module(self, value: Any) -> None:
        self._ak_module = value

    @property
    def term_structure_path(self) -> Path:
        return self.alt_dir / "term_structure.parquet"

    @property
    def warehouse_receipts_path(self) -> Path:
        return self.alt_dir / "warehouse_receipts.parquet"

    @property
    def broker_positions_path(self) -> Path:
        return self.alt_dir / "broker_positions.parquet"

    @property
    def spot_basis_path(self) -> Path:
        return self.alt_dir / "spot_basis.parquet"

    # ------------------------------------------------------------------ utils

    def _record_error(self, source: str, error: Any, **context: Any) -> None:
        entry: dict[str, Any] = {
            "source": source,
            "error": str(error),
        }
        for key, value in context.items():
            if value is not None:
                entry[key] = value
        self.errors.append(entry)
        logger.warning(
            "Alternative-data error [%s] %s: %s",
            source,
            context or "",
            error,
        )

    def _universe_symbols(self) -> list[str]:
        source: Any = self.universe
        if isinstance(source, Mapping):
            if "symbols" in source and isinstance(source["symbols"], Mapping):
                source = source["symbols"]
            return [str(key).strip() for key in source.keys() if str(key).strip()]
        symbols: list[str] = []
        try:
            for item in source or []:
                if isinstance(item, str):
                    code = item.strip()
                elif hasattr(item, "code"):
                    code = str(getattr(item, "code")).strip()
                else:
                    code = str(item).strip()
                if code:
                    symbols.append(code)
        except TypeError:
            pass
        return symbols

    def _resolve_symbols(self, symbols: Any) -> list[str]:
        if symbols is None:
            return self._universe_symbols()
        if isinstance(symbols, str):
            parts = [
                part for part in re.split(r"[,\s]+", symbols.strip()) if part
            ]
        else:
            try:
                parts = []
                for item in symbols:
                    if item is None:
                        continue
                    text = str(item).strip()
                    if text:
                        parts.append(text)
            except TypeError:
                parts = []
        out: list[str] = []
        for part in parts:
            canonical = normalize_symbol_code(part, self.universe)
            if canonical and canonical not in out:
                out.append(canonical)
        if not out:
            return self._universe_symbols()
        return out

    @staticmethod
    def _symbols_to_api_csv(symbols: list[str]) -> str:
        out: list[str] = []
        for symbol in symbols:
            code = str(symbol).strip().upper()
            if code and code not in out:
                out.append(code)
        return ",".join(out)

    @staticmethod
    def _filter_to_symbols(
        df: pd.DataFrame,
        symbols: list[str],
        schema: dict[str, str],
    ) -> pd.DataFrame:
        if df is None or df.empty or not symbols:
            return df if df is not None else empty_dataframe(schema)
        allowed = {str(symbol) for symbol in symbols}
        mask = df["symbol"].astype("string").isin(allowed).fillna(False)
        filtered = df[mask].reset_index(drop=True)
        if filtered.empty:
            return empty_dataframe(schema)
        return filtered

    @staticmethod
    def _resolve_dates(
        start_date: Any,
        end_date: Any,
        *,
        default_days: int = 90,
    ) -> tuple[pd.Timestamp, pd.Timestamp]:
        end = (
            _parse_scalar_date(end_date, field_name="end_date")
            if end_date is not None
            else pd.Timestamp.today().normalize()
        )
        if end is None:
            end = pd.Timestamp.today().normalize()
        if start_date is not None:
            start = _parse_scalar_date(start_date, field_name="start_date")
            if start is None:
                start = end - pd.Timedelta(days=default_days - 1)
        else:
            start = end - pd.Timedelta(days=default_days - 1)
        if start > end:
            raise ValueError(
                f"start_date {start.date()} is after end_date {end.date()}"
            )
        return start, end

    @staticmethod
    def _validate_chunk_days(chunk_days: Any) -> int:
        try:
            value = int(chunk_days)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"chunk_days must be a positive integer: {chunk_days!r}") from exc
        if value <= 0:
            raise ValueError(f"chunk_days must be > 0, got {chunk_days!r}")
        return value

    def _call_with_retry(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        attempts = max(1, int(self.max_retries))
        last_exc: Exception | None = None
        name = getattr(func, "__name__", repr(func))
        for attempt in range(attempts):
            try:
                with warnings.catch_warnings():
                    warnings.filterwarnings(
                        "ignore",
                        message=r".*(非交易日|non[-_ ]?trading).*",
                        category=UserWarning,
                    )
                    return func(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 - retried and recorded
                last_exc = exc
                if attempt >= attempts - 1:
                    break
                delay = self.retry_delay * (2 ** attempt)
                logger.warning(
                    "AkShare call %s failed (attempt %d/%d): %s; retrying in %.2fs",
                    name,
                    attempt + 1,
                    attempts,
                    exc,
                    delay,
                )
                if delay > 0:
                    time.sleep(delay)
        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"AkShare call {name} failed without an exception")

    def _fetch_chunks(
        self,
        method_name: str,
        symbols: list[str],
        start_date: Any,
        end_date: Any,
        chunk_days: int,
        source_name: str,
    ) -> pd.DataFrame:
        chunk_size = self._validate_chunk_days(chunk_days)
        start, end = self._resolve_dates(start_date, end_date)
        symbols_upper = self._symbols_to_api_csv(symbols)
        symbol_batches = [symbols_upper]
        if "," in symbols_upper:
            symbol_batches.extend(symbols_upper.split(","))

        try:
            ak = self.ak_module
        except Exception as exc:  # noqa: BLE001 - optional dependency
            self._record_error(source_name, exc)
            return pd.DataFrame()
        func = getattr(ak, method_name, None)
        if func is None or not callable(func):
            self._record_error(
                source_name,
                AttributeError(f"AkShare module lacks callable {method_name!r}"),
            )
            return pd.DataFrame()

        frames: list[pd.DataFrame] = []
        for chunk_start, chunk_end in _iter_date_chunks(
            start, end, chunk_size
        ):
            start_text = chunk_start.strftime("%Y%m%d")
            end_text = chunk_end.strftime("%Y%m%d")
            for batch in symbol_batches:
                try:
                    raw = self._call_with_retry(
                        func, start_text, end_text, symbols=batch
                    )
                    if not isinstance(raw, pd.DataFrame):
                        raw = pd.DataFrame(raw)
                except Exception as exc:  # noqa: BLE001 - isolate failed symbols
                    if batch != symbols_upper or len(symbol_batches) == 1:
                        self._record_error(
                            source_name,
                            exc,
                            chunk_start=start_text,
                            chunk_end=end_text,
                            symbols=batch,
                        )
                    continue
                if not raw.empty:
                    frames.append(raw.copy())
                if batch == symbols_upper:
                    break

        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def _local_dominant_bounds(
        self,
    ) -> tuple[pd.Timestamp | None, pd.Timestamp | None]:
        path = self.processed_dir / "dominant_map.parquet"
        try:
            dominant = read_parquet_or_empty(path, DOMINANT_MAP_SCHEMA)
        except Exception as exc:  # noqa: BLE001
            self._record_error("dominant_map", exc)
            return None, None
        if dominant.empty or "trade_date" not in dominant.columns:
            return None, None
        dates = _parse_date_series(dominant["trade_date"]).dropna()
        if dates.empty:
            return None, None
        return dates.min(), dates.max()

    def _resolve_sync_all_dates(
        self,
        start_date: Any,
        end_date: Any,
    ) -> tuple[pd.Timestamp, pd.Timestamp]:
        local_min, local_max = self._local_dominant_bounds()
        if end_date is not None:
            end = _parse_scalar_date(end_date, field_name="end_date")
        elif local_max is not None:
            end = local_max
        else:
            end = pd.Timestamp.today().normalize()
        if end is None:
            end = pd.Timestamp.today().normalize()
        if start_date is not None:
            start = _parse_scalar_date(start_date, field_name="start_date")
        elif local_min is not None:
            start = local_min
        else:
            start = end - pd.Timedelta(days=89)
        if start is None:
            start = end - pd.Timedelta(days=89)
        if start > end:
            raise ValueError(
                f"start_date {start.date()} is after end_date {end.date()}"
            )
        return start, end

    # ------------------------------------------------------------ term structure

    def _supplement_term_structure(
        self,
        symbols: list[str],
        start_date: Any,
        end_date: Any,
        contract_meta: pd.DataFrame | None,
    ) -> pd.DataFrame:
        if not symbols:
            return empty_dataframe(TERM_STRUCTURE_SCHEMA)
        try:
            ak = self.ak_module
        except Exception as exc:  # noqa: BLE001
            self._record_error("term_structure_supplement", exc)
            return empty_dataframe(TERM_STRUCTURE_SCHEMA)
        func = getattr(ak, "futures_roll_yield_bar", None)
        if func is None or not callable(func):
            self._record_error(
                "term_structure_supplement",
                AttributeError(
                    "AkShare module lacks callable 'futures_roll_yield_bar'"
                ),
            )
            return empty_dataframe(TERM_STRUCTURE_SCHEMA)

        start, end = self._resolve_dates(start_date, end_date)
        frames: list[pd.DataFrame] = []
        for symbol in symbols:
            try:
                raw = self._call_with_retry(
                    func,
                    type_method="date",
                    symbol=str(symbol).upper(),
                    start_date=start.strftime("%Y%m%d"),
                    end_date=end.strftime("%Y%m%d"),
                )
                if raw is None:
                    continue
                if not isinstance(raw, pd.DataFrame):
                    raw = pd.DataFrame(raw)
                if raw.empty:
                    continue
                normalized = _normalize_ak_term_supplement(
                    raw,
                    str(symbol),
                    self.universe,
                    contract_meta,
                )
                if normalized is not None and not normalized.empty:
                    frames.append(normalized)
            except Exception as exc:  # noqa: BLE001
                self._record_error(
                    "term_structure_supplement", exc, symbol=symbol
                )
        if not frames:
            return empty_dataframe(TERM_STRUCTURE_SCHEMA)
        out = pd.concat(frames, ignore_index=True)
        out = enforce_schema(out, TERM_STRUCTURE_SCHEMA)
        out = out.drop_duplicates(
            subset=TERM_STRUCTURE_PK, keep="last"
        ).reset_index(drop=True)
        return out

    def sync_term_structure(
        self,
        raw_dir: str | Path = RAW_DATA_DIR,
        symbols: Any = None,
        use_ak_supplement: bool = False,
        start_date: Any = None,
        end_date: Any = None,
    ) -> pd.DataFrame:
        """Compute and upsert local term structure, optionally AkShare-supplemented."""
        raw_path = Path(raw_dir)
        daily_dir = raw_path / "daily"
        dominant_path = self.processed_dir / "dominant_map.parquet"

        start = (
            _parse_scalar_date(start_date, field_name="start_date")
            if start_date is not None
            else None
        )
        end = (
            _parse_scalar_date(end_date, field_name="end_date")
            if end_date is not None
            else None
        )
        if start is not None and end is not None and start > end:
            raise ValueError(
                f"start_date {start.date()} is after end_date {end.date()}"
            )

        try:
            dominant = read_parquet_or_empty(
                dominant_path, DOMINANT_MAP_SCHEMA
            )
        except Exception as exc:  # noqa: BLE001
            self._record_error("term_structure", exc)
            dominant = empty_dataframe(DOMINANT_MAP_SCHEMA)
        if not dominant.empty and "trade_date" in dominant.columns:
            dominant = dominant.copy()
            dominant["trade_date"] = _parse_date_series(
                dominant["trade_date"]
            )
            if start is not None:
                dominant = dominant[dominant["trade_date"] >= start]
            if end is not None:
                dominant = dominant[dominant["trade_date"] <= end]

        try:
            if (raw_path / "contract_meta.parquet").exists():
                contract_meta: pd.DataFrame | None = read_parquet_or_empty(
                    raw_path / "contract_meta.parquet", CONTRACT_META_SCHEMA
                )
            else:
                contract_meta = None
        except Exception as exc:  # noqa: BLE001
            self._record_error("term_structure", exc)
            contract_meta = None

        if symbols is None:
            candidates = self._universe_symbols()
            if daily_dir.exists():
                existing = {p.stem for p in daily_dir.glob("*.parquet")}
                candidates = [sym for sym in candidates if sym in existing]
                for extra in sorted(existing):
                    if extra not in candidates:
                        candidates.append(extra)
            if not candidates and daily_dir.exists():
                candidates = sorted(p.stem for p in daily_dir.glob("*.parquet"))
        else:
            candidates = self._resolve_symbols(symbols)

        frames: list[pd.DataFrame] = []
        local_symbols: set[str] = set()
        if not dominant.empty:
            for symbol in candidates:
                daily_path = daily_dir / f"{symbol}.parquet"
                if not daily_path.exists():
                    continue
                try:
                    raw_daily = read_parquet_or_empty(
                        daily_path, RAW_DAILY_SCHEMA
                    )
                    if raw_daily.empty:
                        continue
                    if start is not None or end is not None:
                        raw_daily = raw_daily.copy()
                        raw_daily["trade_date"] = _parse_date_series(
                            raw_daily["trade_date"]
                        )
                        if start is not None:
                            raw_daily = raw_daily[
                                raw_daily["trade_date"] >= start
                            ]
                        if end is not None:
                            raw_daily = raw_daily[
                                raw_daily["trade_date"] <= end
                            ]
                    dom_subset = dominant[
                        dominant["symbol"].astype("string") == str(symbol)
                    ]
                    if dom_subset.empty:
                        continue
                    computed = compute_term_structure_from_chain(
                        raw_daily, dom_subset, contract_meta
                    )
                    if not computed.empty:
                        frames.append(computed)
                        local_symbols.add(str(symbol))
                except Exception as exc:  # noqa: BLE001
                    self._record_error(
                        "term_structure", exc, symbol=symbol
                    )

        if use_ak_supplement:
            missing_symbols = [
                sym for sym in candidates if sym not in local_symbols
            ]
            if missing_symbols:
                supplement = self._supplement_term_structure(
                    missing_symbols,
                    start_date,
                    end_date,
                    contract_meta,
                )
                if not supplement.empty:
                    frames.append(supplement)

        if frames:
            incoming = pd.concat(frames, ignore_index=True)
        else:
            incoming = empty_dataframe(TERM_STRUCTURE_SCHEMA)

        merged = upsert_parquet(
            self.term_structure_path,
            incoming,
            TERM_STRUCTURE_PK,
            TERM_STRUCTURE_SCHEMA,
        )
        return merged

    # -------------------------------------------------------- warehouse receipts

    def sync_warehouse_receipts(
        self,
        symbols: Any,
        start_date: Any,
        end_date: Any,
        chunk_days: int = 90,
    ) -> pd.DataFrame:
        resolved_symbols = self._resolve_symbols(symbols)
        raw = self._fetch_chunks(
            "futures_receipt",
            resolved_symbols,
            start_date,
            end_date,
            chunk_days,
            "warehouse_receipts",
        )
        frames: list[pd.DataFrame] = []
        if not raw.empty:
            try:
                normalized = _normalize_warehouse_receipts(
                    raw, self.universe
                )
                normalized = self._filter_to_symbols(
                    normalized, resolved_symbols, WAREHOUSE_RECEIPTS_SCHEMA
                )
                if not normalized.empty:
                    frames.append(normalized)
            except Exception as exc:  # noqa: BLE001
                self._record_error("warehouse_receipts", exc)
        incoming = (
            pd.concat(frames, ignore_index=True)
            if frames
            else empty_dataframe(WAREHOUSE_RECEIPTS_SCHEMA)
        )
        return upsert_parquet(
            self.warehouse_receipts_path,
            incoming,
            WAREHOUSE_RECEIPTS_PK,
            WAREHOUSE_RECEIPTS_SCHEMA,
        )

    # ----------------------------------------------------------- broker positions

    def sync_broker_positions(
        self,
        symbols: Any,
        start_date: Any,
        end_date: Any,
        chunk_days: int = 90,
    ) -> pd.DataFrame:
        resolved_symbols = self._resolve_symbols(symbols)
        raw = self._fetch_chunks(
            "futures_rank_sum_daily",
            resolved_symbols,
            start_date,
            end_date,
            chunk_days,
            "broker_positions",
        )
        frames: list[pd.DataFrame] = []
        if not raw.empty:
            try:
                normalized = _normalize_broker_positions(raw, self.universe)
                normalized = self._filter_to_symbols(
                    normalized, resolved_symbols, BROKER_POSITIONS_SCHEMA
                )
                if not normalized.empty:
                    frames.append(normalized)
            except Exception as exc:  # noqa: BLE001
                self._record_error("broker_positions", exc)
        incoming = (
            pd.concat(frames, ignore_index=True)
            if frames
            else empty_dataframe(BROKER_POSITIONS_SCHEMA)
        )
        return upsert_parquet(
            self.broker_positions_path,
            incoming,
            BROKER_POSITIONS_PK,
            BROKER_POSITIONS_SCHEMA,
        )

    # ---------------------------------------------------------------- spot basis

    def sync_spot_basis(
        self,
        symbols: Any,
        start_date: Any,
        end_date: Any,
        chunk_days: int = 90,
    ) -> pd.DataFrame:
        resolved_symbols = self._resolve_symbols(symbols)
        raw = self._fetch_chunks(
            "futures_spot_price_daily",
            resolved_symbols,
            start_date,
            end_date,
            chunk_days,
            "spot_basis",
        )
        frames: list[pd.DataFrame] = []
        if not raw.empty:
            try:
                normalized = _normalize_spot_basis(raw, self.universe)
                normalized = self._filter_to_symbols(
                    normalized, resolved_symbols, SPOT_BASIS_SCHEMA
                )
                if not normalized.empty:
                    frames.append(normalized)
            except Exception as exc:  # noqa: BLE001
                self._record_error("spot_basis", exc)
        incoming = (
            pd.concat(frames, ignore_index=True)
            if frames
            else empty_dataframe(SPOT_BASIS_SCHEMA)
        )
        return upsert_parquet(
            self.spot_basis_path,
            incoming,
            SPOT_BASIS_PK,
            SPOT_BASIS_SCHEMA,
        )

    # -------------------------------------------------------------------- sync all

    def sync_all(
        self,
        raw_dir: str | Path = RAW_DATA_DIR,
        symbols: Any = None,
        start_date: Any = None,
        end_date: Any = None,
        include_ak: bool = True,
        incremental: bool = False,
    ) -> dict[str, Any]:
        """Synchronize all four alternative-data tables with graceful degradation."""
        self.errors = []
        resolved_symbols = self._resolve_symbols(symbols)
        summary: dict[str, Any] = {}

        try:
            summary["term_structure"] = self.sync_term_structure(
                raw_dir=raw_dir,
                symbols=resolved_symbols,
                use_ak_supplement=False,
                start_date=start_date,
                end_date=end_date,
            )
        except Exception as exc:  # noqa: BLE001
            self._record_error("term_structure", exc)
            summary["term_structure"] = empty_dataframe(
                TERM_STRUCTURE_SCHEMA
            )

        table_specs = (
            ("warehouse_receipts", self.sync_warehouse_receipts, WAREHOUSE_RECEIPTS_SCHEMA),
            ("broker_positions", self.sync_broker_positions, BROKER_POSITIONS_SCHEMA),
            ("spot_basis", self.sync_spot_basis, SPOT_BASIS_SCHEMA),
        )
        if include_ak:
            try:
                ak_start, ak_end = self._resolve_sync_all_dates(
                    start_date, end_date
                )
            except Exception as exc:  # noqa: BLE001
                self._record_error("sync_all_dates", exc)
                ak_start, ak_end = None, None
            for name, sync_method, schema in table_specs:
                try:
                    if ak_start is None or ak_end is None:
                        raise ValueError(
                            "Unable to resolve a valid AkShare date range"
                        )
                    table_start = ak_start
                    if incremental and resolved_symbols:
                        local = read_parquet_or_empty(self.alt_dir / f"{name}.parquet", schema)
                        local = local.loc[local["trade_date"] <= ak_end]
                        latest = local.groupby("symbol")["trade_date"].max().reindex(resolved_symbols)
                        if latest.notna().all():
                            # Give each symbol a five-day revision buffer, including lagging feeds.
                            table_start = max(ak_start, latest.min() - pd.Timedelta(days=5))
                    summary[name] = sync_method(resolved_symbols, table_start, ak_end)
                except Exception as exc:  # noqa: BLE001
                    self._record_error(name, exc)
                    summary[name] = empty_dataframe(schema)
        else:
            for name, _, schema in table_specs:
                summary[name] = empty_dataframe(schema)

        summary["errors"] = list(self.errors)
        return summary
