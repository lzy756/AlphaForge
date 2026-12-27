"""Daily financial macro anchors for AlphaForge Phase 3.0.

This module owns the ``macro_anchors.parquet`` contract:

* :data:`MACRO_ANCHORS_SCHEMA` / :data:`MACRO_ANCHORS_PK` -- exact column
  names, dtypes and primary key.
* :func:`fetch_sina_dxy_daily` -- parse the Sina DINIW JSONP day-K endpoint.
* :func:`align_macro_anchors` -- pure, deterministic alignment to the domestic
  futures trading calendar with strict DXY lag (``dxy_source_date < trade_date``).
* :class:`MacroAnchorLoader` -- lazy AkShare fetcher with 365-day ChinaBond
  chunking, retries, injectable Mock sources and atomic Parquet writes.

No network access occurs at import time or in the pure alignment function.
"""
from __future__ import annotations

import datetime as _dt
import inspect
import logging
import re
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from alphaforge.config import PROCESSED_DATA_DIR
from alphaforge.data.schemas import (
    Schema,
    PKCols,
    empty_dataframe,
    enforce_schema,
    read_parquet_or_empty,
    write_parquet_atomic,
)

logger = logging.getLogger(__name__)

MACRO_ANCHORS_SCHEMA: Schema = {
    "trade_date": "datetime64[ns]",
    "cn_10y_yield": "float64",
    "cn_1y_yield": "float64",
    "cn_10y_1y_spread": "float64",
    "usdcny": "float64",
    "usdcny_ret": "float64",
    "dxy_lag1": "float64",
    "dxy_lag1_ret": "float64",
    "dxy_source_date": "datetime64[ns]",
    "hs300_close": "float64",
    "hs300_ret": "float64",
    "zz500_close": "float64",
    "zz500_ret": "float64",
    "available_at": "datetime64[ns]",
    "source": "string",
}
MACRO_ANCHORS_PK: PKCols = ["trade_date"]

MACRO_ANCHORS_SOURCE = "chinabond+safe+sina"
SINA_DXY_URL = (
    "https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/"
    "var%20_DINIW=/NewForexService.getDayKLine?symbol=DINIW"
)

__all__ = [
    "MACRO_ANCHORS_PK",
    "MACRO_ANCHORS_SCHEMA",
    "MacroAnchorLoader",
    "align_macro_anchors",
    "fetch_sina_dxy_daily",
]

_NUMBER_TOKEN = r"[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?"
_DXY_RECORD_RE = re.compile(
    r"(\d{4}-\d{2}-\d{2})\s*,\s*"
    + _NUMBER_TOKEN
    + r"\s*,\s*"
    + _NUMBER_TOKEN
    + r"\s*,\s*"
    + _NUMBER_TOKEN
    + r"\s*,\s*("
    + _NUMBER_TOKEN
    + r")"
)


# =============================================================================
# 1. Parsing and normalisation helpers
# =============================================================================

def _parse_scalar_date(value: Any, *, field_name: str = "date") -> pd.Timestamp:
    """Parse a scalar date-like value to a naive midnight Timestamp."""
    if not isinstance(value, (str, _dt.date, np.datetime64)):
        raise ValueError(f"Invalid {field_name}: {value!r}")
    try:
        ts = pd.Timestamp(value.strip() if isinstance(value, str) else value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid {field_name}: {value!r}") from exc
    if pd.isna(ts):
        raise ValueError(f"Invalid {field_name}: {value!r}")
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Shanghai").tz_localize(None)
    return ts.normalize()


def _parse_date_series(values: Any) -> pd.Series:
    """Parse mixed date-like values as Shanghai-local calendar days."""
    series = values if isinstance(values, pd.Series) else pd.Series(values)
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        dt = series
        if isinstance(dt.dtype, pd.DatetimeTZDtype):
            dt = dt.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
        return dt.astype("datetime64[ns]").dt.normalize()

    text = series.astype("string").str.strip()
    text = text.str.replace(r"^(\d{8})\.0+$", r"\1", regex=True)
    is_date8 = text.str.fullmatch(r"\d{8}").fillna(False).astype(bool)
    aware = (
        text.str.contains(r"[T ].*(?:Z|UTC|GMT|[+-]\d{2}:?\d{2})$", case=False, na=False)
        .fillna(False)
        .astype(bool)
    )
    dt = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    if bool(is_date8.any()):
        dt.loc[is_date8] = pd.to_datetime(
            text[is_date8], format="%Y%m%d", errors="coerce"
        )
    rest = ~is_date8
    if bool(rest.any()):
        rest_text = text[rest]
        rest_aware = aware[rest]
        parsed_rest = pd.to_datetime(
            rest_text.where(~rest_aware), format="mixed", errors="coerce"
        )
        if bool(rest_aware.any()):
            utc = pd.to_datetime(
                rest_text[rest_aware], format="mixed", errors="coerce", utc=True
            )
            parsed_rest.loc[rest_aware] = (
                utc.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
            )
        dt.loc[rest] = parsed_rest
    return dt.astype("datetime64[ns]").dt.normalize()


def _to_numeric(values: Any, *, positive: bool = False) -> pd.Series:
    """Coerce a Series/list to float64, tolerating commas and dash markers."""
    series = values if isinstance(values, pd.Series) else pd.Series(values)
    if series.empty:
        return pd.Series([], index=series.index, dtype="float64")
    if pd.api.types.is_numeric_dtype(series.dtype) and not pd.api.types.is_bool_dtype(
        series.dtype
    ):
        numbers = pd.to_numeric(series, errors="coerce").astype("float64")
    else:
        text = series.astype("string").str.strip().str.replace(",", "", regex=False)
        numbers = pd.to_numeric(text, errors="coerce").astype("float64")
    valid = np.isfinite(numbers)
    if positive:
        valid &= numbers > 0
    return numbers.where(valid)


def _find_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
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


def _normalize_trade_dates(values: Any) -> pd.DatetimeIndex:
    """Return ascending, unique, midnight-normalised trade dates."""
    if values is None:
        return pd.DatetimeIndex([], dtype="datetime64[ns]")
    if isinstance(values, (int, float, np.integer, np.floating)):
        raise ValueError(f"Invalid trade_dates: {values!r}")
    if isinstance(values, (str, bytes, pd.Timestamp, _dt.datetime, _dt.date)):
        values = [values]
    elif not isinstance(values, (pd.Series, pd.Index, list, tuple, np.ndarray)):
        try:
            values = list(values)
        except TypeError:
            values = [values]
    if isinstance(values, pd.Series):
        parsed = _parse_date_series(values)
    else:
        parsed = _parse_date_series(pd.Series(list(values)))
    if parsed.isna().any():
        raise ValueError("trade_dates contains invalid dates")
    if parsed.empty:
        return pd.DatetimeIndex([], dtype="datetime64[ns]")
    unique = pd.DatetimeIndex(parsed).unique().sort_values()
    return pd.DatetimeIndex(unique).astype("datetime64[ns]")


def _empty_frame(columns: dict[str, str]) -> pd.DataFrame:
    return pd.DataFrame({name: pd.Series(dtype=dtype) for name, dtype in columns.items()})


def _align_value_series(
    dates: pd.DatetimeIndex,
    source_dates: pd.Series,
    source_values: pd.Series,
    ffill_limit: int,
) -> pd.Series:
    """Reindex source values onto ``dates`` and forward-fill at most ``ffill_limit``."""
    if len(dates) == 0:
        return pd.Series([], index=dates, dtype="float64")
    if len(source_dates) == 0 or len(source_values) == 0:
        return pd.Series(float("nan"), index=dates, dtype="float64")
    frame = pd.DataFrame(
        {
            "date": _parse_date_series(source_dates).reset_index(drop=True),
            "value": _to_numeric(source_values).reset_index(drop=True),
        }
    )
    frame = frame.dropna(subset=["date"])
    if frame.empty:
        return pd.Series(float("nan"), index=dates, dtype="float64")
    frame = frame.drop_duplicates(subset=["date"], keep="last")
    frame = frame.sort_values("date", kind="mergesort")
    series = frame.set_index("date")["value"].reindex(dates)
    if ffill_limit > 0:
        series = series.ffill(limit=ffill_limit)
    return series.astype("float64")


# =============================================================================
# 2. Source frame extraction
# =============================================================================

def _extract_bond_yields(
    cn_bond_df: pd.DataFrame | None,
) -> pd.DataFrame:
    columns = {
        "date": "datetime64[ns]",
        "cn_1y_yield": "float64",
        "cn_10y_yield": "float64",
    }
    if not isinstance(cn_bond_df, pd.DataFrame) or cn_bond_df.empty:
        return _empty_frame(columns)
    frame = cn_bond_df.copy()
    date_col = _find_col(frame, ("日期", "date", "trade_date"))
    if date_col is None:
        if isinstance(frame.index, pd.DatetimeIndex):
            frame = frame.reset_index()
            date_col = frame.columns[0]
        else:
            return _empty_frame(columns)
    one_col = _find_col(frame, ("1年", "1y", "cn_1y_yield", "1Y"))
    ten_col = _find_col(frame, ("10年", "10y", "cn_10y_yield", "10Y"))
    if one_col is None and ten_col is None:
        return _empty_frame(columns)
    curve_col = _find_col(frame, ("曲线名称", "curve_name", "curve"))
    if curve_col is not None:
        curve_text = frame[curve_col].astype("string").str.strip()
        mask = (curve_text == "中债国债收益率曲线").fillna(False).astype(bool)
        frame = frame.loc[mask]
    if frame.empty:
        return _empty_frame(columns)
    if one_col is not None:
        one_y = _to_numeric(frame[one_col])
    else:
        one_y = pd.Series(float("nan"), index=frame.index, dtype="float64")
    if ten_col is not None:
        ten_y = _to_numeric(frame[ten_col])
    else:
        ten_y = pd.Series(float("nan"), index=frame.index, dtype="float64")
    return pd.DataFrame(
        {
            "date": _parse_date_series(frame[date_col]).reset_index(drop=True),
            "cn_1y_yield": one_y.reset_index(drop=True),
            "cn_10y_yield": ten_y.reset_index(drop=True),
        }
    )


def _extract_usdcny(fx_df: pd.DataFrame | None) -> pd.DataFrame:
    columns = {"date": "datetime64[ns]", "usdcny": "float64"}
    if not isinstance(fx_df, pd.DataFrame) or fx_df.empty:
        return _empty_frame(columns)
    frame = fx_df.copy()
    date_col = _find_col(frame, ("日期", "date", "trade_date"))
    if date_col is None:
        if isinstance(frame.index, pd.DatetimeIndex):
            frame = frame.reset_index()
            date_col = frame.columns[0]
        else:
            return _empty_frame(columns)
    usd_col = _find_col(frame, ("美元", "usd", "usdcny", "美元兑人民币", "usd_cny"))
    if usd_col is None:
        return _empty_frame(columns)
    values = _to_numeric(frame[usd_col], positive=True)
    # SAFE reports CNY per 100 USD; normalise to CNY per USD.
    if str(usd_col).strip().casefold() in {"美元", "usd"}:
        values = values / 100.0
    return pd.DataFrame(
        {
            "date": _parse_date_series(frame[date_col]).reset_index(drop=True),
            "usdcny": values.reset_index(drop=True),
        }
    )


def _extract_index_close(
    index_df: pd.DataFrame | None,
    extra_aliases: tuple[str, ...] = (),
) -> pd.DataFrame:
    columns = {"date": "datetime64[ns]", "close": "float64"}
    if not isinstance(index_df, pd.DataFrame) or index_df.empty:
        return _empty_frame(columns)
    frame = index_df.copy()
    date_col = _find_col(frame, ("date", "日期", "trade_date"))
    if date_col is None:
        if isinstance(frame.index, pd.DatetimeIndex):
            frame = frame.reset_index()
            date_col = frame.columns[0]
        else:
            return _empty_frame(columns)
    close_col = _find_col(frame, ("close", "收盘", *extra_aliases))
    if close_col is None:
        return _empty_frame(columns)
    return pd.DataFrame(
        {
            "date": _parse_date_series(frame[date_col]).reset_index(drop=True),
            "close": _to_numeric(frame[close_col], positive=True).reset_index(drop=True),
        }
    )


def _extract_dxy(dxy_df: pd.DataFrame | None) -> pd.DataFrame:
    columns = {"date": "datetime64[ns]", "dxy_close": "float64"}
    if not isinstance(dxy_df, pd.DataFrame) or dxy_df.empty:
        return _empty_frame(columns)
    frame = dxy_df.copy()
    date_col = _find_col(frame, ("date", "日期", "trade_date", "dxy_source_date"))
    if date_col is None:
        if isinstance(frame.index, pd.DatetimeIndex):
            frame = frame.reset_index()
            date_col = frame.columns[0]
        else:
            return _empty_frame(columns)
    close_col = _find_col(frame, ("dxy_close", "close", "收盘", "dxy_lag1"))
    if close_col is None:
        return _empty_frame(columns)
    out = pd.DataFrame(
        {
            "date": _parse_date_series(frame[date_col]).reset_index(drop=True),
            "dxy_close": _to_numeric(frame[close_col], positive=True).reset_index(drop=True),
        }
    )
    out = out.dropna(subset=["date", "dxy_close"])
    return out.reset_index(drop=True)


def _pct_change(series: pd.Series) -> pd.Series:
    prev = series.shift(1)
    with np.errstate(divide="ignore", invalid="ignore"):
        ret = series.astype("float64") / prev.astype("float64") - 1.0
    return ret.replace([np.inf, -np.inf], np.nan).astype("float64")


# =============================================================================
# 3. Sina DXY fetcher
# =============================================================================

def fetch_sina_dxy_daily(timeout: float = 15.0) -> pd.DataFrame:
    """Fetch and parse the Sina DINIW daily DXY close series.

    The endpoint returns a JSONP-wrapped string whose records have the form
    ``YYYY-MM-DD,open,low,high,close``. Returns a DataFrame with columns
    ``date`` (datetime64[ns]) and ``dxy_close`` (float64), ascending by date.
    """
    empty = pd.DataFrame(
        {
            "date": pd.Series(dtype="datetime64[ns]"),
            "dxy_close": pd.Series(dtype="float64"),
        }
    )
    import urllib.request

    opener = globals().get("urlopen", urllib.request.urlopen)
    response = opener(SINA_DXY_URL, timeout=float(timeout))
    try:
        payload = response.read()
    finally:
        close = getattr(response, "close", None)
        if callable(close):
            close()

    if isinstance(payload, (bytes, bytearray)):
        raw_bytes = bytes(payload)
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            text = raw_bytes.decode("gbk", errors="ignore")
    else:
        text = str(payload)

    records: list[tuple[str, float]] = []
    for match in _DXY_RECORD_RE.finditer(text):
        try:
            close_value = float(match.group(2))
        except (TypeError, ValueError):
            continue
        if not np.isfinite(close_value):
            continue
        records.append((match.group(1), close_value))
    if not records:
        return empty

    frame = pd.DataFrame(records, columns=["date", "dxy_close"])
    frame["date"] = _parse_date_series(frame["date"])
    frame["dxy_close"] = _to_numeric(frame["dxy_close"])
    frame = frame.dropna(subset=["date", "dxy_close"])
    if frame.empty:
        return empty
    frame = frame.drop_duplicates(subset=["date"], keep="last")
    frame = frame.sort_values("date", kind="mergesort").reset_index(drop=True)
    frame["date"] = frame["date"].astype("datetime64[ns]")
    frame["dxy_close"] = frame["dxy_close"].astype("float64")
    return frame[["date", "dxy_close"]]


# =============================================================================
# 4. Pure alignment with strict DXY lag
# =============================================================================

def align_macro_anchors(
    trade_dates: Any,
    cn_bond_df: pd.DataFrame | None,
    fx_df: pd.DataFrame | None,
    dxy_df: pd.DataFrame | None,
    hs300_df: pd.DataFrame | None,
    zz500_df: pd.DataFrame | None,
    ffill_limit: int = 3,
    source: str = MACRO_ANCHORS_SOURCE,
) -> pd.DataFrame:
    """Align macro sources onto ``trade_dates`` without look-ahead leakage.

    Domestic series are strictly forward-filled by at most ``ffill_limit``
    trading days (never back-filled). ``dxy_lag1`` is aligned with
    ``merge_asof(..., direction="backward", allow_exact_matches=False)`` so
    every non-null ``dxy_source_date`` is strictly earlier than ``trade_date``.
    """
    dates = _normalize_trade_dates(trade_dates)
    if len(dates) == 0:
        return empty_dataframe(MACRO_ANCHORS_SCHEMA)

    limit = 0 if ffill_limit is None else max(0, int(ffill_limit))

    bond = _extract_bond_yields(cn_bond_df)
    cn_1y = _align_value_series(
        dates, bond["date"], bond["cn_1y_yield"], limit
    )
    cn_10y = _align_value_series(
        dates, bond["date"], bond["cn_10y_yield"], limit
    )

    fx = _extract_usdcny(fx_df)
    usdcny = _align_value_series(dates, fx["date"], fx["usdcny"], limit)

    hs300 = _extract_index_close(hs300_df, ("hs300_close", "hs300"))
    hs300_close = _align_value_series(dates, hs300["date"], hs300["close"], limit)

    zz500 = _extract_index_close(zz500_df, ("zz500_close", "zz500"))
    zz500_close = _align_value_series(dates, zz500["date"], zz500["close"], limit)

    dxy = _extract_dxy(dxy_df)
    left = pd.DataFrame({"trade_date": dates})
    if dxy.empty:
        left["dxy_source_date"] = pd.Series(
            pd.NaT, index=left.index, dtype="datetime64[ns]"
        )
        left["dxy_lag1"] = pd.Series(float("nan"), index=left.index, dtype="float64")
        dxy_aligned = left
    else:
        right = pd.DataFrame(
            {
                "dxy_source_date": dxy["date"].reset_index(drop=True),
                "dxy_lag1": dxy["dxy_close"].reset_index(drop=True),
            }
        )
        right = right.sort_values("dxy_source_date", kind="mergesort").reset_index(
            drop=True
        )
        dxy_aligned = pd.merge_asof(
            left,
            right,
            left_on="trade_date",
            right_on="dxy_source_date",
            direction="backward",
            allow_exact_matches=False,
        )
    valid_source = dxy_aligned["dxy_source_date"].notna()
    if bool(valid_source.any()):
        violations = valid_source & (
            dxy_aligned["dxy_source_date"] >= dxy_aligned["trade_date"]
        )
        if bool(violations.any()):
            raise ValueError("DXY alignment violated dxy_source_date < trade_date")

    out = pd.DataFrame({"trade_date": dates})
    out["cn_10y_yield"] = cn_10y.to_numpy(dtype="float64")
    out["cn_1y_yield"] = cn_1y.to_numpy(dtype="float64")
    out["usdcny"] = usdcny.to_numpy(dtype="float64")
    out["dxy_lag1"] = dxy_aligned["dxy_lag1"].to_numpy(dtype="float64")
    out["dxy_source_date"] = dxy_aligned["dxy_source_date"].to_numpy(dtype="datetime64[ns]")
    out["hs300_close"] = hs300_close.to_numpy(dtype="float64")
    out["zz500_close"] = zz500_close.to_numpy(dtype="float64")
    out["available_at"] = out["trade_date"] + pd.Timedelta(hours=18)
    out["source"] = source
    return _with_derived_metrics(out)


_RETURN_INPUTS = {
    "usdcny_ret": "usdcny",
    "dxy_lag1_ret": "dxy_lag1",
    "hs300_ret": "hs300_close",
    "zz500_ret": "zz500_close",
}


def _with_derived_metrics(frame: pd.DataFrame) -> pd.DataFrame:
    """Derive spread and returns across an already ordered trading calendar."""
    for price in _RETURN_INPUTS.values():
        frame[price] = _to_numeric(frame[price], positive=True)
    frame["dxy_source_date"] = frame["dxy_source_date"].where(frame["dxy_lag1"].notna())
    for column in ("cn_10y_yield", "cn_1y_yield"):
        frame[column] = _to_numeric(frame[column])
    frame["cn_10y_1y_spread"] = _to_numeric(frame["cn_10y_yield"] - frame["cn_1y_yield"])
    for column, price in _RETURN_INPUTS.items():
        frame[column] = _pct_change(frame[price])
    return enforce_schema(frame, MACRO_ANCHORS_SCHEMA)


# =============================================================================
# 5. Loader with lazy AkShare, retries and idempotent upsert
# =============================================================================

class MacroAnchorLoader:
    """Synchronize daily macro anchors with offline-injectable data sources."""

    def __init__(
        self,
        processed_dir: str | Path = PROCESSED_DATA_DIR,
        ak_module: Any = None,
        dxy_fetcher: Any = None,
        max_retries: int = 3,
        retry_delay: float = 1.0,
    ) -> None:
        self.processed_dir = Path(processed_dir)
        self.alt_dir = self.processed_dir / "alt"
        self._ak_module = ak_module
        self._dxy_fetcher = dxy_fetcher
        self.max_retries = max(1, int(max_retries))
        self.retry_delay = max(0.0, float(retry_delay))
        self.dxy_timeout = 15.0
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
    def dxy_fetcher(self) -> Any:
        if self._dxy_fetcher is None:
            self._dxy_fetcher = fetch_sina_dxy_daily
        return self._dxy_fetcher

    @dxy_fetcher.setter
    def dxy_fetcher(self, value: Any) -> None:
        self._dxy_fetcher = value

    @property
    def macro_anchors_path(self) -> Path:
        return self.alt_dir / "macro_anchors.parquet"

    @property
    def anchors_path(self) -> Path:
        return self.macro_anchors_path

    def _record_error(self, source: str, error: Any, **context: Any) -> None:
        entry: dict[str, Any] = {"source": source, "error": str(error)}
        for key, value in context.items():
            if value is not None:
                entry[key] = value
        self.errors.append(entry)
        logger.warning("Macro-data error [%s] %s: %s", source, context or "", error)

    def _call_with_retry(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        attempts = max(1, int(self.max_retries))
        last_exc: Exception | None = None
        name = getattr(func, "__name__", repr(func))
        for attempt in range(attempts):
            try:
                return func(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 - retried and recorded
                last_exc = exc
                if attempt >= attempts - 1:
                    break
                delay = self.retry_delay * (2**attempt)
                logger.warning(
                    "Macro fetch %s failed (attempt %d/%d): %s; retrying in %.2fs",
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
        raise RuntimeError(f"Macro fetch {name} failed without an exception")

    def _fetch_frame(
        self,
        source: str,
        func: Any,
        *args: Any,
        context: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        try:
            raw = self._call_with_retry(func, *args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - graceful degradation
            self._record_error(source, exc, **(context or {}))
            return pd.DataFrame()
        if raw is None:
            return pd.DataFrame()
        if isinstance(raw, pd.DataFrame):
            return raw
        try:
            return pd.DataFrame(raw)
        except Exception as exc:  # noqa: BLE001
            self._record_error(source, exc, **(context or {}))
            return pd.DataFrame()

    def _ak_callable(self, source: str, method_name: str) -> Any | None:
        try:
            ak = self.ak_module
        except Exception as exc:  # noqa: BLE001 - optional dependency
            self._record_error(source, exc)
            return None
        func = getattr(ak, method_name, None)
        if func is None or not callable(func):
            self._record_error(
                source,
                AttributeError(f"AkShare module lacks callable {method_name!r}"),
            )
            return None
        return func

    def _fetch_bond_yields(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        func = self._ak_callable("chinabond", "bond_china_yield")
        if func is None:
            return pd.DataFrame()
        frames: list[pd.DataFrame] = []
        current = start
        while current <= end:
            chunk_end = min(current + pd.Timedelta(days=364), end)
            start_text = current.strftime("%Y%m%d")
            end_text = chunk_end.strftime("%Y%m%d")
            raw = self._fetch_frame(
                "chinabond",
                func,
                start_text,
                end_text,
                context={"chunk_start": start_text, "chunk_end": end_text},
            )
            if not raw.empty:
                frames.append(raw.copy())
            current = chunk_end + pd.Timedelta(days=1)
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def _fetch_fx_parity(self) -> pd.DataFrame:
        func = self._ak_callable("safe", "fx_central_parity_safe")
        if func is None:
            return pd.DataFrame()
        return self._fetch_frame("safe", func)

    def _fetch_index_daily(self, symbol: str) -> pd.DataFrame:
        source = f"sina_index:{symbol}"
        func = self._ak_callable(source, "index_zh_daily_sina")
        if func is None:
            return pd.DataFrame()
        return self._fetch_frame(source, func, symbol=symbol)

    def _fetch_dxy(self) -> pd.DataFrame:
        fetcher = self.dxy_fetcher
        try:
            signature = inspect.signature(fetcher)
            params = list(signature.parameters.values())
            accepts_timeout = any(
                p.name == "timeout" or p.kind is inspect.Parameter.VAR_KEYWORD
                for p in params
            )
        except (TypeError, ValueError):
            accepts_timeout = False
        try:
            if accepts_timeout:
                raw = self._call_with_retry(fetcher, timeout=self.dxy_timeout)
            else:
                raw = self._call_with_retry(fetcher)
        except Exception as exc:  # noqa: BLE001 - graceful degradation
            self._record_error("sina_dxy", exc)
            return pd.DataFrame()
        if raw is None:
            return pd.DataFrame()
        if isinstance(raw, pd.DataFrame):
            return raw
        try:
            return pd.DataFrame(raw)
        except Exception as exc:  # noqa: BLE001
            self._record_error("sina_dxy", exc)
            return pd.DataFrame()

    def resolve_trade_dates(
        self,
        start_date: Any = "2015-01-01",
        end_date: Any = "2023-12-31",
    ) -> pd.DatetimeIndex:
        """Extract the research trading calendar from ``dominant_map.parquet``."""
        start = _parse_scalar_date(start_date, field_name="start_date")
        end = _parse_scalar_date(end_date, field_name="end_date")
        if start > end:
            raise ValueError(
                f"start_date {start.date()} is after end_date {end.date()}"
            )

        path = self.processed_dir / "dominant_map.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"Trading calendar is missing: {path}")
        try:
            frame = pd.read_parquet(path, engine="pyarrow", columns=["trade_date"])
            dates = _normalize_trade_dates(frame["trade_date"])
        except Exception as exc:
            raise ValueError(f"Invalid trading calendar {path}: {exc}") from exc
        if dates.empty:
            raise ValueError(f"Trading calendar contains no trade dates: {path}")
        mask = (dates >= start) & (dates <= end)
        return pd.DatetimeIndex(dates[mask]).astype("datetime64[ns]")

    def sync(
        self,
        start_date: Any = "2015-01-01",
        end_date: Any = "2023-12-31",
        trade_dates: Any = None,
    ) -> pd.DataFrame:
        """Fetch, align and upsert daily macro anchors; return merged table."""
        self.errors = []
        start = _parse_scalar_date(start_date, field_name="start_date")
        end = _parse_scalar_date(end_date, field_name="end_date")
        if start > end:
            raise ValueError(
                f"start_date {start.date()} is after end_date {end.date()}"
            )
        if trade_dates is not None:
            dates = _normalize_trade_dates(trade_dates)
        else:
            dates = self.resolve_trade_dates(start, end)

        target = self.macro_anchors_path
        if dates.empty:
            self._record_error("dominant_map", "No trade dates in the requested sync")
            return read_parquet_or_empty(target, MACRO_ANCHORS_SCHEMA)

        fetch_start = min(start, dates.min())
        fetch_end = max(end, dates.max())
        cn_bond = self._fetch_bond_yields(fetch_start, fetch_end)
        fx = self._fetch_fx_parity()
        hs300 = self._fetch_index_daily("sh000300")
        zz500 = self._fetch_index_daily("sh000905")
        dxy = self._fetch_dxy()
        if self.errors:
            return read_parquet_or_empty(target, MACRO_ANCHORS_SCHEMA)

        for name, frame in (
            ("chinabond", cn_bond),
            ("safe", fx),
            ("sina_index:sh000300", hs300),
            ("sina_index:sh000905", zz500),
            ("sina_dxy", dxy),
        ):
            if frame.empty:
                self._record_error(name, "Source returned no rows")
        if self.errors:
            return read_parquet_or_empty(target, MACRO_ANCHORS_SCHEMA)

        aligned = align_macro_anchors(dates, cn_bond, fx, dxy, hs300, zz500)
        if not aligned["dxy_lag1"].notna().any():
            self._record_error("sina_dxy", "No valid DXY matches in the requested sync")
            return read_parquet_or_empty(target, MACRO_ANCHORS_SCHEMA)

        existing = read_parquet_or_empty(target, MACRO_ANCHORS_SCHEMA)
        merged = aligned
        if not existing.empty:
            previous = existing.drop_duplicates(
                subset=MACRO_ANCHORS_PK, keep="last"
            ).set_index(MACRO_ANCHORS_PK)
            incoming = aligned.set_index(MACRO_ANCHORS_PK)
            merged = incoming.combine_first(previous).reset_index()
        merged = merged.sort_values("trade_date", kind="mergesort", ignore_index=True)
        merged = _with_derived_metrics(merged)
        write_parquet_atomic(merged, target)
        return merged
