"""TqSdk market-data and contract-metadata loader for Phase 1.

The module is intentionally importable without importing ``tqsdk`` (or
connecting to the network).  All real TqSdk access is isolated in
``TqSdkClient`` and all network calls go through an injectable
``TqClientProtocol`` so that unit tests can run completely offline.
"""
from __future__ import annotations

import datetime as _dt
import math
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Protocol, runtime_checkable

import pandas as pd

from ..config import (
    PROJECT_ROOT,
    RAW_DATA_DIR,
    get_research_symbols,
    load_settings,
    load_universe,
)
from .schemas import (
    CONTRACT_META_PK,
    CONTRACT_META_SCHEMA,
    RAW_60M_PK,
    RAW_60M_SCHEMA,
    RAW_DAILY_PK,
    RAW_DAILY_SCHEMA,
    build_tq_contract_id,
    compute_exit_cutoff_date,
    delivery_month_start,
    infer_futures_trade_date,
    make_contract_key,
    normalize_symbol_code,
    parse_contract_delivery,
    read_parquet_or_empty,
    upsert_parquet,
    utc_ns_to_shanghai_date,
    utc_ns_to_shanghai_ts,
)

_SHANGHAI_TZ = "Asia/Shanghai"
_DAILY_DURATION_SECONDS = 86400
_DAILY_KLINE_LENGTH = 10000  # TqSdk maximum per serial request
_QUOTE_BATCH_SIZE = 25
_MINUTE_BAR_DURATION_SECONDS = 3600


# =============================================================================
# 1. TqSdk client protocol and real implementation
# =============================================================================

@runtime_checkable
class TqClientProtocol(Protocol):
    """Minimal injectable client interface used by :class:`TqDataLoader`."""

    def query_quotes(
        self,
        ins_class: str | None = None,
        exchange_id: str | None = None,
        product_id: str | None = None,
        expired: bool | None = None,
        has_night: bool | None = None,
    ) -> Any:
        ...

    def get_quote(self, symbol: str) -> Any:
        ...

    def get_kline_serial(
        self,
        symbol: str,
        duration_seconds: int,
        data_length: int = 200,
        adj_type: str | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        ...

    def close(self) -> None:
        ...


def _load_dotenv_file(path: Path) -> None:
    """Load ``.env`` without overwriting already-exported environment vars."""
    if not path.exists():
        return
    try:
        from dotenv import load_dotenv  # type: ignore[import-not-found]

        load_dotenv(path, override=False)
        return
    except Exception:
        pass

    # Lightweight fallback when python-dotenv is unavailable.
    try:
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value
    except OSError:
        return


class TqSdkClient:
    """Thin wrapper around ``tqsdk.TqApi`` with lazy imports/connections.

    Credentials are read from ``TQ_USER`` / ``TQ_PASSWORD`` environment
    variables (falling back to the project-level ``.env``).  No secrets are
    ever hard-coded or logged.
    """

    def __init__(
        self,
        user: str | None = None,
        password: str | None = None,
        api: Any | None = None,
    ) -> None:
        self._api: Any | None = api
        self._user: str | None = None
        self._password: str | None = None
        if self._api is None:
            self._user, self._password = self._resolve_credentials(user, password)

    @staticmethod
    def _resolve_credentials(
        user: str | None,
        password: str | None,
    ) -> tuple[str, str]:
        if user is None or password is None:
            _load_dotenv_file(PROJECT_ROOT / ".env")
        resolved_user = (
            user if user is not None else os.environ.get("TQ_USER", "")
        ).strip()
        resolved_password = (
            password if password is not None else os.environ.get("TQ_PASSWORD", "")
        ).strip()
        if not resolved_user or not resolved_password:
            raise RuntimeError(
                "Missing TQ_USER or TQ_PASSWORD. Set them in the environment "
                "or in the project .env file."
            )
        return resolved_user, resolved_password

    def _ensure_api(self) -> Any:
        if self._api is None:
            if not self._user or not self._password:
                raise RuntimeError(
                    "TqSdkClient has no credentials configured and no API instance."
                )
            # Delayed import: importing this module must not import tqsdk.
            from tqsdk import TqApi, TqAuth  # type: ignore[import-not-found]

            self._api = TqApi(auth=TqAuth(self._user, self._password))
        return self._api

    def query_quotes(
        self,
        ins_class: str | None = None,
        exchange_id: str | None = None,
        product_id: str | None = None,
        expired: bool | None = None,
        has_night: bool | None = None,
    ) -> list[str]:
        api = self._ensure_api()
        call_kwargs: dict[str, Any] = {}
        if ins_class is not None:
            call_kwargs["ins_class"] = ins_class
        if exchange_id is not None:
            call_kwargs["exchange_id"] = exchange_id
        if product_id is not None:
            call_kwargs["product_id"] = product_id
        if expired is not None:
            call_kwargs["expired"] = expired
        if has_night is not None:
            call_kwargs["has_night"] = has_night
        result = api.query_quotes(**call_kwargs)
        return list(result)

    def get_quote(self, symbol: str) -> Any:
        return self._ensure_api().get_quote(symbol)

    def get_quote_list(self, symbols: list[str]) -> dict[str, Any]:
        return _index_quotes(symbols, self._ensure_api().get_quote_list(symbols))

    def get_kline_serial(
        self,
        symbol: str,
        duration_seconds: int,
        data_length: int = 200,
        adj_type: str | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        api = self._ensure_api()
        call_kwargs: dict[str, Any] = {"data_length": int(data_length), **kwargs}
        if adj_type is not None:
            call_kwargs["adj_type"] = adj_type
        return api.get_kline_serial(symbol, int(duration_seconds), **call_kwargs)

    def close(self) -> None:
        api = self._api
        self._api = None
        if api is not None:
            try:
                api.close()
            except Exception:
                pass

    def __enter__(self) -> "TqSdkClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False


# =============================================================================
# 2. Generic value / date / universe helpers
# =============================================================================

def _quote_get(quote: Any, key: str, default: Any = None) -> Any:
    """Read a field from a TqSdk Quote-like object or plain mapping."""
    if quote is None:
        return default
    if isinstance(quote, Mapping):
        return quote.get(key, default)
    getter = getattr(quote, "get", None)
    if callable(getter):
        try:
            value = getter(key, default)
            if value is not None:
                return value
        except Exception:
            pass
    if hasattr(quote, key):
        try:
            return getattr(quote, key)
        except Exception:
            pass
    try:
        return quote[key]
    except Exception:
        return default


def _index_quotes(symbols: list[str], quotes: Iterable[Any]) -> dict[str, Any]:
    return {
        _quote_get(quote, "instrument_id") or symbol: quote
        for symbol, quote in zip(symbols, quotes)
    }


def _to_float(value: Any) -> float:
    if value is None or value is pd.NA or value is pd.NaT:
        return float("nan")
    if isinstance(value, bool):
        return float(value)
    try:
        if pd.isna(value):
            return float("nan")
    except (TypeError, ValueError):
        pass
    try:
        return float(value)
    except (TypeError, ValueError):
        return float("nan")


def _first_valid_float(*values: Any, positive: bool = False) -> float:
    for value in values:
        number = _to_float(value)
        if math.isfinite(number) and (not positive or number > 0):
            return number
    return float("nan")


def _to_optional_bool(value: Any) -> bool | None:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"true", "1", "yes", "y", "t"}:
            return True
        if text in {"false", "0", "no", "n", "f", ""}:
            return False
    return bool(value)


def _to_shanghai_naive_scalar(value: Any) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    if pd.isna(ts):
        return pd.NaT
    if ts.tzinfo is not None:
        ts = ts.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    return ts.normalize()


def _expire_datetime_to_date(value: Any) -> pd.Timestamp:
    """Convert TqSdk ``expire_datetime`` (usually epoch seconds) to a date."""
    if value is None or value is pd.NaT:
        return pd.NaT
    try:
        if pd.isna(value):
            return pd.NaT
    except (TypeError, ValueError):
        pass
    if isinstance(value, (pd.Timestamp, _dt.datetime, _dt.date, str)):
        try:
            return _to_shanghai_naive_scalar(value)
        except Exception:
            return pd.NaT

    number = _to_float(value)
    if not math.isfinite(number) or number == 0:
        return pd.NaT
    magnitude = abs(number)
    if magnitude >= 1e16:
        unit = "ns"
    elif magnitude >= 1e13:
        unit = "us"
    elif magnitude >= 1e11:
        unit = "ms"
    else:
        unit = "s"
    try:
        ts = pd.to_datetime(number, unit=unit, utc=True)
        if pd.isna(ts):
            return pd.NaT
        return ts.tz_convert(_SHANGHAI_TZ).tz_localize(None).normalize()
    except Exception:
        return pd.NaT


def _coerce_start_date(value: Any) -> pd.Timestamp:
    if value is None:
        value = "2015-01-01"
    try:
        ts = pd.Timestamp(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid start_date: {value!r}") from exc
    if pd.isna(ts):
        raise ValueError(f"Invalid start_date: {value!r}")
    if ts.tzinfo is not None:
        ts = ts.tz_convert(_SHANGHAI_TZ).tz_localize(None)
    return ts.normalize()


def _make_symbol_spec(code: str, meta: Any) -> Any:
    if not isinstance(meta, Mapping):
        return meta
    return SimpleNamespace(
        code=str(code),
        name=str(meta.get("name", code)),
        exchange=str(meta.get("exchange", "")).strip().upper(),
        sector=str(meta.get("sector", "")),
        multiplier=_to_float(meta.get("multiplier")),
        tick_size=_to_float(meta.get("tick_size")),
        has_night=bool(meta.get("has_night", False)),
        research_pool=bool(meta.get("research_pool", True)),
        exec_pool_100k_hint=bool(meta.get("exec_pool_100k_hint", False)),
        note=str(meta.get("note", "")),
    )


def _normalize_universe(universe: Any) -> dict[str, Any]:
    """Return ``code -> spec`` for SymbolSpec objects or raw YAML mappings."""
    if universe is None:
        return load_universe()
    if isinstance(universe, Mapping) and "symbols" in universe and isinstance(
        universe["symbols"], Mapping
    ):
        universe = universe["symbols"]
    if isinstance(universe, Mapping):
        out: dict[str, Any] = {}
        for code, meta in universe.items():
            code_str = str(code).strip()
            if not code_str:
                continue
            out[code_str] = _make_symbol_spec(code_str, meta)
        return out
    try:
        out = {}
        for item in universe:
            if hasattr(item, "code"):
                out[str(getattr(item, "code")).strip()] = item
        return out
    except TypeError:
        return {}


def _iter_instrument_ids(result: Any) -> list[str]:
    if result is None:
        return []
    if isinstance(result, str):
        result = [result]
    out: list[str] = []
    seen: set[str] = set()
    try:
        items = list(result)
    except TypeError:
        return out
    for item in items:
        if isinstance(item, str):
            raw_id = item
        elif isinstance(item, Mapping):
            raw_id = item.get("instrument_id") or item.get("symbol")
        else:
            raw_id = getattr(item, "instrument_id", None)
        if raw_id is None:
            continue
        iid = str(raw_id).strip()
        if iid and iid not in seen:
            seen.add(iid)
            out.append(iid)
    return out


def _estimate_delivery(
    instrument_id: str,
    exchange: str,
    start_year: int,
    source_expired: bool,
) -> tuple[int, int] | None:
    """Rough delivery month used for ordering and probe boundary planning."""
    ex = exchange.strip().upper()
    if ex == "CZCE":
        match = re.match(r"^(?:[A-Za-z]+\.)?([A-Za-z]+)(\d{3})$", instrument_id)
        if match is None:
            return None
        code = match.group(2)
        year_digit = int(code[0])
        month = int(code[1:])
        if not 1 <= month <= 12:
            return None
        if source_expired:
            year = max(1900, start_year - 1)
            while year % 10 != year_digit:
                year += 1
            return (year, month)
        current_year = pd.Timestamp.now().year
        year = current_year + 2
        while year % 10 != year_digit and year > current_year - 12:
            year -= 1
        return (year, month)
    return parse_contract_delivery(instrument_id, ex)


def _iter_year_months(
    start_year: int,
    start_month: int,
    end_year: int,
    end_month: int,
) -> Iterable[tuple[int, int]]:
    """Yield ``(year, month)`` strictly between start and end boundaries."""
    year, month = start_year, start_month
    while (year, month) < (end_year, end_month):
        yield year, month
        month += 1
        if month > 12:
            month = 1
            year += 1


# =============================================================================
# 3. Contract-meta verification
# =============================================================================

def _fmt_number(value: float) -> str:
    if not math.isfinite(value):
        return str(value)
    return f"{value:g}"


def verify_contract_meta(
    meta_df: pd.DataFrame | None,
    universe: Mapping[str, Any] | None,
) -> list[str]:
    """Compare contract ``multiplier`` / ``tick_size`` against ``universe.yaml``.

    Returns a list of human-readable warning strings.  Unknown symbols are
    ignored; missing or NaN metadata values produce a warning as well.
    """
    warnings: list[str] = []
    if meta_df is None:
        return warnings
    if not isinstance(meta_df, pd.DataFrame):
        try:
            meta_df = pd.DataFrame(meta_df)
        except Exception:
            return warnings
    if meta_df.empty or "symbol" not in meta_df.columns:
        return warnings

    uni = _normalize_universe(universe)
    if not uni:
        return warnings
    lookup = {code.casefold(): spec for code, spec in uni.items()}

    symbol_series = meta_df["symbol"]
    for raw_symbol, group in meta_df.groupby(symbol_series, dropna=True):
        raw_text = str(raw_symbol).strip()
        if not raw_text:
            continue
        symbol = normalize_symbol_code(raw_text, uni)
        spec = uni.get(symbol) or lookup.get(raw_text.casefold())
        if spec is None:
            continue

        for field in ("multiplier", "tick_size"):
            expected = _to_float(getattr(spec, field, None))
            if not math.isfinite(expected):
                continue
            if field not in group.columns:
                warnings.append(
                    f"{symbol}: {field} missing in contract_meta "
                    f"(universe.yaml={_fmt_number(expected)})"
                )
                continue
            numeric = pd.to_numeric(group[field], errors="coerce")
            finite = numeric.dropna()
            if finite.empty:
                warnings.append(
                    f"{symbol}: {field} missing/NaN in contract_meta "
                    f"(universe.yaml={_fmt_number(expected)})"
                )
                continue
            mismatched = sorted(
                {
                    float(value)
                    for value in finite.tolist()
                    if not math.isclose(
                        float(value), expected, rel_tol=1e-9, abs_tol=1e-9
                    )
                }
            )
            if mismatched:
                observed = ", ".join(_fmt_number(v) for v in mismatched)
                warnings.append(
                    f"{symbol}: {field} mismatch: contract_meta={observed}, "
                    f"universe.yaml={_fmt_number(expected)}"
                )
    return warnings


# =============================================================================
# 4. Kline parsing helpers
# =============================================================================

def _as_kline_frame(kline: Any) -> pd.DataFrame:
    if kline is None:
        return pd.DataFrame()
    if isinstance(kline, pd.DataFrame):
        df = kline.copy()
    else:
        try:
            df = pd.DataFrame(kline)
        except Exception:
            return pd.DataFrame()
    if df.empty:
        return df
    # TqSdk uses lower-case columns; normalise defensively.
    renamed: dict[Any, str] = {}
    for col in df.columns:
        if isinstance(col, str):
            renamed[col] = col.strip().lower()
    if renamed:
        df = df.rename(columns=renamed)
    return df


def _raw_datetime_valid_mask(raw_dt: pd.Series) -> pd.Series:
    if pd.api.types.is_numeric_dtype(raw_dt):
        numeric = pd.to_numeric(raw_dt, errors="coerce")
        return numeric.notna() & (numeric > 0)
    return pd.to_datetime(raw_dt, errors="coerce").notna()


def _raw_datetime_to_local(raw_dt: pd.Series, *, to_date: bool) -> pd.Series:
    if pd.api.types.is_numeric_dtype(raw_dt):
        if to_date:
            return utc_ns_to_shanghai_date(raw_dt)
        return utc_ns_to_shanghai_ts(raw_dt)
    dt = pd.to_datetime(raw_dt, errors="coerce")
    if isinstance(dt.dtype, pd.DatetimeTZDtype):
        dt = dt.dt.tz_convert(_SHANGHAI_TZ).dt.tz_localize(None)
    out = pd.Series(dt, dtype="datetime64[ns]")
    if to_date:
        out = out.dt.normalize().astype("datetime64[ns]")
    return out


def _extract_ohlc(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(index=df.index)
    for col in ("open", "high", "low", "close"):
        if col in df.columns:
            out[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        else:
            out[col] = pd.Series(float("nan"), index=df.index, dtype="float64")
    return out


def _extract_numeric_column(
    df: pd.DataFrame,
    col: str,
) -> pd.Series:
    if col in df.columns:
        return pd.to_numeric(df[col], errors="coerce").astype("float64")
    return pd.Series(float("nan"), index=df.index, dtype="float64")


def _extract_open_interest(df: pd.DataFrame) -> pd.Series:
    series = pd.Series(float("nan"), index=df.index, dtype="float64")
    # Highest priority applied last via combine_first.
    for col in ("oi", "open_oi", "open_interest", "close_oi"):
        if col in df.columns:
            candidate = pd.to_numeric(df[col], errors="coerce").astype("float64")
            series = candidate.combine_first(series)
    return series


def _extract_volume(df: pd.DataFrame) -> pd.Series:
    if "volume" not in df.columns:
        return pd.Series(float("nan"), index=df.index, dtype="float64")
    return pd.to_numeric(df["volume"], errors="coerce").astype("float64")


def _quote_delivery(quote: Any) -> tuple[int, int] | None:
    year = _to_float(_quote_get(quote, "delivery_year"))
    month = _to_float(_quote_get(quote, "delivery_month"))
    if year.is_integer() and month.is_integer() and 1900 <= year <= 2200 and 1 <= month <= 12:
        return int(year), int(month)
    return None


def _clean_kline(
    kline: Any,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Return aligned ``(raw_rows, ohlc, local_timestamps)`` for valid bars."""
    df = _as_kline_frame(kline)
    if df.empty or "datetime" not in df.columns:
        empty_ohlc = pd.DataFrame(
            {c: pd.Series(dtype="float64") for c in ("open", "high", "low", "close")}
        )
        return pd.DataFrame(), empty_ohlc, pd.Series(dtype="datetime64[ns]")

    raw_dt = df["datetime"]
    ohlc = _extract_ohlc(df)
    mask = _raw_datetime_valid_mask(raw_dt)
    mask &= ~(ohlc.isna().all(axis=1))
    if not mask.any():
        return (
            df.iloc[0:0].copy(),
            ohlc.iloc[0:0].copy(),
            pd.Series(dtype="datetime64[ns]"),
        )

    sub = df.loc[mask].reset_index(drop=True)
    ohlc_valid = ohlc.loc[mask].reset_index(drop=True)
    local = _raw_datetime_to_local(raw_dt.loc[mask], to_date=False)
    local = pd.Series(local.to_numpy(), dtype="datetime64[ns]")
    date_valid = local.notna()
    if not date_valid.all():
        sub = sub.loc[date_valid].reset_index(drop=True)
        ohlc_valid = ohlc_valid.loc[date_valid].reset_index(drop=True)
        local = local.loc[date_valid].reset_index(drop=True)
    return sub, ohlc_valid, local


# =============================================================================
# 5. Main loader
# =============================================================================

class TqDataLoader:
    """Load full-contract-chain daily bars, main-continuous 60m bars and meta."""

    def __init__(
        self,
        client: TqClientProtocol | None = None,
        raw_dir: str | Path = RAW_DATA_DIR,
        settings: Mapping[str, Any] | None = None,
        universe: Mapping[str, Any] | None = None,
        trading_calendar: Any = None,
        max_retries: int = 3,
        retry_delay: float = 1.0,
        exclude_unclosed: bool = True,
        now_fn: Callable[[], Any] | None = None,
    ) -> None:
        self.client: TqClientProtocol | None = client
        self.raw_dir = Path(raw_dir)
        self.settings = settings if settings is not None else load_settings()
        self._universe = _normalize_universe(universe)
        self.universe = self._universe
        self.trading_calendar = trading_calendar
        self.exclude_unclosed = exclude_unclosed
        self.now_fn = now_fn if now_fn is not None else lambda: pd.Timestamp.now(tz=_SHANGHAI_TZ)
        self.max_retries = max(1, int(max_retries))
        self.retry_delay = max(0.0, float(retry_delay))
        self.meta_path = self.raw_dir / "contract_meta.parquet"

    def __enter__(self) -> "TqDataLoader":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False

    def close(self) -> None:
        client = self.client
        self.client = None
        if client is not None:
            try:
                client.close()
            except Exception:
                pass

    def _ensure_client(self) -> TqClientProtocol:
        if self.client is None:
            self.client = TqSdkClient()
        return self.client

    def _call_with_retries(
        self,
        func: Any,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        last_exc: Exception | None = None
        for attempt in range(self.max_retries):
            try:
                return func(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 - retried then re-raised
                last_exc = exc
                if attempt < self.max_retries - 1 and self.retry_delay > 0:
                    time.sleep(self.retry_delay * (2 ** attempt))
        assert last_exc is not None
        raise last_exc

    def _resolve_symbol(self, symbol: str) -> tuple[str, Any]:
        canonical = normalize_symbol_code(str(symbol).strip(), self._universe)
        spec = self._universe.get(canonical)
        if spec is None:
            raise ValueError(f"Unknown symbol not in universe: {symbol!r}")
        return canonical, spec

    def _now_shanghai(self) -> pd.Timestamp:
        now = pd.Timestamp(self.now_fn())
        if pd.isna(now):
            raise ValueError("now_fn must return a valid timestamp")
        if now.tzinfo is not None:
            return now.tz_convert(_SHANGHAI_TZ).tz_localize(None)
        return now

    # ------------------------------------------------------------------
    # Daily full-contract chain
    # ------------------------------------------------------------------
    def sync_symbol_daily(
        self,
        symbol: str,
        start_date: str | _dt.date | pd.Timestamp = "2015-01-01",
        incremental: bool = True,
        probe_historical: bool = False,
        max_contracts: int | None = None,
        end_date: str | _dt.date | pd.Timestamp | None = None,
    ) -> dict[str, Any]:
        symbol_code, spec = self._resolve_symbol(symbol)
        exchange = str(getattr(spec, "exchange", "")).strip().upper()
        if not exchange:
            raise ValueError(f"No exchange configured for symbol {symbol_code!r}")
        start_dt = _coerce_start_date(start_date)
        end_dt = _coerce_start_date(end_date) if end_date is not None else None
        if end_dt is not None and end_dt < start_dt:
            raise ValueError("end_date must be on or after start_date")
        now = self._now_shanghai()
        today = now.normalize()
        last_closed = today if now >= today + pd.Timedelta(hours=15, minutes=15) else (
            today - pd.Timedelta(days=1)
        )
        sync_end = min(end_dt, last_closed) if end_dt is not None else last_closed
        max_cap = None if max_contracts is None else max(0, int(max_contracts))

        client = self._ensure_client()
        warnings: list[str] = []

        active_ids = _iter_instrument_ids(
            self._call_with_retries(
                client.query_quotes,
                ins_class="FUTURE",
                exchange_id=exchange,
                product_id=symbol_code,
                expired=False,
            )
        )
        expired_ids = _iter_instrument_ids(
            self._call_with_retries(
                client.query_quotes,
                ins_class="FUTURE",
                exchange_id=exchange,
                product_id=symbol_code,
                expired=True,
            )
        )

        meta_path = self.meta_path
        daily_path = self.raw_dir / "daily" / f"{symbol_code}.parquet"
        existing_meta = read_parquet_or_empty(meta_path, CONTRACT_META_SCHEMA)
        existing_daily = read_parquet_or_empty(daily_path, RAW_DAILY_SCHEMA)

        existing_by_key = existing_meta.drop_duplicates("contract_key", keep="last").set_index(
            "contract_key"
        )
        existing_ready_keys: set[str] = set()
        legacy_start_covered_keys: set[str] = set()
        if incremental and not existing_daily.empty:
            bounds = existing_daily.groupby("contract_key")["trade_date"].agg(["min", "max"])
            for key, row in existing_by_key.loc[existing_by_key["expired"]].iterrows():
                if key not in bounds.index:
                    continue
                earliest, latest = bounds.loc[key, ["min", "max"]]
                # Legacy archives only have observed bar dates. Explicit sync
                # watermarks still take the requested end into account.
                if pd.isna(row["daily_sync_end"]) and earliest <= start_dt <= latest:
                    legacy_start_covered_keys.add(key)
                required_end = sync_end
                if pd.notna(row["last_trade_date"]):
                    required_end = min(required_end, row["last_trade_date"])
                if (
                    (start_dt >= earliest and latest >= required_end)
                    or (row["daily_sync_start"] <= start_dt and row["daily_sync_end"] >= required_end)
                ):
                    existing_ready_keys.add(key)

        def _read_quote(instrument_id: str) -> Any:
            try:
                return self._call_with_retries(client.get_quote, instrument_id)
            except Exception as exc:
                warnings.append(
                    f"{symbol_code}: quote {instrument_id} unavailable: {type(exc).__name__}: {exc}"
                )
                return None

        # DCE monthly-average contracts are distinct from standard deliveries
        # with the same month and must not overwrite their contract keys.
        if exchange == "DCE":
            active_ids = [s for s in active_ids if not s.endswith("F")]
            expired_ids = [s for s in expired_ids if not s.endswith("F")]

        # Active contracts take priority; expired contracts are ordered newest first.
        candidates: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        for iid in active_ids:
            if iid in seen_ids:
                continue
            seen_ids.add(iid)
            candidates.append(
                {
                    "instrument_id": iid,
                    "source_expired": False,
                    "activity_rank": 0,
                    "delivery": _estimate_delivery(
                        iid, exchange, start_dt.year, source_expired=False
                    ),
                }
            )
        for iid in expired_ids:
            if iid in seen_ids:
                continue
            seen_ids.add(iid)
            candidates.append(
                {
                    "instrument_id": iid,
                    "source_expired": True,
                    "activity_rank": 1,
                    "delivery": _estimate_delivery(
                        iid, exchange, start_dt.year, source_expired=True
                    ),
                }
            )
        candidates.sort(
            key=lambda item: (
                item["activity_rank"],
                0 if item["activity_rank"] == 0 else -(
                    (item["delivery"][0] if item["delivery"] else 0) * 12
                    + (item["delivery"][1] if item["delivery"] else 0)
                ),
                item["instrument_id"],
            )
        )
        known_keys: set[str] = set()

        new_meta_rows: list[dict[str, Any]] = []
        daily_frames: list[pd.DataFrame] = []
        skipped_contracts = 0
        fetched_count = 0
        probe_attempts = 0
        processed_contracts = 0

        def _process_contract(
            instrument_id: str,
            *,
            source_expired: bool | None,
            is_probe: bool,
            probe_targets: list[tuple[int, int]] | None,
            allow_errors: bool,
            pre_fetched_kline: Any | None = None,
            quote: Any = None,
        ) -> tuple[dict[str, Any] | None, pd.DataFrame | None, bool]:
            nonlocal fetched_count
            try:
                parsed = None if is_probe else _quote_delivery(quote)
                unambiguous = None if is_probe else parse_contract_delivery(instrument_id, exchange)
                prefetch_delivery = parsed or unambiguous
                if prefetch_delivery is not None:
                    key = make_contract_key(exchange, symbol_code, *prefetch_delivery)
                    known_keys.add(key)
                    if source_expired and key in existing_ready_keys:
                        return None, None, True
                if pre_fetched_kline is None:
                    fetched_count += 1
                    kline_raw = self._call_with_retries(
                        client.get_kline_serial,
                        instrument_id,
                        _DAILY_DURATION_SECONDS,
                        data_length=_DAILY_KLINE_LENGTH,
                    )
                else:
                    kline_raw = pre_fetched_kline

                sub, ohlc, local_ts = _clean_kline(kline_raw)
                has_bars = not sub.empty
                if has_bars:
                    dates = local_ts.dt.normalize().astype("datetime64[ns]")
                    min_date = dates.min()
                    max_date = dates.max()
                    if parsed is None:
                        parsed = parse_contract_delivery(
                            instrument_id, exchange, min_date, max_date
                        )
                else:
                    dates = pd.Series(dtype="datetime64[ns]")
                    min_date = pd.NaT
                    max_date = pd.NaT

                if is_probe and not has_bars:
                    # Unknown/not-listed probe contract: skip silently.
                    return None, None, False

                if parsed is None:
                    if not has_bars and not is_probe:
                        # Non-CZCE ids are unambiguous without quote dates.
                        parsed = parse_contract_delivery(instrument_id, exchange)
                    if parsed is None:
                        if has_bars:
                            warnings.append(
                                f"{symbol_code}: failed to resolve delivery for "
                                f"{instrument_id} from K-line range "
                                f"[{min_date}, {max_date}]"
                            )
                        elif not is_probe:
                            warnings.append(
                                f"{symbol_code}: unsupported/malformed contract id "
                                f"{instrument_id}"
                            )
                        return None, None, False

                if probe_targets is not None and parsed not in probe_targets:
                    if has_bars:
                        warnings.append(
                            f"{symbol_code}: filtered probe contract {instrument_id} "
                            f"resolved to {parsed[0]:04d}-{parsed[1]:02d}, "
                            f"outside expected target(s) {probe_targets}"
                        )
                    return None, None, False

                delivery_year, delivery_month = int(parsed[0]), int(parsed[1])
                contract_key = make_contract_key(
                    exchange, symbol_code, delivery_year, delivery_month
                )
                if not is_probe:
                    known_keys.add(contract_key)
                if source_expired and contract_key in existing_ready_keys:
                    return None, None, True
                if is_probe:
                    quote = _read_quote(instrument_id)

                last_trade_date = _expire_datetime_to_date(
                    _quote_get(quote, "expire_datetime")
                )
                if pd.isna(last_trade_date):
                    last_trade_date = _expire_datetime_to_date(
                        _quote_get(quote, "last_trade_date")
                    )
                exit_cutoff = compute_exit_cutoff_date(
                    delivery_year,
                    delivery_month,
                    None if pd.isna(last_trade_date) else last_trade_date,
                )

                multiplier = _first_valid_float(
                    _quote_get(quote, "volume_multiple"),
                    getattr(spec, "multiplier", float("nan")),
                    positive=True,
                )
                tick_size = _first_valid_float(
                    _quote_get(quote, "price_tick"),
                    getattr(spec, "tick_size", float("nan")),
                    positive=True,
                )
                upper_limit = _to_float(_quote_get(quote, "upper_limit"))
                lower_limit = _to_float(_quote_get(quote, "lower_limit"))

                expired_opt = _to_optional_bool(
                    _quote_get(quote, "expired", None)
                )
                if expired_opt is not None:
                    expired = expired_opt
                elif source_expired is not None:
                    expired = bool(source_expired)
                else:
                    month_start = delivery_month_start(
                        delivery_year, delivery_month
                    )
                    expired = bool(
                        (not pd.isna(last_trade_date) and last_trade_date < today)
                        or month_start < today
                    )

                meta_row: dict[str, Any] = {
                    "contract_key": contract_key,
                    "instrument_id": instrument_id,
                    "symbol": symbol_code,
                    "exchange": exchange,
                    "delivery_year": delivery_year,
                    "delivery_month": delivery_month,
                    "delivery_month_start": delivery_month_start(
                        delivery_year, delivery_month
                    ),
                    "last_trade_date": last_trade_date,
                    "exit_cutoff_date": exit_cutoff,
                    "multiplier": multiplier,
                    "tick_size": tick_size,
                    "upper_limit": upper_limit,
                    "lower_limit": lower_limit,
                    "expired": expired,
                    "updated_at": now,
                }

                daily_df: pd.DataFrame | None = None
                if has_bars:
                    start_mask = dates >= start_dt
                    if end_dt is not None:
                        start_mask &= dates <= end_dt
                    if self.exclude_unclosed:
                        start_mask &= dates <= last_closed
                    if start_mask.any():
                        ohlc_f = ohlc.loc[start_mask].reset_index(drop=True)
                        dates_f = dates.loc[start_mask].reset_index(drop=True)
                        oi_f = _extract_open_interest(sub.loc[start_mask]).reset_index(
                            drop=True
                        )
                        vol_f = _extract_volume(sub.loc[start_mask]).reset_index(
                            drop=True
                        )
                        upper_f = _extract_numeric_column(
                            sub.loc[start_mask], "upper_limit"
                        ).reset_index(drop=True)
                        lower_f = _extract_numeric_column(
                            sub.loc[start_mask], "lower_limit"
                        ).reset_index(drop=True)
                        daily_df = pd.DataFrame(
                            {
                                "trade_date": dates_f.astype("datetime64[ns]"),
                                "symbol": symbol_code,
                                "contract_key": contract_key,
                                "instrument_id": instrument_id,
                                "delivery_year": delivery_year,
                                "delivery_month": delivery_month,
                                "open": ohlc_f["open"].astype("float64"),
                                "high": ohlc_f["high"].astype("float64"),
                                "low": ohlc_f["low"].astype("float64"),
                                "close": ohlc_f["close"].astype("float64"),
                                "volume": vol_f.astype("float64"),
                                "open_interest": oi_f.astype("float64"),
                                "upper_limit": upper_f.astype("float64"),
                                "lower_limit": lower_f.astype("float64"),
                            }
                        )
                        daily_df = daily_df.drop_duplicates(
                            subset=["trade_date", "contract_key"], keep="last"
                        ).reset_index(drop=True)
                if daily_df is not None and (expired or source_expired):
                    # Persist the requested range checked against the historical serial.
                    # Its first observed bar may come after the requested start.
                    meta_row["daily_sync_start"] = start_dt
                    meta_row["daily_sync_end"] = sync_end
                elif contract_key in existing_by_key.index:
                    for column in ("daily_sync_start", "daily_sync_end"):
                        meta_row[column] = existing_by_key.at[contract_key, column]
                return meta_row, daily_df, False
            except Exception as exc:  # noqa: BLE001
                if allow_errors:
                    warnings.append(
                        f"{symbol_code}: probe {instrument_id} failed: "
                        f"{type(exc).__name__}: {exc}"
                    )
                    return None, None, False
                raise

        # --- known (active + query-expired) contracts -------------------
        pending = []
        for item in candidates:
            # Only four-digit delivery codes resolve without quote or bar dates.
            delivery = item["delivery"] if exchange != "CZCE" else None
            if item["source_expired"] and delivery is not None:
                key = make_contract_key(exchange, symbol_code, *delivery)
                known_keys.add(key)
                if (
                    delivery_month_start(*delivery) + pd.Timedelta(days=31) < start_dt
                    or key in existing_ready_keys
                    or key in legacy_start_covered_keys
                ):
                    skipped_contracts += 1
                    continue
            pending.append(item)

        get_quote_list = getattr(client, "get_quote_list", None)
        batch_quotes: Mapping[str, Any] = {}
        batch_end = 0
        for index, item in enumerate(pending):
            if max_cap is not None and fetched_count >= max_cap:
                break
            if callable(get_quote_list) and index == batch_end:
                batch_size = _QUOTE_BATCH_SIZE
                if max_cap is not None:
                    batch_size = min(batch_size, max_cap - fetched_count)
                batch_end = index + batch_size
                batch_ids = [
                    candidate["instrument_id"] for candidate in pending[index:batch_end]
                ]
                try:
                    quotes = self._call_with_retries(get_quote_list, batch_ids)
                    batch_quotes = (
                        quotes if isinstance(quotes, Mapping) else _index_quotes(batch_ids, quotes)
                    )
                except Exception as exc:
                    warnings.append(
                        f"{symbol_code}: quote batch unavailable: {type(exc).__name__}: {exc}"
                    )
                    batch_quotes = {}

            instrument_id = item["instrument_id"]
            quote = batch_quotes.get(instrument_id)
            if quote is None:
                quote = _read_quote(instrument_id)
            meta_row, daily_df, was_skipped = _process_contract(
                instrument_id,
                source_expired=item["source_expired"],
                is_probe=False,
                probe_targets=None,
                allow_errors=False,
                quote=quote,
            )
            if was_skipped:
                skipped_contracts += 1
                continue
            if meta_row is not None:
                item["delivery"] = (meta_row["delivery_year"], meta_row["delivery_month"])
                new_meta_rows.append(meta_row)
                processed_contracts += 1
            if daily_df is not None and not daily_df.empty:
                daily_frames.append(daily_df)

        # --- optional historical probing --------------------------------
        if probe_historical and (max_cap is None or fetched_count < max_cap):
            estimated: list[tuple[int, int]] = []
            for item in candidates:
                delivery = item.get("delivery")
                if delivery is not None:
                    estimated.append((int(delivery[0]), int(delivery[1])))
            if estimated:
                earliest = min(estimated)
                probe_targets_map: dict[str, list[tuple[int, int]]] = {}
                if earliest > (start_dt.year, start_dt.month):
                    for year, month in _iter_year_months(
                        start_dt.year,
                        start_dt.month,
                        earliest[0],
                        earliest[1],
                    ):
                        try:
                            probe_id = build_tq_contract_id(
                                exchange, symbol_code, year, month
                            )
                        except ValueError:
                            continue
                        if make_contract_key(exchange, symbol_code, year, month) in known_keys:
                            continue
                        probe_targets_map.setdefault(probe_id, []).append(
                            (year, month)
                        )
                for probe_id, targets in probe_targets_map.items():
                    if max_cap is not None and fetched_count >= max_cap:
                        break
                    if incremental:
                        expected_keys = {
                            make_contract_key(
                                exchange, symbol_code, year, month
                            )
                            for year, month in targets
                        }
                        if expected_keys and expected_keys.issubset(
                            existing_ready_keys
                        ):
                            skipped_contracts += 1
                            continue
                    fetched_count += 1
                    probe_attempts += 1
                    try:
                        probe_kline = client.get_kline_serial(
                            probe_id,
                            _DAILY_DURATION_SECONDS,
                            data_length=_DAILY_KLINE_LENGTH,
                        )
                    except Exception:
                        # Unlisted probe contracts are expected to fail; skip quietly.
                        continue
                    meta_row, daily_df, was_skipped = _process_contract(
                        probe_id,
                        source_expired=True,
                        is_probe=True,
                        probe_targets=targets,
                        allow_errors=True,
                        pre_fetched_kline=probe_kline,
                    )
                    if was_skipped:
                        skipped_contracts += 1
                        continue
                    if meta_row is not None:
                        new_meta_rows.append(meta_row)
                        processed_contracts += 1
                    if daily_df is not None and not daily_df.empty:
                        daily_frames.append(daily_df)

        # --- persist via idempotent upserts ----------------------------
        new_daily_rows = 0
        if daily_frames:
            new_daily_df = pd.concat(daily_frames, ignore_index=True)
            new_daily_rows = len(new_daily_df)
            upsert_parquet(
                daily_path,
                new_daily_df,
                RAW_DAILY_PK,
                RAW_DAILY_SCHEMA,
                sort_cols=RAW_DAILY_PK,
            )

        merged_meta = existing_meta
        if new_meta_rows:
            new_meta_df = pd.DataFrame(new_meta_rows)
            merged_meta = upsert_parquet(
                meta_path,
                new_meta_df,
                CONTRACT_META_PK,
                CONTRACT_META_SCHEMA,
                sort_cols=CONTRACT_META_PK,
            )

        if not merged_meta.empty and "symbol" in merged_meta.columns:
            symbol_meta = merged_meta.loc[
                merged_meta["symbol"].astype(str) == symbol_code
            ]
            if not symbol_meta.empty:
                warnings.extend(
                    verify_contract_meta(symbol_meta, self._universe)
                )
        warnings = list(dict.fromkeys(warnings))

        return {
            "symbol": symbol_code,
            "exchange": exchange,
            "contracts_queried": len(candidates),
            "contracts_processed": processed_contracts,
            "contracts_skipped": skipped_contracts,
            "contracts_probed": probe_attempts,
            "meta_rows": len(new_meta_rows),
            "daily_rows": new_daily_rows,
            "rows": new_daily_rows,
            "warnings": warnings,
        }

    # ------------------------------------------------------------------
    # Main-continuous 60m bars
    # ------------------------------------------------------------------
    def sync_symbol_60m(
        self,
        symbol: str,
        data_length: int = 2000,
        incremental: bool = True,
    ) -> dict[str, Any]:
        symbol_code, spec = self._resolve_symbol(symbol)
        exchange = str(getattr(spec, "exchange", "")).strip().upper()
        if not exchange:
            raise ValueError(f"No exchange configured for symbol {symbol_code!r}")
        instrument_id = f"KQ.m@{exchange}.{symbol_code}"
        client = self._ensure_client()

        now = self._now_shanghai()
        kline_raw = self._call_with_retries(
            client.get_kline_serial,
            instrument_id,
            _MINUTE_BAR_DURATION_SECONDS,
            data_length=int(data_length),
        )
        sub, ohlc, local_ts = _clean_kline(kline_raw)
        if self.exclude_unclosed:
            closed = local_ts + pd.Timedelta(seconds=_MINUTE_BAR_DURATION_SECONDS) <= now
            sub, ohlc, local_ts = sub.loc[closed], ohlc.loc[closed], local_ts.loc[closed]
        warnings: list[str] = []

        out_path = self.raw_dir / "60m" / f"{symbol_code}.parquet"
        rows_written = 0
        if not sub.empty:
            bar_start_at = local_ts.astype("datetime64[ns]").reset_index(drop=True)
            bar_end_at = (bar_start_at + pd.Timedelta(minutes=60)).astype(
                "datetime64[ns]"
            )
            available_at = bar_end_at.where(bar_end_at <= now)
            trade_date = infer_futures_trade_date(
                bar_start_at, self.trading_calendar
            )
            if not isinstance(trade_date, pd.Series):
                trade_date = pd.Series(
                    [trade_date] * len(bar_start_at), dtype="datetime64[ns]"
                )
            trade_date = pd.Series(
                trade_date.to_numpy(), dtype="datetime64[ns]"
            )
            oi_series = _extract_open_interest(sub).reset_index(drop=True)
            vol_series = _extract_volume(sub).reset_index(drop=True)
            out_df = pd.DataFrame(
                {
                    "bar_start_at": bar_start_at,
                    "bar_end_at": bar_end_at,
                    "available_at": available_at,
                    "trade_date": trade_date,
                    "symbol": symbol_code,
                    "instrument_id": instrument_id,
                    "open": ohlc["open"].reset_index(drop=True).astype("float64"),
                    "high": ohlc["high"].reset_index(drop=True).astype("float64"),
                    "low": ohlc["low"].reset_index(drop=True).astype("float64"),
                    "close": ohlc["close"].reset_index(drop=True).astype("float64"),
                    "volume": vol_series.astype("float64"),
                    "open_interest": oi_series.astype("float64"),
                }
            )
            out_df = out_df.drop_duplicates(
                subset=["bar_start_at", "symbol"], keep="last"
            ).reset_index(drop=True)
            rows_written = int(len(out_df))
            upsert_parquet(
                out_path,
                out_df,
                RAW_60M_PK,
                RAW_60M_SCHEMA,
                sort_cols=RAW_60M_PK,
            )
        else:
            # Keep an explicitly typed empty file when there is nothing to write.
            upsert_parquet(
                out_path,
                pd.DataFrame(),
                RAW_60M_PK,
                RAW_60M_SCHEMA,
                sort_cols=RAW_60M_PK,
            )

        return {
            "symbol": symbol_code,
            "instrument_id": instrument_id,
            "rows": rows_written,
            "bar_rows": rows_written,
            "incremental": bool(incremental),
            "warnings": warnings,
        }

    # ------------------------------------------------------------------
    # Universe batch sync
    # ------------------------------------------------------------------
    def sync_universe(
        self,
        symbols: Iterable[str] | None = None,
        start_date: str | _dt.date | pd.Timestamp = "2015-01-01",
        incremental: bool = True,
        include_60m: bool = True,
        probe_historical: bool = False,
        end_date: str | _dt.date | pd.Timestamp | None = None,
    ) -> dict[str, Any]:
        started = time.perf_counter()
        if symbols is None:
            symbol_list = list(get_research_symbols(self._universe))
        elif isinstance(symbols, str):
            symbol_list = [symbols]
        else:
            symbol_list = [str(s) for s in symbols]

        warnings: list[str] = []
        errors: list[str] = []
        per_symbol: dict[str, Any] = {}
        total_rows = 0
        total_daily_rows = 0
        total_60m_rows = 0
        total_meta_rows = 0
        succeeded = 0

        for raw_symbol in symbol_list:
            try:
                symbol_code, _ = self._resolve_symbol(raw_symbol)
            except Exception as exc:
                errors.append(
                    f"{raw_symbol}: {type(exc).__name__}: {exc}"
                )
                per_symbol[str(raw_symbol)] = {"error": str(exc)}
                continue

            symbol_result: dict[str, Any] = {}
            try:
                daily_stats = self.sync_symbol_daily(
                    symbol_code,
                    start_date=start_date,
                    incremental=incremental,
                    probe_historical=probe_historical,
                    end_date=end_date,
                )
                symbol_result["daily"] = daily_stats
                total_daily_rows += int(daily_stats.get("daily_rows", 0))
                total_meta_rows += int(daily_stats.get("meta_rows", 0))
                warnings.extend(daily_stats.get("warnings", []))

                if include_60m:
                    stats_60m = self.sync_symbol_60m(
                        symbol_code,
                        incremental=incremental,
                    )
                    symbol_result["60m"] = stats_60m
                    total_60m_rows += int(stats_60m.get("rows", 0))
                    warnings.extend(stats_60m.get("warnings", []))
                succeeded += 1
            except Exception as exc:  # noqa: BLE001 - isolate per-symbol failures
                message = f"{raw_symbol}: {type(exc).__name__}: {exc}"
                errors.append(message)
                symbol_result["error"] = message
            per_symbol[symbol_code] = symbol_result

        total_rows = total_daily_rows + total_60m_rows
        elapsed = time.perf_counter() - started
        deduped_warnings = list(dict.fromkeys(warnings))
        return {
            "symbols": symbol_list,
            "n_symbols": len(symbol_list),
            "succeeded": succeeded,
            "failed": len(errors),
            "elapsed_seconds": elapsed,
            "elapsed_sec": elapsed,
            "elapsed": elapsed,
            "duration": elapsed,
            "rows": total_rows,
            "total_rows": total_rows,
            "daily_rows": total_daily_rows,
            "rows_60m": total_60m_rows,
            "meta_rows": total_meta_rows,
            "warnings": deduped_warnings,
            "errors": errors,
            "per_symbol": per_symbol,
        }


__all__ = [
    "TqClientProtocol",
    "TqSdkClient",
    "TqDataLoader",
    "verify_contract_meta",
]
