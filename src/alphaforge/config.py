"""Project paths and YAML configuration loader."""
from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT: Path = Path(__file__).resolve().parents[2]
CONFIG_DIR: Path = PROJECT_ROOT / "config"
DATA_DIR: Path = PROJECT_ROOT / "data"
RAW_DATA_DIR: Path = DATA_DIR / "raw"
PROCESSED_DATA_DIR: Path = DATA_DIR / "processed"
VAULT_DIR: Path = DATA_DIR / "vault"
REPORTS_DIR: Path = PROJECT_ROOT / "reports"
LOGS_DIR: Path = PROJECT_ROOT / "logs"

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _parse_iso_date(value: str, field_name: str) -> date:
    if not isinstance(value, str) or not _ISO_DATE_RE.match(value):
        raise ValueError(f"{field_name} must be an ISO date string (YYYY-MM-DD), got {value!r}")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"{field_name} must be a valid calendar ISO date (YYYY-MM-DD), got {value!r}"
        ) from exc


def _normalize_optional_listing_date(raw: Any) -> str | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        raise ValueError(f"listing_date must be an ISO date string (YYYY-MM-DD), got {raw!r}")
    if isinstance(raw, date):
        return raw.isoformat()
    parsed = _parse_iso_date(raw, "listing_date")
    return parsed.isoformat()


@dataclass(frozen=True)
class SymbolSpec:
    code: str
    name: str
    exchange: str
    sector: str
    multiplier: float
    tick_size: float
    has_night: bool
    research_pool: bool = True
    exec_pool_100k_hint: bool = False
    note: str = ""
    baseline_pool: bool = True
    listing_date: str | None = None

    def __post_init__(self) -> None:
        if self.listing_date is not None:
            _parse_iso_date(self.listing_date, "listing_date")


def load_yaml(path: Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping in {path}, got {type(data).__name__}")
    return data


def load_settings(path: Path | None = None) -> dict[str, Any]:
    return load_yaml(path or (CONFIG_DIR / "settings.yaml"))


def load_universe(path: Path | None = None) -> dict[str, SymbolSpec]:
    raw = load_yaml(path or (CONFIG_DIR / "universe.yaml"))
    symbols_raw = raw.get("symbols", {})
    out: dict[str, SymbolSpec] = {}
    for code, meta in symbols_raw.items():
        out[code] = SymbolSpec(
            code=str(code),
            name=str(meta["name"]),
            exchange=str(meta["exchange"]),
            sector=str(meta["sector"]),
            multiplier=float(meta["multiplier"]),
            tick_size=float(meta["tick_size"]),
            has_night=bool(meta["has_night"]),
            research_pool=bool(meta.get("research_pool", True)),
            exec_pool_100k_hint=bool(meta.get("exec_pool_100k_hint", False)),
            note=str(meta.get("note", "")),
            baseline_pool=bool(meta.get("baseline_pool", True)),
            listing_date=_normalize_optional_listing_date(meta.get("listing_date")),
        )
    return out


def _is_listed_as_of(spec: Any, cutoff: date | None) -> bool:
    if cutoff is None:
        return True
    listing_raw = getattr(spec, "listing_date", None)
    if listing_raw is None:
        return True
    listing = _parse_iso_date(listing_raw, "listing_date")
    return listing <= cutoff


def get_baseline_symbols(
    universe: Mapping[str, Any] | None = None,
    as_of_date: str | None = None,
) -> list[str]:
    u = universe if universe is not None else load_universe()
    cutoff = _parse_iso_date(as_of_date, "as_of_date") if as_of_date is not None else None
    return [
        code
        for code, spec in u.items()
        if bool(getattr(spec, "research_pool", True))
        and bool(getattr(spec, "baseline_pool", True))
        and _is_listed_as_of(spec, cutoff)
    ]


def get_research_symbols(
    universe: Mapping[str, Any] | None = None,
    as_of_date: str | None = None,
) -> list[str]:
    u = universe if universe is not None else load_universe()
    cutoff = _parse_iso_date(as_of_date, "as_of_date") if as_of_date is not None else None
    return [
        code
        for code, spec in u.items()
        if bool(getattr(spec, "research_pool", True)) and _is_listed_as_of(spec, cutoff)
    ]


def get_exec_100k_hint_symbols(
    universe: Mapping[str, Any] | None = None,
    as_of_date: str | None = None,
) -> list[str]:
    u = universe if universe is not None else load_universe()
    cutoff = _parse_iso_date(as_of_date, "as_of_date") if as_of_date is not None else None
    return [
        code
        for code, spec in u.items()
        if bool(getattr(spec, "exec_pool_100k_hint", False)) and _is_listed_as_of(spec, cutoff)
    ]
