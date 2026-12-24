"""Project paths and YAML configuration loader."""
from __future__ import annotations

from dataclasses import dataclass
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
        )
    return out


def get_research_symbols(universe: dict[str, SymbolSpec] | None = None) -> list[str]:
    u = universe if universe is not None else load_universe()
    return [code for code, spec in u.items() if spec.research_pool]


def get_exec_100k_hint_symbols(universe: dict[str, SymbolSpec] | None = None) -> list[str]:
    u = universe if universe is not None else load_universe()
    return [code for code, spec in u.items() if spec.exec_pool_100k_hint]
