"""Tests for Phase 3 universe expansion (48 baseline -> 61 research symbols)."""
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from alphaforge.config import (
    CONFIG_DIR,
    SymbolSpec,
    get_baseline_symbols,
    get_exec_100k_hint_symbols,
    get_research_symbols,
    load_universe,
    load_yaml,
)
from alphaforge.data.schemas import build_tq_contract_id, normalize_symbol_code

EXPECTED_SECTORS = {
    "ferrous",
    "energy_chem",
    "nonferrous",
    "precious",
    "oilseeds",
    "grains_agri",
    "softs",
    "new_energy",
}

BASELINE_48 = {
    # ferrous (9)
    "rb",
    "hc",
    "FG",
    "SA",
    "SM",
    "SF",
    "i",
    "jm",
    "j",
    # energy_chem (17)
    "TA",
    "MA",
    "UR",
    "PF",
    "v",
    "l",
    "pp",
    "eg",
    "eb",
    "fu",
    "bu",
    "sp",
    "lu",
    "br",
    "ru",
    "pg",
    "sc",
    # oilseeds (6)
    "m",
    "RM",
    "PK",
    "y",
    "p",
    "OI",
    # grains_agri (5)
    "c",
    "cs",
    "jd",
    "AP",
    "lh",
    # softs (2)
    "SR",
    "CF",
    # new_energy (2)
    "si",
    "lc",
    # nonferrous (5)
    "ao",
    "cu",
    "al",
    "zn",
    "ni",
    # precious (2)
    "au",
    "ag",
}

BASELINE_EXEC_100K_27 = {
    "rb",
    "hc",
    "FG",
    "SA",
    "SM",
    "SF",
    "TA",
    "MA",
    "UR",
    "PF",
    "v",
    "l",
    "pp",
    "eg",
    "eb",
    "fu",
    "bu",
    "sp",
    "lu",
    "m",
    "RM",
    "PK",
    "c",
    "cs",
    "jd",
    "SR",
    "si",
}

# Authoritative metadata for the 13 Phase 3 expansion contracts:
# code -> (exchange, sector, multiplier, tick_size, has_night, listing_date)
EXPANSION_13: dict[str, tuple[str, str, float, float, bool, str]] = {
    "sn": ("SHFE", "nonferrous", 1.0, 10.0, True, "2015-03-27"),
    "ss": ("SHFE", "ferrous", 5.0, 5.0, True, "2019-09-25"),
    "pb": ("SHFE", "nonferrous", 5.0, 5.0, True, "2011-03-24"),
    "nr": ("INE", "energy_chem", 10.0, 5.0, True, "2019-08-12"),
    "a": ("DCE", "oilseeds", 10.0, 1.0, True, "2002-03-15"),
    "b": ("DCE", "oilseeds", 10.0, 1.0, True, "2004-12-22"),
    "bz": ("DCE", "energy_chem", 30.0, 1.0, True, "2025-07-08"),
    "SH": ("CZCE", "energy_chem", 30.0, 1.0, True, "2023-09-15"),
    "PX": ("CZCE", "energy_chem", 5.0, 2.0, True, "2023-09-15"),
    "PR": ("CZCE", "energy_chem", 15.0, 2.0, True, "2024-08-30"),
    "CJ": ("CZCE", "grains_agri", 5.0, 5.0, False, "2019-04-30"),
    "PL": ("CZCE", "energy_chem", 20.0, 1.0, True, "2025-07-22"),
    "ps": ("GFEX", "new_energy", 3.0, 5.0, False, "2024-12-26"),
}


def test_universe_counts_and_baseline_isolation() -> None:
    universe = load_universe()
    baseline = get_baseline_symbols(universe)
    research = get_research_symbols(universe)
    exec_hints = get_exec_100k_hint_symbols(universe)

    assert len(universe) == 61
    assert len(baseline) == 48
    assert len(research) == 61
    assert set(baseline) == BASELINE_48
    assert set(research) == BASELINE_48 | set(EXPANSION_13)
    assert set(research) - set(baseline) == set(EXPANSION_13)
    # Default calls without passing universe match explicit universe calls
    assert get_baseline_symbols() == baseline
    assert get_research_symbols() == research
    # Exec 100k hints remain strictly unchanged (all 13 new symbols must be False)
    assert set(exec_hints) == BASELINE_EXEC_100K_27
    for code in EXPANSION_13:
        assert universe[code].exec_pool_100k_hint is False
        assert universe[code].baseline_pool is False
        assert universe[code].research_pool is True


def test_expansion_13_authoritative_contract_metadata() -> None:
    universe = load_universe()
    for code, (exchange, sector, multiplier, tick_size, has_night, listing_date) in (
        EXPANSION_13.items()
    ):
        spec = universe[code]
        assert spec.code == code
        assert spec.exchange == exchange
        assert spec.sector == sector
        assert spec.multiplier == multiplier
        assert spec.tick_size == tick_size
        assert spec.has_night is has_night
        assert spec.listing_date == listing_date
        assert spec.research_pool is True
        assert spec.baseline_pool is False
        assert spec.exec_pool_100k_hint is False


def test_sector_ids_and_exchange_casing_compatibility() -> None:
    raw = load_yaml(CONFIG_DIR / "universe.yaml")
    sectors = raw["sectors"]
    assert set(sectors.keys()) == EXPECTED_SECTORS

    universe = load_universe()
    supported_exchanges = {"SHFE", "INE", "DCE", "CZCE", "GFEX"}
    for code, spec in universe.items():
        assert spec.sector in EXPECTED_SECTORS
        assert spec.exchange in supported_exchanges
        assert spec.multiplier > 0
        assert spec.tick_size > 0
        assert spec.listing_date is not None
        date.fromisoformat(spec.listing_date)
        if spec.exchange == "CZCE":
            assert code == code.upper(), f"CZCE code {code!r} must be uppercase"
        else:
            assert code == code.lower(), f"{spec.exchange} code {code!r} must be lowercase"


def test_expansion_schema_normalization_and_tq_ids() -> None:
    universe = load_universe()
    for code, (exchange, *_rest) in EXPANSION_13.items():
        assert normalize_symbol_code(code.upper(), universe) == code
        assert normalize_symbol_code(code.lower(), universe) == code
        tq_id = build_tq_contract_id(exchange, code, 2026, 5)
        if exchange == "CZCE":
            assert tq_id == f"CZCE.{code}605"
        else:
            assert tq_id == f"{exchange}.{code}2605"


def test_as_of_date_listing_filters() -> None:
    universe = load_universe()

    # End of Phase 2 validation (2023-12-31): all 48 baseline listed;
    # 4 post-2023 expansion symbols (PR, ps, bz, PL) must be excluded -> 57 total.
    baseline_2023 = get_baseline_symbols(universe, as_of_date="2023-12-31")
    research_2023 = get_research_symbols(universe, as_of_date="2023-12-31")
    assert set(baseline_2023) == BASELINE_48
    assert len(research_2023) == 57
    assert set(research_2023) == (BASELINE_48 | set(EXPANSION_13)) - {"PR", "ps", "bz", "PL"}

    # Exact listing-day boundary checks: excluded on day-1, included on listing day
    for code in ("SH", "PX", "PR", "ps", "bz", "PL", "sn", "ss", "nr", "CJ", "lc", "br", "ao"):
        listing_str = universe[code].listing_date
        assert listing_str is not None
        day_before = (date.fromisoformat(listing_str) - timedelta(days=1)).isoformat()
        assert code not in get_research_symbols(universe, as_of_date=day_before)
        assert code in get_research_symbols(universe, as_of_date=listing_str)

    # Full 61 available on/after newest listing (PL: 2025-07-22)
    assert len(get_research_symbols(universe, as_of_date="2025-07-21")) == 60
    assert len(get_research_symbols(universe, as_of_date="2025-07-22")) == 61
    assert len(get_research_symbols(universe, as_of_date="2025-12-31")) == 61

    # Earlier baseline as_of_date excludes newer baseline listings too (e.g. 2022-12-31)
    baseline_2022 = set(get_baseline_symbols(universe, as_of_date="2022-12-31"))
    assert "si" in baseline_2022
    assert {"ao", "lc", "br"}.isdisjoint(baseline_2022)
    assert len(baseline_2022) == 45

    # Exec 100k hint selector also honors as_of_date consistently
    exec_2020_start = set(get_exec_100k_hint_symbols(universe, as_of_date="2020-01-01"))
    assert "rb" in exec_2020_start
    assert {"si", "PK", "PF", "lu"}.isdisjoint(exec_2020_start)

    # Pre-sn/ni boundary (2015-01-01) includes a, b, pb but excludes sn, ni, ss, nr, CJ
    research_2015 = set(get_research_symbols(universe, as_of_date="2015-01-01"))
    assert {"a", "b", "pb", "rb"}.issubset(research_2015)
    assert {"sn", "ni", "ss", "nr", "CJ", "SH", "PX", "PR", "ps", "bz", "PL"}.isdisjoint(
        research_2015
    )


@pytest.mark.parametrize(
    "bad_date",
    [
        "",
        "2024/01/01",
        "2024-1-1",
        "2024-02-30",
        "2024-01-01T15:00:00",
        "not-a-date",
    ],
)
def test_invalid_as_of_date_raises_value_error(bad_date: str) -> None:
    universe = load_universe()
    with pytest.raises(ValueError, match="as_of_date"):
        get_research_symbols(universe, as_of_date=bad_date)
    with pytest.raises(ValueError, match="as_of_date"):
        get_baseline_symbols(universe, as_of_date=bad_date)
    with pytest.raises(ValueError, match="as_of_date"):
        get_exec_100k_hint_symbols(universe, as_of_date=bad_date)


def test_symbol_spec_constructor_compatibility_and_legacy_fallbacks(tmp_path: Path) -> None:
    # 7-arg positional constructor (legacy minimal call)
    minimal = SymbolSpec("rb", "螺纹钢", "SHFE", "ferrous", 10.0, 1.0, True)
    assert minimal.research_pool is True
    assert minimal.exec_pool_100k_hint is False
    assert minimal.note == ""
    assert minimal.baseline_pool is True
    assert minimal.listing_date is None

    # 10-arg positional constructor (pre-expansion full call)
    legacy_full = SymbolSpec(
        "rb", "螺纹钢", "SHFE", "ferrous", 10.0, 1.0, True, True, True, "legacy note"
    )
    assert legacy_full.note == "legacy note"
    assert legacy_full.baseline_pool is True
    assert legacy_full.listing_date is None

    # Keyword constructor matching quality.py / external callers without new fields
    kw_legacy = SymbolSpec(
        code="cu",
        name="沪铜",
        exchange="SHFE",
        sector="nonferrous",
        multiplier=5.0,
        tick_size=10.0,
        has_night=True,
        research_pool=True,
        exec_pool_100k_hint=False,
        note="",
    )
    assert kw_legacy.baseline_pool is True
    assert kw_legacy.listing_date is None

    # Legacy specs without listing_date remain eligible under as_of_date
    mixed = {
        "rb": minimal,
        "ps": SymbolSpec(
            code="ps",
            name="多晶硅",
            exchange="GFEX",
            sector="new_energy",
            multiplier=3.0,
            tick_size=5.0,
            has_night=False,
            research_pool=True,
            exec_pool_100k_hint=False,
            baseline_pool=False,
            listing_date="2024-12-26",
        ),
        "duck": SimpleNamespace(
            code="duck",
            research_pool=True,
            exec_pool_100k_hint=True,
        ),
    }
    assert get_baseline_symbols(mixed, as_of_date="2020-01-01") == ["rb", "duck"]
    assert get_research_symbols(mixed, as_of_date="2020-01-01") == ["rb", "duck"]
    assert get_research_symbols(mixed, as_of_date="2025-01-01") == ["rb", "ps", "duck"]

    # Invalid listing_date rejected on SymbolSpec
    with pytest.raises(ValueError, match="listing_date"):
        SymbolSpec(
            "ps",
            "多晶硅",
            "GFEX",
            "new_energy",
            3.0,
            5.0,
            False,
            listing_date="2024-13-01",
        )

    # Custom YAML with omitted baseline_pool/listing_date and unquoted YAML date
    custom_yaml = tmp_path / "universe.yaml"
    custom_yaml.write_text(
        "symbols:\n"
        "  old_sym: {name: Old, exchange: SHFE, sector: ferrous, multiplier: 10, tick_size: 1.0, has_night: true}\n"
        "  new_sym: {name: New, exchange: GFEX, sector: new_energy, multiplier: 3, tick_size: 5.0, has_night: false, baseline_pool: false, listing_date: 2024-12-26}\n",
        encoding="utf-8",
    )
    loaded = load_universe(custom_yaml)
    assert loaded["old_sym"].baseline_pool is True
    assert loaded["old_sym"].listing_date is None
    assert loaded["new_sym"].baseline_pool is False
    assert loaded["new_sym"].listing_date == "2024-12-26"
    assert get_baseline_symbols(loaded) == ["old_sym"]
    assert get_research_symbols(loaded, as_of_date="2024-12-25") == ["old_sym"]
    assert get_research_symbols(loaded, as_of_date="2024-12-26") == ["old_sym", "new_sym"]
