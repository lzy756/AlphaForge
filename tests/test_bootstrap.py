"""Bootstrap smoke tests for AlphaForge project structure and configuration."""
from __future__ import annotations

from alphaforge.config import (
    get_exec_100k_hint_symbols,
    get_research_symbols,
    load_settings,
    load_universe,
)


def test_settings_load_and_risk_guards() -> None:
    settings = load_settings()
    assert settings["project"]["name"] == "AlphaForge"
    assert settings["portfolio"]["initial_capital_cny"] == 100000.0
    assert settings["portfolio"]["max_notional_leverage"] <= 3.0
    assert settings["portfolio"]["max_margin_utilization"] <= 0.35
    assert settings["data"]["min_days_to_delivery_month"] >= 20

    splits = settings["splits"]
    assert splits["train"]["end"] < splits["validation"]["start"]
    assert splits["validation"]["end"] < splits["oos_vault"]["start"]


def test_universe_metadata_and_100k_pool() -> None:
    universe = load_universe()
    research = get_research_symbols(universe)
    exec_100k = get_exec_100k_hint_symbols(universe)

    assert len(research) >= 40
    assert len(exec_100k) >= 20
    # 原油 SC 单手名义价值过高，必须排除在 10w 执行池之外
    assert "sc" in research
    assert "sc" not in exec_100k
    # 10w 执行池必须覆盖至少 4 个独立板块，杜绝假分散
    exec_sectors = {universe[c].sector for c in exec_100k}
    assert len(exec_sectors) >= 4
