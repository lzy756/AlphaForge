"""Unit tests for scripts/extra_spot_chrome.py."""

from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

import extra_spot_chrome as esc  # noqa: E402
from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import SPOT_BASIS_SCHEMA  # noqa: E402


SAMPLE_LISTING_HTML = """<!DOCTYPE html>
<html>
<head><title>基准价 - 玉米淀粉商品动态 - 生意社</title></head>
<body>
<ul>
  <li>
    <span>[ <a href="https://www.100ppi.com/news/list-18-1217-1.html">基准价</a> ]</span>
    <a href="https://www.100ppi.com/news/detail-20261225-6692649.html">12月25日生意社玉米淀粉基准价为2712.00元/吨</a>
    <span>2026-12-25 08:30</span>
  </li>
  <li>
    <span>[ <a href="https://www.100ppi.com/news/list-18-1217-1.html">基准价</a> ]</span>
    <a href="https://www.100ppi.com/news/detail-20261224-6686087.html">12月24日生意社玉米淀粉基准价为2720.00元/吨</a>
    <span>2026-12-24 08:30</span>
  </li>
  <li>
    <span>[ 基准价 ]</span>
    <a href="https://www.100ppi.com/news/detail-20261223-6679605.html">12月23日生意社玉米淀粉基准价为2725.00元/吨</a>
    <span>2026-12-23 18:05</span>
  </li>
  <li>
    <span>[ 基准价 ]</span>
    <a href="https://www.100ppi.com/news/detail-20261222-6673123.html">12月21日生意社玉米淀粉基准价为2730.00元/吨</a>
    <span>2026-12-22 08:30</span>
  </li>
  <li>
    <span>[ 基准价 ]</span>
    <a href="https://www.100ppi.com/news/detail-20261221-6667494.html">12月21日生意社玉米淀粉基准价为2732.00美元/吨</a>
    <span>2026-12-21 08:30</span>
  </li>
</ul>
<div class="pager"><a href="list--1217-3107-2.html">下一页</a></div>
</body>
</html>
"""

SAMPLE_DETAIL_HTML = """<!DOCTYPE html>
<html>
<head><title>12月25日生意社玉米淀粉基准价为2712.00元/吨 - 商品动态 - 生意社</title></head>
<body>
<h1>12月25日生意社玉米淀粉基准价为2712.00元/吨</h1>
<div>https://www.100ppi.com  2026年12月25日 08:30  生意社</div>
<p>生意社12月25日讯</p>
<p>12月25日，生意社玉米淀粉基准价为2712.00元/吨，与本月初(2754.00元/吨)相比，下降了1.53%。</p>
</body>
</html>
"""


def test_parse_benchmark_listing_enforces_time_unit_and_date_consistency() -> None:
    spec = esc.VERIFIED_SERIES["cs"]
    parsed = esc.parse_benchmark_listing_html(
        SAMPLE_LISTING_HTML,
        spec,
        page_num=1,
        listing_url="https://www.100ppi.com/news/list--1217-3107-1.html",
    )
    assert parsed["status"] == "ok"
    assert parsed["has_next_page"] is True
    obs = parsed["observations"]
    # Only 2026-12-25 and 2026-12-24 are valid; 18:05, date mismatch, and USD/ton are rejected.
    assert [o["trade_date"] for o in obs] == ["2026-12-25", "2026-12-24"]
    assert obs[0]["spot_price"] == pytest.approx(2712.0)
    assert obs[0]["publish_time"] == "2026-12-25 08:30"
    assert obs[0]["article_id"] == "6692649"

    reasons = {r["reason"] for r in parsed["rejected"]}
    assert "publish_time_after_1800" in reasons
    assert "title_publish_date_mismatch" in reasons
    assert "title_pattern_or_unit_mismatch" in reasons


def test_parse_benchmark_listing_detects_block_page() -> None:
    spec = esc.VERIFIED_SERIES["cs"]
    html = "<html><head><title>安全验证</title></head><body>请输入验证码继续访问</body></html>"
    parsed = esc.parse_benchmark_listing_html(html, spec, 1, "https://www.100ppi.com/x")
    assert parsed["status"] == "blocked"


def test_parse_benchmark_detail_verifies_exact_price_unit_and_time() -> None:
    spec = esc.VERIFIED_SERIES["cs"]
    ok = esc.parse_benchmark_detail_html(SAMPLE_DETAIL_HTML, spec, dt.date(2026, 12, 25))
    assert ok["status"] == "ok"
    assert ok["spot_price"] == pytest.approx(2712.0)
    assert ok["unit"] == "元/吨"
    assert ok["publish_time"] == "2026-12-25 08:30"

    wrong_day = esc.parse_benchmark_detail_html(SAMPLE_DETAIL_HTML, spec, dt.date(2026, 12, 24))
    assert wrong_day["status"] == "date_mismatch"


def test_build_extra_project_basis_schema_math_no_fill_and_evidence(tmp_path: Path) -> None:
    universe = load_universe()
    rr = pd.DataFrame(
        [
            {
                "trade_date": pd.Timestamp("2026-12-23"),
                "symbol": "cs",
                "dominant_contract": "DCE.cs2703",
                "close_raw": 2410.0,
                "return_status": "ok",
            },
            {
                "trade_date": pd.Timestamp("2026-12-24"),
                "symbol": "cs",
                "dominant_contract": "DCE.cs2703",
                "close_raw": 2405.0,
                "return_status": "ok",
            },
            {
                "trade_date": pd.Timestamp("2026-12-25"),
                "symbol": "cs",
                "dominant_contract": "DCE.cs2703",
                "close_raw": 2400.0,
                "return_status": "ok",
            },
        ]
    )
    # Deliberately omit 2026-12-23 to prove no forward fill, and add a weekend 2026-12-26 to prove calendar filtering.
    observations = {
        "cs": {
            "2026-12-24": {
                "trade_date": "2026-12-24",
                "symbol": "cs",
                "raw_symbol": "玉米淀粉",
                "spot_price": 2720.0,
                "unit": "元/吨",
                "publish_time": "2026-12-24 08:30",
                "detail_url": "https://www.100ppi.com/news/detail-20261224-6686087.html",
            },
            "2026-12-25": {
                "trade_date": "2026-12-25",
                "symbol": "cs",
                "raw_symbol": "玉米淀粉",
                "spot_price": 2712.0,
                "unit": "元/吨",
                "publish_time": "2026-12-25 08:30",
                "detail_url": "https://www.100ppi.com/news/detail-20261225-6692649.html",
            },
            "2026-12-26": {
                "trade_date": "2026-12-26",
                "symbol": "cs",
                "raw_symbol": "玉米淀粉",
                "spot_price": 2712.0,
                "unit": "元/吨",
                "publish_time": "2026-12-26 08:30",
                "detail_url": "https://www.100ppi.com/news/detail-20261226-6699999.html",
            },
        }
    }
    df, audit, evidence = esc.build_extra_project_basis(
        observations_by_symbol=observations,
        real_returns=rr,
        universe=universe,
        min_date=dt.date(2024, 1, 1),
    )

    assert list(df.columns) == list(SPOT_BASIS_SCHEMA.keys())
    for col, dtype in SPOT_BASIS_SCHEMA.items():
        assert str(df[col].dtype) == dtype
    assert len(df) == 2
    assert df["trade_date"].dt.strftime("%Y-%m-%d").tolist() == ["2026-12-24", "2026-12-25"]
    assert df["source"].eq("100ppi_news_benchmark_cs+rolling_real_returns_close_raw").all()
    assert df["near_contract"].isna().all()
    assert df["near_price"].isna().all()
    assert np.allclose(df["dom_basis"], [2405.0 - 2720.0, 2400.0 - 2712.0])
    assert np.allclose(df["dom_basis_rate"], [2405.0 / 2720.0 - 1.0, 2400.0 / 2712.0 - 1.0])
    assert df["available_at"].eq(df["trade_date"] + pd.Timedelta(hours=18)).all()
    assert audit["per_symbol"]["cs"]["missing_trading_days_count"] == 1
    assert audit["per_symbol"]["cs"]["missing_trading_days_sample"] == ["2026-12-23"]

    ev_info = esc.write_per_observation_evidence(tmp_path, evidence)
    assert ev_info["files_written"] == 2
    ev_file = tmp_path / "evidence" / "cs" / "20261225.json"
    assert ev_file.exists()
    ev_data = json.loads(ev_file.read_text(encoding="utf-8"))
    assert ev_data["spot_price"] == pytest.approx(2712.0)
    assert ev_data["dom_price"] == pytest.approx(2400.0)
    assert ev_data["dom_basis_rate"] == pytest.approx(2400.0 / 2712.0 - 1.0)


def test_investigation_covers_all_nine_missing_symbols() -> None:
    expected = {"AP", "CJ", "PK", "ao", "b", "cs", "lu", "nr", "sc"}
    assert set(esc.MISSING_SYMBOL_INVESTIGATION.keys()) == expected
    assert set(esc.VERIFIED_SERIES.keys()) == {"cs"}
