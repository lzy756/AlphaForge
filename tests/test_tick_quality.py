"""Reconcile dated exchange terms only with contract-specific price evidence."""

import pandas as pd
import pytest

from alphaforge.config import load_universe
from alphaforge.data.quality import _compute_meta_mismatches


@pytest.mark.parametrize(
    "date,tick,low,expected",
    [
        ("2021-10-21", 5, 9505, True),
        ("2021-10-21", 5, 9504, False),
        ("2021-11-01", 5, 9505, False),
        ("2021-10-21", 10, 9510, False),
        ("2021-10-21", 0, 9505, False),
    ],
)
def test_explained_tick_requires_contract_evidence(tmp_path, date, tick, low, expected):
    universe = load_universe()
    key = "DCE.v.202110"
    meta = pd.DataFrame([dict(symbol="v", contract_key=key, tick_size=tick, multiplier=5)])
    daily = tmp_path / "daily"
    daily.mkdir()
    explained = []
    assert _compute_meta_mismatches(meta, universe, ["v"], tmp_path, explained)
    assert not explained
    bars = pd.DataFrame(
        [
            dict(
                symbol="v",
                trade_date=pd.Timestamp(date),
                contract_key=key,
                open=9510,
                high=9515,
                low=low,
                close=9510,
            )
        ]
    )
    bars.to_parquet(daily / "v.parquet")
    problems = _compute_meta_mismatches(meta, universe, ["v"], tmp_path, explained)
    assert bool(explained) == expected
    assert bool(problems) != expected
    meta["multiplier"] = 9
    assert _compute_meta_mismatches(meta, universe, ["v"], tmp_path, [])[0]["field"] == "multiplier"
