"""Offline acceptance tests for Phase 3.0 macro anchors and macro context."""

from __future__ import annotations

import copy
import json
import runpy
import subprocess
import sys
import urllib.request
from dataclasses import fields as dataclass_fields
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from alphaforge.data.macro_context import (
    DEFAULT_QUARTERLY_MACRO_PATH,
    ENDOGENOUS_MARKET_COLUMNS,
    ENDOGENOUS_SECTOR_COLUMNS,
    QUARTERLY_TEXT_FIELDS,
    Phase3Context,
    build_endogenous_macro,
    load_phase3_context,
    load_quarterly_macro,
    retrieve_macro_for_windows,
    validate_quarterly_macro,
)
from alphaforge.data.macro_loader import (
    MACRO_ANCHORS_SCHEMA,
    SINA_DXY_URL,
    MacroAnchorLoader,
    align_macro_anchors,
    fetch_sina_dxy_daily,
)
from alphaforge.evaluator.demo import example_frames
from alphaforge.evaluator.market import Market, prepare


@pytest.fixture(scope="module")
def demo_frames():
    return example_frames()


def _assert_float_column(
    frame: pd.DataFrame,
    column: str,
    expected: list[float],
) -> None:
    expected_series = pd.Series(expected, dtype="float64")
    pd.testing.assert_series_equal(
        frame[column].reset_index(drop=True),
        expected_series,
        check_names=False,
        check_exact=True,
    )


# =============================================================================
# 1. Strict DXY lag (no US-session timezone leak)
# =============================================================================


def test_dxy_lag1_is_strictly_previous_dxy_close() -> None:
    trade_dates = pd.to_datetime(
        [
            "2024-01-02",
            "2024-01-03",
            "2024-01-05",
            "2024-01-08",
            "2024-01-09",
        ]
    )
    dxy = pd.DataFrame(
        {
            "date": pd.to_datetime(
                [
                    "2023-12-29",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-04",
                    "2024-01-05",
                    "2024-01-08",
                    "2024-01-09",
                ]
            ),
            "dxy_close": [100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0],
        }
    )

    result = align_macro_anchors(
        trade_dates,
        cn_bond_df=None,
        fx_df=None,
        dxy_df=dxy,
        hs300_df=None,
        zz500_df=None,
        ffill_limit=3,
    )

    expected_sources = pd.to_datetime(
        [
            "2023-12-29",
            "2024-01-02",
            "2024-01-04",
            "2024-01-05",
            "2024-01-08",
        ]
    )
    expected_closes = [100.0, 101.0, 103.0, 104.0, 105.0]

    assert list(result.columns) == list(MACRO_ANCHORS_SCHEMA)
    assert result["trade_date"].tolist() == trade_dates.tolist()
    assert result["dxy_source_date"].tolist() == expected_sources.tolist()
    np.testing.assert_array_equal(
        result["dxy_lag1"].to_numpy(dtype="float64"),
        np.asarray(expected_closes, dtype="float64"),
    )
    assert (result["dxy_source_date"] < result["trade_date"]).all()
    assert np.isnan(result["dxy_lag1_ret"].iloc[0])
    np.testing.assert_allclose(
        result["dxy_lag1_ret"].iloc[1:],
        np.asarray(expected_closes[1:], dtype="float64")
        / np.asarray(expected_closes[:-1], dtype="float64")
        - 1.0,
        rtol=0.0,
        atol=0.0,
    )
    assert (result["available_at"] == result["trade_date"] + pd.Timedelta(hours=18)).all()

    # Mutating the same-day DXY close must not change T's lagged value or any
    # earlier row: exact date matches are forbidden by the backward asof join.
    for pos, target_date in enumerate(trade_dates):
        modified = dxy.copy()
        same_day = modified["date"] == target_date
        assert bool(same_day.any())
        modified.loc[same_day, "dxy_close"] = 999.0
        assert not np.array_equal(
            modified["dxy_close"].to_numpy(),
            dxy["dxy_close"].to_numpy(),
        )

        changed = align_macro_anchors(
            trade_dates,
            cn_bond_df=None,
            fx_df=None,
            dxy_df=modified,
            hs300_df=None,
            zz500_df=None,
            ffill_limit=3,
        )
        pd.testing.assert_frame_equal(
            changed.loc[changed["trade_date"] <= target_date],
            result.loc[result["trade_date"] <= target_date],
            check_exact=True,
        )
        assert changed.iloc[pos]["dxy_lag1"] == expected_closes[pos]
        assert changed.iloc[pos]["dxy_source_date"] == expected_sources[pos]
        assert changed.iloc[pos]["dxy_source_date"] < target_date


# =============================================================================
# 2. MacroAnchorLoader with injected offline sources and idempotent sync
# =============================================================================


class _MockAk:
    def __init__(
        self,
        bond_df: pd.DataFrame,
        fx_df: pd.DataFrame,
        hs300_df: pd.DataFrame,
        zz500_df: pd.DataFrame,
    ) -> None:
        self._bond_df = bond_df
        self._fx_df = fx_df
        self._hs300_df = hs300_df
        self._zz500_df = zz500_df
        self.bond_calls: list[tuple[str, str]] = []
        self.fx_calls = 0
        self.index_calls: list[str] = []

    def bond_china_yield(self, start_date: str, end_date: str) -> pd.DataFrame:
        self.bond_calls.append((start_date, end_date))
        return self._bond_df.copy()

    def fx_central_parity_safe(self) -> pd.DataFrame:
        self.fx_calls += 1
        return self._fx_df.copy()

    def index_zh_daily_sina(self, symbol: str) -> pd.DataFrame:
        self.index_calls.append(symbol)
        if symbol == "sh000300":
            return self._hs300_df.copy()
        if symbol == "sh000905":
            return self._zz500_df.copy()
        raise AssertionError(f"unexpected index symbol: {symbol}")


def test_macro_anchor_loader_mock_alignment_and_idempotency(tmp_path) -> None:
    dates = pd.bdate_range("2024-01-02", periods=8)
    bond_df = pd.DataFrame(
        [
            {
                "日期": "2024-01-03",
                "曲线名称": "中债国债收益率曲线",
                "1年": 2.0,
                "10年": 3.0,
            },
            {
                "日期": "2024-01-04",
                "曲线名称": "中债国开债收益率曲线",
                "1年": 9.0,
                "10年": 9.5,
            },
            {
                "日期": "2024-01-10",
                "曲线名称": "中债国债收益率曲线",
                "1年": 2.2,
                "10年": 3.4,
            },
        ]
    )
    fx_df = pd.DataFrame(
        [
            {"日期": "2024-01-02", "美元": 710.0},
            {"日期": "2024-01-04", "美元": 712.5},
            {"日期": "2024-01-09", "美元": np.inf},
        ]
    )
    hs300_df = pd.DataFrame(
        [
            {"date": "2024-01-02", "close": 3500.0},
            {"date": "2024-01-04", "close": 3550.0},
            {"date": "2024-01-08", "close": np.inf},
            {"date": "2024-01-09", "close": -np.inf},
        ]
    )
    zz500_df = pd.DataFrame(
        [
            {"date": "2024-01-04", "close": 5000.0},
            {"date": "2024-01-10", "close": 5060.0},
        ]
    )
    dxy_df = pd.DataFrame(
        {
            "date": pd.to_datetime(
                [
                    "2023-12-29",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-04",
                    "2024-01-09",
                    "2024-01-10",
                    "2024-01-11",
                ]
            ),
            "dxy_close": [99.5, 100.5, 101.5, 102.5, 105.5, 106.5, 107.5],
        }
    )
    dxy_timeouts: list[float] = []

    def fake_dxy_fetcher(timeout: float = 15.0) -> pd.DataFrame:
        dxy_timeouts.append(timeout)
        return dxy_df.copy()

    mock_ak = _MockAk(bond_df, fx_df, hs300_df, zz500_df)
    loader = MacroAnchorLoader(
        processed_dir=tmp_path,
        ak_module=mock_ak,
        dxy_fetcher=fake_dxy_fetcher,
        max_retries=1,
        retry_delay=0.0,
    )

    first = loader.sync(
        start_date=dates[0],
        end_date=dates[-1],
        trade_dates=dates,
    )

    assert loader.errors == []
    assert mock_ak.bond_calls == [("20240102", "20240111")]
    assert mock_ak.fx_calls == 1
    assert mock_ak.index_calls == ["sh000300", "sh000905"]
    assert dxy_timeouts == [15.0]

    assert list(first.columns) == list(MACRO_ANCHORS_SCHEMA)
    assert len(first) == len(dates)
    assert first["trade_date"].tolist() == dates.tolist()
    assert first["trade_date"].is_unique
    assert first["trade_date"].is_monotonic_increasing
    assert (first["source"] == "chinabond+safe+sina").all()
    assert (first["available_at"] == first["trade_date"] + pd.Timedelta(hours=18)).all()

    # ChinaBond curve filter + forward-fill(limit=3), never back-fill.
    _assert_float_column(
        first,
        "cn_1y_yield",
        [np.nan, 2.0, 2.0, 2.0, 2.0, np.nan, 2.2, 2.2],
    )
    _assert_float_column(
        first,
        "cn_10y_yield",
        [np.nan, 3.0, 3.0, 3.0, 3.0, np.nan, 3.4, 3.4],
    )
    _assert_float_column(
        first,
        "cn_10y_1y_spread",
        [
            np.nan,
            1.0,
            1.0,
            1.0,
            1.0,
            np.nan,
            3.4 - 2.2,
            3.4 - 2.2,
        ],
    )

    # SAFE CNY per 100 USD -> CNY per USD, with max 3-day ffill and inf cleanup.
    _assert_float_column(
        first,
        "usdcny",
        [
            710.0 / 100.0,
            710.0 / 100.0,
            712.5 / 100.0,
            712.5 / 100.0,
            712.5 / 100.0,
            712.5 / 100.0,
            np.nan,
            np.nan,
        ],
    )
    _assert_float_column(
        first,
        "usdcny_ret",
        [np.nan, 0.0, 712.5 / 710.0 - 1.0, 0.0, 0.0, 0.0, np.nan, np.nan],
    )

    # HS300 / ZZ500 alignment, exact 3-day ffill, no back-fill, +/-inf cleanup.
    _assert_float_column(
        first,
        "hs300_close",
        [3500.0, 3500.0, 3550.0, 3550.0, 3550.0, 3550.0, np.nan, np.nan],
    )
    _assert_float_column(
        first,
        "hs300_ret",
        [np.nan, 0.0, 3550.0 / 3500.0 - 1.0, 0.0, 0.0, 0.0, np.nan, np.nan],
    )
    _assert_float_column(
        first,
        "zz500_close",
        [np.nan, np.nan, 5000.0, 5000.0, 5000.0, 5000.0, 5060.0, 5060.0],
    )
    _assert_float_column(
        first,
        "zz500_ret",
        [np.nan, np.nan, np.nan, 0.0, 0.0, 0.0, 5060.0 / 5000.0 - 1.0, 0.0],
    )

    # Strict DXY lag: DXY on trade_date is never used on that date.
    _assert_float_column(
        first,
        "dxy_lag1",
        [99.5, 100.5, 101.5, 102.5, 102.5, 102.5, 105.5, 106.5],
    )
    _assert_float_column(
        first,
        "dxy_lag1_ret",
        [
            np.nan,
            100.5 / 99.5 - 1.0,
            101.5 / 100.5 - 1.0,
            102.5 / 101.5 - 1.0,
            0.0,
            0.0,
            105.5 / 102.5 - 1.0,
            106.5 / 105.5 - 1.0,
        ],
    )
    expected_dxy_sources = pd.to_datetime(
        [
            "2023-12-29",
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-04",
            "2024-01-04",
            "2024-01-09",
            "2024-01-10",
        ]
    )
    assert first["dxy_source_date"].tolist() == expected_dxy_sources.tolist()
    nonnull_source = first["dxy_source_date"].notna()
    assert (
        first.loc[nonnull_source, "dxy_source_date"] < first.loc[nonnull_source, "trade_date"]
    ).all()

    float_columns = [column for column, dtype in MACRO_ANCHORS_SCHEMA.items() if dtype == "float64"]
    numeric_values = first[float_columns].to_numpy(dtype="float64")
    assert not np.isinf(numeric_values).any()

    # Repeated sync is primary-key idempotent and returns identical values.
    second = loader.sync(
        start_date=dates[0],
        end_date=dates[-1],
        trade_dates=dates,
    )
    pd.testing.assert_frame_equal(first, second, check_exact=True)
    assert second["trade_date"].is_unique
    assert len(second) == len(dates)
    assert loader.errors == []

    saved = pd.read_parquet(loader.macro_anchors_path)
    assert len(saved) == len(dates)
    assert saved["trade_date"].nunique() == len(dates)
    assert saved["trade_date"].tolist() == dates.tolist()


def test_fetch_sina_dxy_daily_parser_offline(monkeypatch) -> None:
    payload = (
        'var _DINIW=("'
        "2024-01-04,1,2,3,105.25\n"
        "2024-01-02,1,2,3,101.50\n"
        "2024-01-02,1,2,3,101.75\n"
        "garbage,1,2,3,999\n"
        "2024-01-03,1,2,3,inf\n"
        "2024-01-05,1,2,3,-102.5"
        '");'
    ).encode("utf-8")
    calls: list[tuple[str, float]] = []
    responses: list[object] = []

    class FakeResponse:
        def __init__(self, raw: bytes) -> None:
            self._raw = raw
            self.closed = False

        def read(self) -> bytes:
            return self._raw

        def close(self) -> None:
            self.closed = True

    def fake_urlopen(url: str, timeout: float = 15.0):
        calls.append((url, timeout))
        response = FakeResponse(payload)
        responses.append(response)
        return response

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)

    result = fetch_sina_dxy_daily(timeout=3.5)

    assert calls == [(SINA_DXY_URL, 3.5)]
    assert len(responses) == 1
    assert responses[0].closed is True
    expected = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-04", "2024-01-05"]).astype(
                "datetime64[ns]"
            ),
            "dxy_close": [101.75, 105.25, -102.5],
        }
    )
    pd.testing.assert_frame_equal(result, expected, check_exact=True)
    assert list(result.columns) == ["date", "dxy_close"]
    assert str(result["date"].dtype) == "datetime64[ns]"
    assert str(result["dxy_close"].dtype) == "float64"

    empty_payload = b'var _DINIW=("not a dxy record");'
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        lambda url, timeout=15.0: FakeResponse(empty_payload),
    )
    empty = fetch_sina_dxy_daily()
    assert empty.empty
    assert list(empty.columns) == ["date", "dxy_close"]
    assert str(empty["date"].dtype) == "datetime64[ns]"
    assert str(empty["dxy_close"].dtype) == "float64"


# =============================================================================
# 3. Real quarterly macro archive validation, validation lock and retrieval
# =============================================================================


def _valid_quarterly_payload() -> dict:
    first = {
        "quarter": "2015-Q1",
        "start_date": "2015-01-01",
        "end_date": "2015-03-31",
        "available_at": "2015-03-31",
        "monetary_credit": "monetary one",
        "real_estate_infra": "real estate one",
        "global_usd_rates": "global one",
        "commodity_supply_shocks": "supply one",
        "market_regime": "regime one",
    }
    second = {
        "quarter": "2015-Q2",
        "start_date": "2015-04-01",
        "end_date": "2015-06-30",
        "available_at": "2015-06-30",
        "monetary_credit": "monetary two",
        "real_estate_infra": "real estate two",
        "global_usd_rates": "global two",
        "commodity_supply_shocks": "supply two",
        "market_regime": "regime two",
    }
    return {
        "schema_version": 1.0,
        "updated_at": "2020-01-01",
        "quarters": [first, second],
    }


def test_real_quarterly_macro_archive_schema_and_time_lock() -> None:
    assert DEFAULT_QUARTERLY_MACRO_PATH.is_file()
    payload = json.loads(DEFAULT_QUARTERLY_MACRO_PATH.read_text(encoding="utf-8"))
    validated = validate_quarterly_macro(payload)
    assert validated is payload

    expected_quarters = [
        f"{year}-Q{quarter}" for year in range(2015, 2027) for quarter in range(1, 5)
        if (year, quarter) <= (2026, 3)
    ]
    assert len(payload["quarters"]) == 47
    assert load_quarterly_macro("2023-12-31") == payload["quarters"][:36]
    assert load_quarterly_macro("2026-12-27") == payload["quarters"]
    partial = json.loads(
        DEFAULT_QUARTERLY_MACRO_PATH.with_name("current_quarter.json").read_text(encoding="utf-8")
    )
    assert partial["status"] == "partial" and partial["quarter"] == "2026-Q4"
    assert partial["as_of_date"] < partial["end_date"]
    for record in [*payload["quarters"][36:], partial]:
        assert len(record["sources"]) >= 3
        assert all(url.startswith("https://") for url in record["sources"])
    assert [rec["quarter"] for rec in payload["quarters"]] == expected_quarters
    assert all(
        160 <= sum(len(rec[field]) for field in QUARTERLY_TEXT_FIELDS) <= 280
        for rec in payload["quarters"]
    )

    locked = load_quarterly_macro("2021-12-31")
    assert len(locked) == 28
    locked_quarters = [rec["quarter"] for rec in locked]
    assert locked_quarters[0] == "2015-Q1"
    assert locked_quarters[-1] == "2021-Q4"
    assert "2021-Q4" in locked_quarters
    assert all(int(quarter[:4]) <= 2021 for quarter in locked_quarters)
    assert all(quarter < "2022-Q1" for quarter in locked_quarters)
    assert all(pd.Timestamp(rec["available_at"]) <= pd.Timestamp("2021-12-31") for rec in locked)

    previous_day = load_quarterly_macro("2021-12-30")
    assert len(previous_day) == 27
    previous_quarters = [rec["quarter"] for rec in previous_day]
    assert previous_quarters[-1] == "2021-Q3"
    assert "2021-Q4" not in previous_quarters
    assert all(
        pd.Timestamp(rec["available_at"]) <= pd.Timestamp("2021-12-30") for rec in previous_day
    )

    hits = retrieve_macro_for_windows(
        [("2018-07-01", "2019-03-31")],
        as_of_date="2021-12-31",
        include_latest=True,
    )
    assert [rec["quarter"] for rec in hits] == [
        "2018-Q3",
        "2018-Q4",
        "2019-Q1",
        "2021-Q4",
    ]
    assert all(pd.Timestamp(rec["available_at"]) <= pd.Timestamp("2021-12-31") for rec in hits)
    assert all(rec["quarter"] < "2022-Q1" for rec in hits)

    hits_without_latest = retrieve_macro_for_windows(
        [("2018-07-01", "2019-03-31")],
        as_of_date="2021-12-31",
        include_latest=False,
    )
    assert [rec["quarter"] for rec in hits_without_latest] == [
        "2018-Q3",
        "2018-Q4",
        "2019-Q1",
    ]

    dec_30_hits = retrieve_macro_for_windows(
        [("2018-07-01", "2019-03-31")],
        as_of_date="2021-12-30",
        include_latest=True,
    )
    assert [rec["quarter"] for rec in dec_30_hits] == [
        "2018-Q3",
        "2018-Q4",
        "2019-Q1",
        "2021-Q3",
    ]


@pytest.mark.parametrize(
    "missing_field",
    [
        "quarter",
        "start_date",
        "end_date",
        "available_at",
        *QUARTERLY_TEXT_FIELDS,
    ],
)
def test_validate_quarterly_macro_missing_required_field(missing_field: str) -> None:
    payload = _valid_quarterly_payload()
    del payload["quarters"][0][missing_field]
    with pytest.raises(ValueError, match="missing required fields"):
        validate_quarterly_macro(payload)


def test_validate_quarterly_macro_rejects_malformed_payloads() -> None:
    def mutate_and_validate(mutator, match: str) -> None:
        payload = _valid_quarterly_payload()
        mutator(payload)
        with pytest.raises(ValueError, match=match):
            validate_quarterly_macro(payload)

    mutate_and_validate(lambda p: p.pop("schema_version"), "schema_version")
    mutate_and_validate(lambda p: p.__setitem__("schema_version", 2.0), "schema_version")
    mutate_and_validate(
        lambda p: p.__setitem__("schema_version", True),
        "schema_version",
    )
    mutate_and_validate(lambda p: p.pop("quarters"), "quarters")
    mutate_and_validate(lambda p: p.__setitem__("quarters", {}), "quarters")
    mutate_and_validate(
        lambda p: p["quarters"].reverse(),
        "strictly ascending",
    )
    mutate_and_validate(
        lambda p: p["quarters"].__setitem__(
            1,
            copy.deepcopy(p["quarters"][0]),
        ),
        "Duplicate quarter",
    )
    mutate_and_validate(
        lambda p: p["quarters"][0].__setitem__("quarter", "2015-Q5"),
        "YYYY-Q",
    )
    mutate_and_validate(
        lambda p: p["quarters"][0].__setitem__("start_date", "2015-03-31"),
        "strictly before end_date",
    )
    mutate_and_validate(
        lambda p: p["quarters"][0].__setitem__("available_at", "2015-03-30"),
        "available_at must be >=",
    )
    mutate_and_validate(
        lambda p: p["quarters"][0].__setitem__("market_regime", "   "),
        "non-empty string",
    )
    with pytest.raises(ValueError, match="JSON object"):
        validate_quarterly_macro([])


def test_load_quarterly_macro_rejects_bad_json_and_missing_file(tmp_path) -> None:
    bad_file = tmp_path / "bad_quarterly_macro.json"
    bad_file.write_text('{"schema_version": 1.0, "quarters": [', encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid JSON"):
        load_quarterly_macro("2021-12-31", path=bad_file)

    missing_file = tmp_path / "does_not_exist.json"
    assert load_quarterly_macro("2021-12-31", path=missing_file) == []

    first = load_quarterly_macro("2021-12-31")
    first[0]["monetary_credit"] = "mutated in caller"
    second = load_quarterly_macro("2021-12-31")
    assert second[0]["monetary_credit"] != "mutated in caller"


# =============================================================================
# 4. Endogenous macro prefix-truncation bit-for-bit invariance
# =============================================================================


def test_endogenous_macro_prefix_truncation_is_bit_exact(demo_frames) -> None:
    frames = []
    for frame in demo_frames:
        metals = frame.loc[frame["symbol"].isin(["rb", "hc"])].copy()
        metals["symbol"] = metals["symbol"].map({"rb": "cu", "hc": "au"})
        if "multiplier" in metals:
            metals["multiplier"] = metals["symbol"].map({"cu": 5, "au": 1000})
            metals["notional_per_lot"] = metals["close_raw"] * metals["multiplier"]
        frames.append(pd.concat([frame, metals], ignore_index=True))

    carry = frames[2]
    date = carry["trade_date"].min() + pd.Timedelta(days=1)
    carry.loc[carry["trade_date"].eq(date) & carry["symbol"].eq("rb"), "roll_yield"] = np.inf
    carry.loc[carry["trade_date"].eq(date) & carry["symbol"].eq("TA"), "roll_yield"] = -np.inf
    full_market = prepare(*frames)
    full_market_panel, full_sector_panel = build_endogenous_macro(full_market)

    cutoff = full_market.close.index[260]
    assert full_market.close.index[0] < cutoff < full_market.close.index[-1]
    truncated_frames = tuple(
        frame.loc[frame["trade_date"] <= cutoff].copy() for frame in frames
    )
    truncated_market = prepare(*truncated_frames)
    truncated_market_panel, truncated_sector_panel = build_endogenous_macro(truncated_market)

    assert truncated_market.close.index.max() == cutoff
    assert list(full_market_panel.columns) == list(ENDOGENOUS_MARKET_COLUMNS)
    assert list(full_sector_panel) == list(ENDOGENOUS_SECTOR_COLUMNS)
    assert full_market_panel.loc[:cutoff].notna().any().any()
    for column in ("copper_gold_ratio", "copper_gold_trend_20", "copper_gold_trend_60"):
        assert np.isfinite(full_market_panel.loc[cutoff, column])
        assert full_market_panel.loc[cutoff, column] != 0
    assert full_market_panel.loc[date, "market_avg_carry"] == pytest.approx(
        full_market.carry.loc[date].drop(["rb", "TA"]).mean()
    )
    assert full_sector_panel["sector_avg_carry"].loc[date, "rb"] == pytest.approx(
        full_market.carry.loc[date, "hc"]
    )
    assert full_market_panel.loc[:cutoff, "market_breadth_60d"].notna().any()
    assert full_market_panel.loc[:cutoff, "market_avg_carry"].notna().any()
    assert full_market_panel.loc[:cutoff, "market_vol_20d"].notna().any()
    assert full_market_panel.loc[:cutoff, "market_avg_corr_60d"].notna().any()

    pd.testing.assert_frame_equal(
        truncated_market_panel,
        full_market_panel.loc[:cutoff],
        check_exact=True,
    )
    for name in ENDOGENOUS_SECTOR_COLUMNS:
        expected_panel = full_sector_panel[name].loc[:cutoff]
        assert expected_panel.notna().any().any()
        pd.testing.assert_frame_equal(
            truncated_sector_panel[name],
            expected_panel,
            check_exact=True,
        )


# =============================================================================
# 5. Phase3Context complete leak protection and spot_basis 18:00 cutoff
# =============================================================================

_CORE_PATHS = (
    "signal_bars",
    "real_returns",
    "alt/term_structure",
    "alt/warehouse_receipts",
    "trading_costs",
)


def _write_phase3_root(root: Path, frames) -> None:
    (root / "alt").mkdir(parents=True, exist_ok=True)
    for relative_path, frame in zip(_CORE_PATHS, frames):
        frame.to_parquet(root / f"{relative_path}.parquet", index=False)


def _macro_row(
    trade_date: pd.Timestamp,
    available_at: pd.Timestamp,
    dxy_source_date: pd.Timestamp,
    bump: float,
    *,
    dxy_value: float,
) -> dict:
    return {
        "trade_date": trade_date,
        "cn_10y_yield": 3.0 + bump,
        "cn_1y_yield": 2.0 + bump,
        "cn_10y_1y_spread": 1.0 + bump,
        "usdcny": 7.1 + bump,
        "usdcny_ret": 0.001 + bump,
        "dxy_lag1": dxy_value,
        "dxy_lag1_ret": 0.002 + bump,
        "dxy_source_date": dxy_source_date,
        "hs300_close": 4000.0 + bump,
        "hs300_ret": 0.003 + bump,
        "zz500_close": 6000.0 + bump,
        "zz500_ret": 0.004 + bump,
        "available_at": available_at,
        "source": "test_macro",
    }


def _macro_anchors_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows, columns=list(MACRO_ANCHORS_SCHEMA))
    for column in ("trade_date", "dxy_source_date", "available_at"):
        frame[column] = pd.to_datetime(frame[column]).astype("datetime64[ns]")
    frame["source"] = frame["source"].astype("string")
    return frame


def _spot_basis_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    frame["trade_date"] = pd.to_datetime(frame["trade_date"]).astype("datetime64[ns]")
    frame["available_at"] = pd.to_datetime(frame["available_at"]).astype("datetime64[ns]")
    frame["symbol"] = frame["symbol"].astype("string")
    frame["dom_basis_rate"] = frame["dom_basis_rate"].astype("float64")
    return frame[["trade_date", "symbol", "dom_basis_rate", "available_at"]]


def _copy_quarterly_macro(destination: Path) -> Path:
    payload = json.loads(DEFAULT_QUARTERLY_MACRO_PATH.read_text(encoding="utf-8"))
    target = destination / "quarterly_macro.json"
    target.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return target


def _write_context_alt_tables(
    root: Path,
    trade_dates: pd.DatetimeIndex,
    cutoff: pd.Timestamp,
) -> None:
    pos = int(trade_dates.get_loc(cutoff))
    prev_trade = trade_dates[pos - 1]
    prev2_trade = trade_dates[pos - 2]
    next_trade = trade_dates[pos + 1]
    lateness = pd.Timedelta(seconds=1)
    close_time = pd.Timedelta(hours=18)
    spot_rows = [
        {
            "trade_date": prev_trade,
            "symbol": "m",
            "dom_basis_rate": 0.02,
            "available_at": prev_trade + close_time,
        },
        {
            "trade_date": cutoff,
            "symbol": "rb",
            "dom_basis_rate": 0.03,
            "available_at": cutoff + close_time,
        },
        {
            "trade_date": cutoff,
            "symbol": "hc",
            "dom_basis_rate": 99.0,
            "available_at": cutoff + close_time + lateness,
        },
        {
            "trade_date": prev_trade,
            "symbol": "TA",
            "dom_basis_rate": -99.0,
            "available_at": prev_trade + close_time + lateness,
        },
        {
            "trade_date": next_trade,
            "symbol": "m",
            "dom_basis_rate": 77.0,
            "available_at": next_trade + close_time,
        },
    ]
    macro_rows = [
        _macro_row(
            prev_trade,
            prev_trade + close_time,
            prev2_trade,
            0.01,
            dxy_value=101.0,
        ),
        _macro_row(
            prev2_trade,
            prev2_trade + close_time + lateness,
            trade_dates[pos - 3],
            888.0,
            dxy_value=888.0,
        ),
        _macro_row(
            cutoff,
            cutoff + close_time + lateness,
            prev_trade,
            999.0,
            dxy_value=999.0,
        ),
        _macro_row(
            next_trade,
            next_trade + close_time,
            cutoff,
            777.0,
            dxy_value=777.0,
        ),
    ]
    _spot_basis_frame(spot_rows).to_parquet(
        root / "alt" / "spot_basis.parquet",
        index=False,
    )
    _macro_anchors_frame(macro_rows).to_parquet(
        root / "alt" / "macro_anchors.parquet",
        index=False,
    )


def _assert_phase3_context_equal(
    left: Phase3Context,
    right: Phase3Context,
) -> None:
    assert left.as_of_date == right.as_of_date
    for field in dataclass_fields(Market):
        left_value = getattr(left.market, field.name)
        right_value = getattr(right.market, field.name)
        if isinstance(left_value, pd.DataFrame):
            pd.testing.assert_frame_equal(
                left_value,
                right_value,
                check_exact=True,
            )
        else:
            assert left_value == right_value, field.name

    pd.testing.assert_frame_equal(
        left.spot_basis_rate,
        right.spot_basis_rate,
        check_exact=True,
    )
    pd.testing.assert_frame_equal(
        left.macro_anchors,
        right.macro_anchors,
        check_exact=True,
    )
    pd.testing.assert_frame_equal(
        left.endogenous_market,
        right.endogenous_market,
        check_exact=True,
    )
    assert list(left.endogenous_sector) == list(right.endogenous_sector)
    for name in left.endogenous_sector:
        pd.testing.assert_frame_equal(
            left.endogenous_sector[name],
            right.endogenous_sector[name],
            check_exact=True,
        )
    assert left.quarterly_macro == right.quarterly_macro


def test_phase3_context_masks_late_alt_rows_and_respects_18h_cutoff(
    tmp_path,
    demo_frames,
) -> None:
    root = tmp_path / "processed"
    root.mkdir()
    _write_phase3_root(root, demo_frames)
    trade_dates = pd.DatetimeIndex(sorted(demo_frames[0]["trade_date"].unique()))
    cutoff = pd.Timestamp("2022-06-30")
    assert cutoff in trade_dates
    pos = int(trade_dates.get_loc(cutoff))
    prev_trade = trade_dates[pos - 1]
    prev2_trade = trade_dates[pos - 2]
    next_trade = trade_dates[pos + 1]
    _write_context_alt_tables(root, trade_dates, cutoff)
    macro_path = _copy_quarterly_macro(tmp_path)

    context = load_phase3_context(
        root,
        as_of_date=cutoff,
        macro_context_path=macro_path,
    )

    assert context.as_of_date == cutoff
    assert context.market.close.index.max() == cutoff
    assert context.market.close.index.tolist() == trade_dates[trade_dates <= cutoff].tolist()

    assert context.spot_basis_rate.index.equals(context.market.close.index)
    assert list(context.spot_basis_rate.columns) == list(context.market.close.columns)
    assert context.spot_basis_rate.loc[prev_trade, "m"] == pytest.approx(0.02)
    assert context.spot_basis_rate.loc[cutoff, "rb"] == pytest.approx(0.03)
    assert np.isnan(context.spot_basis_rate.loc[cutoff, "hc"])
    assert np.isnan(context.spot_basis_rate.loc[prev_trade, "TA"])
    assert np.nanmax(context.spot_basis_rate.to_numpy(dtype="float64")) == pytest.approx(0.03)
    assert np.nanmin(context.spot_basis_rate.to_numpy(dtype="float64")) == pytest.approx(0.02)
    assert not (context.spot_basis_rate == 77.0).any().any()

    assert context.macro_anchors.index.equals(context.market.close.index)
    assert context.macro_anchors.loc[prev_trade, "cn_10y_yield"] == pytest.approx(3.01)
    assert context.macro_anchors.loc[prev_trade, "dxy_lag1"] == pytest.approx(101.0)
    assert context.macro_anchors.loc[prev_trade, "dxy_source_date"] == prev2_trade
    assert context.macro_anchors.loc[prev2_trade].isna().all()
    assert context.macro_anchors.loc[cutoff].isna().all()
    assert next_trade not in context.macro_anchors.index
    assert not (context.macro_anchors["dxy_lag1"] == 777.0).any()
    assert not (context.macro_anchors["dxy_lag1"] == 888.0).any()
    assert not (context.macro_anchors["dxy_lag1"] == 999.0).any()
    nonnull_source = context.macro_anchors["dxy_source_date"].notna()
    assert (
        context.macro_anchors.loc[nonnull_source, "dxy_source_date"]
        < context.macro_anchors.index[nonnull_source]
    ).all()

    assert context.quarterly_macro
    assert context.quarterly_macro[-1]["quarter"] == "2022-Q2"
    assert all(pd.Timestamp(rec["available_at"]) <= cutoff for rec in context.quarterly_macro)
    assert all(rec["quarter"] < "2022-Q3" for rec in context.quarterly_macro)


def _tamper_core_future_rows(
    root: Path,
    cutoff: pd.Timestamp,
    next_trade: pd.Timestamp,
    *,
    injected_date: pd.Timestamp | None = None,
) -> None:
    if injected_date is None:
        injected_date = pd.Timestamp("2023-01-04")
    for relative_path in _CORE_PATHS:
        path = root / f"{relative_path}.parquet"
        frame = pd.read_parquet(path)
        future_mask = frame["trade_date"] > cutoff
        assert bool(future_mask.any()), relative_path
        numeric_columns = [
            column
            for column in frame.columns
            if column != "trade_date"
            and not pd.api.types.is_bool_dtype(frame[column])
            and pd.api.types.is_numeric_dtype(frame[column])
        ]
        for column in numeric_columns:
            if pd.api.types.is_integer_dtype(frame[column]):
                frame.loc[future_mask, column] = frame.loc[future_mask, column] * 7 + 12345
            else:
                frame.loc[future_mask, column] = frame.loc[future_mask, column] * 7.0 + 12345.0

        base = frame.loc[frame["trade_date"] == next_trade].copy()
        if not base.empty:
            injected = base.copy()
            injected["trade_date"] = injected_date
            for column in numeric_columns:
                if pd.api.types.is_integer_dtype(injected[column]):
                    injected[column] = injected[column] * 11 + 54321
                else:
                    injected[column] = injected[column] * 11.0 + 54321.0
            frame = pd.concat([frame, injected], ignore_index=True)
        frame.to_parquet(path, index=False)


def _tamper_alt_future_and_late_rows(
    root: Path,
    cutoff: pd.Timestamp,
    next_trade: pd.Timestamp,
    *,
    injected_date: pd.Timestamp | None = None,
) -> None:
    close_time = pd.Timedelta(hours=18)
    if injected_date is None:
        injected_date = pd.Timestamp("2023-01-04")

    spot_path = root / "alt" / "spot_basis.parquet"
    spot = pd.read_parquet(spot_path)
    late_mask = spot["available_at"] > spot["trade_date"] + close_time
    future_mask = spot["trade_date"] > cutoff
    tamper_mask = late_mask | future_mask
    assert bool(tamper_mask.any())
    spot.loc[tamper_mask, "dom_basis_rate"] = (
        spot.loc[tamper_mask, "dom_basis_rate"] * 1000.0 + 54321.0
    )
    spot_base = spot.loc[spot["trade_date"] == next_trade].iloc[[0]].copy()
    if not spot_base.empty:
        injected = spot_base.copy()
        injected["trade_date"] = injected_date
        injected["available_at"] = injected_date + close_time
        injected["dom_basis_rate"] = 123456.0
        spot = pd.concat([spot, injected], ignore_index=True)
    spot.to_parquet(spot_path, index=False)

    macro_path = root / "alt" / "macro_anchors.parquet"
    macro = pd.read_parquet(macro_path)
    macro_late = macro["available_at"] > macro["trade_date"] + close_time
    macro_future = macro["trade_date"] > cutoff
    macro_mask = macro_late | macro_future
    assert bool(macro_mask.any())
    float_columns = [column for column, dtype in MACRO_ANCHORS_SCHEMA.items() if dtype == "float64"]
    for column in float_columns:
        macro.loc[macro_mask, column] = macro.loc[macro_mask, column] * 100.0 + 4321.0
    macro.loc[macro_mask, "dxy_source_date"] = macro.loc[macro_mask, "trade_date"] - pd.Timedelta(
        days=1
    )
    macro.loc[macro_mask, "source"] = "TAMPERED"
    macro_base = macro.loc[macro["trade_date"] == next_trade].iloc[[0]].copy()
    if not macro_base.empty:
        injected = macro_base.copy()
        injected["trade_date"] = injected_date
        injected["available_at"] = injected_date + close_time
        injected["dxy_source_date"] = injected_date - pd.Timedelta(days=1)
        for column in float_columns:
            injected[column] = 654321.0
        injected["source"] = "TAMPERED_FUTURE"
        macro = pd.concat([macro, injected], ignore_index=True)
    macro.to_parquet(macro_path, index=False)


def test_phase3_context_future_tampering_is_bitwise_invariant(
    tmp_path,
    demo_frames,
) -> None:
    root = tmp_path / "processed"
    root.mkdir()
    _write_phase3_root(root, demo_frames)
    trade_dates = pd.DatetimeIndex(sorted(demo_frames[0]["trade_date"].unique()))
    cutoff = pd.Timestamp("2022-06-30")
    pos = int(trade_dates.get_loc(cutoff))
    next_trade = trade_dates[pos + 1]
    _write_context_alt_tables(root, trade_dates, cutoff)
    macro_path = _copy_quarterly_macro(tmp_path)

    baseline = load_phase3_context(
        root,
        as_of_date=cutoff,
        macro_context_path=macro_path,
    )

    _tamper_core_future_rows(root, cutoff, next_trade)
    _tamper_alt_future_and_late_rows(root, cutoff, next_trade)
    tampered_signal = pd.read_parquet(root / "signal_bars.parquet")
    injected_signal = tampered_signal.loc[
        tampered_signal["trade_date"] == pd.Timestamp("2023-01-04")
    ]
    assert not injected_signal.empty
    future_signal = tampered_signal.loc[tampered_signal["trade_date"] > cutoff]
    assert future_signal["close_raw"].max() > 10000.0
    tampered_macro = pd.read_parquet(root / "alt" / "macro_anchors.parquet")
    assert tampered_macro.loc[tampered_macro["trade_date"] > cutoff, "cn_10y_yield"].max() > 1000.0

    payload = json.loads(macro_path.read_text(encoding="utf-8"))
    changed_quarters = 0
    for record in payload["quarters"]:
        if pd.Timestamp(record["available_at"]) > cutoff:
            changed_quarters += 1
            for field in QUARTERLY_TEXT_FIELDS:
                record[field] = "TAMPERED FUTURE: " + record[field]
    assert changed_quarters > 0
    macro_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    rerun = load_phase3_context(
        root,
        as_of_date=cutoff,
        macro_context_path=macro_path,
    )
    _assert_phase3_context_equal(baseline, rerun)
    assert all("TAMPERED" not in str(rec) for rec in rerun.quarterly_macro)


@pytest.mark.parametrize("offset_days", [0, 1, None])
def test_phase3_context_rejects_non_strict_dxy_source_date(
    tmp_path,
    demo_frames,
    offset_days: int | None,
) -> None:
    root = tmp_path / "processed"
    root.mkdir()
    _write_phase3_root(root, demo_frames)
    cutoff = pd.Timestamp("2022-06-30")
    macro_path = _copy_quarterly_macro(tmp_path)
    bad_row = _macro_row(
        cutoff,
        cutoff + pd.Timedelta(hours=18),
        pd.NaT if offset_days is None else cutoff + pd.Timedelta(days=offset_days),
        0.0,
        dxy_value=999.0,
    )
    _macro_anchors_frame([bad_row]).to_parquet(
        root / "alt" / "macro_anchors.parquet",
        index=False,
    )

    with pytest.raises(ValueError, match="dxy_source_date"):
        load_phase3_context(
            root,
            as_of_date=cutoff,
            macro_context_path=macro_path,
        )


@pytest.mark.parametrize("module", ["alphaforge.evaluator.market", "alphaforge.data"])
def test_cold_import_without_optional_data_sdks(module: str) -> None:
    src = Path(__file__).resolve().parents[1] / "src"
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            f"import {module}; import sys; "
            "assert not {'tqsdk', 'akshare'}.intersection(sys.modules)",
        ],
        cwd=src,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("as_of", ["NaT", float("nan"), np.int64(20200101), np.datetime64("NaT", "ns")])
def test_invalid_scalar_date_inputs(tmp_path, as_of) -> None:
    with pytest.raises(ValueError, match="start_date"):
        MacroAnchorLoader(tmp_path).sync(start_date=as_of)
    with pytest.raises(ValueError, match="as_of_date"):
        load_phase3_context(tmp_path, as_of_date=as_of)


@pytest.mark.parametrize("clock", ["00:00", "12:00", "15:14:59", "15:15", "18:00"])
@pytest.mark.parametrize("validation_boundary", [False, True])
def test_intraday_context_release_boundaries(
    tmp_path, demo_frames, monkeypatch, clock: str, validation_boundary: bool
) -> None:
    _write_phase3_root(tmp_path, demo_frames)
    day = pd.Timestamp("2022-06-30")
    prev = pd.Timestamp("2022-06-29")
    release = day + pd.Timedelta(hours=18)
    as_of = pd.Timestamp(f"2022-06-30 {clock}")
    if validation_boundary:
        import alphaforge.evaluator.market as market_module

        monkeypatch.setattr(market_module, "bounds", lambda: (pd.Timestamp("2021-01-01"), day))
    _spot_basis_frame([
        {"trade_date": day, "symbol": "rb", "dom_basis_rate": 0.03, "available_at": release},
        {"trade_date": prev, "symbol": "rb", "dom_basis_rate": 0.01, "available_at": prev},
    ]).to_parquet(tmp_path / "alt" / "spot_basis.parquet", index=False)
    _macro_anchors_frame([
        _macro_row(day, release, prev, 0.0, dxy_value=105.0),
        _macro_row(prev, prev, prev - pd.Timedelta(days=1), 0.0, dxy_value=104.0),
    ]).to_parquet(tmp_path / "alt" / "macro_anchors.parquet", index=False)

    core_end = prev if clock in ("00:00", "12:00", "15:14:59") else day
    if core_end == prev:
        # An unfinished return row must not reach prepare's cross-rail validation.
        returns_path = tmp_path / "real_returns.parquet"
        returns = pd.read_parquet(returns_path)
        returns.loc[returns["trade_date"] == day, "gross_ret"] = np.inf
        returns.to_parquet(returns_path, index=False)
        pd.DataFrame({"trade_date": [day], "symbol": ["rb"]}).to_parquet(
            tmp_path / "gap_execution.parquet", index=False
        )

    context = load_phase3_context(tmp_path, as_of_date=str(as_of))
    assert context.as_of_date == as_of
    assert context.market.close.index.max() == core_end
    assert context.market.gross.index.max() == core_end
    assert context.spot_basis_rate.loc[prev, "rb"] == 0.01
    assert context.macro_anchors.loc[prev, "dxy_lag1"] == 104.0
    if core_end == prev:
        assert day not in context.spot_basis_rate.index
        assert day not in context.macro_anchors.index
    elif clock == "15:15":
        assert np.isnan(context.spot_basis_rate.loc[day, "rb"])
        assert np.isnan(context.macro_anchors.loc[day, "dxy_lag1"])
    else:
        assert context.spot_basis_rate.loc[day, "rb"] == 0.03
        assert context.macro_anchors.loc[day, "dxy_lag1"] == 105.0
    assert context.quarterly_macro[-1]["quarter"] == ("2022-Q2" if clock == "18:00" else "2022-Q1")


def test_missing_macro_anchors_preserves_schema_and_market_index(tmp_path, demo_frames) -> None:
    _write_phase3_root(tmp_path, demo_frames)
    context = load_phase3_context(tmp_path, as_of_date="2022-06-30")
    anchors = context.macro_anchors
    assert anchors.index.equals(context.market.close.index)
    assert anchors.dtypes.astype(str).to_dict() == {
        column: dtype for column, dtype in MACRO_ANCHORS_SCHEMA.items() if column != "trade_date"
    }
    assert anchors.isna().all().all()


@pytest.mark.parametrize("bad_value", [np.inf, -np.inf, 0.0, -1.0])
def test_anchor_price_cleaning_precedes_alignment(bad_value: float) -> None:
    dates = pd.date_range("2022-06-28", periods=3)
    prices = pd.DataFrame({"date": dates, "close": [7.0, bad_value, 7.0]})
    bond = pd.DataFrame({"date": dates, "1y": [1.0, -np.inf, 1.0], "10y": [2.0, np.inf, 2.0]})
    aligned = align_macro_anchors(
        dates, bond, prices.rename(columns={"close": "usdcny"}), prices, prices, prices
    )
    for column in ("usdcny_ret", "hs300_ret", "zz500_ret"):
        _assert_float_column(aligned, column, [np.nan, 0.0, 0.0])
    _assert_float_column(aligned, "cn_10y_1y_spread", [1.0, 1.0, 1.0])
    _assert_float_column(aligned, "dxy_lag1", [np.nan, 7.0, 7.0])
    assert aligned.loc[2, "dxy_source_date"] == dates[0]


@pytest.fixture
def anchor_sync(tmp_path):
    dates = pd.date_range("2022-06-28", periods=3)
    bond = pd.DataFrame({"date": dates, "1y": [1.0, 1.1, 1.2], "10y": [2.0, 2.2, 2.4]})
    fx = pd.DataFrame({"date": dates, "usdcny": [7.0, 7.2, 7.1]})
    prices = pd.DataFrame({"date": dates, "close": [100.0, 105.0, 110.0]})
    dxy = pd.DataFrame({"date": dates - pd.Timedelta(days=1), "close": [103.0, 104.0, 105.0]})
    ak = _MockAk(bond, fx, prices, prices)
    loader = MacroAnchorLoader(tmp_path, ak, lambda: dxy, max_retries=1)
    initial = loader.sync(dates[0], dates[-1], trade_dates=dates)
    assert not loader.errors
    return loader, dates, initial


@pytest.mark.parametrize("failure", ["fetch_error", "zero_dxy_matches"])
def test_failed_anchor_sync_keeps_persisted_data(anchor_sync, monkeypatch, capsys, failure) -> None:
    import alphaforge.data.macro_loader as macro_loader

    loader, dates, initial = anchor_sync
    before = loader.macro_anchors_path.read_bytes()
    pd.DataFrame({"trade_date": dates}).to_parquet(
        loader.processed_dir / "dominant_map.parquet", index=False
    )

    def failed_pull():
        raise OSError("upstream unavailable")

    if failure == "fetch_error":
        monkeypatch.setattr(loader.ak_module, "fx_central_parity_safe", failed_pull)
        expected = "upstream unavailable"
    else:
        loader.dxy_fetcher = lambda: pd.DataFrame({"date": ["2022-07-01"], "close": [105.0]})
        expected = "No valid DXY matches"
    result = loader.sync(dates[0], dates[-1])
    assert expected in loader.errors[0]["error"]
    pd.testing.assert_frame_equal(result, initial, check_exact=True)

    monkeypatch.setattr(macro_loader, "MacroAnchorLoader", lambda **_: loader)
    script = Path(__file__).resolve().parents[1] / "scripts" / "sync_macro.py"
    main = runpy.run_path(str(script))["main"]
    assert main(["--start-date", "2022-06-28", "--end-date", "2022-06-30"]) == 1
    output = capsys.readouterr().out
    assert "FAIL" in output
    assert expected in output
    assert loader.macro_anchors_path.read_bytes() == before


def test_calendar_required_for_implicit_sync(tmp_path) -> None:
    loader = MacroAnchorLoader(tmp_path)
    with pytest.raises(FileNotFoundError, match="dominant_map.parquet"):
        loader.sync("2022-10-03", "2022-10-07")
    (tmp_path / "dominant_map.parquet").write_bytes(b"broken parquet")
    with pytest.raises(ValueError, match="dominant_map.parquet"):
        loader.sync("2022-10-03", "2022-10-07")
    assert not loader.macro_anchors_path.exists()


def test_single_day_resync_recomputes_current_and_next_returns(anchor_sync) -> None:
    loader, dates, initial = anchor_sync
    updated = loader.sync(dates[1], dates[1], trade_dates=[dates[1]])
    pd.testing.assert_frame_equal(initial, updated, check_exact=True)

    loader.ak_module._fx_df.loc[1, "usdcny"] = 7.3
    revised = loader.sync(dates[1], dates[1], trade_dates=[dates[1]])
    _assert_float_column(revised, "usdcny_ret", [np.nan, 7.3 / 7.0 - 1, 7.1 / 7.3 - 1])
    pd.testing.assert_frame_equal(
        revised, pd.read_parquet(loader.macro_anchors_path), check_exact=True
    )


# =============================================================================
# 6. Phase 3 rolling time lock: explicit post-2023 cutoffs and release ceilings
# =============================================================================


def _extend_frames_post_2023(
    frames,
    *,
    start: str = "2024-01-02",
    periods: int = 8,
):
    """Append valid flat-price trading days after the Phase 2 window."""
    new_dates = pd.bdate_range(start, periods=periods)
    extended = []
    for frame in frames:
        copies = []
        for date in new_dates:
            tail = (
                frame.sort_values(["symbol", "trade_date"])
                .groupby("symbol", sort=False)
                .tail(1)
                .copy()
            )
            tail["trade_date"] = date
            if "is_roll_day" in tail.columns:
                tail["is_roll_day"] = False
                tail["roll_diff"] = 0.0
            if "status" in tail.columns:
                tail["status"] = "ok"
            if "close_raw" in tail.columns:
                previous_close = tail["close_raw"].to_numpy(dtype=float)
                tail["open_raw"] = previous_close
                tail["high_raw"] = previous_close
                tail["low_raw"] = previous_close
            if "gross_ret" in tail.columns:
                tail["gross_ret"] = 0.0
                tail["return_status"] = "ok"
            if "roll_yield" in tail.columns:
                tail["roll_yield"] = 0.0
            if "available_at" in tail.columns:
                tail["available_at"] = date + pd.Timedelta(hours=18)
            if "pre_holiday" in tail.columns:
                tail["pre_holiday"] = False
            copies.append(tail)
        extended.append(pd.concat([frame, *copies], ignore_index=True))
    return tuple(extended)


def _quarterly_macro_with_2024_q1(destination: Path) -> Path:
    payload = json.loads(DEFAULT_QUARTERLY_MACRO_PATH.read_text(encoding="utf-8"))
    payload["quarters"] = [q for q in payload["quarters"] if q["quarter"] < "2024-Q1"]
    payload["quarters"].append(
        {
            "quarter": "2024-Q1",
            "start_date": "2024-01-01",
            "end_date": "2024-03-31",
            "available_at": "2024-03-31",
            "monetary_credit": "2024Q1 monetary",
            "real_estate_infra": "2024Q1 real estate",
            "global_usd_rates": "2024Q1 global",
            "commodity_supply_shocks": "2024Q1 supply",
            "market_regime": "2024Q1 regime",
        }
    )
    target = destination / "quarterly_macro_2024q1.json"
    target.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return target


def test_explicit_post_2023_context_is_not_clamped_and_default_stays_legacy(
    tmp_path,
    demo_frames,
) -> None:
    root = tmp_path / "processed"
    root.mkdir()
    extended = _extend_frames_post_2023(demo_frames)
    _write_phase3_root(root, extended)
    trade_dates = pd.DatetimeIndex(sorted(extended[0]["trade_date"].unique()))
    cutoff = pd.Timestamp("2024-01-05")
    next_trade = pd.Timestamp("2024-01-08")
    _write_context_alt_tables(root, trade_dates, cutoff)
    macro_path = _quarterly_macro_with_2024_q1(tmp_path)

    legacy = load_phase3_context(root, macro_context_path=macro_path)
    assert legacy.as_of_date == pd.Timestamp("2023-12-31")
    assert legacy.market.close.index.max() < pd.Timestamp("2024-01-01")
    assert legacy.market.close.index.max() == pd.Timestamp("2022-12-30")
    assert legacy.quarterly_macro[-1]["quarter"] == "2023-Q4"

    context = load_phase3_context(
        root,
        as_of_date="2024-01-05",
        macro_context_path=macro_path,
    )
    assert context.as_of_date == cutoff
    assert context.market.close.index.max() == cutoff
    assert pd.Timestamp("2024-01-02") in context.market.close.index
    assert next_trade not in context.market.close.index
    assert context.endogenous_market.index.max() == cutoff
    for panel in context.endogenous_sector.values():
        assert panel.index.max() == cutoff
    assert context.endogenous_sector["sector_avg_carry"].loc[cutoff].notna().any()

    assert context.spot_basis_rate.loc[pd.Timestamp("2024-01-04"), "m"] == pytest.approx(0.02)
    assert context.spot_basis_rate.loc[cutoff, "rb"] == pytest.approx(0.03)
    assert np.isnan(context.spot_basis_rate.loc[cutoff, "hc"])
    assert context.macro_anchors.loc[pd.Timestamp("2024-01-04"), "dxy_lag1"] == pytest.approx(
        101.0
    )
    assert context.macro_anchors.loc[cutoff].isna().all()
    assert context.quarterly_macro[-1]["quarter"] == "2023-Q4"
    assert all(
        pd.Timestamp(rec["available_at"]) <= cutoff for rec in context.quarterly_macro
    )
    assert not (context.macro_anchors["dxy_lag1"] == 777.0).any()

    # Timezone-aware cutoffs are converted to the actual Shanghai wall clock.
    shanghai = load_phase3_context(
        root,
        as_of_date="2024-01-05T07:15:00+00:00",
        macro_context_path=macro_path,
    )
    assert shanghai.as_of_date == pd.Timestamp("2024-01-05 15:15:00")
    assert shanghai.market.close.index.max() == cutoff
    assert np.isnan(shanghai.spot_basis_rate.loc[cutoff, "rb"])
    assert shanghai.macro_anchors.loc[cutoff].isna().all()

    # A later explicit cutoff unlocks the 2024 quarter and later data only at
    # its 18:00 release boundary.
    early = load_phase3_context(
        root,
        as_of_date="2024-03-31 15:15",
        macro_context_path=macro_path,
    )
    assert early.as_of_date == pd.Timestamp("2024-03-31 15:15")
    assert early.market.close.index.max() == pd.Timestamp("2024-01-11")
    assert early.quarterly_macro[-1]["quarter"] == "2023-Q4"

    released = load_phase3_context(
        root,
        as_of_date="2024-03-31 18:00",
        macro_context_path=macro_path,
    )
    assert released.quarterly_macro[-1]["quarter"] == "2024-Q1"


def test_post_2023_future_tampering_is_bitwise_invariant(
    tmp_path,
    demo_frames,
) -> None:
    root = tmp_path / "processed"
    root.mkdir()
    extended = _extend_frames_post_2023(demo_frames)
    _write_phase3_root(root, extended)
    trade_dates = pd.DatetimeIndex(sorted(extended[0]["trade_date"].unique()))
    cutoff = pd.Timestamp("2024-01-05")
    pos = int(trade_dates.get_loc(cutoff))
    next_trade = trade_dates[pos + 1]
    _write_context_alt_tables(root, trade_dates, cutoff)
    macro_path = _quarterly_macro_with_2024_q1(tmp_path)

    baseline = load_phase3_context(
        root,
        as_of_date=cutoff,
        macro_context_path=macro_path,
    )

    _tamper_core_future_rows(
        root,
        cutoff,
        next_trade,
        injected_date=pd.Timestamp("2024-01-12"),
    )
    _tamper_alt_future_and_late_rows(
        root,
        cutoff,
        next_trade,
        injected_date=pd.Timestamp("2024-01-12"),
    )
    tampered_signal = pd.read_parquet(root / "signal_bars.parquet")
    assert not tampered_signal.loc[
        tampered_signal["trade_date"] == pd.Timestamp("2024-01-12")
    ].empty
    assert tampered_signal.loc[
        tampered_signal["trade_date"] > cutoff, "close_raw"
    ].max() > 10000.0

    payload = json.loads(macro_path.read_text(encoding="utf-8"))
    changed_quarters = 0
    for record in payload["quarters"]:
        if pd.Timestamp(record["available_at"]) > cutoff:
            changed_quarters += 1
            for field in QUARTERLY_TEXT_FIELDS:
                record[field] = "TAMPERED FUTURE: " + record[field]
    assert changed_quarters == 1
    macro_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    rerun = load_phase3_context(
        root,
        as_of_date=cutoff,
        macro_context_path=macro_path,
    )
    _assert_phase3_context_equal(baseline, rerun)
    assert all("TAMPERED" not in str(rec) for rec in rerun.quarterly_macro)


def test_carry_warehouse_and_derived_release_boundaries(tmp_path, demo_frames) -> None:
    root = tmp_path / "processed"
    root.mkdir()
    frames = [frame.copy() for frame in demo_frames]
    day = pd.Timestamp("2022-06-30")
    prev = pd.Timestamp("2022-06-29")
    release_1530 = day + pd.Timedelta(hours=15, minutes=30)
    release_1800 = day + pd.Timedelta(hours=18)

    term = frames[2]
    receipts = frames[3]
    term.loc[term["trade_date"].eq(day), "available_at"] = release_1530
    receipts.loc[receipts["trade_date"].eq(day), "available_at"] = release_1800
    receipts.loc[
        receipts["trade_date"].eq(day) & receipts["symbol"].eq("rb"),
        "available_at",
    ] = release_1800 + pd.Timedelta(seconds=1)
    _write_phase3_root(root, frames)

    trade_dates = pd.DatetimeIndex(sorted(frames[0]["trade_date"].unique()))
    pos = int(trade_dates.get_loc(day))
    prev2 = trade_dates[pos - 2]
    _spot_basis_frame(
        [
            {
                "trade_date": prev,
                "symbol": "rb",
                "dom_basis_rate": 0.01,
                "available_at": prev + pd.Timedelta(hours=18),
            },
            {
                "trade_date": day,
                "symbol": "rb",
                "dom_basis_rate": 0.03,
                "available_at": release_1530,
            },
            {
                "trade_date": day,
                "symbol": "hc",
                "dom_basis_rate": 99.0,
                "available_at": release_1800,
            },
        ]
    ).to_parquet(root / "alt" / "spot_basis.parquet", index=False)
    _macro_anchors_frame(
        [
            _macro_row(
                prev,
                prev + pd.Timedelta(hours=18),
                prev2,
                0.0,
                dxy_value=101.0,
            ),
            _macro_row(
                day,
                release_1800,
                prev,
                0.0,
                dxy_value=105.0,
            ),
        ]
    ).to_parquet(root / "alt" / "macro_anchors.parquet", index=False)

    cases = {
        "15:14:59": (False, False, False, False, False, False),
        "15:15": (True, False, False, False, False, False),
        "15:29:59": (True, False, False, False, False, False),
        "15:30": (True, True, False, False, True, False),
        "17:59:59": (True, True, False, False, True, False),
        "18:00": (True, True, True, True, True, True),
        "19:00": (True, True, True, True, True, True),
    }
    for clock, (
        core_day,
        spot_rb_released,
        spot_hc_released,
        macro_released,
        carry_released,
        inv_released,
    ) in cases.items():
        context = load_phase3_context(root, as_of_date=f"2022-06-30 {clock}")
        assert context.as_of_date == pd.Timestamp(f"2022-06-30 {clock}"), clock
        if not core_day:
            assert day not in context.market.close.index, clock
            assert day not in context.spot_basis_rate.index, clock
            assert day not in context.macro_anchors.index, clock
            assert context.market.close.index.max() == prev, clock
            continue

        assert context.market.close.index.max() == day, clock
        assert context.spot_basis_rate.loc[prev, "rb"] == pytest.approx(0.01), clock
        if spot_rb_released:
            assert context.spot_basis_rate.loc[day, "rb"] == pytest.approx(0.03), clock
        else:
            assert np.isnan(context.spot_basis_rate.loc[day, "rb"]), clock
        if spot_hc_released:
            assert context.spot_basis_rate.loc[day, "hc"] == pytest.approx(99.0), clock
        else:
            assert np.isnan(context.spot_basis_rate.loc[day, "hc"]), clock
        if macro_released:
            assert context.macro_anchors.loc[day, "dxy_lag1"] == pytest.approx(105.0), clock
        else:
            assert context.macro_anchors.loc[day].isna().all(), clock

        if carry_released:
            assert context.market.carry.loc[day].notna().all(), clock
            assert not np.isnan(
                context.endogenous_market.loc[day, "market_avg_carry"]
            ), clock
            assert (
                context.endogenous_sector["sector_avg_carry"]
                .loc[day]
                .notna()
                .all()
            ), clock
        else:
            assert context.market.carry.loc[day].isna().all(), clock
            assert np.isnan(
                context.endogenous_market.loc[day, "market_avg_carry"]
            ), clock
            assert (
                context.endogenous_sector["sector_avg_carry"]
                .loc[day]
                .isna()
                .all()
            ), clock

        if inv_released:
            assert context.market.inventory.loc[day].drop("rb").notna().all(), clock
            # 18:00:01 exceeds the daily 18:00 ceiling even at 19:00.
            assert np.isnan(context.market.inventory.loc[day, "rb"]), clock
        else:
            assert context.market.inventory.loc[day].isna().all(), clock

    # Date-only cutoff keeps the end-of-day convention: releases at 18:00 are
    # visible, while 18:00:01 exceeds the per-day ceiling.
    date_only = load_phase3_context(root, as_of_date="2022-06-30")
    assert date_only.as_of_date == day
    assert date_only.market.close.index.max() == day
    assert date_only.spot_basis_rate.loc[day, "rb"] == pytest.approx(0.03)
    assert date_only.spot_basis_rate.loc[day, "hc"] == pytest.approx(99.0)
    assert date_only.macro_anchors.loc[day, "dxy_lag1"] == pytest.approx(105.0)
    assert date_only.market.carry.loc[day].notna().all()
    assert date_only.market.inventory.loc[day].drop("rb").notna().all()
    assert np.isnan(date_only.market.inventory.loc[day, "rb"])
    assert date_only.endogenous_sector["sector_avg_carry"].loc[day].notna().all()


def test_phase2_bounds_default_prepare_and_load_market_remain_guarded(
    tmp_path,
    demo_frames,
) -> None:
    from alphaforge.evaluator.market import bounds, load_market, prepare

    start, end = bounds()
    assert start == pd.Timestamp("2015-01-01")
    assert end == pd.Timestamp("2023-12-31")

    extended = _extend_frames_post_2023(demo_frames)
    with pytest.raises(ValueError, match="OOS"):
        prepare(*extended)

    root = tmp_path / "processed"
    root.mkdir()
    _write_phase3_root(root, extended)
    market = load_market(root)
    assert market.close.index.max() <= end
    assert market.close.index.max() == pd.Timestamp("2022-12-30")
