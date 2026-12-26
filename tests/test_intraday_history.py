"""Offline checks for contract-specific event time, volume, and missing quotes."""

from pathlib import Path
import pandas as pd
import pytest


@pytest.fixture
def history(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import aggregate_intraday_history

    return aggregate_intraday_history


def test_weekend_and_after_midnight_session(history):
    calendar = pd.to_datetime(["2019-04-19", "2019-04-22", "2019-04-23"])
    ts = pd.Series(
        pd.to_datetime(
            [
                "2019-04-19 21:00",
                "2019-04-20 01:00",
                "2019-04-20 10:00",
                "2019-04-22 09:00",
                "2019-04-23 21:00",
            ]
        )
    )
    actual = history.trading_dates(ts, calendar)
    assert actual.iloc[[0, 1, 3]].eq(calendar[1]).all()
    assert actual.iloc[[2, 4]].isna().all()


def test_only_observed_trades_and_completed_sessions(history):
    calendar = pd.to_datetime(["2019-04-19", "2019-04-22"])
    bars = pd.DataFrame(
        dict(
            datetime=pd.to_datetime(
                [
                    "2019-04-19 09:00",
                    "2019-04-19 21:00",
                    "2019-04-19 21:05",
                    "2019-04-19 21:10",
                    "2019-04-22 14:55",
                ]
            ),
            open=[8, 88, 10, 12, 14],
            close=[9, 88, 11, 13, 15],
            high=[9, 88, 11, 13, 15],
            low=[8, 88, 10, 12, 14],
            volume=[4, 0, 4, 2, 3],
            open_interest=[200, 100, 120, 130, 140],
        )
    )
    daily = history.aggregate(bars, calendar, False)
    assert len(daily) == 1
    assert daily.iloc[0][list(history.AGG)].tolist() == [10, 15, 10, 15, 9, 140]
    hourly = history.aggregate(bars, calendar, True)
    assert len(hourly) == 3 and hourly.iloc[1].trade_date == calendar[1]
    assert hourly.iloc[1].volume == 6 and hourly.iloc[1].open == 10
    assert hourly.iloc[1].available_at == pd.Timestamp("2019-04-19 22:00")
    with pytest.raises(ValueError):
        history.aggregate(pd.concat([bars, bars]), calendar, True)
    with pytest.raises(ValueError):
        history.aggregate(bars.assign(datetime=pd.Timestamp("2024-01-03")), calendar, False)


def test_early_dce_stress_scope(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from build_research_lake import dce_stress_terms

    frame = pd.DataFrame(
        dict(
            trade_date=pd.to_datetime(["2015-01-05", "2016-01-04"]),
            instrument_id="DCE.j1505",
            symbol="j",
        )
    )
    result = dce_stress_terms(frame)
    assert len(result) == 1 and result.iloc[0].open_rate == 0.00072
    assert result.iloc[0].margin_rate == 0.30
    with pytest.raises(ValueError):
        dce_stress_terms(frame.assign(symbol="CF"))


def test_hourly_reconciliation(history):
    from audit_intraday_history import reconcile

    dates = pd.to_datetime(["2023-11-01", "2023-11-02", "2023-11-03"])
    target = pd.DataFrame(
        dict(
            trade_date=dates,
            symbol="m",
            delivery_year=[2023, 2023, 2024],
            dominant_contract=["DCE.m2312", "DCE.m2312", "DCE.m2401"],
            open_raw=8,
            low_raw=8,
            high_raw=11,
            close_raw=10,
        )
    )
    bars = pd.DataFrame(
        dict(
            trade_date=dates[:1],
            symbol="m",
            instrument_id="DCE.m2312",
            bar_start_at=dates[0] + pd.Timedelta(hours=9),
            bar_end_at=dates[0] + pd.Timedelta(hours=10),
            available_at=dates[0] + pd.Timedelta(hours=10),
            open=8,
            low=8,
            high=11,
            close=10,
            volume=1,
            open_interest=20,
        )
    )
    assert reconcile(target, bars).status.tolist() == ["ok", "missing", "expiry_excluded"]
    assert reconcile(target, bars.assign(close=11)).status.iloc[0] == "ohlc_difference"
    for bad in [
        bars.assign(available_at=bars.bar_start_at),
        bars.assign(volume=0),
        bars.assign(instrument_id="DCE.m2401"),
        pd.concat([bars, bars]),
    ]:
        with pytest.raises(ValueError):
            reconcile(target, bad)
