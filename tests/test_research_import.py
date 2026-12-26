"""Offline boundary checks for the 2015–2023 research import."""

import json
from pathlib import Path

import pytest

from alphaforge.config import load_universe


@pytest.fixture
def neon(monkeypatch):
    pytest.importorskip("akshare")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import neon_phase1

    return neon_phase1


def test_cutoff_before_cache(neon):
    payload = b'var _I2405=([{"d":"2023-12-29"},{"d":"2024-01-02"}]);'
    assert json.loads(neon.research_bars(payload)) == [{"d": "2023-12-29"}]
    with pytest.raises(ValueError):
        neon.get_trading_days("2015-01-01", "2024-01-01")


def test_warehouse_sum_and_pta_alias(tmp_path, neon):
    (tmp_path / "20231229.txt").write_text(
        "品种：PTA   单位：张\n仓库编号|仓单数量(完税)|仓单数量(保税)|当日增减\n"
        "总计|15604|75|-402\n",
        encoding="utf-8",
    )
    rows, errors = neon.parse_czce_receipts(tmp_path, load_universe(), {"TA"})
    assert not errors and len(rows) == 1
    assert rows[0]["symbol"] == "TA"
    assert rows[0]["warehouse_receipt"] == 15679
    assert rows[0]["receipt_chg"] == -402
    assert rows[0]["available_at"].hour == 18


def test_gold_single_depot_and_total_are_not_double_counted(tmp_path, monkeypatch):
    import gzip
    import pandas as pd

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import normalize_exchange_history as exchange

    monkeypatch.setattr(exchange, "CACHE", tmp_path)
    depot = dict(VARNAME="黄金$$GOLD", WHABBRNAME="上期所交割库", WGHTUNIT="1", WRTWGHTS=1335)
    total = dict(depot, WHABBRNAME="总计$$Total", WRTWGHTS=1341)
    for day, rows in [("20150105", [depot]), ("20150106", [depot, total])]:
        (tmp_path / f"{day}dailystock.dat.gz").write_bytes(
            gzip.compress(json.dumps({"o_cursor": rows}).encode())
        )
    exchange.stocks()
    result = pd.read_parquet(tmp_path / "warehouse_receipts.parquet")
    assert result.symbol.tolist() == ["au", "au"]
    assert result.warehouse_receipt.tolist() == [1335, 1341]
    assert result.receipt_chg.iloc[1] == 6


def test_cost_supplement_requires_exact_terms_and_keeps_provenance(monkeypatch):
    import pandas as pd

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from build_research_lake import combine_cost_sources

    direct = pd.DataFrame(
        [
            dict(
                trade_date="2023-01-04",
                symbol="si",
                exchange="GFEX",
                contract_id="si2308",
                fee_mode="rate",
                open_fixed_cny=0.0,
                close_fixed_cny=0.0,
                open_rate=0.0001,
                close_rate=0.0001,
                margin_rate=0.1,
            )
        ]
    )
    base = ("exchange", {"GFEX"}, direct)
    archive = pd.concat([direct, direct.assign(trade_date="2023-01-05")])
    supplement = ("archive", {"GFEX"}, archive)
    combined = combine_cost_sources([base, supplement])
    assert combined.fee_source.tolist() == ["exchange", "archive"]
    for bad in [
        archive.assign(open_rate=0.001),
        archive.assign(exchange="DCE"),
        direct.assign(trade_date="2024-01-02"),
        pd.concat([direct, direct]),
    ]:
        with pytest.raises(ValueError):
            combine_cost_sources([base, ("archive", {"GFEX"}, bad)])


def test_estimate_preserves_real_terms_and_daily_margin(monkeypatch):
    import pandas as pd

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from build_research_lake import add_czce_estimates, combine_cost_sources

    day = dict(
        symbol="SR",
        exchange="CZCE",
        trade_date="2015-01-05",
        margin_rate=0.07,
        contract_id="SR505",
        fee_mode="fixed",
        open_fixed_cny=3.0,
        close_fixed_cny=3.0,
        open_rate=0.0,
        close_rate=0.0,
    )
    params = combine_cost_sources([("exchange", {"CZCE"}, pd.DataFrame([day]))])
    blank = dict(
        day,
        fee_mode="missing_in_legacy_clearparams",
        open_fixed_cny=None,
        close_fixed_cny=None,
        open_rate=None,
        close_rate=None,
    )
    legacy = pd.DataFrame([blank, dict(blank, contract_id="SR509", margin_rate=0.1)])
    priced = add_czce_estimates(params, legacy)
    assert priced.open_fixed.tolist() == priced.close_fixed.tolist() == [3.0, 4.0]
    assert priced.margin_rate.tolist() == [0.07, 0.1]
    assert priced.fee_source.tolist() == ["exchange", "estimated_upper_2015"]
    with pytest.raises(ValueError):
        add_czce_estimates(params, legacy.assign(trade_date="2015-09-21"))


def test_sina_year_boundary_needs_both_expiries(monkeypatch):
    import pandas as pd

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from build_research_lake import ambiguous_sina_dates

    dates = pd.to_datetime(["2018-05-15", "2018-05-16", "2018-05-17"])
    bars = pd.DataFrame(
        dict(
            trade_date=dates,
            symbol="i",
            delivery_month=5,
            delivery_year=2019,
            instrument_id="DCE.i1905",
        )
    )
    terms = pd.DataFrame(dict(contract_id=["i1805", "i1905"], trade_date=dates[:2]))
    assert ambiguous_sina_dates(bars, terms, dates).tolist() == [True, False, False]
    assert not ambiguous_sina_dates(bars, terms.iloc[1:], dates).any()
    terms.loc[1, "trade_date"] = dates[2]
    assert not ambiguous_sina_dates(bars, terms, dates).any()


def test_basis_requires_same_day_release_and_consistent_units(monkeypatch, tmp_path):
    import pandas as pd

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import build_research_lake as lake

    monkeypatch.setattr(lake, "RAW", tmp_path)
    monkeypatch.setattr(lake, "PROCESSED", tmp_path / "output")
    day = pd.Timestamp("2020-01-06")
    monkeypatch.setattr(lake, "calendar", lambda: pd.Series([day]))
    folder = tmp_path / "basis_supplement"
    (folder / "evidence").mkdir(parents=True)
    row = dict(
        trade_date=day,
        symbol="rb",
        raw_symbol="螺纹钢",
        spot_price=100.0,
        near_contract="rb2003",
        dom_contract="rb2005",
        near_price=102.0,
        dom_price=101.0,
        near_basis=2.0,
        dom_basis=1.0,
        near_basis_rate=0.02,
        dom_basis_rate=0.01,
        source="100ppi_sf_day",
        available_at=day + pd.Timedelta(hours=18),
    )
    pd.DataFrame([row]).to_parquet(folder / "spot_basis.parquet")
    for hour, errors in [(19, 0), (16, 1), (16, 0)]:
        meta = dict(
            trade_date="2020-01-06",
            page_date="2020-01-06",
            status="ok",
            page_publish_time=f"2020-01-06 {hour}:00:00",
            unit_mismatches=errors,
        )
        (folder / "evidence" / "manifest.jsonl").write_text(json.dumps(meta), encoding="utf8")
        if hour > 18 or errors:
            with pytest.raises(ValueError):
                lake.spot_basis()
        else:
            lake.spot_basis()
    assert pd.read_parquet(lake.PROCESSED / "alt/spot_basis.parquet").shape[0] == 1
    for override in ({"near_contract": "rb20"}, {"near_price": 0.0}):
        pd.DataFrame([row | override]).to_parquet(folder / "spot_basis.parquet")
        lake.spot_basis()
        checked = pd.read_parquet(lake.PROCESSED / "alt/spot_basis.parquet")
        assert checked.near_basis.isna().all()
        assert checked.dom_basis.tolist() == [1.0]


def test_only_complete_verified_variety_rankings_enter_lake(monkeypatch, tmp_path):
    import pandas as pd

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import build_research_lake as lake

    monkeypatch.setattr(lake, "RAW", tmp_path)
    monkeypatch.setattr(lake, "PROCESSED", tmp_path / "output")
    dates = pd.date_range("2019-01-07", periods=3)
    monkeypatch.setattr(lake, "calendar", lambda: pd.Series(dates))
    folder = tmp_path / "seat_supplement"
    folder.mkdir()
    ranks = pd.DataFrame(
        dict(
            trade_date=dates,
            symbol="CF",
            raw_symbol="棉花",
            source="czce_official_datatradeholding_legacy",
            aggregation_scope=["variety_total", "variety_total_lt20", "variety_total"],
            long_oi_top20=150,
            short_oi_top20=125,
            broker_net_long=25,
            long_oi_chg_top20=5,
            short_oi_chg_top20=4,
            broker_net_long_chg=1,
            vol_top20=1000,
            available_at=dates + pd.Timedelta(hours=18),
        )
    )
    ranks.to_parquet(folder / "broker_positions.parquet")
    audit = ranks[["trade_date", "symbol", "source", "aggregation_scope"]].assign(
        official_total_present=True,
        total_match=[True, True, False],
        n_rank_rows=[20, 17, 20],
        n_long_valid=[20, 17, 20],
        n_short_valid=[20, 17, 20],
    )
    audit.to_parquet(folder / "czce_rank_audit.parquet")
    lake.broker_positions()
    result = pd.read_parquet(lake.PROCESSED / "alt/broker_positions.parquet")
    assert result.trade_date.tolist() == [dates[0]]
    assert result.broker_net_long.tolist() == [25.0]
